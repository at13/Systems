using System.Collections.Concurrent;
using WorkerPool;
using Xunit;

namespace WorkerPool.Tests;

public class ConcurrentWorkerPoolTests
{
    [Theory]
    [InlineData(0, 4)]
    [InlineData(-1, 4)]
    [InlineData(2, 0)]
    [InlineData(2, -3)]
    public void Constructor_InvalidSizes_ThrowsArgumentOutOfRangeException(int workerCount, int queueCapacity)
    {
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new ConcurrentWorkerPool<int>(workerCount, queueCapacity));
    }

    [Fact]
    public void Dispatch_ExecutesJobsAndInvokesSuccessAndFailureCallbacks()
    {
        var successes = new ConcurrentDictionary<string, int>();
        var failures = new ConcurrentDictionary<string, string>();

        using (var pool = new ConcurrentWorkerPool<int>(workerCount: 3, queueCapacity: 4))
        {
            for (int i = 1; i <= 12; i++)
            {
                int n = i;
                string id = $"job-{n}";
                pool.Dispatch(
                    id: id,
                    execute: () =>
                    {
                        if (n % 4 == 0)
                        {
                            throw new InvalidOperationException($"boom-{n}");
                        }
                        return n * 2;
                    },
                    onSuccess: val => successes[id] = val,
                    onFailure: ex => failures[id] = ex.Message);
            }

            pool.Shutdown();
        }

        Assert.Equal(9, successes.Count);
        Assert.Equal(3, failures.Count);
        Assert.Equal(2, successes["job-1"]);
        Assert.Equal(22, successes["job-11"]);
        Assert.Equal("boom-4", failures["job-4"]);
        Assert.Equal("boom-8", failures["job-8"]);
        Assert.Equal("boom-12", failures["job-12"]);
    }

    [Fact]
    public void FixedQueueCapacity_EnforcesBoundOnTryDispatch_AndUnblocksWhenWorkerDrains()
    {
        using var gate = new ManualResetEventSlim(false);
        using var workerStarted = new ManualResetEventSlim(false);
        var completed = new ConcurrentBag<string>();

        using var pool = new ConcurrentWorkerPool<string>(workerCount: 1, queueCapacity: 2);

        // First job is immediately picked up by the single worker and blocks on 'gate'
        pool.Dispatch(
            id: "running-job",
            execute: () =>
            {
                workerStarted.Set();
                gate.Wait(TimeSpan.FromSeconds(5));
                return "running-done";
            },
            onSuccess: res => completed.Add(res));

        Assert.True(workerStarted.Wait(TimeSpan.FromSeconds(5)));

        // Fill the fixed queue of capacity 2
        Assert.True(pool.TryDispatch("queued-1", () => "q1-done", res => completed.Add(res)));
        Assert.True(pool.TryDispatch("queued-2", () => "q2-done", res => completed.Add(res)));

        // Queue is now at capacity (2/2) while worker is busy; TryDispatch must return false immediately
        Assert.False(pool.TryDispatch("overflow-job", () => "overflow"));

        // Release the worker so it drains the queue
        gate.Set();
        pool.Shutdown();

        Assert.Equal(3, completed.Count);
        Assert.Contains("running-done", completed);
        Assert.Contains("q1-done", completed);
        Assert.Contains("q2-done", completed);
    }

    [Fact]
    public void WorkerSurvivesUncaughtExceptionInJobAndCallback()
    {
        var results = new ConcurrentBag<int>();

        using (var pool = new ConcurrentWorkerPool<int>(workerCount: 1, queueCapacity: 4))
        {
            // Job 1 fails and its failure callback also throws
            pool.Dispatch(
                id: "bad-job",
                execute: () => throw new ApplicationException("job failed"),
                onFailure: _ => throw new ApplicationException("callback also failed"));

            // Job 2 succeeds on the exact same single worker thread
            pool.Dispatch(
                id: "good-job",
                execute: () => 42,
                onSuccess: val => results.Add(val));

            pool.Shutdown();
        }

        Assert.Single(results);
        Assert.Contains(42, results);
    }

    [Fact]
    public void DispatchAfterShutdown_ThrowsOrReturnsFalse()
    {
        var pool = new ConcurrentWorkerPool<int>(workerCount: 2, queueCapacity: 2);
        pool.Shutdown();

        Assert.False(pool.TryDispatch("late-job", () => 1));
        Assert.Throws<InvalidOperationException>(() => pool.Dispatch("late-job", () => 1));
    }

    [Fact]
    public void MultiProducerContention_StressTest_ProcessesAllJobsWithoutLossOrDeadlock()
    {
        const int producerCount = 8;
        const int jobsPerProducer = 2_500;
        const int totalJobs = producerCount * jobsPerProducer;

        int successCount = 0;
        int failureCount = 0;
        long sumOfSuccessValues = 0;

        // Small fixed queue (16 slots) relative to 20,000 jobs forces thousands of ring-buffer
        // wrap-arounds and heavy blocking/waking contention between 8 producers and 4 workers.
        using (var pool = new ConcurrentWorkerPool<int>(workerCount: 4, queueCapacity: 16))
        {
            using var startBarrier = new Barrier(producerCount);
            var producers = new Thread[producerCount];

            for (int p = 0; p < producerCount; p++)
            {
                int producerId = p;
                producers[p] = new Thread(() =>
                {
                    startBarrier.SignalAndWait();
                    for (int j = 1; j <= jobsPerProducer; j++)
                    {
                        int jobIndex = j;
                        pool.Dispatch(
                            id: $"p{producerId}-j{jobIndex}",
                            execute: () =>
                            {
                                if (jobIndex % 10 == 0)
                                {
                                    throw new InvalidOperationException("every-10th-fails");
                                }
                                return 1;
                            },
                            onSuccess: val =>
                            {
                                Interlocked.Increment(ref successCount);
                                Interlocked.Add(ref sumOfSuccessValues, val);
                            },
                            onFailure: _ =>
                            {
                                Interlocked.Increment(ref failureCount);
                            });
                    }
                })
                {
                    IsBackground = true
                };
                producers[p].Start();
            }

            foreach (Thread producer in producers)
            {
                producer.Join();
            }

            pool.Shutdown();
        }

        int expectedFailures = producerCount * (jobsPerProducer / 10);
        int expectedSuccesses = totalJobs - expectedFailures;

        Assert.Equal(expectedSuccesses, successCount);
        Assert.Equal(expectedSuccesses, sumOfSuccessValues);
        Assert.Equal(expectedFailures, failureCount);
        Assert.Equal(totalJobs, successCount + failureCount);
    }
}
