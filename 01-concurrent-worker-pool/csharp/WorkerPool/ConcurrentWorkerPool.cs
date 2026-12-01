namespace WorkerPool;

/// <summary>
/// A fixed-size concurrent worker pool initialized with a fixed worker thread count
/// and a fixed-capacity job queue. Workers continuously pull jobs from the queue,
/// execute them, invoke the job's success or failure callback, and wait for the next job.
/// </summary>
/// <typeparam name="TResult">The result type produced by jobs in this pool.</typeparam>
public sealed class ConcurrentWorkerPool<TResult> : IDisposable
{
    private readonly BoundedJobQueue<Job<TResult>> _queue;
    private readonly Thread[] _workers;
    private int _shutdownInitiated;

    public int WorkerCount { get; }
    public int QueueCapacity => _queue.Capacity;
    public int QueuedJobCount => _queue.Count;

    public ConcurrentWorkerPool(int workerCount, int queueCapacity)
    {
        if (workerCount <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(workerCount), workerCount, "Worker count must be greater than zero.");
        }

        if (queueCapacity <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(queueCapacity), queueCapacity, "Queue capacity must be greater than zero.");
        }

        WorkerCount = workerCount;
        _queue = new BoundedJobQueue<Job<TResult>>(queueCapacity);
        _workers = new Thread[workerCount];

        for (int i = 0; i < workerCount; i++)
        {
            int workerIndex = i;
            var thread = new Thread(() => WorkerLoop(workerIndex))
            {
                Name = $"WorkerPool-Worker-{workerIndex}",
                IsBackground = false
            };
            _workers[i] = thread;
            thread.Start();
        }
    }

    /// <summary>
    /// Dispatches a job to the fixed-size queue, blocking the caller if the queue is currently full.
    /// </summary>
    public void Dispatch(Job<TResult> job)
    {
        ArgumentNullException.ThrowIfNull(job);
        _queue.Enqueue(job);
    }

    /// <summary>
    /// Convenience overload to dispatch a job with inline delegates.
    /// </summary>
    public void Dispatch(
        string id,
        Func<TResult> execute,
        Action<TResult>? onSuccess = null,
        Action<Exception>? onFailure = null)
    {
        Dispatch(new Job<TResult>(id, execute, onSuccess, onFailure));
    }

    /// <summary>
    /// Attempts to dispatch a job without blocking. Returns <c>false</c> if the fixed-size queue is full
    /// or the pool is shutting down.
    /// </summary>
    public bool TryDispatch(Job<TResult> job)
    {
        ArgumentNullException.ThrowIfNull(job);
        return _queue.TryEnqueue(job);
    }

    /// <summary>
    /// Convenience overload to try dispatching a job without blocking.
    /// </summary>
    public bool TryDispatch(
        string id,
        Func<TResult> execute,
        Action<TResult>? onSuccess = null,
        Action<Exception>? onFailure = null)
    {
        return TryDispatch(new Job<TResult>(id, execute, onSuccess, onFailure));
    }

    /// <summary>
    /// Closes the job queue to new submissions and waits for all worker threads to drain
    /// remaining queued jobs and exit cleanly.
    /// </summary>
    public void Shutdown()
    {
        if (Interlocked.Exchange(ref _shutdownInitiated, 1) == 1)
        {
            return;
        }

        _queue.Close();

        foreach (Thread worker in _workers)
        {
            if (Thread.CurrentThread != worker)
            {
                worker.Join();
            }
        }
    }

    public void Dispose()
    {
        Shutdown();
    }

    private void WorkerLoop(int workerIndex)
    {
        while (_queue.TryDequeueBlocking(out Job<TResult>? job))
        {
            ExecuteJobSafely(job);
        }
    }

    private static void ExecuteJobSafely(Job<TResult> job)
    {
        TResult result;
        try
        {
            result = job.Execute();
        }
        catch (Exception ex)
        {
            InvokeFailureCallbackSafely(job.OnFailure, ex);
            return;
        }

        try
        {
            job.OnSuccess?.Invoke(result);
        }
        catch
        {
            // Isolate callback exceptions so a misbehaving callback never kills a pool worker thread.
        }
    }

    private static void InvokeFailureCallbackSafely(Action<Exception>? onFailure, Exception jobException)
    {
        if (onFailure is null)
        {
            return;
        }

        try
        {
            onFailure(jobException);
        }
        catch
        {
            // Isolate failure callback exceptions so the worker thread always survives to process the next job.
        }
    }
}
