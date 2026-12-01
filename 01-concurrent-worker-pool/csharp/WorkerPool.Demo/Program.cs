using WorkerPool;

Console.WriteLine("=== Project 01: Concurrent Worker Pool (C#) ===");
Console.WriteLine("Initializing pool with WorkerCount = 3, QueueCapacity = 4...\n");

using var pool = new ConcurrentWorkerPool<int>(workerCount: 3, queueCapacity: 4);

for (int i = 1; i <= 8; i++)
{
    int jobNumber = i;
    string jobId = $"job-{jobNumber:D2}";

    pool.Dispatch(
        id: jobId,
        execute: () =>
        {
            string workerName = Thread.CurrentThread.Name ?? $"Thread-{Environment.CurrentManagedThreadId}";
            Console.WriteLine($"[{workerName}] Executing {jobId}...");
            Thread.Sleep(60);

            if (jobNumber % 3 == 0)
            {
                throw new InvalidOperationException($"Simulated failure in {jobId} (input={jobNumber})");
            }

            return jobNumber * 10;
        },
        onSuccess: result =>
        {
            Console.WriteLine($"  -> [SUCCESS] {jobId} completed with result = {result}");
        },
        onFailure: ex =>
        {
            Console.WriteLine($"  -> [FAILURE] {jobId} failed with error = {ex.Message}");
        });
}

Console.WriteLine("\nAll jobs dispatched. Initiating graceful shutdown and draining queue...\n");
pool.Shutdown();
Console.WriteLine("\nAll worker threads finished cleanly.");
