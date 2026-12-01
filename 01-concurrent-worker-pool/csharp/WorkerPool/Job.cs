namespace WorkerPool;

/// <summary>
/// Represents a unit of work submitted to the <see cref="ConcurrentWorkerPool{TResult}"/>,
/// paired with optional success and failure callbacks.
/// </summary>
/// <typeparam name="TResult">The type of value produced by the job on success.</typeparam>
public sealed class Job<TResult>
{
    public string Id { get; }
    public Func<TResult> Execute { get; }
    public Action<TResult>? OnSuccess { get; }
    public Action<Exception>? OnFailure { get; }

    public Job(
        string id,
        Func<TResult> execute,
        Action<TResult>? onSuccess = null,
        Action<Exception>? onFailure = null)
    {
        if (string.IsNullOrWhiteSpace(id))
        {
            throw new ArgumentException("Job id must not be null or whitespace.", nameof(id));
        }

        Id = id;
        Execute = execute ?? throw new ArgumentNullException(nameof(execute));
        OnSuccess = onSuccess;
        OnFailure = onFailure;
    }
}
