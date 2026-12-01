using System.Diagnostics.CodeAnalysis;

namespace WorkerPool;

/// <summary>
/// A fixed-capacity, thread-safe circular buffer (ring buffer) queue backed by an explicit lock
/// and condition variables (<see cref="Monitor.Wait(object)"/> / <see cref="Monitor.PulseAll(object)"/>).
/// </summary>
/// <typeparam name="T">The element type stored in the queue.</typeparam>
public sealed class BoundedJobQueue<T>
{
    private readonly T?[] _buffer;
    private readonly object _syncRoot = new();
    private int _head;
    private int _tail;
    private int _count;
    private bool _isClosed;

    public int Capacity { get; }

    public int Count
    {
        get
        {
            lock (_syncRoot)
            {
                return _count;
            }
        }
    }

    public bool IsClosed
    {
        get
        {
            lock (_syncRoot)
            {
                return _isClosed;
            }
        }
    }

    public BoundedJobQueue(int capacity)
    {
        if (capacity <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(capacity), capacity, "Queue capacity must be greater than zero.");
        }

        Capacity = capacity;
        _buffer = new T?[capacity];
    }

    /// <summary>
    /// Attempts to enqueue an item immediately without blocking if the queue is full.
    /// Returns <c>false</c> if the queue is full or has been closed.
    /// </summary>
    public bool TryEnqueue(T item)
    {
        lock (_syncRoot)
        {
            if (_isClosed || _count == Capacity)
            {
                return false;
            }

            _buffer[_tail] = item;
            _tail = (_tail + 1) % Capacity;
            _count++;

            // Wake a waiting worker thread.
            Monitor.PulseAll(_syncRoot);
            return true;
        }
    }

    /// <summary>
    /// Enqueues an item, blocking the caller while the fixed-size queue is at full capacity.
    /// Throws <see cref="InvalidOperationException"/> if the queue is closed before or while waiting.
    /// </summary>
    public void Enqueue(T item)
    {
        lock (_syncRoot)
        {
            while (_count == Capacity && !_isClosed)
            {
                Monitor.Wait(_syncRoot);
            }

            if (_isClosed)
            {
                throw new InvalidOperationException("Cannot enqueue onto a closed job queue.");
            }

            _buffer[_tail] = item;
            _tail = (_tail + 1) % Capacity;
            _count++;

            Monitor.PulseAll(_syncRoot);
        }
    }

    /// <summary>
    /// Blocks the calling worker until an item is available to dequeue, or until the queue is both
    /// closed and completely drained.
    /// </summary>
    /// <param name="item">The dequeued item when returning <c>true</c>.</param>
    /// <returns><c>true</c> if an item was dequeued; <c>false</c> when the queue is closed and empty.</returns>
    public bool TryDequeueBlocking([MaybeNullWhen(false)] out T item)
    {
        lock (_syncRoot)
        {
            while (_count == 0 && !_isClosed)
            {
                Monitor.Wait(_syncRoot);
            }

            if (_count == 0 && _isClosed)
            {
                item = default;
                return false;
            }

            item = _buffer[_head]!;
            _buffer[_head] = default; // Clear slot reference for GC
            _head = (_head + 1) % Capacity;
            _count--;

            // Wake any producer blocked in Enqueue waiting for free space.
            Monitor.PulseAll(_syncRoot);
            return true;
        }
    }

    /// <summary>
    /// Closes the queue to new submissions and wakes all waiting producer and worker threads.
    /// Already queued items remain available until drained.
    /// </summary>
    public void Close()
    {
        lock (_syncRoot)
        {
            if (_isClosed)
            {
                return;
            }

            _isClosed = true;
            Monitor.PulseAll(_syncRoot);
        }
    }
}
