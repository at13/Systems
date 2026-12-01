# Project 01: Concurrent Worker Pool — Agent Specification (`AGENTS.md`)

## 1. Project Overview & Systems Goals

Project 01 implements a **Fixed-Size Concurrent Worker Pool** backed by a **Fixed-Size Circular Job Queue (Ring Buffer)** in both **C#** and **Rust**.

### Core Invariants
1. **Fixed Initialization Parameters**: Both the `queue_capacity` and `worker_count` are specified at pool initialization time and remain fixed for the lifetime of the pool. Memory for the ring buffer is allocated once at startup.
2. **Producer-Consumer Synchronization**:
   - **Blocking Dispatch (`Dispatch` / `dispatch`)**: If the fixed-size queue is full (`count == capacity`), the calling producer thread blocks on a condition variable until a worker thread dequeues a job (or the queue closes).
   - **Non-Blocking Dispatch (`TryDispatch` / `try_dispatch`)**: If the queue is full or closed, returns `false` / `Err(PoolError::QueueFull | PoolError::QueueClosed)` immediately without blocking.
   - **Worker Dequeue (`TryDequeueBlocking` / `dequeue_blocking`)**: Each worker OS thread loops continuously: if the queue has items, it pops the head item in $O(1)$ time, wakes any waiting producers, and executes the job outside the queue lock. If the queue is empty and open, the worker sleeps on the condition variable (`Monitor.Wait` / `Condvar::wait`) with zero CPU spin.
3. **Success & Failure Callbacks with Fault Isolation**:
   - Every `Job` encapsulates an `id`, the work function/closure, an optional `OnSuccess` callback, and an optional `OnFailure` callback.
   - If the job completes normally (`return result` in C# / `Ok(result)` in Rust), `OnSuccess(result)` is invoked on the worker thread.
   - If the job fails (`throw Exception` in C# / `Err(e)` or `panic!` in Rust), `OnFailure` is invoked with the error details.
   - **Worker Survival Guarantee**: Unhandled exceptions or panics inside either the job body or the callbacks are caught (`try/catch` in C#, `std::panic::catch_unwind` in Rust) so a faulty job never terminates a worker OS thread.
4. **Graceful Drain Shutdown**:
   - Closing the pool marks the queue closed, wakes all sleeping workers/producers, allows workers to drain all remaining queued jobs, and joins all worker OS threads.

---

## 2. Current Implementation Architecture (Step 1)

### C# Implementation (`csharp/`)
- **`WorkerPool/Job.cs`**:
  - `public sealed class Job<TResult>` holding `Id`, `Func<TResult> Execute`, `Action<TResult>? OnSuccess`, and `Action<Exception>? OnFailure`.
- **`WorkerPool/BoundedJobQueue.cs`**:
  - Fixed-size array `T?[] _buffer` with `_head`, `_tail`, `_count`, and `_isClosed`.
  - Synchronized via private `_syncRoot` object using `Monitor.Wait(_syncRoot)` in `while` predicate loops (protecting against spurious wakeups) and `Monitor.PulseAll(_syncRoot)`.
  - Clears dequeued array slots (`_buffer[_head] = default`) immediately to prevent GC memory leaks from retained job closures.
- **`WorkerPool/ConcurrentWorkerPool.cs`**:
  - Spawns `workerCount` dedicated OS threads (`new Thread(...)`) named `WorkerPool-Worker-{i}`.
  - Implements `IDisposable` and idempotent `Shutdown()` guarded by `Interlocked.Exchange(ref _shutdownInitiated, 1)`.
- **`WorkerPool.Demo/Program.cs`**:
  - Runnable console demonstration dispatching 8 jobs (including simulated failures) across 3 workers with a queue capacity of 4.
- **`WorkerPool.Tests/ConcurrentWorkerPoolTests.cs`**:
  - xUnit test suite verifying invalid configuration bounds, success/failure callbacks, bounded queue capacity backpressure, worker fault survival, and post-shutdown rejection.

### Rust Implementation (`rust/`)
- **`src/lib.rs`**:
  - `Job<T, E>`: Owns `Box<dyn FnOnce() -> Result<T, E> + Send + 'static>`, `on_success: Option<Box<dyn FnOnce(T) + Send + 'static>>`, and `on_failure: Option<Box<dyn FnOnce(JobError<E>) + Send + 'static>>`.
  - `JobError<E>`: Distinguishes `ExecutionFailed(E)` from `Panicked(String)`.
  - `BoundedJobQueue<T>`: Wraps `Mutex<RingBufferState<T>>` (`Vec<Option<T>>` pre-sized to `capacity`) and `Condvar`. Uses `Option::take()` on dequeue to move ownership out of the ring slot in $O(1)$ without reallocation. Handles mutex poisoning gracefully via `unwrap_or_else(|e| e.into_inner())`.
  - `WorkerPool<T, E>`: Spawns `worker_count` named threads (`worker-pool-{idx}`) sharing `Arc<BoundedJobQueue<Job<T, E>>>`. Uses `panic::catch_unwind(AssertUnwindSafe(...))` around both job execution and callbacks. Implements `Drop` to automatically call `shutdown()`.
- **`src/main.rs`**:
  - Runnable binary demonstration mirroring the C# demo.

---

## 3. Step-by-Step Evolution Roadmap (For Agents)

When the user asks to evolve Project 01 to the next step, follow the sequence below **one step at a time**. Update both C# and Rust implementations, add tests for the new step, and update this `AGENTS.md` and `README.md`.

| Step | Status | Milestone | Key Systems Concepts to Introduce |
|------|--------|-----------|-----------------------------------|
| **Step 1** | **COMPLETED** | Fixed-Size Queue & Worker Pool with Callbacks | Circular buffer, `Monitor`/`Condvar` wait loops, OS thread lifecycle, `OnSuccess`/`OnFailure` callbacks, fault isolation, graceful drain shutdown |
| **Step 2** | Planned | Bounded Dispatch Timeouts & Cancellation | `TryDispatch(job, TimeSpan timeout)` / `Condvar::wait_timeout`, cooperative job cancellation (`CancellationToken` in C# / `CancelToken` atomic flag in Rust), immediate `ShutdownNow()` vs. draining `Shutdown()` |
| **Step 3** | Planned | Priority Job Scheduling & Starvation Prevention | Replace FIFO ring buffer with a fixed-capacity binary heap (`JobPriority: Low, Normal, High, Critical`) + monotonic sequence aging so low-priority jobs cannot starve |
| **Step 4** | Planned | Futures / Handles & Batch Barrier Coordination | Return a `JobHandle<TResult>` from `Dispatch` allowing callers to `.Wait()` / `.GetResult()` alongside callbacks, plus `WaitAll` / batch completion barriers |
| **Step 5** | Planned | Lock-Free MPMC Ring Buffer & Pool Telemetry | Replace the mutex-guarded queue with a Vyukov-style bounded MPMC atomic ring buffer (`Interlocked` / `AtomicUsize` sequence numbers) and expose lock-free pool metrics (active workers, queue depth, p99 latency, completed/failed counters) |

---

## 4. Verification Commands

Run these from the repository root (`C:\Users\attibrew\Systems`):

```powershell
# C# Build, Test, and Demo
dotnet test .\01-concurrent-worker-pool\csharp\ConcurrentWorkerPool.sln
dotnet run --project .\01-concurrent-worker-pool\csharp\WorkerPool.Demo\WorkerPool.Demo.csproj

# Rust Build, Test, and Demo
cargo test --manifest-path .\01-concurrent-worker-pool\rust\Cargo.toml
cargo run --manifest-path .\01-concurrent-worker-pool\rust\Cargo.toml
```
