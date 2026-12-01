# Project 01: Concurrent Worker Pool (C# & Rust)

## Current State: Step 1 — Fixed-Size Bounded Queue & Worker Pool with Callbacks

In **Step 1**, we build a foundational **Concurrent Worker Pool** from scratch in both **C#** and **Rust** without relying on built-in thread pools (`ThreadPool`, `Task.Run`, `rayon`, or `tokio`).

### What Is Currently Implemented
- **Fixed Initialization**: Both `workerCount` (number of dedicated OS worker threads) and `queueCapacity` (maximum number of waiting jobs) are fixed when the pool is created.
- **Fixed-Size Circular Queue (Ring Buffer)**: Pre-allocates a contiguous array/vector of size `queueCapacity` at startup and reuses slots in $O(1)$ time using `head` and `tail` indices (`(index + 1) % capacity`).
- **Zero-Spin Thread Synchronization**:
  - Workers sleep with zero CPU usage on a condition variable (`Monitor.Wait` in C#, `Condvar::wait` in Rust) when the queue is empty.
  - Producers dispatching via blocking `Dispatch` / `dispatch` wait when the queue is full until a worker frees a slot, or can use non-blocking `TryDispatch` / `try_dispatch` to fail fast when the queue is full.
- **Success & Failure Callbacks**:
  - Every dispatched `Job` can register an `OnSuccess` callback (receives the computed result) and an `OnFailure` callback (receives the exception in C#, or `Err(E)` / caught panic message in Rust).
  - **Fault Isolation**: Worker threads catch all job exceptions/panics so a crashing job invokes `OnFailure` and the worker thread stays alive to pick up the next job.
- **Graceful Shutdown**: Closing the pool stops new job submissions, wakes all workers, drains every job already in the queue, and joins all worker threads cleanly.

---

## Architecture Overview

```text
Producers (Caller Threads)
   │
   │  Dispatch(Job { Id, Execute, OnSuccess, OnFailure })
   ▼
┌─────────────────────────────────────────────────────────┐
│        BoundedJobQueue (Fixed Size = N Slots)           │
│   ┌───────┬───────┬───────┬───────┬───────┬───────┐     │
│   │ Slot0 │ Slot1 │ Slot2 │ Slot3 │  ...  │ SlotN │     │
│   └───────┴───────┴───────┴───────┴───────┴───────┘     │
│         ▲                       ▲                       │
│       head                    tail                      │
│   Guarded by Lock + Condition Variable (Wait / Notify)  │
└──────────────┬─────────────────┬─────────────────┬──────┘
               │                 │                 │
               ▼                 ▼                 ▼
         ┌──────────┐      ┌──────────┐      ┌──────────┐
         │ Worker 0 │      │ Worker 1 │      │ Worker M │
         └────┬─────┘      └────┬─────┘      └────┬─────┘
              │                 │                 │
              ▼                 ▼                 ▼
       Execute Job()     Execute Job()     Execute Job()
        ├─ Ok  -> OnSuccess(result)
        └─ Err -> OnFailure(error)
```

---

## Side-by-Side Comparison: C# vs. Rust

| Aspect | C# (`01-concurrent-worker-pool/csharp`) | Rust (`01-concurrent-worker-pool/rust`) |
|--------|----------------------------------------|----------------------------------------|
| **Ring Buffer Storage** | `T?[] _buffer = new T?[capacity]` | `Vec<Option<T>>` pre-sized to `capacity` |
| **Synchronization** | `lock (_syncRoot)` + `Monitor.Wait` / `Monitor.PulseAll` | `Mutex<RingBufferState<T>>` + `Condvar::wait` / `notify_all` |
| **Slot Cleanup** | `_buffer[_head] = default;` (prevents GC root leak) | `guard.buffer[head].take()` (moves ownership out in $O(1)$) |
| **Job Type** | `Func<TResult>` + `Action<TResult>?` + `Action<Exception>?` | `Box<dyn FnOnce() -> Result<T, E> + Send>` + `FnOnce` callbacks |
| **Fault Isolation** | `try { ... } catch (Exception ex) { onFailure(ex); }` | `Result<T, E>` matching + `std::panic::catch_unwind` |
| **Lifecycle Cleanup** | `IDisposable.Dispose()` -> `Shutdown()` | `Drop::drop(&mut self)` -> `shutdown()` |

---

## How to Build, Run, and Test

### 1. C# (.NET)

From the repository root:

```powershell
# Run all xUnit tests
dotnet test .\01-concurrent-worker-pool\csharp\ConcurrentWorkerPool.sln

# Run the console demo
dotnet run --project .\01-concurrent-worker-pool\csharp\WorkerPool.Demo\WorkerPool.Demo.csproj
```

### 2. Rust (Cargo)

From the repository root:

```powershell
# Run all unit tests
cargo test --manifest-path .\01-concurrent-worker-pool\rust\Cargo.toml

# Run the binary demo
cargo run --manifest-path .\01-concurrent-worker-pool\rust\Cargo.toml
```

---

## How to Evolve This Project (1 Step at a Time)

This project is designed to grow **one step at a time** with increasing systems programming complexity. Below is the roadmap from our current **Step 1** through **Step 5**.

### Step 1 (Current): Fixed-Size Queue, Worker Threads & Callbacks
- Fixed-size ring buffer, blocking & non-blocking dispatch, `OnSuccess` / `OnFailure` callbacks, fault isolation, and graceful drain shutdown.

### Step 2 (Next): Dispatch Timeouts, Cooperative Cancellation & Immediate Shutdown
- **Why**: In real production systems, a producer cannot block forever when a queue is full, and a shutdown during an outage may need to abort queued work immediately.
- **What to Add**:
  1. `TryDispatch(job, timeout)` using `Monitor.Wait(_syncRoot, timeout)` in C# and `Condvar::wait_timeout` in Rust.
  2. Cooperative cancellation token passed into `Job.Execute` (`CancellationToken` in C#, a custom atomic `CancelToken` in Rust) with an `OnCancelled` callback.
  3. `ShutdownNow()` (drops unstarted queued jobs and cancels in-flight jobs) alongside graceful `Shutdown()`.
- **How to Trigger**: Ask your agent *"Evolve Project 01 to Step 2"* or implement the timeout and cancellation primitives in both `csharp/` and `rust/`.

### Step 3: Priority Scheduling & Starvation Prevention
- **Why**: FIFO queues treat background cleanup jobs the same as latency-sensitive user requests.
- **What to Add**:
  1. Replace the FIFO ring buffer with a fixed-capacity binary max-heap ordered by `JobPriority` (`Critical > High > Normal > Low`).
  2. Add sequence-number aging so low-priority jobs gradually gain effective priority and never starve under continuous high-priority load.

### Step 4: Job Handles (`Future` / `Promise`) & Batch Barriers
- **Why**: Callers often need to both fire callbacks *and* await specific jobs or batches of jobs before proceeding.
- **What to Add**:
  1. Return a `JobHandle<TResult>` when a job is dispatched so callers can block on `handle.WaitResult()` or poll completion status.
  2. Build a reusable `CountdownLatch` / `BatchGroup` to wait for $N$ dispatched jobs to finish.

### Step 5: Lock-Free MPMC Ring Buffer & Real-Time Pool Metrics
- **Why**: Under extreme contention (many producer threads and many worker threads), a single mutex around the queue becomes a serialization bottleneck.
- **What to Add**:
  1. Implement a bounded lock-free Multi-Producer Multi-Consumer (MPMC) array queue using per-slot atomic sequence numbers (`Interlocked` in C#, `AtomicUsize` with `Acquire`/`Release` ordering in Rust).
  2. Add low-overhead atomic pool telemetry (queue depth, active workers, total succeeded/failed, execution time histograms).
