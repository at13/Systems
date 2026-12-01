use std::any::Any;
use std::panic::{self, AssertUnwindSafe};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};

/// Error returned when creating or dispatching to a [`WorkerPool`] or [`BoundedJobQueue`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PoolError {
    /// Worker count or queue capacity was set to zero.
    InvalidConfiguration(&'static str),
    /// The fixed-size queue is currently full (returned by non-blocking `try_dispatch`).
    QueueFull,
    /// The queue/pool has been shut down and no longer accepts new jobs.
    QueueClosed,
}

/// A unit of work pushed onto the fixed-size queue, paired with optional success and failure callbacks.
pub struct Job<T, E = String> {
    pub id: String,
    execute: Box<dyn FnOnce() -> Result<T, E> + Send + 'static>,
    on_success: Option<Box<dyn FnOnce(T) + Send + 'static>>,
    on_failure: Option<Box<dyn FnOnce(JobError<E>) + Send + 'static>>,
}

/// Represents either a domain error returned by a job (`Err(E)`) or an unexpected panic unwind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobError<E> {
    /// The job returned `Err(e)`.
    ExecutionFailed(E),
    /// The job panicked during execution.
    Panicked(String),
}

impl<T, E> Job<T, E> {
    /// Creates a new [`Job`] with an identifier, execution closure, and optional callbacks.
    pub fn new<F>(id: impl Into<String>, execute: F) -> Self
    where
        F: FnOnce() -> Result<T, E> + Send + 'static,
    {
        Self {
            id: id.into(),
            execute: Box::new(execute),
            on_success: None,
            on_failure: None,
        }
    }

    /// Attaches a callback invoked when the job finishes with `Ok(result)`.
    pub fn with_on_success<S>(mut self, on_success: S) -> Self
    where
        S: FnOnce(T) + Send + 'static,
    {
        self.on_success = Some(Box::new(on_success));
        self
    }

    /// Attaches a callback invoked when the job returns `Err(err)` or panics.
    pub fn with_on_failure<ErrFn>(mut self, on_failure: ErrFn) -> Self
    where
        ErrFn: FnOnce(JobError<E>) + Send + 'static,
    {
        self.on_failure = Some(Box::new(on_failure));
        self
    }
}

struct RingBufferState<T> {
    buffer: Vec<Option<T>>,
    head: usize,
    tail: usize,
    count: usize,
    closed: bool,
}

/// A fixed-capacity, thread-safe circular buffer (ring buffer) synchronized with
/// a [`Mutex`] and [`Condvar`]. Capacity is allocated once at initialization time.
pub struct BoundedJobQueue<T> {
    capacity: usize,
    state: Mutex<RingBufferState<T>>,
    condvar: Condvar,
}

impl<T> BoundedJobQueue<T> {
    /// Initializes a fixed-size circular queue with `capacity` slots.
    pub fn new(capacity: usize) -> Result<Self, PoolError> {
        if capacity == 0 {
            return Err(PoolError::InvalidConfiguration(
                "Queue capacity must be greater than zero.",
            ));
        }

        let mut buffer = Vec::with_capacity(capacity);
        buffer.resize_with(capacity, || None);

        Ok(Self {
            capacity,
            state: Mutex::new(RingBufferState {
                buffer,
                head: 0,
                tail: 0,
                count: 0,
                closed: false,
            }),
            condvar: Condvar::new(),
        })
    }

    /// Returns the fixed maximum capacity of the queue.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Returns the current number of queued items.
    pub fn len(&self) -> usize {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.count
    }

    /// Returns `true` if there are currently no queued items.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Attempts to push an item onto the fixed-size queue without blocking.
    /// Returns [`PoolError::QueueFull`] if at capacity or [`PoolError::QueueClosed`] if shut down.
    pub fn try_enqueue(&self, item: T) -> Result<(), PoolError> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if guard.closed {
            return Err(PoolError::QueueClosed);
        }
        if guard.count == self.capacity {
            return Err(PoolError::QueueFull);
        }

        let tail = guard.tail;
        guard.buffer[tail] = Some(item);
        guard.tail = (tail + 1) % self.capacity;
        guard.count += 1;

        self.condvar.notify_all();
        Ok(())
    }

    /// Pushes an item onto the fixed-size queue, blocking the caller while the queue is full.
    pub fn enqueue(&self, item: T) -> Result<(), PoolError> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        while guard.count == self.capacity && !guard.closed {
            guard = self.condvar.wait(guard).unwrap_or_else(|e| e.into_inner());
        }

        if guard.closed {
            return Err(PoolError::QueueClosed);
        }

        let tail = guard.tail;
        guard.buffer[tail] = Some(item);
        guard.tail = (tail + 1) % self.capacity;
        guard.count += 1;

        self.condvar.notify_all();
        Ok(())
    }

    /// Blocks the calling worker thread until a job is available or the queue is both closed and empty.
    pub fn dequeue_blocking(&self) -> Option<T> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        while guard.count == 0 && !guard.closed {
            guard = self.condvar.wait(guard).unwrap_or_else(|e| e.into_inner());
        }

        if guard.count == 0 && guard.closed {
            return None;
        }

        let head = guard.head;
        let item = guard.buffer[head].take();
        guard.head = (head + 1) % self.capacity;
        guard.count -= 1;

        self.condvar.notify_all();
        item
    }

    /// Closes the queue to new items and wakes all waiting threads.
    pub fn close(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !guard.closed {
            guard.closed = true;
            self.condvar.notify_all();
        }
    }
}

/// Fixed-size concurrent worker pool with a bounded job queue initialized at startup.
pub struct WorkerPool<T: Send + 'static, E: Send + 'static = String> {
    worker_count: usize,
    queue: Arc<BoundedJobQueue<Job<T, E>>>,
    workers: Vec<JoinHandle<()>>,
}

impl<T: Send + 'static, E: Send + 'static> WorkerPool<T, E> {
    /// Initializes the worker pool with a fixed number of worker OS threads and a fixed queue capacity.
    pub fn new(worker_count: usize, queue_capacity: usize) -> Result<Self, PoolError> {
        if worker_count == 0 {
            return Err(PoolError::InvalidConfiguration(
                "Worker count must be greater than zero.",
            ));
        }

        let queue = Arc::new(BoundedJobQueue::new(queue_capacity)?);
        let mut workers = Vec::with_capacity(worker_count);

        for idx in 0..worker_count {
            let queue_ref = Arc::clone(&queue);
            let builder = thread::Builder::new().name(format!("worker-pool-{idx}"));
            let handle = builder
                .spawn(move || worker_loop(queue_ref))
                .expect("Failed to spawn worker OS thread");
            workers.push(handle);
        }

        Ok(Self {
            worker_count,
            queue,
            workers,
        })
    }

    /// Returns the fixed number of worker threads in the pool.
    pub fn worker_count(&self) -> usize {
        self.worker_count
    }

    /// Returns the fixed maximum capacity of the job queue.
    pub fn queue_capacity(&self) -> usize {
        self.queue.capacity()
    }

    /// Dispatches a job to the queue, blocking the caller if the fixed-size queue is currently full.
    pub fn dispatch(&self, job: Job<T, E>) -> Result<(), PoolError> {
        self.queue.enqueue(job)
    }

    /// Attempts to dispatch a job without blocking. Returns [`PoolError::QueueFull`] if full.
    pub fn try_dispatch(&self, job: Job<T, E>) -> Result<(), PoolError> {
        self.queue.try_enqueue(job)
    }

    /// Initiates a graceful shutdown: closes the queue to new jobs and waits for all workers
    /// to finish executing remaining queued jobs.
    pub fn shutdown(&mut self) {
        self.queue.close();
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

impl<T: Send + 'static, E: Send + 'static> Drop for WorkerPool<T, E> {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn worker_loop<T: Send + 'static, E: Send + 'static>(queue: Arc<BoundedJobQueue<Job<T, E>>>) {
    while let Some(job) = queue.dequeue_blocking() {
        execute_job_safely(job);
    }
}

fn execute_job_safely<T, E>(job: Job<T, E>) {
    let Job {
        id: _,
        execute,
        on_success,
        on_failure,
    } = job;

    let outcome = panic::catch_unwind(AssertUnwindSafe(execute));

    match outcome {
        Ok(Ok(value)) => {
            if let Some(callback) = on_success {
                let _ = panic::catch_unwind(AssertUnwindSafe(|| callback(value)));
            }
        }
        Ok(Err(err)) => {
            if let Some(callback) = on_failure {
                let _ = panic::catch_unwind(AssertUnwindSafe(|| {
                    callback(JobError::ExecutionFailed(err))
                }));
            }
        }
        Err(panic_payload) => {
            if let Some(callback) = on_failure {
                let msg = extract_panic_message(panic_payload);
                let _ = panic::catch_unwind(AssertUnwindSafe(|| callback(JobError::Panicked(msg))));
            }
        }
    }
}

fn extract_panic_message(payload: Box<dyn Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "Unknown panic payload".to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[test]
    fn invalid_configuration_returns_error() {
        assert_eq!(
            WorkerPool::<i32>::new(0, 4).err(),
            Some(PoolError::InvalidConfiguration(
                "Worker count must be greater than zero."
            ))
        );
        assert_eq!(
            WorkerPool::<i32>::new(2, 0).err(),
            Some(PoolError::InvalidConfiguration(
                "Queue capacity must be greater than zero."
            ))
        );
    }

    #[test]
    fn dispatches_jobs_and_invokes_success_and_failure_callbacks() {
        let success_sum = Arc::new(AtomicUsize::new(0));
        let failure_count = Arc::new(AtomicUsize::new(0));

        let mut pool = WorkerPool::<usize, String>::new(3, 4).expect("valid pool config");

        for i in 1..=12 {
            let s_clone = Arc::clone(&success_sum);
            let f_clone = Arc::clone(&failure_count);

            let job = Job::new(format!("job-{i}"), move || {
                if i % 4 == 0 {
                    Err(format!("boom-{i}"))
                } else {
                    Ok(i * 2)
                }
            })
            .with_on_success(move |val| {
                s_clone.fetch_add(val, Ordering::SeqCst);
            })
            .with_on_failure(move |_err| {
                f_clone.fetch_add(1, Ordering::SeqCst);
            });

            pool.dispatch(job).expect("dispatch should succeed");
        }

        pool.shutdown();

        // Non-multiples of 4 in 1..=12: 1,2,3,5,6,7,9,10,11 -> sum = 54, * 2 = 108
        assert_eq!(success_sum.load(Ordering::SeqCst), 108);
        assert_eq!(failure_count.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn fixed_queue_capacity_enforces_bound_and_drains() {
        let mut pool = WorkerPool::<&'static str, &'static str>::new(1, 2).unwrap();

        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let completed = Arc::new(Mutex::new(Vec::new()));

        let c1 = Arc::clone(&completed);
        let blocking_job = Job::new("running-job", move || {
            started_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            Ok("running-done")
        })
        .with_on_success(move |res| c1.lock().unwrap().push(res));

        pool.dispatch(blocking_job).unwrap();
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        // Single worker is now busy; fill the fixed queue of capacity 2
        let c2 = Arc::clone(&completed);
        pool.try_dispatch(
            Job::new("q1", || Ok("q1-done")).with_on_success(move |r| c2.lock().unwrap().push(r)),
        )
        .expect("slot 1 should be free");

        let c3 = Arc::clone(&completed);
        pool.try_dispatch(
            Job::new("q2", || Ok("q2-done")).with_on_success(move |r| c3.lock().unwrap().push(r)),
        )
        .expect("slot 2 should be free");

        // Queue is now full (2/2) -> try_dispatch must fail with QueueFull
        let overflow = pool.try_dispatch(Job::new("overflow", || Ok("overflow")));
        assert_eq!(overflow, Err(PoolError::QueueFull));

        // Unblock worker and shut down
        release_tx.send(()).unwrap();
        pool.shutdown();

        let results = completed.lock().unwrap();
        assert_eq!(results.len(), 3);
        assert!(results.contains(&"running-done"));
        assert!(results.contains(&"q1-done"));
        assert!(results.contains(&"q2-done"));
    }

    #[test]
    fn worker_survives_panicking_job_and_reports_panic_to_failure_callback() {
        let mut pool = WorkerPool::<i32, String>::new(1, 4).unwrap();
        let panic_message = Arc::new(Mutex::new(None));
        let subsequent_result = Arc::new(AtomicUsize::new(0));

        let pm = Arc::clone(&panic_message);
        let panicking_job = Job::new("panic-job", || -> Result<i32, String> {
            panic!("simulated fatal bug in job");
        })
        .with_on_failure(move |err| {
            *pm.lock().unwrap() = Some(err);
        });

        let sr = Arc::clone(&subsequent_result);
        let healthy_job = Job::new("healthy-job", || Ok(99)).with_on_success(move |val| {
            sr.store(val as usize, Ordering::SeqCst);
        });

        pool.dispatch(panicking_job).unwrap();
        pool.dispatch(healthy_job).unwrap();
        pool.shutdown();

        assert_eq!(
            *panic_message.lock().unwrap(),
            Some(JobError::Panicked("simulated fatal bug in job".to_string()))
        );
        assert_eq!(subsequent_result.load(Ordering::SeqCst), 99);
    }

    #[test]
    fn dispatch_after_shutdown_returns_queue_closed() {
        let mut pool = WorkerPool::<i32, String>::new(2, 2).unwrap();
        pool.shutdown();

        assert_eq!(
            pool.try_dispatch(Job::new("late-1", || Ok(1))),
            Err(PoolError::QueueClosed)
        );
        assert_eq!(
            pool.dispatch(Job::new("late-2", || Ok(2))),
            Err(PoolError::QueueClosed)
        );
    }

    #[test]
    fn multi_producer_contention_stress_test_processes_all_jobs_without_loss_or_deadlock() {
        use std::sync::Barrier;

        const PRODUCER_COUNT: usize = 8;
        const JOBS_PER_PRODUCER: usize = 2_500;
        const TOTAL_JOBS: usize = PRODUCER_COUNT * JOBS_PER_PRODUCER;

        let success_count = Arc::new(AtomicUsize::new(0));
        let failure_count = Arc::new(AtomicUsize::new(0));

        // Small fixed queue (16 slots) relative to 20,000 jobs forces heavy ring-buffer wrap-around
        // and producer/consumer Condvar contention across 8 producer threads and 4 worker threads.
        let pool = Arc::new(WorkerPool::<usize, &'static str>::new(4, 16).unwrap());
        let barrier = Arc::new(Barrier::new(PRODUCER_COUNT));
        let mut producer_handles = Vec::with_capacity(PRODUCER_COUNT);

        for p in 0..PRODUCER_COUNT {
            let pool_ref = Arc::clone(&pool);
            let barrier_ref = Arc::clone(&barrier);
            let sc = Arc::clone(&success_count);
            let fc = Arc::clone(&failure_count);

            producer_handles.push(thread::spawn(move || {
                barrier_ref.wait();
                for j in 1..=JOBS_PER_PRODUCER {
                    let sc_job = Arc::clone(&sc);
                    let fc_job = Arc::clone(&fc);

                    let job = Job::new(format!("p{p}-j{j}"), move || {
                        if j % 10 == 0 {
                            Err("every-10th-fails")
                        } else {
                            Ok(1usize)
                        }
                    })
                    .with_on_success(move |val| {
                        sc_job.fetch_add(val, Ordering::Relaxed);
                    })
                    .with_on_failure(move |_| {
                        fc_job.fetch_add(1, Ordering::Relaxed);
                    });

                    pool_ref.dispatch(job).expect("dispatch must succeed");
                }
            }));
        }

        for handle in producer_handles {
            handle.join().expect("producer thread should not panic");
        }

        // Unwrap Arc and shut down pool to drain remaining items
        let mut pool = Arc::try_unwrap(pool)
            .unwrap_or_else(|_| panic!("all producer Arcs should have been dropped"));
        pool.shutdown();

        let expected_failures = PRODUCER_COUNT * (JOBS_PER_PRODUCER / 10);
        let expected_successes = TOTAL_JOBS - expected_failures;

        assert_eq!(success_count.load(Ordering::SeqCst), expected_successes);
        assert_eq!(failure_count.load(Ordering::SeqCst), expected_failures);
    }
}
