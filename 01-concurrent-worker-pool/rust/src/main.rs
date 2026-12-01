use concurrent_worker_pool::{Job, JobError, WorkerPool};
use std::thread;
use std::time::Duration;

fn main() {
    println!("=== Project 01: Concurrent Worker Pool (Rust) ===");
    println!("Initializing pool with worker_count = 3, queue_capacity = 4...\n");

    let mut pool = WorkerPool::<i32, String>::new(3, 4).expect("Failed to initialize WorkerPool");

    for i in 1..=8 {
        let job_id = format!("job-{i:02}");
        let id_for_exec = job_id.clone();
        let id_for_ok = job_id.clone();
        let id_for_err = job_id.clone();

        let job = Job::new(job_id, move || {
            let current = thread::current();
            let worker_name = current.name().unwrap_or("worker");
            println!("[{worker_name}] Executing {id_for_exec}...");
            thread::sleep(Duration::from_millis(60));

            if i % 3 == 0 {
                return Err(format!("Simulated failure in {id_for_exec} (input={i})"));
            }

            Ok(i * 10)
        })
        .with_on_success(move |result| {
            println!("  -> [SUCCESS] {id_for_ok} completed with result = {result}");
        })
        .with_on_failure(move |err| match err {
            JobError::ExecutionFailed(msg) => {
                println!("  -> [FAILURE] {id_for_err} failed with error = {msg}");
            }
            JobError::Panicked(msg) => {
                println!("  -> [PANIC]   {id_for_err} panicked with message = {msg}");
            }
        });

        pool.dispatch(job).expect("Failed to dispatch job");
    }

    println!("\nAll jobs dispatched. Initiating graceful shutdown and draining queue...\n");
    pool.shutdown();
    println!("\nAll worker threads finished cleanly.");
}
