use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use super_threadpool::ThreadPool;

fn main() {
    const WORKERS: usize = 4;
    const TASKS: usize = 1_000_000;

    println!("Starting thread pool demo");
    println!("workers: {WORKERS}, tasks: {TASKS}");

    let completed = Arc::new(AtomicUsize::new(0));

    let start = Instant::now();

    let pool = ThreadPool::new(WORKERS);

    for _ in 0..TASKS {
        let completed = Arc::clone(&completed);
        pool.execute(move || {
            completed.fetch_add(1, Ordering::Relaxed);
        });
    }

    pool.join();

    let elapsed = start.elapsed();
    let done = completed.load(Ordering::Relaxed);

    println!("completed: {done}/{TASKS}");
    println!("elapsed: {:.3?}", elapsed);

    if done == TASKS {
        println!("RESULT: OK");
    } else {
        println!("RESULT: FAIL (some tasks were not executed)");
        std::process::exit(1);
    }
}
