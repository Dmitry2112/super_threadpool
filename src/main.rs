use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use super_threadpool::ThreadPool;

fn merge(left: Vec<u64>, right: Vec<u64>) -> Vec<u64> {
    let mut out = Vec::with_capacity(left.len() + right.len());
    let mut li = 0usize;
    let mut ri = 0usize;
    while li < left.len() && ri < right.len() {
        if left[li] <= right[ri] {
            out.push(left[li]);
            li += 1;
        } else {
            out.push(right[ri]);
            ri += 1;
        }
    }
    out.extend_from_slice(&left[li..]);
    out.extend_from_slice(&right[ri..]);
    out
}

fn par_merge_sort(pool: &Arc<ThreadPool>, mut data: Vec<u64>, grain: usize) -> Vec<u64> {
    if data.len() <= grain {
        data.sort_unstable();
        return data;
    }
    let mid = data.len() / 2;
    let right = data.split_off(mid);
    let child_pool = Arc::clone(pool);
    let left_task = pool.submit(move || par_merge_sort(&child_pool, data, grain));
    let right_sorted = par_merge_sort(pool, right, grain);
    let left_sorted = left_task.join().expect("merge sort task must not panic");
    merge(left_sorted, right_sorted)
}

fn main() {
    const WORKERS: usize = 4;
    const TASKS: usize = 1_000_000;
    const SORT_LEN: usize = 1_000_000;
    const SORT_GRAIN: usize = 8_192;

    println!("Starting thread pool demo");
    println!("workers: {WORKERS}, tasks: {TASKS}");

    let completed = Arc::new(AtomicUsize::new(0));

    let start = Instant::now();

    let pool = Arc::new(ThreadPool::new(WORKERS));

    for _ in 0..TASKS {
        let completed = Arc::clone(&completed);
        pool.execute(move || {
            completed.fetch_add(1, Ordering::Relaxed);
        });
    }

    pool.wait_idle();

    let elapsed = start.elapsed();
    let done = completed.load(Ordering::Relaxed);

    println!("completed: {done}/{TASKS}");
    println!("elapsed: {:.3?}", elapsed);

    let squares: Vec<_> = (0..100u64).map(|i| pool.submit(move || i * i)).collect();
    let sum: u64 = squares
        .into_iter()
        .map(|handle| handle.join().expect("task must not fail"))
        .sum();
    println!("submit demo: sum of squares 0..100 = {sum}");

    let half = SORT_LEN as u64 / 2;
    let data: Vec<u64> = (0..half)
        .flat_map(|i| [i, SORT_LEN as u64 - 1 - i])
        .collect();
    let input = data.clone();
    let start = Instant::now();
    let sorted = par_merge_sort(&pool, input, SORT_GRAIN);
    let sort_elapsed = start.elapsed();
    let mut expected = data;
    expected.sort_unstable();
    assert_eq!(sorted, expected, "parallel merge sort returned wrong order");
    println!("merge sort demo: {SORT_LEN} u64 sorted in {sort_elapsed:.3?}");

    if done == TASKS {
        println!("RESULT: OK");
    } else {
        println!("RESULT: FAIL (some tasks were not executed)");
        std::process::exit(1);
    }
}
