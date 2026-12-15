use std::collections::VecDeque;
use std::panic::{self, AssertUnwindSafe};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;

type Job = Box<dyn FnOnce() + Send + 'static>;

struct QueueState {
    queue: VecDeque<Job>,
    shutdown: bool,
}

pub struct ThreadPool {
    state: Arc<(Mutex<QueueState>, Condvar)>,
    workers: Vec<thread::JoinHandle<()>>,
}

impl ThreadPool {
    pub fn new(size: usize) -> Self {
        assert!(size > 0, "ThreadPool size must be greater than 0");

        let state = Arc::new((
            Mutex::new(QueueState {
                queue: VecDeque::new(),
                shutdown: false,
            }),
            Condvar::new(),
        ));

        let mut workers = Vec::with_capacity(size);

        for worker_id in 0..size {
            let state_for_worker = Arc::clone(&state);
            let handle = thread::Builder::new()
                .name(format!("worker-{worker_id}"))
                .spawn(move || worker_loop(state_for_worker))
                .expect("failed to spawn worker thread");
            workers.push(handle);
        }

        ThreadPool { state, workers }
    }

    pub fn execute<F>(&self, job: F)
    where
        F: FnOnce() + Send + 'static,
    {
        let (lock, cvar) = &*self.state;
        let mut state = lock.lock().expect("thread pool mutex poisoned");

        if state.shutdown {
            return;
        }

        state.queue.push_back(Box::new(job));

        cvar.notify_one();
    }

    pub fn join(self) {
        drop(self);
    }
}

impl Drop for ThreadPool {
    fn drop(&mut self) {
        let (lock, cvar) = &*self.state;

        {
            let mut state = lock.lock().expect("thread pool mutex poisoned");
            state.shutdown = true;
            cvar.notify_all();
        }

        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

fn worker_loop(state: Arc<(Mutex<QueueState>, Condvar)>) {
    let (lock, cvar) = &*state;

    loop {
        let job: Job;

        {
            let mut guard = lock.lock().expect("thread pool mutex poisoned");

            while guard.queue.is_empty() && !guard.shutdown {
                guard = cvar
                    .wait(guard)
                    .expect("thread pool mutex poisoned while waiting");
            }

            if guard.queue.is_empty() && guard.shutdown {
                return;
            }

            job = guard.queue.pop_front().expect("queue should not be empty");
        }

        let _ = panic::catch_unwind(AssertUnwindSafe(job));
    }
}

#[cfg(test)]
mod tests {
    use super::ThreadPool;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Condvar, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};

    #[test]
    fn executes_all_tasks() {
        let pool = ThreadPool::new(4);
        let counter = Arc::new(AtomicUsize::new(0));

        let total = 1000;
        for _ in 0..total {
            let counter = Arc::clone(&counter);
            pool.execute(move || {
                counter.fetch_add(1, Ordering::Relaxed);
            });
        }

        pool.join();
        assert_eq!(counter.load(Ordering::Relaxed), total);
    }

    #[test]
    fn works_after_idle_period() {
        let pool = ThreadPool::new(2);
        let counter = Arc::new(AtomicUsize::new(0));

        for _ in 0..10 {
            let counter = Arc::clone(&counter);
            pool.execute(move || {
                counter.fetch_add(1, Ordering::Relaxed);
            });
        }

        thread::sleep(Duration::from_millis(100));

        for _ in 0..10 {
            let counter = Arc::clone(&counter);
            pool.execute(move || {
                counter.fetch_add(1, Ordering::Relaxed);
            });
        }

        pool.join();
        assert_eq!(counter.load(Ordering::Relaxed), 20);
    }

    #[test]
    fn worker_survives_task_panic() {
        let pool = ThreadPool::new(2);
        let counter = Arc::new(AtomicUsize::new(0));

        pool.execute(|| {
            panic!("boom");
        });

        thread::sleep(Duration::from_millis(50));

        for _ in 0..20 {
            let counter = Arc::clone(&counter);
            pool.execute(move || {
                counter.fetch_add(1, Ordering::Relaxed);
            });
        }

        pool.join();
        assert_eq!(counter.load(Ordering::Relaxed), 20);
    }

    #[test]
    fn multiple_workers_execute_tasks() {
        let pool = ThreadPool::new(4);
        let counter = Arc::new(AtomicUsize::new(0));
        let seen = Arc::new((Mutex::new(Vec::new()), Condvar::new()));

        let total = 8;
        for _ in 0..total {
            let counter = Arc::clone(&counter);
            let seen = Arc::clone(&seen);
            pool.execute(move || {
                counter.fetch_add(1, Ordering::Relaxed);
                let id = thread::current().id();
                let (lock, cvar) = &*seen;
                let mut ids = lock.lock().expect("thread ids mutex poisoned");
                if !ids.contains(&id) {
                    ids.push(id);
                    cvar.notify_all();
                }
                let start = Instant::now();
                while ids.len() < 2 && start.elapsed() < Duration::from_millis(200) {
                    ids = cvar
                        .wait_timeout(ids, Duration::from_millis(10))
                        .expect("thread ids mutex poisoned while waiting")
                        .0;
                }
            });
        }

        pool.join();
        assert_eq!(counter.load(Ordering::Relaxed), total);

        let ids = seen.0.lock().expect("thread ids mutex poisoned");
        assert!(ids.len() >= 2, "expected tasks to run on multiple workers");
    }

    #[test]
    #[should_panic(expected = "ThreadPool size must be greater than 0")]
    fn new_zero_panics() {
        let _ = ThreadPool::new(0);
    }

    #[test]
    fn drop_waits_for_queued_tasks() {
        let counter = Arc::new(AtomicUsize::new(0));

        {
            let pool = ThreadPool::new(2);
            for _ in 0..200 {
                let counter = Arc::clone(&counter);
                pool.execute(move || {
                    thread::sleep(Duration::from_millis(1));
                    counter.fetch_add(1, Ordering::Relaxed);
                });
            }
        }

        assert_eq!(counter.load(Ordering::Relaxed), 200);
    }
}
