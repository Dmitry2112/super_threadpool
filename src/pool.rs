use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;

use crate::builder::ThreadPoolBuilder;
use crate::injector::Injector;
use crate::join::{CancellationToken, JoinError, JoinHandle};
use crate::task::{self, TaskCell};
use crate::worker::{self, Worker};

pub(crate) struct PoolInner {
    pub(crate) workers: Vec<Worker>,
    pub(crate) injector: Injector,
    pub(crate) shutdown: AtomicBool,
    pub(crate) pending: AtomicUsize,
    pub(crate) idle_lock: Mutex<()>,
    pub(crate) idle_cvar: Condvar,
    pub(crate) worker_handles: Mutex<Vec<thread::JoinHandle<()>>>,
    pub(crate) wake_cursor: AtomicUsize,
    pub(crate) searchers: AtomicUsize,
    pub(crate) shutdown_lock: Mutex<()>,
}

pub struct ThreadPool {
    inner: Arc<PoolInner>,
}

impl ThreadPool {
    pub fn new(size: usize) -> Self {
        Self::builder()
            .size(size)
            .build()
            .unwrap_or_else(|err| panic!("{err}"))
    }

    pub fn builder() -> ThreadPoolBuilder {
        ThreadPoolBuilder::new()
    }

    pub fn submit<F, T>(&self, job: F) -> JoinHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.submit_with_token(move |_token| job())
    }

    pub fn submit_with_token<F, T>(&self, job: F) -> JoinHandle<T>
    where
        F: FnOnce(CancellationToken) -> T + Send + 'static,
        T: Send + 'static,
    {
        let cell = Arc::new(TaskCell::new());
        let handle = JoinHandle::new(Arc::clone(&cell), Arc::downgrade(&self.inner));

        if let Some(worker_id) = worker::current_worker_id(&self.inner) {
            worker::push_local(&self.inner, worker_id, task::submit(job, cell));
            return handle;
        }

        let cell_for_reject = Arc::clone(&cell);
        let job = task::submit(job, cell);
        if self.inner.injector.push_counted(job, &self.inner.pending) {
            worker::wake_one(&self.inner);
        } else {
            cell_for_reject.complete(Err(JoinError::Shutdown));
        }

        handle
    }

    pub fn execute<F>(&self, job: F)
    where
        F: FnOnce() + Send + 'static,
    {
        let job = task::plain(job);
        if let Some(worker_id) = worker::current_worker_id(&self.inner) {
            worker::push_local(&self.inner, worker_id, job);
            return;
        }

        if self.inner.injector.push_counted(job, &self.inner.pending) {
            worker::wake_one(&self.inner);
        }
    }

    pub fn wait_idle(&self) {
        assert!(
            worker::current_worker_id(&self.inner).is_none(),
            "wait_idle must not be called from a pool worker"
        );

        let mut guard = self
            .inner
            .idle_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        while self.inner.pending.load(Ordering::Acquire) != 0 {
            guard = self
                .inner
                .idle_cvar
                .wait(guard)
                .unwrap_or_else(|e| e.into_inner());
        }
    }

    pub fn shutdown(&self) {
        assert!(
            worker::current_worker_id(&self.inner).is_none(),
            "ThreadPool::shutdown must not be called from a pool worker"
        );

        let _guard = self
            .inner
            .shutdown_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        self.inner.injector.close();
        self.inner.shutdown.store(true, Ordering::Release);
        worker::wake_all(&self.inner);

        let handles: Vec<_> = {
            let mut guard = self
                .inner
                .worker_handles
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *guard)
        };

        for handle in handles {
            let _ = handle.join();
        }
    }

    pub fn num_threads(&self) -> usize {
        self.inner.workers.len()
    }
}

pub(crate) fn build_pool(
    size: usize,
    name_prefix: &str,
    stack_size: Option<usize>,
) -> io::Result<ThreadPool> {
    if size == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "ThreadPool size must be greater than 0",
        ));
    }

    let inner = Arc::new(PoolInner {
        workers: (0..size).map(|_| Worker::new()).collect(),
        injector: Injector::new(),
        shutdown: AtomicBool::new(false),
        pending: AtomicUsize::new(0),
        idle_lock: Mutex::new(()),
        idle_cvar: Condvar::new(),
        worker_handles: Mutex::new(Vec::with_capacity(size)),
        wake_cursor: AtomicUsize::new(0),
        searchers: AtomicUsize::new(0),
        shutdown_lock: Mutex::new(()),
    });

    let mut handles = Vec::with_capacity(size);
    for worker_id in 0..size {
        let worker_pool = Arc::clone(&inner);
        let mut builder = thread::Builder::new().name(format!("{name_prefix}-{worker_id}"));
        if let Some(stack_size) = stack_size {
            builder = builder.stack_size(stack_size);
        }

        match builder.spawn(move || worker::worker_loop(worker_pool, worker_id)) {
            Ok(handle) => handles.push(handle),
            Err(err) => {
                inner.injector.close();
                inner.shutdown.store(true, Ordering::Release);
                worker::wake_all(&inner);
                for handle in handles {
                    let _ = handle.join();
                }
                return Err(err);
            }
        }
    }

    *inner
        .worker_handles
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = handles;

    Ok(ThreadPool { inner })
}

impl Drop for ThreadPool {
    fn drop(&mut self) {
        if worker::current_worker_id(&self.inner).is_some() {
            self.inner.injector.close();
            self.inner.shutdown.store(true, Ordering::Release);
            worker::wake_all(&self.inner);
            return;
        }

        self.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::{JoinError, ThreadPool};
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, mpsc};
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

        pool.wait_idle();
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
        pool.wait_idle();

        thread::sleep(Duration::from_millis(100));

        for _ in 0..10 {
            let counter = Arc::clone(&counter);
            pool.execute(move || {
                counter.fetch_add(1, Ordering::Relaxed);
            });
        }
        pool.wait_idle();

        assert_eq!(counter.load(Ordering::Relaxed), 20);
    }

    #[test]
    fn worker_survives_task_panic() {
        let pool = ThreadPool::new(2);

        pool.execute(|| {
            panic!("boom");
        });
        pool.wait_idle();

        let counter = Arc::new(AtomicUsize::new(0));
        for _ in 0..20 {
            let counter = Arc::clone(&counter);
            pool.execute(move || {
                counter.fetch_add(1, Ordering::Relaxed);
            });
        }
        pool.wait_idle();

        assert_eq!(counter.load(Ordering::Relaxed), 20);
    }

    #[test]
    fn shutdown_drains_queued_tasks() {
        let pool = ThreadPool::new(2);
        let counter = Arc::new(AtomicUsize::new(0));

        let total = 100;
        for _ in 0..total {
            let counter = Arc::clone(&counter);
            pool.execute(move || {
                thread::sleep(Duration::from_millis(1));
                counter.fetch_add(1, Ordering::Relaxed);
            });
        }

        pool.shutdown();
        assert_eq!(counter.load(Ordering::Relaxed), total);
    }

    #[test]
    fn drop_drains_queued_tasks() {
        let counter = Arc::new(AtomicUsize::new(0));

        let total = 50;
        {
            let pool = ThreadPool::new(2);
            for _ in 0..total {
                let counter = Arc::clone(&counter);
                pool.execute(move || {
                    thread::sleep(Duration::from_millis(1));
                    counter.fetch_add(1, Ordering::Relaxed);
                });
            }
        }

        assert_eq!(counter.load(Ordering::Relaxed), total);
    }

    #[test]
    #[should_panic(expected = "ThreadPool size must be greater than 0")]
    fn new_zero_panics() {
        let _ = ThreadPool::new(0);
    }

    #[test]
    fn steals_tasks_from_busy_worker() {
        let pool = Arc::new(ThreadPool::new(4));
        let counter = Arc::new(AtomicUsize::new(0));
        let workers = Arc::new(Mutex::new(HashSet::new()));

        let pool_for_parent = Arc::clone(&pool);
        let counter_for_parent = Arc::clone(&counter);
        let workers_for_parent = Arc::clone(&workers);
        pool.execute(move || {
            for _ in 0..100 {
                let counter = Arc::clone(&counter_for_parent);
                let workers = Arc::clone(&workers_for_parent);
                let pool_for_parent = Arc::clone(&pool_for_parent);
                pool_for_parent.execute(move || {
                    workers.lock().unwrap().insert(thread::current().id());
                    thread::sleep(Duration::from_millis(1));
                    counter.fetch_add(1, Ordering::Relaxed);
                });
            }
        });

        pool.wait_idle();

        assert_eq!(counter.load(Ordering::Relaxed), 100);
        assert!(
            workers.lock().unwrap().len() >= 2,
            "expected tasks to run on multiple workers"
        );
    }

    #[test]
    fn submit_returns_value() {
        let pool = ThreadPool::new(2);
        let handle = pool.submit(|| 21 * 2);
        assert_eq!(handle.join().unwrap(), 42);
    }

    #[test]
    fn submit_panic_is_reported_and_pool_survives() {
        let pool = ThreadPool::new(2);

        let failed = pool.submit(|| -> usize { panic!("boom") });
        let err = failed.join().expect_err("task should panic");
        assert!(err.is_panic(), "{err:?}");
        assert_eq!(err.to_string(), "task panicked: boom");

        let ok = pool.submit(|| 5);
        assert_eq!(ok.join().unwrap(), 5);
    }

    #[test]
    fn submit_after_shutdown_returns_shutdown_error() {
        let pool = ThreadPool::new(2);
        pool.shutdown();

        let handle = pool.submit(|| 1);
        assert!(handle.is_finished());
        let err = handle.join().expect_err("submit after shutdown must fail");
        assert!(err.is_shutdown(), "{err:?}");
    }

    #[test]
    fn cancel_queued_task_skips_it() {
        let pool = ThreadPool::new(1);
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();

        pool.execute(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        started_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("first task should start");

        let ran = Arc::new(AtomicBool::new(false));
        let ran_for_task = Arc::clone(&ran);
        let handle = pool.submit(move || {
            ran_for_task.store(true, Ordering::Relaxed);
        });

        assert!(handle.cancel());
        assert!(handle.is_finished());
        release_tx.send(()).unwrap();

        assert!(matches!(handle.join(), Err(JoinError::Cancelled)));
        pool.wait_idle();

        assert!(!ran.load(Ordering::Relaxed), "cancelled task must not run");
    }

    #[test]
    fn cancel_running_task_is_cooperative() {
        let pool = ThreadPool::new(1);
        let started = Arc::new(AtomicBool::new(false));
        let started_for_task = Arc::clone(&started);

        let handle = pool.submit_with_token(move |token| {
            started_for_task.store(true, Ordering::Release);
            while !token.is_cancelled() {
                std::hint::spin_loop();
            }
            7
        });

        let deadline = Instant::now() + Duration::from_secs(2);
        while !started.load(Ordering::Acquire) {
            assert!(Instant::now() < deadline, "task did not start");
            thread::yield_now();
        }

        assert!(
            !handle.cancel(),
            "running task cannot be cancelled outright"
        );
        assert_eq!(handle.join().unwrap(), 7);
    }

    #[test]
    fn join_from_worker_helps_finish_children() {
        let pool = Arc::new(ThreadPool::new(1));

        let parent = {
            let pool_for_parent = Arc::clone(&pool);
            pool.submit(move || {
                let mut sum = 0usize;
                for i in 0..100 {
                    sum += pool_for_parent.submit(move || i * 2).join().unwrap();
                }
                sum
            })
        };

        let expected: usize = (0..100).map(|i| i * 2).sum();
        assert_eq!(parent.join().unwrap(), expected);
    }

    #[test]
    fn join_timeout_returns_none_and_task_continues() {
        let pool = ThreadPool::new(1);
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let done = Arc::new(AtomicBool::new(false));
        let done_for_task = Arc::clone(&done);

        let handle = pool.submit(move || {
            release_rx.recv().unwrap();
            done_for_task.store(true, Ordering::Release);
            5
        });

        assert!(handle.join_timeout(Duration::from_millis(20)).is_none());

        release_tx.send(()).unwrap();
        pool.wait_idle();
        assert!(done.load(Ordering::Acquire));
    }

    #[test]
    fn join_timeout_returns_result_when_done() {
        let pool = ThreadPool::new(1);
        let handle = pool.submit(|| 5);
        let result = handle
            .join_timeout(Duration::from_secs(2))
            .expect("task should finish in time");
        assert_eq!(result.unwrap(), 5);
    }

    #[test]
    fn dropped_handle_detaches_task() {
        let pool = ThreadPool::new(2);
        let counter = Arc::new(AtomicUsize::new(0));

        for _ in 0..100 {
            let counter = Arc::clone(&counter);
            drop(pool.submit(move || {
                counter.fetch_add(1, Ordering::Relaxed);
            }));
        }

        pool.wait_idle();
        assert_eq!(counter.load(Ordering::Relaxed), 100);
    }

    #[test]
    fn builder_configures_size_names_and_stack() {
        let pool = ThreadPool::builder()
            .size(2)
            .name_prefix("test-pool")
            .stack_size(512 * 1024)
            .build()
            .expect("pool should build");
        assert_eq!(pool.num_threads(), 2);

        let name = Arc::new(Mutex::new(None));
        let name_for_task = Arc::clone(&name);
        pool.submit(move || {
            *name_for_task.lock().unwrap() = thread::current().name().map(str::to_owned);
        })
        .join()
        .unwrap();

        let name = name
            .lock()
            .unwrap()
            .clone()
            .expect("worker must have a name");
        assert!(name.starts_with("test-pool-"), "unexpected name: {name}");
    }

    #[test]
    fn builder_rejects_zero_size() {
        let err = ThreadPool::builder()
            .size(0)
            .build()
            .err()
            .expect("size 0 must fail");
        assert!(err.to_string().contains("greater than 0"), "{err}");
    }
}
