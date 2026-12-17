use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

use crate::deque::LocalDeque;
use crate::parker::Parker;
use crate::pool::PoolInner;
use crate::task::Job;

const WAKE_THRESHOLD: usize = 2;
const INJECTOR_BATCH: usize = 16;
const SPIN_ROUNDS: usize = 10_000;

#[repr(align(128))]
pub(crate) struct Worker {
    pub(crate) deque: LocalDeque,
    pub(crate) parker: Parker,
    pub(crate) sleeping: AtomicBool,
}

impl Worker {
    pub(crate) fn new() -> Self {
        Self {
            deque: LocalDeque::new(),
            parker: Parker::new(),
            sleeping: AtomicBool::new(false),
        }
    }
}

struct WorkerContext {
    pool: Weak<PoolInner>,
    id: usize,
}

thread_local! {
    static WORKER_CONTEXT: RefCell<Option<WorkerContext>> = const { RefCell::new(None) };
}

pub(crate) fn worker_loop(pool: Arc<PoolInner>, worker_id: usize) {
    WORKER_CONTEXT.with(|cell| {
        *cell.borrow_mut() = Some(WorkerContext {
            pool: Arc::downgrade(&pool),
            id: worker_id,
        });
    });

    let mut victim_cursor = worker_id;

    loop {
        if let Some(job) = pool.workers[worker_id].deque.pop() {
            run_job(&pool, job);
            continue;
        }

        if take_injector_batch(&pool, worker_id) {
            continue;
        }

        if steal_into_local(&pool, worker_id, &mut victim_cursor) {
            continue;
        }

        if pool.shutdown.load(Ordering::Acquire) && pool.pending.load(Ordering::Acquire) == 0 {
            break;
        }

        park_until_work(&pool, worker_id);
    }

    WORKER_CONTEXT.with(|cell| {
        *cell.borrow_mut() = None;
    });
}

fn take_injector_batch(pool: &PoolInner, worker_id: usize) -> bool {
    let batch = pool.injector.pop_batch(INJECTOR_BATCH);
    if batch.is_empty() {
        return false;
    }

    let deque = &pool.workers[worker_id].deque;
    let len = deque.push_batch(batch);
    if len >= WAKE_THRESHOLD {
        wake_one(pool);
    }
    true
}

fn steal_into_local(pool: &PoolInner, worker_id: usize, victim_cursor: &mut usize) -> bool {
    let Some(stolen) = steal_from_victim(pool, worker_id, victim_cursor) else {
        return false;
    };

    let deque = &pool.workers[worker_id].deque;
    let len = deque.push_batch(stolen);
    if len >= WAKE_THRESHOLD {
        wake_one(pool);
    }
    true
}

fn steal_from_victim(
    pool: &PoolInner,
    worker_id: usize,
    victim_cursor: &mut usize,
) -> Option<Vec<Job>> {
    let n = pool.workers.len();
    if n <= 1 {
        return None;
    }

    let start = *victim_cursor % n;
    *victim_cursor = (start + 1) % n;
    for offset in 0..n {
        let victim = (start + offset) % n;
        if victim == worker_id {
            continue;
        }

        let stolen = pool.workers[victim].deque.steal_half();
        if !stolen.is_empty() {
            return Some(stolen);
        }
    }

    None
}

fn park_until_work(pool: &PoolInner, worker_id: usize) {
    let worker = &pool.workers[worker_id];

    pool.searchers.fetch_add(1, Ordering::SeqCst);

    for _ in 0..SPIN_ROUNDS {
        if pool.injector.has_tasks_hint() {
            pool.searchers.fetch_sub(1, Ordering::SeqCst);
            return;
        }
        std::hint::spin_loop();
    }

    worker.sleeping.store(true, Ordering::SeqCst);
    pool.searchers.fetch_sub(1, Ordering::SeqCst);

    let own_or_injector = !worker.deque.is_empty() || !pool.injector.is_empty();
    let other_has_work = pool
        .workers
        .iter()
        .enumerate()
        .any(|(i, other)| i != worker_id && !other.deque.is_empty());

    if own_or_injector || other_has_work {
        worker.sleeping.store(false, Ordering::SeqCst);
        return;
    }

    worker.parker.park();
    worker.sleeping.store(false, Ordering::SeqCst);
}

pub(crate) fn wake_one(pool: &PoolInner) {
    if pool.searchers.load(Ordering::SeqCst) > 0 {
        return;
    }

    let n = pool.workers.len();
    if n == 0 {
        return;
    }

    if !pool
        .workers
        .iter()
        .any(|worker| worker.sleeping.load(Ordering::SeqCst))
    {
        return;
    }

    let start = pool.wake_cursor.fetch_add(1, Ordering::Relaxed) % n;
    for offset in 0..n {
        let idx = (start + offset) % n;
        if pool.workers[idx].sleeping.load(Ordering::SeqCst) {
            pool.workers[idx].parker.unpark();
            return;
        }
    }
}

pub(crate) fn wake_all(pool: &PoolInner) {
    for worker in &pool.workers {
        worker.parker.unpark();
    }
}

pub(crate) fn help_until_done<F>(pool: &PoolInner, worker_id: usize, is_done: F) -> bool
where
    F: Fn() -> bool,
{
    let mut victim_cursor = worker_id;
    loop {
        if is_done() {
            return true;
        }

        if let Some(job) = pool.workers[worker_id].deque.pop() {
            run_job(pool, job);
            continue;
        }

        if take_injector_batch(pool, worker_id) {
            continue;
        }

        if steal_into_local(pool, worker_id, &mut victim_cursor) {
            continue;
        }

        return false;
    }
}

pub(crate) fn push_local(pool: &PoolInner, worker_id: usize, job: Job) {
    pool.pending.fetch_add(1, Ordering::AcqRel);
    let len = pool.workers[worker_id].deque.push(job);
    if len >= WAKE_THRESHOLD {
        wake_one(pool);
    }
}

pub(crate) fn current_worker_id(pool: &Arc<PoolInner>) -> Option<usize> {
    WORKER_CONTEXT.with(|cell| {
        let ctx = cell.borrow();
        ctx.as_ref().and_then(|ctx| {
            if std::ptr::eq(ctx.pool.as_ptr(), Arc::as_ptr(pool)) {
                Some(ctx.id)
            } else {
                None
            }
        })
    })
}

fn run_job(pool: &PoolInner, job: Job) {
    if !job.try_start() {
        job.finish_cancelled();
        finish_pending(pool);
        return;
    }

    job.run();

    finish_pending(pool);
}

fn finish_pending(pool: &PoolInner) {
    let prev = pool.pending.fetch_sub(1, Ordering::AcqRel);
    debug_assert!(prev > 0, "pending counter underflow");

    if prev == 1 {
        let guard = pool.idle_lock.lock().unwrap_or_else(|e| e.into_inner());
        pool.idle_cvar.notify_all();
        drop(guard);

        if pool.shutdown.load(Ordering::Acquire) {
            wake_all(pool);
        }
    }
}
