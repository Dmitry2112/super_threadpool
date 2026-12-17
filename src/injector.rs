use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use crate::task::Job;

struct State {
    queue: VecDeque<Job>,
    closed: bool,
}

pub(crate) struct Injector {
    state: Mutex<State>,
    len_hint: AtomicUsize,
}

impl Injector {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(State {
                queue: VecDeque::new(),
                closed: false,
            }),
            len_hint: AtomicUsize::new(0),
        }
    }

    pub(crate) fn push_counted(&self, job: Job, pending: &AtomicUsize) -> bool {
        let mut state = self.lock();
        if state.closed {
            return false;
        }
        pending.fetch_add(1, Ordering::AcqRel);
        state.queue.push_back(job);
        self.len_hint.fetch_add(1, Ordering::Relaxed);
        true
    }

    #[cfg(test)]
    pub(crate) fn pop(&self) -> Option<Job> {
        let job = self.lock().queue.pop_front();
        if job.is_some() {
            self.len_hint.fetch_sub(1, Ordering::Relaxed);
        }
        job
    }

    pub(crate) fn pop_batch(&self, limit: usize) -> Vec<Job> {
        let mut state = self.lock();
        let take = state.queue.len().min(limit);
        let batch: Vec<Job> = state.queue.drain(..take).collect();
        if take > 0 {
            self.len_hint.fetch_sub(take, Ordering::Relaxed);
        }
        batch
    }

    pub(crate) fn has_tasks_hint(&self) -> bool {
        self.len_hint.load(Ordering::Relaxed) != 0
    }

    pub(crate) fn close(&self) {
        self.lock().closed = true;
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.lock().queue.is_empty()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::Injector;
    use crate::task;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    #[test]
    fn pops_in_fifo_order_and_counts_pending() {
        let injector = Injector::new();
        let pending = AtomicUsize::new(0);
        let log = Arc::new(Mutex::new(Vec::new()));

        for id in 0..3 {
            let log = Arc::clone(&log);
            assert!(
                injector.push_counted(task::plain(move || log.lock().unwrap().push(id)), &pending)
            );
        }
        assert_eq!(pending.load(Ordering::Relaxed), 3);

        for _ in 0..3 {
            injector.pop().unwrap().run();
        }
        assert_eq!(*log.lock().unwrap(), vec![0, 1, 2]);
        assert!(injector.pop().is_none());
    }

    #[test]
    fn closed_injector_rejects_new_tasks() {
        let injector = Injector::new();
        let pending = AtomicUsize::new(0);

        injector.close();
        assert!(!injector.push_counted(task::plain(|| {}), &pending));
        assert_eq!(pending.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn closed_injector_still_drains_old_tasks() {
        let injector = Injector::new();
        let pending = AtomicUsize::new(0);

        assert!(injector.push_counted(task::plain(|| {}), &pending));
        injector.close();
        assert!(injector.pop().is_some());
        assert!(injector.is_empty());
    }
}
