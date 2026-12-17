use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard};

use crate::task::Job;

pub(crate) struct LocalDeque {
    queue: Mutex<VecDeque<Job>>,
}

impl LocalDeque {
    pub(crate) fn new() -> Self {
        Self {
            queue: Mutex::new(VecDeque::new()),
        }
    }

    pub(crate) fn push(&self, job: Job) -> usize {
        let mut queue = self.lock();
        queue.push_back(job);
        queue.len()
    }

    pub(crate) fn push_batch(&self, jobs: Vec<Job>) -> usize {
        let mut queue = self.lock();
        queue.extend(jobs);
        queue.len()
    }

    pub(crate) fn pop(&self) -> Option<Job> {
        self.lock().pop_back()
    }

    pub(crate) fn steal_half(&self) -> Vec<Job> {
        let mut queue = self.lock();
        let len = queue.len();
        if len == 0 {
            return Vec::new();
        }
        let take = (len / 2).max(1);
        queue.drain(..take).collect()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    fn lock(&self) -> MutexGuard<'_, VecDeque<Job>> {
        self.queue.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::LocalDeque;
    use crate::task::{self, Job};
    use std::sync::{Arc, Mutex};

    fn logging_job(id: usize, log: &Arc<Mutex<Vec<usize>>>) -> Job {
        let log = Arc::clone(log);
        task::plain(move || log.lock().unwrap().push(id))
    }

    #[test]
    fn owner_pops_lifo() {
        let deque = LocalDeque::new();
        let log = Arc::new(Mutex::new(Vec::new()));

        deque.push(logging_job(1, &log));
        deque.push(logging_job(2, &log));
        deque.push(logging_job(3, &log));

        deque.pop().unwrap().run();
        deque.pop().unwrap().run();
        deque.pop().unwrap().run();

        assert_eq!(*log.lock().unwrap(), vec![3, 2, 1]);
        assert!(deque.pop().is_none());
    }

    #[test]
    fn steal_half_takes_oldest_tasks() {
        let deque = LocalDeque::new();
        let log = Arc::new(Mutex::new(Vec::new()));

        for id in 0..8 {
            deque.push(logging_job(id, &log));
        }

        let stolen = deque.steal_half();
        assert_eq!(stolen.len(), 4);
        for job in stolen {
            job.run();
        }

        assert_eq!(*log.lock().unwrap(), vec![0, 1, 2, 3]);
        while let Some(job) = deque.pop() {
            job.run();
        }
        assert_eq!(*log.lock().unwrap(), vec![0, 1, 2, 3, 7, 6, 5, 4]);
        assert!(deque.is_empty());
    }

    #[test]
    fn steal_half_from_single_takes_one() {
        let deque = LocalDeque::new();
        let log = Arc::new(Mutex::new(Vec::new()));
        deque.push(logging_job(7, &log));

        let stolen = deque.steal_half();
        assert_eq!(stolen.len(), 1);
        assert!(deque.is_empty());
    }

    #[test]
    fn steal_half_from_empty_returns_empty() {
        let deque = LocalDeque::new();
        assert!(deque.steal_half().is_empty());
    }
}
