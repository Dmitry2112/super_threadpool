use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use crate::join::{CancellationToken, JoinError};

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TaskState {
    Queued = 0,
    Running = 1,
    Done = 2,
    Cancelled = 3,
}

impl TaskState {
    fn from_raw(raw: u8) -> Self {
        match raw {
            0 => TaskState::Queued,
            1 => TaskState::Running,
            2 => TaskState::Done,
            _ => TaskState::Cancelled,
        }
    }
}

pub(crate) trait ErasedJob: Send {
    fn try_start(&self) -> bool;
    fn run(self: Box<Self>);
    fn finish_cancelled(self: Box<Self>);
}

pub(crate) type Job = Box<dyn ErasedJob>;

pub(crate) struct PlainJob<F> {
    func: F,
}

impl<F> ErasedJob for PlainJob<F>
where
    F: FnOnce() + Send + 'static,
{
    fn try_start(&self) -> bool {
        true
    }

    fn run(self: Box<Self>) {
        let PlainJob { func } = *self;
        let _ = panic::catch_unwind(AssertUnwindSafe(func));
    }

    fn finish_cancelled(self: Box<Self>) {
        debug_assert!(false, "plain job cannot be cancelled");
    }
}

pub(crate) struct SubmitJob<F, T> {
    func: F,
    cell: Arc<TaskCell<T>>,
}

impl<F, T> ErasedJob for SubmitJob<F, T>
where
    F: FnOnce(CancellationToken) -> T + Send + 'static,
    T: Send + 'static,
{
    fn try_start(&self) -> bool {
        self.cell.try_start()
    }

    fn run(self: Box<Self>) {
        let SubmitJob { func, cell } = *self;
        let token = cell.token().clone();

        match panic::catch_unwind(AssertUnwindSafe(move || func(token))) {
            Ok(value) => cell.complete(Ok(value)),
            Err(payload) => cell.complete(Err(JoinError::Panic(payload))),
        }
    }

    fn finish_cancelled(self: Box<Self>) {
        self.cell.ensure_cancelled_result();
    }
}

pub(crate) fn plain<F>(func: F) -> Job
where
    F: FnOnce() + Send + 'static,
{
    Box::new(PlainJob { func })
}

pub(crate) fn submit<F, T>(func: F, cell: Arc<TaskCell<T>>) -> Job
where
    F: FnOnce(CancellationToken) -> T + Send + 'static,
    T: Send + 'static,
{
    Box::new(SubmitJob { func, cell })
}

pub(crate) struct TaskCell<T> {
    state: AtomicU8,
    token: CancellationToken,
    slot: Mutex<Option<Result<T, JoinError>>>,
    cvar: Condvar,
}

impl<T> TaskCell<T> {
    pub(crate) fn new() -> Self {
        Self {
            state: AtomicU8::new(TaskState::Queued as u8),
            token: CancellationToken::new(),
            slot: Mutex::new(None),
            cvar: Condvar::new(),
        }
    }

    pub(crate) fn token(&self) -> &CancellationToken {
        &self.token
    }

    pub(crate) fn is_finished(&self) -> bool {
        matches!(
            TaskState::from_raw(self.state.load(Ordering::Acquire)),
            TaskState::Done | TaskState::Cancelled
        )
    }

    fn try_start(&self) -> bool {
        self.state
            .compare_exchange(
                TaskState::Queued as u8,
                TaskState::Running as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    pub(crate) fn complete(&self, result: Result<T, JoinError>) {
        let mut slot = self.lock_slot();
        if slot.is_none() {
            *slot = Some(result);
        }
        self.state.store(TaskState::Done as u8, Ordering::Release);
        drop(slot);
        self.cvar.notify_all();
    }

    fn ensure_cancelled_result(&self) {
        let mut slot = self.lock_slot();
        if slot.is_none() {
            *slot = Some(Err(JoinError::Cancelled));
        }
        self.state
            .store(TaskState::Cancelled as u8, Ordering::Release);
        drop(slot);
        self.cvar.notify_all();
    }

    pub(crate) fn request_cancel(&self) -> bool {
        match self.state.compare_exchange(
            TaskState::Queued as u8,
            TaskState::Cancelled as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => {
                let mut slot = self.lock_slot();
                if slot.is_none() {
                    *slot = Some(Err(JoinError::Cancelled));
                }
                drop(slot);
                self.cvar.notify_all();
                true
            }
            Err(_) => {
                self.token.cancel();
                false
            }
        }
    }

    pub(crate) fn wait_until(&self, deadline: Option<Instant>) -> bool {
        let mut slot = self.lock_slot();
        loop {
            if self.is_finished() {
                return true;
            }
            slot = match deadline {
                None => self.cvar.wait(slot).unwrap_or_else(|e| e.into_inner()),
                Some(deadline) => {
                    let now = Instant::now();
                    if now >= deadline {
                        return false;
                    }
                    let (guard, _timeout) = self
                        .cvar
                        .wait_timeout(slot, deadline - now)
                        .unwrap_or_else(|e| e.into_inner());
                    guard
                }
            };
        }
    }

    pub(crate) fn wait_timeout(&self, timeout: Duration) -> bool {
        self.wait_until(Some(Instant::now() + timeout))
    }

    pub(crate) fn take_result(&self) -> Result<T, JoinError> {
        self.lock_slot().take().unwrap_or(Err(JoinError::Cancelled))
    }

    fn lock_slot(&self) -> MutexGuard<'_, Option<Result<T, JoinError>>> {
        self.slot.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::TaskCell;
    use crate::join::JoinError;
    use std::sync::Arc;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn complete_then_take_result() {
        let cell = TaskCell::new();
        cell.complete(Ok(41));

        assert!(cell.is_finished());
        assert_eq!(cell.take_result().unwrap(), 41);
    }

    #[test]
    fn cancel_queued_task_fills_result() {
        let cell: TaskCell<()> = TaskCell::new();

        assert!(cell.request_cancel());
        assert!(cell.is_finished());
        assert!(matches!(cell.take_result(), Err(JoinError::Cancelled)));
    }

    #[test]
    fn cancel_running_task_sets_token_only() {
        let cell = TaskCell::new();

        assert!(cell.try_start());
        assert!(!cell.request_cancel());
        assert!(cell.token().is_cancelled());
        assert!(!cell.is_finished());

        cell.complete(Ok(7));
        assert_eq!(cell.take_result().unwrap(), 7);
    }

    #[test]
    fn try_start_fails_after_cancel() {
        let cell: TaskCell<()> = TaskCell::new();
        assert!(cell.request_cancel());
        assert!(!cell.try_start());
    }

    #[test]
    fn waiter_wakes_on_completion() {
        let cell = Arc::new(TaskCell::new());
        let (tx, rx) = mpsc::channel();

        let waiter = {
            let cell = Arc::clone(&cell);
            thread::spawn(move || {
                assert!(cell.wait_until(None));
                tx.send(()).expect("receiver should be alive");
            })
        };

        thread::sleep(Duration::from_millis(20));
        cell.complete(Ok(()));
        rx.recv_timeout(Duration::from_secs(1))
            .expect("waiter should wake up");
        waiter.join().expect("waiter should not panic");
    }

    #[test]
    fn wait_until_times_out() {
        let cell: TaskCell<()> = TaskCell::new();
        assert!(!cell.wait_timeout(Duration::from_millis(10)));
    }
}
