use std::any::Any;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use crate::pool::PoolInner;
use crate::task::TaskCell;
use crate::worker;

const HELP_WAIT_SLICE: Duration = Duration::from_millis(10);

#[derive(Clone, Debug, Default)]
pub struct CancellationToken {
    flag: Arc<AtomicBool>,
}

impl CancellationToken {
    pub fn new() -> Self {
        Self {
            flag: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn cancel(&self) {
        self.flag.store(true, Ordering::Release);
    }

    pub fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }
}

#[derive(Debug)]
pub enum JoinError {
    Panic(Box<dyn Any + Send + 'static>),
    Cancelled,
    Shutdown,
}

impl JoinError {
    pub fn is_panic(&self) -> bool {
        matches!(self, JoinError::Panic(_))
    }

    pub fn is_cancelled(&self) -> bool {
        matches!(self, JoinError::Cancelled)
    }

    pub fn is_shutdown(&self) -> bool {
        matches!(self, JoinError::Shutdown)
    }

    pub fn into_panic(self) -> Option<Box<dyn Any + Send + 'static>> {
        match self {
            JoinError::Panic(payload) => Some(payload),
            _ => None,
        }
    }
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JoinError::Panic(payload) => {
                if let Some(message) = payload.downcast_ref::<&str>() {
                    write!(f, "task panicked: {message}")
                } else if let Some(message) = payload.downcast_ref::<String>() {
                    write!(f, "task panicked: {message}")
                } else {
                    f.write_str("task panicked with a non-string payload")
                }
            }
            JoinError::Cancelled => f.write_str("task was cancelled"),
            JoinError::Shutdown => f.write_str("thread pool is shut down"),
        }
    }
}

impl std::error::Error for JoinError {}

pub struct JoinHandle<T> {
    cell: Arc<TaskCell<T>>,
    pool: Weak<PoolInner>,
}

impl<T> JoinHandle<T> {
    pub(crate) fn new(cell: Arc<TaskCell<T>>, pool: Weak<PoolInner>) -> Self {
        Self { cell, pool }
    }

    pub fn join(self) -> Result<T, JoinError> {
        self.wait_helping(None);
        self.cell.take_result()
    }

    pub fn join_timeout(self, timeout: Duration) -> Option<Result<T, JoinError>> {
        if self.wait_helping(Some(timeout)) {
            Some(self.cell.take_result())
        } else {
            None
        }
    }

    pub fn cancel(&self) -> bool {
        self.cell.request_cancel()
    }

    pub fn is_finished(&self) -> bool {
        self.cell.is_finished()
    }

    pub fn token(&self) -> CancellationToken {
        self.cell.token().clone()
    }

    fn wait_helping(&self, timeout: Option<Duration>) -> bool {
        let deadline = timeout.map(|timeout| Instant::now() + timeout);

        if self.cell.is_finished() {
            return true;
        }

        if let Some(pool) = self.pool.upgrade()
            && let Some(worker_id) = worker::current_worker_id(&pool)
        {
            loop {
                if worker::help_until_done(&pool, worker_id, || self.cell.is_finished()) {
                    return true;
                }

                let wait = match deadline {
                    None => HELP_WAIT_SLICE,
                    Some(deadline) => {
                        let now = Instant::now();
                        if now >= deadline {
                            return self.cell.is_finished();
                        }
                        HELP_WAIT_SLICE.min(deadline - now)
                    }
                };

                if self.cell.wait_timeout(wait) {
                    return true;
                }

                if let Some(deadline) = deadline
                    && Instant::now() >= deadline
                {
                    return self.cell.is_finished();
                }
            }
        }

        self.cell.wait_until(deadline)
    }
}

#[cfg(test)]
mod tests {
    use super::{CancellationToken, JoinError};

    #[test]
    fn token_cancel_is_visible_to_clones() {
        let token = CancellationToken::new();
        let clone = token.clone();

        assert!(!clone.is_cancelled());
        token.cancel();
        assert!(clone.is_cancelled());
        token.cancel();
        assert!(clone.is_cancelled());
    }

    #[test]
    fn join_error_display_and_helpers() {
        let panic = JoinError::Panic(Box::new("boom"));
        assert!(panic.is_panic());
        assert_eq!(panic.to_string(), "task panicked: boom");

        let cancelled = JoinError::Cancelled;
        assert!(cancelled.is_cancelled());
        assert_eq!(cancelled.to_string(), "task was cancelled");

        let shutdown = JoinError::Shutdown;
        assert!(shutdown.is_shutdown());
        assert_eq!(shutdown.to_string(), "thread pool is shut down");
    }

    #[test]
    fn into_panic_returns_payload() {
        let error = JoinError::Panic(Box::new(String::from("oops")));
        let payload = error.into_panic().expect("payload");
        assert_eq!(payload.downcast_ref::<String>().unwrap(), "oops");

        assert!(JoinError::Cancelled.into_panic().is_none());
    }
}
