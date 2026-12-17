use std::sync::{Condvar, Mutex};

pub(crate) struct Parker {
    notified: Mutex<bool>,
    cvar: Condvar,
}

impl Parker {
    pub(crate) fn new() -> Self {
        Self {
            notified: Mutex::new(false),
            cvar: Condvar::new(),
        }
    }

    pub(crate) fn park(&self) {
        let mut notified = self.notified.lock().unwrap_or_else(|e| e.into_inner());
        while !*notified {
            notified = self.cvar.wait(notified).unwrap_or_else(|e| e.into_inner());
        }
        *notified = false;
    }

    pub(crate) fn unpark(&self) {
        let mut notified = self.notified.lock().unwrap_or_else(|e| e.into_inner());
        *notified = true;
        self.cvar.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::Parker;
    use std::sync::Arc;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn unpark_before_park_is_not_lost() {
        let parker = Parker::new();
        parker.unpark();
        parker.park();
    }

    #[test]
    fn park_wakes_on_unpark() {
        let parker = Arc::new(Parker::new());
        let (tx, rx) = mpsc::channel();

        let worker = {
            let parker = Arc::clone(&parker);
            thread::spawn(move || {
                parker.park();
                tx.send(()).expect("receiver should be alive");
            })
        };

        thread::sleep(Duration::from_millis(50));
        parker.unpark();

        rx.recv_timeout(Duration::from_secs(1))
            .expect("worker should wake up after unpark");
        worker.join().expect("worker should not panic");
    }
}
