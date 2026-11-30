use std::sync::Arc;

use tokio::sync::OwnedSemaphorePermit;
use tokio::task::JoinHandle;

struct HashResources {
    _queue: OwnedSemaphorePermit,
    _hash: OwnedSemaphorePermit,
}

#[derive(Clone)]
pub(crate) struct HashJobPermit {
    _resources: Arc<HashResources>,
    label: Arc<str>,
}

impl HashJobPermit {
    pub(super) fn new(
        label: String,
        queue: OwnedSemaphorePermit,
        hash: OwnedSemaphorePermit,
    ) -> Self {
        Self {
            _resources: Arc::new(HashResources {
                _queue: queue,
                _hash: hash,
            }),
            label: label.into(),
        }
    }

    pub(crate) fn spawn_blocking<R, F>(&self, operation: F) -> JoinHandle<R>
    where
        R: Send + 'static,
        F: FnOnce() -> R + Send + 'static,
    {
        let permit = self.clone();
        tokio::task::spawn_blocking(move || permit.run(operation))
    }

    // Registry bootstrap also scans homes with no journals. It uses the same permits while
    // retaining its existing requirement to finish journal recovery before IPC is published.
    pub(crate) fn spawn_bootstrap<R, F>(&self, operation: F) -> JoinHandle<R>
    where
        R: Send + 'static,
        F: FnOnce() -> R + Send + 'static,
    {
        let permit = self.clone();
        tokio::task::spawn_blocking(move || {
            let result = operation();
            drop(permit);
            result
        })
    }

    fn run<R>(self, operation: impl FnOnce() -> R) -> R {
        let active = TestHashActivity::enter(&self.label);
        let result = operation();
        drop(active);
        drop(self);
        result
    }
}

// Enabled only in isolated daemon fixtures. Events measure actual blocking jobs, not waiters.
struct TestHashActivity {
    root: Option<std::path::PathBuf>,
    label: String,
}

static TEST_ACTIVE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
static TEST_EVENTS: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub(super) fn record_waiter(label: &str) {
    if let Some(root) = std::env::var_os("MODELSHIP_V1_TEST_HASH_POOL_DIR") {
        let _ = std::fs::write(
            std::path::PathBuf::from(root).join(format!("{label}.queued")),
            "queued",
        );
    }
}

impl TestHashActivity {
    fn enter(label: &str) -> Self {
        let root =
            std::env::var_os("MODELSHIP_V1_TEST_HASH_POOL_DIR").map(std::path::PathBuf::from);
        let activity = Self {
            root,
            label: label.to_owned(),
        };
        if let Some(root) = &activity.root {
            {
                let _events = TEST_EVENTS
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let count = TEST_ACTIVE.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                activity.record("enter", count);
                let _ = std::fs::write(root.join(format!("{label}.entered")), "entered");
            }
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            while root.join("hold").is_file()
                && !root.join(format!("{label}.release")).is_file()
                && std::time::Instant::now() < deadline
            {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        }
        activity
    }

    fn record(&self, event: &str, active: usize) {
        use std::io::Write as _;
        if let Some(root) = &self.root
            && let Ok(mut file) = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(root.join("events.tsv"))
        {
            let _ = writeln!(
                file,
                "{event}\t{}\t{active}\t{}",
                std::process::id(),
                self.label
            );
        }
    }
}

impl Drop for TestHashActivity {
    fn drop(&mut self) {
        if self.root.is_some() {
            let _events = TEST_EVENTS
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let count = TEST_ACTIVE.fetch_sub(1, std::sync::atomic::Ordering::SeqCst) - 1;
            self.record("exit", count);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::Semaphore;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn p36_hash_permits_survive_the_owner_future_until_blocking_work_exits() {
        let queue = Arc::new(Semaphore::new(128));
        let hash = Arc::new(Semaphore::new(2));
        let entered = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(AtomicBool::new(false));
        for index in 0..2 {
            let permit = HashJobPermit::new(
                format!("test-{index}"),
                Arc::clone(&queue).acquire_owned().await.unwrap(),
                Arc::clone(&hash).acquire_owned().await.unwrap(),
            );
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            let worker = permit.spawn_blocking(move || {
                entered.fetch_add(1, Ordering::SeqCst);
                let deadline = std::time::Instant::now() + Duration::from_secs(5);
                while !release.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(1));
                }
            });
            drop(permit);
            drop(worker);
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            while entered.load(Ordering::SeqCst) != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(hash.available_permits(), 0);
        assert_eq!(queue.available_permits(), 126);
        release.store(true, Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(2), async {
            while hash.available_permits() != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(queue.available_permits(), 128);
    }
}
