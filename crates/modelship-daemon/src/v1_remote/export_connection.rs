use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use modelship_core::v1::domain::ExportId;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{Notify, OwnedSemaphorePermit, watch};
use tokio::time::Instant;

use super::{ExportStreamRegistration, STREAM_STALL_TIMEOUT};

struct ConnectionResources {
    _global: Arc<OwnedSemaphorePermit>,
    _peer: Arc<OwnedSemaphorePermit>,
    _stream: ExportStreamRegistration,
}

pub(super) struct ExportConnection {
    abort: watch::Sender<bool>,
    progress: Mutex<Option<(ExportId, Instant, Instant)>>,
    changed: Notify,
    resources: Mutex<Option<ConnectionResources>>,
}

impl ExportConnection {
    pub(super) fn new() -> (Arc<Self>, watch::Receiver<bool>) {
        let (abort, canceled) = watch::channel(false);
        (
            Arc::new(Self {
                abort,
                progress: Mutex::new(None),
                changed: Notify::new(),
                resources: Mutex::new(None),
            }),
            canceled,
        )
    }

    pub(super) fn attach(
        &self,
        export_id: &ExportId,
        stream: &ExportStreamRegistration,
        global: &Arc<OwnedSemaphorePermit>,
        peer: &Arc<OwnedSemaphorePermit>,
    ) -> bool {
        let mut resources = self
            .resources
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if resources.is_some() {
            return false;
        }
        *resources = Some(ConnectionResources {
            _global: Arc::clone(global),
            _peer: Arc::clone(peer),
            _stream: stream.clone(),
        });
        *self
            .progress
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            Some((export_id.clone(), Instant::now(), Instant::now()));
        self.changed.notify_one();
        true
    }

    pub(super) fn cancel(&self) {
        self.abort.send_replace(true);
    }

    pub(super) fn release(&self) {
        self.resources
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
    }

    fn record_write_at(&self, now: Instant) {
        let crossed_window = {
            let mut progress = self
                .progress
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some((_, started, last)) = progress.as_mut() {
                *last = now;
                now >= *started + STREAM_STALL_TIMEOUT
            } else {
                false
            }
        };
        if crossed_window {
            self.test_marker("progress-after-window");
        }
    }

    fn deadline(&self) -> Option<Instant> {
        self.progress
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .map(|(_, _, last)| *last + STREAM_STALL_TIMEOUT)
    }

    fn stalled_at(&self, now: Instant) -> bool {
        self.deadline().is_some_and(|deadline| now >= deadline)
    }

    pub(super) async fn stalled(&self) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            let _ = changed.as_mut().enable();
            if let Some(deadline) = self.deadline() {
                tokio::select! {
                    () = tokio::time::sleep_until(deadline) => {
                        if self.stalled_at(Instant::now()) { self.test_marker("timed-out"); return; }
                    }
                    () = &mut changed => {},
                }
            } else {
                changed.await;
            }
        }
    }

    fn test_marker(&self, suffix: &str) {
        let Some(root) = std::env::var_os("MODELSHIP_V1_TEST_EXPORT_STREAM_DIR") else {
            return;
        };
        let id = self
            .progress
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .map(|(id, _, _)| id.clone());
        if let Some(id) = id {
            let path = std::path::PathBuf::from(root).join(format!("{id}.{suffix}"));
            if !path.is_file() {
                let _ = std::fs::write(path, "blocked");
            }
        }
    }
}

// The observer sits below TLS: only bytes accepted by the TCP socket reset the clock.
pub(super) struct SocketProgress<T> {
    inner: T,
    connection: Arc<ExportConnection>,
}

impl<T> SocketProgress<T> {
    pub(super) fn new(inner: T, connection: Arc<ExportConnection>) -> Self {
        Self { inner, connection }
    }

    fn observe(&self, result: &Poll<io::Result<usize>>) {
        match result {
            Poll::Ready(Ok(count)) if *count > 0 => self.connection.record_write_at(Instant::now()),
            Poll::Pending => self.connection.test_marker("write-blocked"),
            Poll::Ready(_) => {}
        }
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for SocketProgress<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(context, buffer)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for SocketProgress<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let result = Pin::new(&mut this.inner).poll_write(context, buffer);
        this.observe(&result);
        result
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffers: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let result = Pin::new(&mut this.inner).poll_write_vectored(context, buffers);
        this.observe(&result);
        result
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(context)
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(context)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn p36_export_write_clock_counts_only_positive_socket_writes() {
        let (connection, _) = ExportConnection::new();
        let now = Instant::now();
        *connection.progress.lock().unwrap() = Some((ExportId::new(), now, now));
        let socket = SocketProgress::new((), Arc::clone(&connection));
        socket.observe(&Poll::Pending);
        socket.observe(&Poll::Ready(Ok(0)));
        assert!(!connection.stalled_at(now + STREAM_STALL_TIMEOUT - Duration::from_nanos(1)));
        assert!(connection.stalled_at(now + STREAM_STALL_TIMEOUT));
        for seconds in [30, 60, 90, 120] {
            connection.record_write_at(now + Duration::from_secs(seconds));
            assert!(!connection.stalled_at(now + Duration::from_secs(seconds + 59)));
        }
        assert!(connection.stalled_at(now + Duration::from_secs(180)));
        *connection.progress.lock().unwrap() = Some((
            ExportId::new(),
            now - Duration::from_secs(61),
            now - Duration::from_secs(61),
        ));
        assert!(connection.stalled_at(now));
        socket.observe(&Poll::Ready(Ok(1)));
        assert!(!connection.stalled_at(Instant::now()));
    }
}
