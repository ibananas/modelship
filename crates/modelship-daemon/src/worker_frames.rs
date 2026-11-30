use modelship_core::ipc::{FrameError, MAX_FRAME_LENGTH};
use serde::de::DeserializeOwned;
use tokio::io::{AsyncBufRead, AsyncBufReadExt};

/// Owns partial frame bytes across heartbeat/cancellation select branches.
pub(crate) struct WorkerFrames<R> {
    reader: R,
    partial: Vec<u8>,
}

impl<R: AsyncBufRead + Unpin> WorkerFrames<R> {
    pub(crate) fn new(reader: R) -> Self {
        Self {
            reader,
            partial: Vec::new(),
        }
    }

    pub(crate) async fn next<T: DeserializeOwned>(&mut self) -> Result<Option<T>, FrameError> {
        loop {
            let available = self.reader.fill_buf().await?;
            if available.is_empty() {
                return if self.partial.is_empty() {
                    Ok(None)
                } else {
                    Err(FrameError::Truncated)
                };
            }
            let newline = available.iter().position(|byte| *byte == b'\n');
            let length = newline.unwrap_or(available.len());
            if self.partial.len() + length > MAX_FRAME_LENGTH {
                return Err(FrameError::TooLarge);
            }
            self.partial.extend_from_slice(&available[..length]);
            self.reader.consume(length + usize::from(newline.is_some()));
            if newline.is_some() {
                let result = serde_json::from_slice(&self.partial)
                    .map(Some)
                    .map_err(Into::into);
                self.partial.clear();
                return result;
            }
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
pub(crate) async fn stopped_worker_request() -> (
    tokio::process::Child,
    modelship_core::worker_protocol::WorkerRequest,
) {
    use std::process::Stdio;

    use modelship_core::domain::{ChecksumKind, ModelSource};
    use modelship_core::worker_protocol::{
        WORKER_PROTOCOL_VERSION, WorkerFile, WorkerOperation, WorkerRequest,
    };
    use nix::sys::signal::Signal;
    use nix::sys::wait::{WaitPidFlag, WaitStatus, waitpid};
    use nix::unistd::Pid;
    use tokio::io::AsyncReadExt;

    let mut child = tokio::process::Command::new("/bin/sh")
        .args(["-c", "printf 'ready\\n'; kill -STOP $$"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut ready = [0; 6];
    child
        .stdout
        .as_mut()
        .unwrap()
        .read_exact(&mut ready)
        .await
        .unwrap();
    assert_eq!(&ready, b"ready\n");
    let pid = Pid::from_raw(i32::try_from(child.id().unwrap()).unwrap());
    assert_eq!(
        waitpid(pid, Some(WaitPidFlag::WUNTRACED)).unwrap(),
        WaitStatus::Stopped(pid, Signal::SIGSTOP)
    );
    let request = WorkerRequest {
        protocol_version: WORKER_PROTOCOL_VERSION,
        request_id: "blocked-request-delivery".to_owned(),
        operation: WorkerOperation::Download {
            source: ModelSource::Huggingface,
            namespace: "Acme".to_owned(),
            repository: "Fixture".to_owned(),
            revision: "revision-a".to_owned(),
            destination: "/unused-staging".to_owned(),
            resume: true,
            files: (0..2048)
                .map(|index| WorkerFile {
                    relative_path: format!("weights-{index:04}.bin"),
                    size_bytes: Some(1),
                    checksum_kind: ChecksumKind::Sha256,
                    checksum_value: Some("a".repeat(64)),
                    source_etag: None,
                })
                .collect(),
        },
    };
    let frame_size = serde_json::to_vec(&request).unwrap().len() + 1;
    assert!(frame_size > 65_536 && frame_size <= MAX_FRAME_LENGTH);
    (child, request)
}

#[cfg(test)]
mod tests {
    use std::future::{Future, poll_fn};
    use std::task::Poll;

    use serde_json::{Value, json};
    use tokio::io::{AsyncWriteExt, BufReader, duplex};

    use super::*;

    #[tokio::test]
    async fn interrupted_reads_retain_fragments_and_deliver_each_frame_once() {
        let (mut writer, reader) = duplex(256);
        let mut frames = WorkerFrames::new(BufReader::new(reader));
        // Poll until the available fragment is consumed and the read blocks, then
        // drop the future exactly as select! does when a heartbeat wins.
        for fragment in [b"{\"sequence\":".as_slice(), b"0,\"event\":", b"\"ready\""] {
            writer.write_all(fragment).await.unwrap();
            let mut pending = std::pin::pin!(frames.next::<Value>());
            poll_fn(|cx| {
                assert!(pending.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
        }
        writer.write_all(b"}\n{\"sequence\":1}\n").await.unwrap();
        writer.shutdown().await.unwrap();
        assert_eq!(
            frames.next::<Value>().await.unwrap(),
            Some(json!({"sequence": 0, "event": "ready"}))
        );
        assert_eq!(
            frames.next::<Value>().await.unwrap(),
            Some(json!({"sequence": 1}))
        );
        assert_eq!(frames.next::<Value>().await.unwrap(), None);
    }

    #[tokio::test]
    async fn truncated_and_oversized_worker_frames_still_fail_closed() {
        let mut truncated = WorkerFrames::new(b"{\"sequence\":0".as_slice());
        assert!(matches!(
            truncated.next::<Value>().await,
            Err(FrameError::Truncated)
        ));
        let oversized = vec![b' '; MAX_FRAME_LENGTH + 1];
        let mut oversized = WorkerFrames::new(oversized.as_slice());
        assert!(matches!(
            oversized.next::<Value>().await,
            Err(FrameError::TooLarge)
        ));
    }
}
