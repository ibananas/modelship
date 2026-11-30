use super::{
    CliError, ContentDigest, ErrorCode, ExportState, ExportStatusResponse, ModelId,
    decode_embedded_remote_error, parse_timestamp, remote_error,
};

pub(super) fn validate_export_status(
    status: &ExportStatusResponse,
    expected_model_id: &ModelId,
    expected_content_digest: Option<&ContentDigest>,
) -> Result<(), CliError> {
    let ready_fields = status.content_digest.is_some()
        && status
            .file_count
            .is_some_and(|count| (1..=100_000).contains(&count))
        && status.size_bytes.is_some();
    let progress_valid = status
        .progress
        .bytes_total
        .is_none_or(|total| status.progress.bytes_completed <= total)
        && status
            .progress
            .files_total
            .is_none_or(|total| status.progress.files_completed <= total);
    let fields_valid = match status.state {
        ExportState::Preparing => status.error.is_none(),
        ExportState::Ready => ready_fields && status.error.is_none(),
        ExportState::Failed => status.error.is_some(),
        ExportState::Released => true,
    };
    if status.api_version != "1"
        || &status.model_id != expected_model_id
        || parse_timestamp(&status.expires_at, "export expiry").is_err()
        || !progress_valid
        || !fields_valid
        || expected_content_digest.is_some_and(|expected| {
            status
                .content_digest
                .as_ref()
                .is_some_and(|actual| actual != expected)
        })
    {
        return Err(remote_error(
            ErrorCode::RemoteProtocolMismatch,
            "the peer returned an invalid export status",
        ));
    }
    Ok(())
}

pub(crate) fn export_status_failure(
    status: &ExportStatusResponse,
) -> Result<Option<CliError>, CliError> {
    match status.state {
        ExportState::Preparing | ExportState::Ready => Ok(None),
        ExportState::Released => Ok(Some(remote_error(
            ErrorCode::TransferExpired,
            "the remote export was released before the pull completed",
        ))),
        ExportState::Failed => {
            decode_embedded_remote_error(status.error.as_ref(), "export").map(Some)
        }
    }
}
