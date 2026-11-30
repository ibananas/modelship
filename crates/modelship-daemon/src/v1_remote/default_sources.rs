//! Resolve a default Hub-shaped model reference against an authenticated peer.
use std::sync::Arc;

use hyper::Method;
use modelship_core::v1::contract::CliError;
use modelship_core::v1::domain::{ErrorCode, RemoteModelRef};
use modelship_core::v1::registry::Registry;
use tokio::sync::Mutex;

use super::{
    CatalogPage, ModelshipPullTarget, RemoteServer, ResolveRequest, local_model_name,
    remote_catalog_item, remote_error, remote_json_request, validate_catalog_page,
    validate_remote_catalog_set,
};

impl RemoteServer {
    #[allow(clippy::too_many_lines)]
    pub(crate) async fn resolve_default_pull_target(
        &self,
        registry: &Arc<Mutex<Registry>>,
        remote: &str,
        model: &RemoteModelRef,
    ) -> Result<ModelshipPullTarget, CliError> {
        let (peer, verified, access_token) = self.authenticated_remote(registry, remote).await?;
        let name = format!("{}/{}", model.namespace, model.repository);
        let mut cursor = None;
        let mut digest = None;
        let mut previous = None;
        let mut selected = None;
        let mut name_found = false;
        loop {
            let page: CatalogPage = match remote_json_request(
                &verified,
                Method::POST,
                "/api/v1/models/resolve",
                Some(&ResolveRequest {
                    query: Some(name.clone()),
                    model_id: None,
                    content_digest: None,
                    cursor: cursor.clone(),
                    limit: 256,
                    expected_set_digest: digest.clone(),
                }),
                Some(&access_token),
            )
            .await
            {
                Ok(page) => page,
                Err(error) if error.code == ErrorCode::ModelNotFound && cursor.is_none() => break,
                Err(error) => return Err(error),
            };
            validate_catalog_page(&page, 256)?;
            validate_remote_catalog_set(&page, digest.as_deref())?;
            digest = Some(page.set_digest.clone());
            let page_empty = page.items.is_empty();
            for candidate in page.items {
                if previous
                    .as_ref()
                    .is_some_and(|previous| previous >= &candidate.model_id)
                {
                    return Err(remote_error(
                        ErrorCode::RemoteProtocolMismatch,
                        "default source catalog did not advance",
                    ));
                }
                previous = Some(candidate.model_id.clone());
                if candidate.name != name {
                    continue;
                }
                name_found = true;
                if model
                    .revision
                    .as_ref()
                    .is_some_and(|revision| revision != &candidate.resolved_revision)
                {
                    continue;
                }
                if selected.is_some() {
                    return Err(remote_error(
                        ErrorCode::TargetAmbiguous,
                        "multiple peer snapshots match the default model; select an exact revision or remote model ID",
                    ));
                }
                selected = Some(candidate);
            }
            let Some(next) = page.next_cursor else {
                break;
            };
            // Global model ID monotonicity bounds memory and rejects cyclic pagination.
            if cursor.as_ref() == Some(&next) || page_empty {
                return Err(remote_error(
                    ErrorCode::RemoteProtocolMismatch,
                    "default source catalog cursor did not advance",
                ));
            }
            cursor = Some(next);
        }
        let selected = selected.ok_or_else(|| {
            remote_error(
                if name_found && model.revision.is_some() {
                    ErrorCode::RevisionNotFound
                } else {
                    ErrorCode::ModelNotFound
                },
                "the peer has no matching exportable model snapshot",
            )
        })?;
        let remote_model_id = selected.model_id.clone();
        let item = remote_catalog_item(&peer, &verified, selected)?;
        Ok(ModelshipPullTarget {
            remote_peer_id: peer.node_id,
            remote_model_id,
            name: local_model_name(&item.name).map_err(|error| {
                remote_error(ErrorCode::RemoteProtocolMismatch, error.to_string())
            })?,
            content_digest: item.content_digest.ok_or_else(|| {
                remote_error(
                    ErrorCode::RemoteProtocolMismatch,
                    "the remote model omitted its digest",
                )
            })?,
            source_endpoint: verified.endpoint.url,
            source_ip: verified.observed_ip.to_string(),
            remote_origin: item.remote_origin,
        })
    }
}
