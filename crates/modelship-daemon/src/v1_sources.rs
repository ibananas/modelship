//! Ordered default sources and authentication/configuration coordination (P32).
use std::collections::BTreeSet;
use std::sync::Arc;

use modelship_core::v1::config::{Config, ConfigStore, ConfigUpdate};
use modelship_core::v1::contract::{
    ConfigData, ConfigEnvelope, ConfigKind, ConfigSchemaVersion, OutputDocument,
};
use modelship_core::v1::domain::{ErrorCode, NodeId, RemoteModelRef, RemoteSource};
use modelship_core::v1::ipc::{AuthLoginParams, IpcResult};

use super::{
    CliError, ResolvedPull, State, cli_error, now_timestamp, registry_error, resolve_pull,
};
use crate::v1_remote::{ModelshipPullTarget, resolve_existing_peer};

fn store(state: &State) -> ConfigStore {
    ConfigStore::from_home(state.paths.home.clone())
}

fn config_error(error: &modelship_core::v1::config::ConfigError) -> CliError {
    cli_error(error.code(), error.to_string())
}

pub(super) async fn config_apply(
    state: &State,
    mut update: ConfigUpdate,
) -> Result<IpcResult, CliError> {
    let _changes = state.source_changes.lock().await;
    if let Some(selectors) = update.sources.as_mut() {
        let registry = state.registry.lock().await;
        let mut seen = BTreeSet::new();
        for selector in selectors {
            if selector.parse::<RemoteSource>().is_err() {
                let (peer, _) = resolve_existing_peer(&registry, selector)?;
                if registry
                    .active_client_session(&peer.node_id, &now_timestamp())
                    .map_err(registry_error)?
                    .is_none()
                {
                    return Err(cli_error(
                        ErrorCode::AuthRequired,
                        "default sources require a logged-in peer",
                    ));
                }
                *selector = peer.node_id.to_string();
            }
            if !seen.insert(selector.clone()) {
                return Err(cli_error(
                    ErrorCode::InvalidSource,
                    "source list contains duplicate services",
                ));
            }
        }
    }
    let disabled = disabled_peers(state).await?;
    let config = store(state)
        .update_and_edit_sources(&update, |sources| {
            sources.retain(|source| !disabled.contains(source));
        })
        .map_err(|error| config_error(&error))?;
    Ok(IpcResult::Document(Box::new(OutputDocument::Config(
        ConfigEnvelope {
            schema_version: ConfigSchemaVersion::V3,
            kind: ConfigKind::Value,
            data: ConfigData {
                storage: config.storage,
                sources: config.sources,
                pull_concurrency: config.pull_concurrency,
            },
        },
    ))))
}

pub(super) async fn login(state: &State, request: AuthLoginParams) -> Result<IpcResult, CliError> {
    let _changes = state.source_changes.lock().await;
    store(state).load().map_err(|error| config_error(&error))?;
    let result = state.remote.login(&state.registry, request).await?;
    let IpcResult::Document(document) = &result else {
        return Err(cli_error(
            ErrorCode::InternalError,
            "login omitted its result",
        ));
    };
    let OutputDocument::LoginResult(envelope) = document.as_ref() else {
        return Err(cli_error(
            ErrorCode::InternalError,
            "login returned an incompatible document",
        ));
    };
    let node_id = envelope.data.peer.node_id.to_string();
    store(state)
        .edit_sources(|sources| {
            if !sources.contains(&node_id) {
                sources.push(node_id);
            }
        })
        .map_err(|error| config_error(&error))?;
    Ok(result)
}

/// Caller serializes configuration and authentication changes.
pub(super) async fn prune_logged_out(state: &State) -> Result<Config, CliError> {
    let disabled = disabled_peers(state).await?;
    store(state)
        .edit_sources(|sources| sources.retain(|source| !disabled.contains(source)))
        .map_err(|error| config_error(&error))
}

async fn disabled_peers(state: &State) -> Result<BTreeSet<String>, CliError> {
    let configured = store(state)
        .load()
        .map_err(|error| config_error(&error))?
        .sources;
    let registry = state.registry.lock().await;
    let mut disabled = BTreeSet::new();
    for source in configured {
        let Ok(node_id) = source.parse::<NodeId>() else {
            continue;
        };
        if registry
            .remote_peer_by_selector(&source)
            .map_err(registry_error)?
            .is_none()
        {
            continue;
        }
        let sessions = registry
            .client_sessions_for_peer(&node_id)
            .map_err(registry_error)?;
        // Expiry alone must stop at authentication rather than silently skip a selected source.
        if sessions.iter().all(|session| session.disabled) {
            disabled.insert(source);
        }
    }
    Ok(disabled)
}

pub(super) async fn default_config(state: &State) -> Result<Config, CliError> {
    let _changes = state.source_changes.lock().await;
    prune_logged_out(state).await
}

type ResolutionLease = Option<(String, Arc<super::ResolutionFlight>)>;

pub(super) enum DefaultPullTarget {
    Hub(ResolvedPull, ResolutionLease),
    Peer(ModelshipPullTarget),
}

pub(super) async fn resolve_mixed_pull(
    state: &Arc<State>,
    model: &RemoteModelRef,
    sources: &[String],
) -> Result<DefaultPullTarget, CliError> {
    let mut last = None;
    let mut attempts = Vec::new();
    for source in sources {
        if let Ok(hub) = source.parse::<RemoteSource>() {
            let started_at = now_timestamp();
            match resolve_pull(state, model, &[hub]).await {
                Ok((mut resolved, lease)) => {
                    attempts.push(super::SourceAttempt::pending(
                        attempts.len() as u64 + 1,
                        hub,
                        !attempts.is_empty(),
                    ));
                    resolved.source_attempts = attempts;
                    return Ok(DefaultPullTarget::Hub(resolved, lease));
                }
                Err(error) if absence(error.code) => {
                    attempts.push(super::SourceAttempt {
                        attempt_number: attempts.len() as u64 + 1,
                        source: hub,
                        status: super::SourceAttemptStatus::Failed,
                        started_at: Some(started_at),
                        finished_at: Some(now_timestamp()),
                        error_code: Some(error.code),
                        error_message: Some(error.message.clone()),
                        fallback: true,
                    });
                    last = Some(error);
                }
                Err(error) => return Err(error),
            }
        } else {
            // Config validation requires complete IDs; aliases are resolved only on mutation.
            source
                .parse::<NodeId>()
                .map_err(|error| cli_error(ErrorCode::ConfigInvalid, error.to_string()))?;
            match state
                .remote
                .resolve_default_pull_target(&state.registry, source, model)
                .await
            {
                Ok(target) => return Ok(DefaultPullTarget::Peer(target)),
                Err(error) if absence(error.code) => last = Some(error),
                Err(error) => return Err(error),
            }
        }
    }
    Err(last.unwrap_or_else(|| {
        cli_error(
            ErrorCode::InvalidSource,
            "no default pull sources; use config --sources or an explicit --remote",
        )
    }))
}

fn absence(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::ModelNotFound
            | ErrorCode::RemoteRepositoryNotFound
            | ErrorCode::RevisionNotFound
    )
}
