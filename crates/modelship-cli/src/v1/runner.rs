//! v1 command execution and output rendering.
//!
//! This layer deliberately owns presentation only. Target resolution, task
//! transitions, and all durable state changes remain in the v1 daemon.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::env;
use std::ffi::OsString;
use std::fmt::Write as _;
use std::fs;
use std::io::{self, BufRead, IsTerminal, Write};
use std::process::ExitCode;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use console::{Term, measure_text_width};
use modelship_core::v1::config::{ConfigError, ConfigStore};
#[cfg(test)]
use modelship_core::v1::contract::FileStatus;
use modelship_core::v1::contract::{
    Candidate, CandidateResourceType, CliError, FileProgress, ImportPlanEnvelope,
    ImportSubmittedEnvelope, LoginResultEnvelope, LogoutItemResult, LogoutResultEnvelope,
    ModelAvailability, ModelInfoEnvelope, ModelListEnvelope, ModelListItem, ModelSummary,
    ModelsRemovedEnvelope, ModelshipOverviewData, ModelshipOverviewEnvelope, ModelshipOverviewKind,
    OutputDocument, OutputModelState, Progress, RemoteActionEnvelope, RemoteInfoEnvelope,
    RemoteListEnvelope, RemotePeer, TaskActionEnvelope, TaskDeletePlanEnvelope,
    TaskDeletedEnvelope, TaskDetail, TaskEventData, TaskInfoEnvelope, TaskListEnvelope,
    TaskSubmittedEnvelope, TaskSummary,
};
use modelship_core::v1::domain::{
    CanonicalPath, ContentDigest, ErrorCode, ModelId, ModelSource, TaskDeleteBlockingReason,
    TaskId, TaskKind, TaskStatus,
};
use modelship_core::v1::ipc::{
    AuthLoginParams, AuthLogoutParams, EmptyParams, ExactModelParams, ExactRetryParams,
    ExactTaskParams, IdListParams, IpcMethod, IpcResult, MAX_PAGE_SIZE, PageParams,
    PeerAliasParams, PeerSetUrlParams, PeerShowParams, PushSubmitParams, RemotePullSubmitParams,
    RemoteQueryParams, RemoveCommitRequest, RemoveGroup, RemovePlanPage, RemovePlanRequest,
    ResolveAction, ResolveParams, ServerKeyRotateParams, ServerStartParams, TaskDeleteParams,
};
use modelship_core::v1::request::{
    AuthLoginRequest, CliRequest, CommandRequest, ListRequest, ModelListFromRequest, OutputMode,
    PushRequest, RemoteModelListRequest, RemoteModelShowRequest, RemotePullRequest, RemoveRequest,
    TargetQuery, TargetQueryMode, TaskDeleteRequest, TaskListRequest, TaskListState, nfkc_casefold,
};
use serde::Serialize;
use serde_json::json;
use time::format_description::well_known::Rfc3339;
use time::{OffsetDateTime, UtcOffset, format_description};

use super::client::{ClientError, CursorTracker, V1Client, WatchUpdate};
use super::{ParseError, ParseOutcome, parse_from, parse_meta_from};

const BAR_WIDTH: usize = 28;
const STORING_INTERVAL: Duration = Duration::from_millis(100);
const STORING_FRAMES: [char; 10] = ['⠋', '⠙', '⠹', '⠸', '⠼', '⠴', '⠦', '⠧', '⠇', '⠏'];
const BROKEN_PIPE_DETAIL: &str = "_modelship_broken_pipe";
const INTERRUPTED_DETAIL: &str = "_modelship_interrupted";
const SELECTION_PAGE_SIZE: usize = 20;
const REMOTE_JSON_LIST_DEFAULT_LIMIT: u16 = 100;

#[derive(Debug)]
enum HumanErrorContext {
    TaskDelete {
        task_id: TaskId,
        blocking_reasons: Vec<TaskDeleteBlockingReason>,
    },
}

#[derive(Debug)]
struct RunError {
    error: CliError,
    human_context: Option<HumanErrorContext>,
}

impl RunError {
    fn task_delete(
        error: CliError,
        task_id: TaskId,
        blocking_reasons: Vec<TaskDeleteBlockingReason>,
    ) -> Self {
        Self {
            error,
            human_context: Some(HumanErrorContext::TaskDelete {
                task_id,
                blocking_reasons,
            }),
        }
    }
}

impl From<CliError> for RunError {
    fn from(error: CliError) -> Self {
        Self {
            error,
            human_context: None,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct StreamStyles {
    stdout_color: bool,
    stderr_color: bool,
}

impl StreamStyles {
    const fn new(stdout_tty: bool, stderr_tty: bool, no_color: bool) -> Self {
        Self {
            stdout_color: stdout_tty && !no_color,
            stderr_color: stderr_tty && !no_color,
        }
    }

    fn detect() -> Self {
        Self::new(
            io::stdout().is_terminal(),
            io::stderr().is_terminal(),
            env::var_os("NO_COLOR").is_some(),
        )
    }
}

struct PromptInterruptGuard {
    active: Arc<AtomicBool>,
    signal_id: signal_hook::SigId,
}

impl PromptInterruptGuard {
    fn install() -> Result<Self, CliError> {
        let active = Arc::new(AtomicBool::new(true));
        let signal_id = signal_hook::flag::register_conditional_shutdown(
            signal_hook::consts::SIGINT,
            130,
            Arc::clone(&active),
        )
        .map_err(|error| io_error("install prompt interrupt handler", &error))?;
        Ok(Self { active, signal_id })
    }
}

impl Drop for PromptInterruptGuard {
    fn drop(&mut self) {
        self.active.store(false, Ordering::SeqCst);
        let _ = signal_hook::low_level::unregister(self.signal_id);
    }
}

/// Runs one v1 invocation and maps stable error codes to shell exit status.
pub async fn run_cli() -> ExitCode {
    let arguments = env::args_os().collect::<Vec<_>>();
    let json_requested = raw_json_requested(&arguments);
    match parse_meta_from(arguments.clone()) {
        Ok(Some(meta)) => {
            return match write_stdout(&meta.text) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) if error.kind() == io::ErrorKind::BrokenPipe => ExitCode::SUCCESS,
                Err(_) => ExitCode::from(ErrorCode::InternalError.shell_exit_code()),
            };
        }
        Ok(None) => {}
        Err(error) => {
            let _ = print_error(&error_to_cli(&error), None, json_requested);
            return ExitCode::from(error.exit_code());
        }
    }
    let cwd = match env::current_dir() {
        Ok(path) => path,
        Err(error) => {
            let error = CliError {
                code: ErrorCode::InvalidArgument,
                message: format!("cannot read current directory: {error}"),
                retryable: false,
                action: None,
                details: BTreeMap::new(),
            };
            let _ = print_error(&error, None, json_requested);
            return ExitCode::from(ErrorCode::InvalidArgument.shell_exit_code());
        }
    };
    let parsed = match parse_from(arguments, &cwd) {
        Ok(value) => value,
        Err(error) => {
            let _ = print_error(&error_to_cli(&error), None, json_requested);
            return ExitCode::from(error.exit_code());
        }
    };
    match parsed {
        ParseOutcome::Meta(_) => unreachable!("meta output is handled before cwd discovery"),
        ParseOutcome::Request(request) => {
            let json = matches!(request.output, OutputMode::Json);
            match run_request(request).await {
                Ok(code) => code,
                Err(error) if is_broken_pipe(&error.error) => ExitCode::SUCCESS,
                Err(error) if is_interrupted(&error.error) => ExitCode::from(130),
                Err(error) => {
                    let _ = print_error(&error.error, error.human_context.as_ref(), json);
                    ExitCode::from(error.error.code.shell_exit_code())
                }
            }
        }
    }
}

fn raw_json_requested(arguments: &[OsString]) -> bool {
    arguments
        .iter()
        .skip(1)
        .take_while(|argument| argument.as_os_str() != "--")
        .any(|argument| argument.as_os_str() == "--json")
}

#[allow(clippy::too_many_lines)]
async fn run_request(request: CliRequest) -> Result<ExitCode, RunError> {
    let store = ConfigStore::discover().map_err(|error| config_error(&error))?;
    let json = matches!(request.output, OutputMode::Json);
    let interactive =
        io::stdin().is_terminal() && io::stderr().is_terminal() && env::var_os("CI").is_none();
    let progress_tty = io::stderr().is_terminal();
    let styles = StreamStyles::detect();
    let mut emitter = Emitter::new(json, progress_tty, styles);

    if matches!(&request.command, CommandRequest::ServerKeyShow)
        && (!io::stdin().is_terminal()
            || !io::stdout().is_terminal()
            || !io::stderr().is_terminal()
            || env::var_os("CI").is_some())
    {
        return Err(input_error(
            "`server key show` requires attached stdin, stdout, and stderr terminals",
        )
        .into());
    }

    if let CommandRequest::Config(config) = request.command {
        let client = V1Client::discover(store.home().to_path_buf()).map_err(client_error)?;
        let document = result_document(
            client
                .request(IpcMethod::ConfigApply(config.update))
                .await
                .map_err(client_error)?,
        )?;
        if !json && let OutputDocument::Config(envelope) = &document {
            for source in &envelope.data.sources {
                if source.starts_with("node_") {
                    let peer = result_document(
                        client
                            .request(IpcMethod::PeerShow(PeerShowParams {
                                remote: source.clone(),
                            }))
                            .await
                            .map_err(client_error)?,
                    )?;
                    if let OutputDocument::RemoteInfo(envelope) = peer {
                        emitter.ids.source_labels.insert(
                            source.clone(),
                            envelope.data.alias.unwrap_or_else(|| source.clone()),
                        );
                    }
                }
            }
        }
        emitter.emit(&document)?;
        return Ok(ExitCode::SUCCESS);
    }

    let client = V1Client::discover(store.home().to_path_buf()).map_err(client_error)?;
    if !json
        && !matches!(
            &request.command,
            CommandRequest::ServerStart(_)
                | CommandRequest::ServerStop
                | CommandRequest::ServerStatus
                | CommandRequest::ServerKeyShow
                | CommandRequest::ServerKeyRotate(_)
        )
    {
        emitter.ids = fetch_registry_ids(&client).await?;
    }
    match request.command {
        CommandRequest::Overview => {
            let overview = fetch_overview(&client).await?;
            emitter.emit(&overview)?;
            Ok(ExitCode::SUCCESS)
        }
        CommandRequest::Pull(pull) => {
            let result = client
                .request(IpcMethod::PullSubmit(pull.clone()))
                .await
                .map_err(client_error)?;
            handle_pull_submission(&client, &mut emitter, result, pull.background).await
        }
        CommandRequest::RemotePull(pull) => {
            let result = submit_remote_pull(&client, &store, &pull).await?;
            handle_pull_submission(&client, &mut emitter, result, pull.background).await
        }
        CommandRequest::Push(push) => {
            submit_push(&client, &mut emitter, push, interactive && !json).await
        }
        CommandRequest::Import(import) => {
            let result = client
                .request(IpcMethod::ImportSubmit(import.clone()))
                .await
                .map_err(client_error)?;
            let documents = result_documents(result)?;
            let mut task_targets = Vec::new();
            for document in documents {
                if let OutputDocument::ImportSubmitted(envelope) = &document {
                    task_targets
                        .extend(envelope.data.items.iter().map(|item| item.task_id.clone()));
                }
                if matches!(document, OutputDocument::ImportPlan(_)) && !json {
                    emitter.emit_stderr(&document)?;
                } else {
                    emitter.emit(&document)?;
                }
            }
            if import.background {
                return Ok(ExitCode::SUCCESS);
            }
            observe_tasks(
                &client,
                &mut emitter,
                task_targets,
                ObservationMode::Attached,
            )
            .await
            .map_err(RunError::from)
        }
        CommandRequest::TaskWatch(request) => {
            let Some(candidate) = resolve_for_action(
                &client,
                &request.query,
                ResolveAction::TaskWatch,
                interactive && !json,
                &emitter.ids,
                &mut emitter.time,
                ResolutionOptions::default(),
            )
            .await?
            else {
                return Ok(ExitCode::SUCCESS);
            };
            let task_id = candidate_task_id(&candidate)?;
            observe_one(&client, &mut emitter, task_id, ObservationMode::Standalone)
                .await
                .map_err(RunError::from)
        }
        CommandRequest::TaskRetry(retry) => {
            let options = ResolutionOptions {
                json,
                fresh: retry.fresh,
                background: retry.background,
                ..ResolutionOptions::default()
            };
            let Some(candidate) = resolve_for_action(
                &client,
                &retry.query,
                ResolveAction::TaskRetry,
                interactive && !json,
                &emitter.ids,
                &mut emitter.time,
                options,
            )
            .await?
            else {
                return Ok(ExitCode::SUCCESS);
            };
            let parent_task_id = candidate_task_id(&candidate)?;
            let result = client
                .request(IpcMethod::TaskRetry(ExactRetryParams {
                    task_id: parent_task_id.clone(),
                    fresh: retry.fresh,
                    background: retry.background,
                }))
                .await
                .map_err(client_error)?;
            let documents = result_documents(result)?;
            let mut task_targets = Vec::new();
            for document in documents {
                if let OutputDocument::TaskSubmitted(envelope) = &document {
                    let task_id = envelope.data.task.task_id.clone();
                    task_targets.push(task_id.clone());
                    if !json {
                        emitter.set_retry_of(Some(parent_task_id.clone()));
                    }
                }
                emitter.emit(&document)?;
                emitter.set_retry_of(None);
            }
            if retry.background {
                return Ok(ExitCode::SUCCESS);
            }
            observe_tasks(
                &client,
                &mut emitter,
                task_targets,
                ObservationMode::Attached,
            )
            .await
            .map_err(RunError::from)
        }
        CommandRequest::Remove(remove) => {
            remove_models(&client, &mut emitter, remove, interactive && !json, json)
                .await
                .map_err(RunError::from)
        }
        CommandRequest::List(list) => list_models(&client, &mut emitter, list)
            .await
            .map_err(RunError::from),
        CommandRequest::ModelListFrom(request) => list_models_from(&client, &mut emitter, request)
            .await
            .map_err(RunError::from),
        CommandRequest::RemoteModelList(request) => {
            list_remote_models(&client, &mut emitter, request)
                .await
                .map_err(RunError::from)
        }
        CommandRequest::RemoteModelShow(request) => {
            show_remote_model(&client, &mut emitter, request)
                .await
                .map_err(RunError::from)
        }
        CommandRequest::Show(show) => {
            let Some(candidate) = resolve_for_action(
                &client,
                &show.query,
                ResolveAction::Show,
                interactive && !json,
                &emitter.ids,
                &mut emitter.time,
                ResolutionOptions {
                    json,
                    ..ResolutionOptions::default()
                },
            )
            .await?
            else {
                return Ok(ExitCode::SUCCESS);
            };
            let method = match candidate.resource_type {
                CandidateResourceType::Model => IpcMethod::ModelShow(ExactModelParams {
                    model_id: candidate_model_id(&candidate)?,
                }),
                CandidateResourceType::Task => IpcMethod::TaskShow(ExactTaskParams {
                    task_id: candidate_task_id(&candidate)?,
                }),
            };
            unary(&client, &mut emitter, method)
                .await
                .map_err(RunError::from)
        }
        CommandRequest::TaskList(list) => list_tasks(&client, &mut emitter, list)
            .await
            .map_err(RunError::from),
        CommandRequest::TaskCancel(target) => {
            let Some(candidate) = resolve_for_action(
                &client,
                &target.query,
                ResolveAction::TaskCancel,
                interactive && !json,
                &emitter.ids,
                &mut emitter.time,
                ResolutionOptions {
                    json,
                    ..ResolutionOptions::default()
                },
            )
            .await?
            else {
                return Ok(ExitCode::SUCCESS);
            };
            unary(
                &client,
                &mut emitter,
                IpcMethod::TaskCancel(ExactTaskParams {
                    task_id: candidate_task_id(&candidate)?,
                }),
            )
            .await
            .map_err(RunError::from)
        }
        CommandRequest::TaskDelete(request) => {
            delete_task(&client, &mut emitter, request, interactive && !json, json).await
        }
        CommandRequest::ServerStart(request) => {
            let foreground = request.foreground;
            let bootstrap_key = match (request.bootstrap_key, request.bootstrap_key_file.as_ref()) {
                (Some(value), None) => Some(value),
                (None, Some(path)) => Some(read_bootstrap_key(path)?),
                (None, None) => None,
                (Some(_), Some(_)) => {
                    return Err(input_error("--key and --key-file are mutually exclusive").into());
                }
            };
            let method = IpcMethod::ServerStart(ServerStartParams {
                host: request.host,
                port: request.port,
                foreground,
                bootstrap_key,
                tls_cert: request.tls_cert,
                tls_key: request.tls_key,
            });
            if foreground {
                let (result, lease) = client
                    .foreground_request(method)
                    .await
                    .map_err(client_error)?;
                emitter.emit(&result_document(result)?)?;
                lease.wait().await.map_err(client_error)?;
                Ok(ExitCode::SUCCESS)
            } else {
                unary(&client, &mut emitter, method)
                    .await
                    .map_err(RunError::from)
            }
        }
        CommandRequest::ServerStop => unary(
            &client,
            &mut emitter,
            IpcMethod::ServerStop(EmptyParams::default()),
        )
        .await
        .map_err(RunError::from),
        CommandRequest::ServerStatus => unary(
            &client,
            &mut emitter,
            IpcMethod::ServerStatus(EmptyParams::default()),
        )
        .await
        .map_err(RunError::from),
        CommandRequest::ServerKeyShow => {
            let result = client
                .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
                .await
                .map_err(client_error)?;
            let IpcResult::Secret(secret) = result else {
                return Err(protocol_error("server.key.show returned an unexpected result").into());
            };
            write_stdout(&format!("{}\n", secret.value))
                .map_err(|error| io_error("write bootstrap key", &error))?;
            Ok(ExitCode::SUCCESS)
        }
        CommandRequest::ServerKeyRotate(request) => {
            let bootstrap_key = request
                .bootstrap_key_file
                .as_ref()
                .map(read_bootstrap_key)
                .transpose()?;
            unary(
                &client,
                &mut emitter,
                IpcMethod::ServerKeyRotate(ServerKeyRotateParams { bootstrap_key }),
            )
            .await
            .map_err(RunError::from)
        }
        CommandRequest::AuthLogin(request) => {
            let bootstrap_key = login_bootstrap_key(&request, interactive, json)?;
            let mut params = AuthLoginParams {
                remote: request.remote,
                alias: request.alias,
                bootstrap_key,
                fingerprint: request.fingerprint,
                ca_file: request.ca_file,
            };
            let result = request_with_trust_prompt(
                &client,
                IpcMethod::AuthLogin(params.clone()),
                interactive && !json,
                params.fingerprint.is_none() && params.ca_file.is_none(),
            )
            .await;
            let result = match result {
                Ok(result) => result,
                Err(TrustPromptRetry::Retry(fingerprint)) => {
                    params.fingerprint = Some(fingerprint);
                    client
                        .request(IpcMethod::AuthLogin(params))
                        .await
                        .map_err(client_error)?
                }
                Err(TrustPromptRetry::Error(error)) => return Err(error.into()),
            };
            emitter.emit(&result_document(result)?)?;
            Ok(ExitCode::SUCCESS)
        }
        CommandRequest::AuthLogout(request) => {
            let document = result_document(
                client
                    .request(IpcMethod::AuthLogout(AuthLogoutParams {
                        remote: request.remote,
                        all: request.all,
                    }))
                    .await
                    .map_err(client_error)?,
            )?;
            let pending = matches!(
                &document,
                OutputDocument::LogoutResult(envelope)
                    if envelope
                        .data
                        .items
                        .iter()
                        .any(|item| item.result == LogoutItemResult::Pending)
            );
            emitter.emit(&document)?;
            Ok(if pending {
                ExitCode::from(1)
            } else {
                ExitCode::SUCCESS
            })
        }
        CommandRequest::RemoteList(request) => unary(
            &client,
            &mut emitter,
            IpcMethod::PeersList(PageParams {
                cursor: request.cursor,
                limit: request.limit,
            }),
        )
        .await
        .map_err(RunError::from),
        CommandRequest::RemoteShow(request) => unary(
            &client,
            &mut emitter,
            IpcMethod::PeerShow(PeerShowParams {
                remote: request.remote,
            }),
        )
        .await
        .map_err(RunError::from),
        CommandRequest::RemoteAlias(request) => unary(
            &client,
            &mut emitter,
            IpcMethod::PeerAlias(PeerAliasParams {
                remote: request.remote,
                alias: request.alias,
            }),
        )
        .await
        .map_err(RunError::from),
        CommandRequest::RemoteSetUrl(request) => {
            let mut params = PeerSetUrlParams {
                remote: request.remote,
                url: request.url,
                fingerprint: request.fingerprint,
                ca_file: request.ca_file,
            };
            let result = request_with_trust_prompt(
                &client,
                IpcMethod::PeerSetUrl(params.clone()),
                interactive && !json,
                params.fingerprint.is_none() && params.ca_file.is_none(),
            )
            .await;
            let result = match result {
                Ok(result) => result,
                Err(TrustPromptRetry::Retry(fingerprint)) => {
                    params.fingerprint = Some(fingerprint);
                    client
                        .request(IpcMethod::PeerSetUrl(params))
                        .await
                        .map_err(client_error)?
                }
                Err(TrustPromptRetry::Error(error)) => return Err(error.into()),
            };
            emitter.emit(&result_document(result)?)?;
            Ok(ExitCode::SUCCESS)
        }
        CommandRequest::Config(_) => unreachable!("configuration handled above"),
    }
}

async fn unary(
    client: &V1Client,
    emitter: &mut Emitter,
    method: IpcMethod,
) -> Result<ExitCode, CliError> {
    let result = client.request(method).await.map_err(client_error)?;
    let document = result_document(result)?;
    emitter.emit(&document)?;
    Ok(ExitCode::SUCCESS)
}

enum TrustPromptRetry {
    Retry(String),
    Error(CliError),
}

async fn request_with_trust_prompt(
    client: &V1Client,
    method: IpcMethod,
    interactive: bool,
    may_prompt: bool,
) -> Result<IpcResult, TrustPromptRetry> {
    match client.request(method).await {
        Ok(result) => Ok(result),
        Err(error) => {
            let error = client_error(error);
            if error.code != ErrorCode::TlsTrustRequired || !interactive || !may_prompt {
                return Err(TrustPromptRetry::Error(error));
            }
            let Some(fingerprint) = error
                .details
                .get("tls_spki_sha256")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
            else {
                return Err(TrustPromptRetry::Error(protocol_error(
                    "TLS trust prompt did not include the peer SPKI fingerprint",
                )));
            };
            let endpoint = error
                .details
                .get("endpoint")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("the remote endpoint");
            write_stderr(&format!(
                "TLS SPKI SHA-256 for {endpoint}:\n{fingerprint}\nTrust this fingerprint? [y/N] "
            ))
            .map_err(|io| TrustPromptRetry::Error(io_error("write TLS trust prompt", &io)))?;
            let answer = Term::stderr()
                .read_line()
                .map_err(|io| TrustPromptRetry::Error(io_error("read TLS trust prompt", &io)))?;
            if matches!(answer.trim(), "y" | "Y" | "yes" | "YES" | "Yes") {
                Err(TrustPromptRetry::Retry(fingerprint))
            } else {
                Err(TrustPromptRetry::Error(error))
            }
        }
    }
}

fn login_bootstrap_key(
    request: &AuthLoginRequest,
    interactive: bool,
    json: bool,
) -> Result<String, CliError> {
    let value = if let Some(path) = request.bootstrap_key_file.as_ref() {
        read_bootstrap_key(path)?
    } else if request.bootstrap_key_stdin {
        let mut value = String::new();
        io::stdin()
            .lock()
            .read_line(&mut value)
            .map_err(|error| io_error("read bootstrap key from stdin", &error))?;
        trim_secret_line(&value)?
    } else if interactive && !json {
        write_stderr("Bootstrap key: ")
            .map_err(|error| io_error("write bootstrap key prompt", &error))?;
        let value = Term::stderr()
            .read_secure_line()
            .map_err(|error| io_error("read bootstrap key", &error))?;
        trim_secret_line(&value)?
    } else {
        return Err(input_error(
            "non-interactive login requires --key-file or --key-stdin",
        ));
    };
    if value.len() > 1024 {
        return Err(input_error("bootstrap key exceeds 1024 bytes"));
    }
    Ok(value)
}

fn trim_secret_line(value: &str) -> Result<String, CliError> {
    let value = value
        .strip_suffix("\r\n")
        .or_else(|| value.strip_suffix('\n'))
        .unwrap_or(value);
    if value.is_empty() || value.contains(['\r', '\n']) {
        return Err(input_error(
            "bootstrap key input must contain exactly one non-empty key line",
        ));
    }
    Ok(value.to_owned())
}

#[derive(Debug, Clone, Copy, Default)]
#[allow(clippy::struct_excessive_bools)]
struct ResolutionOptions {
    json: bool,
    yes: bool,
    dry_run: bool,
    fresh: bool,
    background: bool,
}

async fn resolve_for_action(
    client: &V1Client,
    query: &TargetQuery,
    action: ResolveAction,
    interactive: bool,
    ids: &DisplayIds,
    time: &mut LocalTimeFormatter,
    options: ResolutionOptions,
) -> Result<Option<Candidate>, CliError> {
    let candidates = match collect_candidates(client, query, action).await {
        Ok(candidates) => candidates,
        Err(mut error) => {
            preserve_resolution_options(&mut error, action, options);
            return Err(error);
        }
    };
    match candidates.as_slice() {
        [candidate] => Ok(Some(candidate.clone())),
        [] => Err(protocol_error("target resolution returned no candidates")),
        _ if interactive => select_candidate(query, action, &candidates, ids, time),
        _ => Err(ambiguity_error(query, action, &candidates, options)),
    }
}

fn preserve_resolution_options(
    error: &mut CliError,
    action: ResolveAction,
    options: ResolutionOptions,
) {
    if error.code != ErrorCode::TargetAmbiguous {
        return;
    }
    let Some(candidates) = error
        .details
        .get("candidates")
        .cloned()
        .and_then(|value| serde_json::from_value::<Vec<Candidate>>(value).ok())
    else {
        return;
    };
    let alternatives = candidates
        .iter()
        .map(|candidate| exact_action_command(action, candidate, options))
        .collect::<Vec<_>>();
    error
        .details
        .insert("alternative_actions".to_owned(), json!(alternatives));
}

async fn collect_candidates(
    client: &V1Client,
    query: &TargetQuery,
    action: ResolveAction,
) -> Result<Vec<Candidate>, CliError> {
    match collect_candidate_attempt(client, query, action).await {
        Err(error) if error.code == ErrorCode::StateConflict => {
            collect_candidate_attempt(client, query, action).await
        }
        result => result,
    }
}

async fn collect_candidate_attempt(
    client: &V1Client,
    query: &TargetQuery,
    action: ResolveAction,
) -> Result<Vec<Candidate>, CliError> {
    let mut cursor = None;
    let mut digest = None;
    let mut total_count = None;
    let mut tracker = CursorTracker::default();
    let mut items = Vec::new();
    loop {
        let result = client
            .request(IpcMethod::TargetsResolve(ResolveParams {
                query: query.clone(),
                action,
                cursor: cursor.clone(),
                limit: MAX_PAGE_SIZE,
                expected_set_digest: digest.clone(),
            }))
            .await
            .map_err(client_error)?;
        let IpcResult::Candidates(page) = result else {
            return Err(protocol_error(
                "targets.resolve returned an unexpected result",
            ));
        };
        if digest
            .as_ref()
            .is_some_and(|value| value != &page.set_digest)
            || total_count.is_some_and(|count| count != page.total_count)
        {
            return Err(protocol_error(
                "targets.resolve changed digest or count within one page sequence",
            ));
        }
        digest.get_or_insert(page.set_digest.clone());
        total_count.get_or_insert(page.total_count);
        tracker
            .observe(cursor.as_deref(), page.next_cursor.as_deref())
            .map_err(client_error)?;
        items.extend(page.items);
        let Some(next) = page.next_cursor else {
            if Some(items.len()) != total_count {
                return Err(protocol_error(
                    "targets.resolve total count does not match collected items",
                ));
            }
            return Ok(items);
        };
        cursor = Some(next);
    }
}

async fn resolve_remove_group(
    client: &V1Client,
    query: &TargetQuery,
    interactive: bool,
    json: bool,
) -> Result<Option<RemoveGroup>, CliError> {
    let groups = collect_remove_groups(client, query).await?;
    match groups.as_slice() {
        [group] => Ok(Some(group.clone())),
        [] => Err(protocol_error(
            "remove group resolution returned no source groups",
        )),
        _ if interactive => select_remove_group(query, &groups),
        _ => Err(remove_group_ambiguity_error(query, &groups, json)),
    }
}

async fn collect_remove_groups(
    client: &V1Client,
    query: &TargetQuery,
) -> Result<Vec<RemoveGroup>, CliError> {
    match collect_remove_group_attempt(client, query).await {
        Err(error) if error.code == ErrorCode::StateConflict => {
            collect_remove_group_attempt(client, query).await
        }
        result => result,
    }
}

async fn collect_remove_group_attempt(
    client: &V1Client,
    query: &TargetQuery,
) -> Result<Vec<RemoveGroup>, CliError> {
    let mut cursor = None;
    let mut digest = None;
    let mut total_count = None;
    let mut tracker = CursorTracker::default();
    let mut items = Vec::new();
    loop {
        let result = client
            .request(IpcMethod::TargetsResolve(ResolveParams {
                query: query.clone(),
                action: ResolveAction::RemoveGroup,
                cursor: cursor.clone(),
                limit: MAX_PAGE_SIZE,
                expected_set_digest: digest.clone(),
            }))
            .await
            .map_err(client_error)?;
        let IpcResult::RemoveGroups(page) = result else {
            return Err(protocol_error(
                "remove group resolution returned an unexpected result",
            ));
        };
        if digest
            .as_ref()
            .is_some_and(|value| value != &page.set_digest)
            || total_count.is_some_and(|count| count != page.total_count)
        {
            return Err(protocol_error(
                "remove group resolution changed digest or count within one page sequence",
            ));
        }
        digest.get_or_insert(page.set_digest.clone());
        total_count.get_or_insert(page.total_count);
        tracker
            .observe(cursor.as_deref(), page.next_cursor.as_deref())
            .map_err(client_error)?;
        items.extend(page.items);
        let Some(next) = page.next_cursor else {
            if Some(items.len()) != total_count {
                return Err(protocol_error(
                    "remove group total count does not match collected items",
                ));
            }
            return Ok(items);
        };
        cursor = Some(next);
    }
}

fn select_remove_group(
    query: &TargetQuery,
    groups: &[RemoveGroup],
) -> Result<Option<RemoveGroup>, CliError> {
    let _interrupt = PromptInterruptGuard::install()?;
    let stdin = io::stdin();
    let stderr = io::stderr();
    select_remove_group_from(
        &mut stdin.lock(),
        &mut stderr.lock(),
        query.selector_text(),
        groups,
    )
}

fn select_remove_group_from<R: BufRead, W: Write>(
    reader: &mut R,
    writer: &mut W,
    selector: &str,
    groups: &[RemoveGroup],
) -> Result<Option<RemoveGroup>, CliError> {
    match groups {
        [] => return Err(protocol_error("source group selector received no groups")),
        [group] => return Ok(Some(group.clone())),
        _ => {}
    }
    writeln!(
        writer,
        "Multiple source groups match \"{selector}\" for remove:"
    )
    .map_err(|error| io_error("write source group selector", &error))?;
    let page_count = groups.len().div_ceil(SELECTION_PAGE_SIZE);
    let mut page_index = 0;
    loop {
        let start = page_index * SELECTION_PAGE_SIZE;
        let end = (start + SELECTION_PAGE_SIZE).min(groups.len());
        writeln!(
            writer,
            "\n{}",
            format_remove_group_table(&groups[start..end], start + 1)
        )
        .map_err(|error| io_error("write source group table", &error))?;
        loop {
            if page_count == 1 {
                write!(writer, "\nSelect [1-{}] or q to cancel: ", groups.len())
            } else {
                write!(
                    writer,
                    "\nSelect [{}-{}], n for next, p for previous, or q to cancel: ",
                    start + 1,
                    end
                )
            }
            .map_err(|error| io_error("write source group selector prompt", &error))?;
            writer
                .flush()
                .map_err(|error| io_error("flush source group selector prompt", &error))?;
            let mut input = String::new();
            match reader.read_line(&mut input) {
                Ok(0) => {
                    writeln!(writer, "Canceled.")
                        .map_err(|error| io_error("write source group cancellation", &error))?;
                    return Ok(None);
                }
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {
                    return Err(interrupted_error());
                }
                Err(error) => return Err(io_error("read source group selection", &error)),
            }
            let value = input.trim();
            if value.eq_ignore_ascii_case("q") {
                writeln!(writer, "Canceled.")
                    .map_err(|error| io_error("write source group cancellation", &error))?;
                return Ok(None);
            }
            if value.eq_ignore_ascii_case("n") {
                if page_index + 1 < page_count {
                    page_index += 1;
                    break;
                }
                writeln!(writer, "Already on the last page.")
                    .map_err(|error| io_error("write source group selector error", &error))?;
                continue;
            }
            if value.eq_ignore_ascii_case("p") {
                if page_index > 0 {
                    page_index -= 1;
                    break;
                }
                writeln!(writer, "Already on the first page.")
                    .map_err(|error| io_error("write source group selector error", &error))?;
                continue;
            }
            if value.is_empty() {
                continue;
            }
            if let Ok(number) = value.parse::<usize>()
                && (start + 1..=end).contains(&number)
            {
                return Ok(Some(groups[number - 1].clone()));
            }
            writeln!(writer, "Enter a displayed number or q to cancel.")
                .map_err(|error| io_error("write source group selector error", &error))?;
        }
    }
}

fn format_remove_group_table(groups: &[RemoveGroup], first_number: usize) -> String {
    let rows = groups
        .iter()
        .enumerate()
        .map(|(offset, group)| {
            vec![
                (first_number + offset).to_string(),
                group.source.to_string(),
                group.name.clone(),
                group.registration_count.to_string(),
                group.ready_count.to_string(),
                group.removed_count.to_string(),
                format_bytes(group.total_size_bytes),
            ]
        })
        .collect::<Vec<_>>();
    format_table(
        &[
            "#",
            "SOURCE",
            "NAME",
            "REGISTRATIONS",
            "READY",
            "REMOVED",
            "TOTAL SIZE",
        ],
        &rows,
    )
}

fn remove_group_ambiguity_error(
    query: &TargetQuery,
    groups: &[RemoveGroup],
    json: bool,
) -> CliError {
    let alternatives = groups
        .iter()
        .map(|group| remove_confirmation_command(&group.query, true, json))
        .collect::<Vec<_>>();
    let mut details = BTreeMap::new();
    details.insert("selector".to_owned(), json!(query.selector_text()));
    details.insert("action".to_owned(), json!("remove_group"));
    details.insert("candidate_count".to_owned(), json!(groups.len()));
    details.insert("groups".to_owned(), json!(groups));
    details.insert("alternative_actions".to_owned(), json!(alternatives));
    CliError {
        code: ErrorCode::TargetAmbiguous,
        message: "target matched more than one removable source group".to_owned(),
        retryable: false,
        action: Some(discovery_command(query, ResolveAction::RemoveGroup)),
        details,
    }
}

fn select_candidate(
    query: &TargetQuery,
    action: ResolveAction,
    candidates: &[Candidate],
    ids: &DisplayIds,
    time: &mut LocalTimeFormatter,
) -> Result<Option<Candidate>, CliError> {
    let _interrupt = PromptInterruptGuard::install()?;
    let stdin = io::stdin();
    let stderr = io::stderr();
    select_candidate_from(
        &mut stdin.lock(),
        &mut stderr.lock(),
        query.selector_text(),
        action,
        candidates,
        ids,
        time,
    )
}

fn select_candidate_from<R: BufRead, W: Write>(
    reader: &mut R,
    writer: &mut W,
    selector: &str,
    action: ResolveAction,
    candidates: &[Candidate],
    ids: &DisplayIds,
    time: &mut LocalTimeFormatter,
) -> Result<Option<Candidate>, CliError> {
    match candidates {
        [] => return Err(protocol_error("target selector received no candidates")),
        [candidate] => return Ok(Some(candidate.clone())),
        _ => {}
    }
    writeln!(
        writer,
        "Multiple targets match \"{selector}\" for {}:",
        action_name(action)
    )
    .map_err(|error| io_error("write target selector", &error))?;
    let page_count = candidates.len().div_ceil(SELECTION_PAGE_SIZE);
    let mut page_index = 0;
    loop {
        let start = page_index * SELECTION_PAGE_SIZE;
        let end = (start + SELECTION_PAGE_SIZE).min(candidates.len());
        writeln!(
            writer,
            "\n{}",
            format_candidate_table(action, &candidates[start..end], start + 1, Some(ids), time,)
        )
        .map_err(|error| io_error("write target candidate table", &error))?;
        time.write_warning(writer)?;
        loop {
            if page_count == 1 {
                write!(writer, "\nSelect [1-{}] or q to cancel: ", candidates.len())
            } else {
                write!(
                    writer,
                    "\nSelect [{}-{}], n for next, p for previous, or q to cancel: ",
                    start + 1,
                    end
                )
            }
            .map_err(|error| io_error("write target selector prompt", &error))?;
            writer
                .flush()
                .map_err(|error| io_error("flush target selector prompt", &error))?;
            let mut input = String::new();
            match reader.read_line(&mut input) {
                Ok(0) => {
                    writeln!(writer, "Canceled.")
                        .map_err(|error| io_error("write target cancellation", &error))?;
                    return Ok(None);
                }
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {
                    return Err(interrupted_error());
                }
                Err(error) => return Err(io_error("read target selection", &error)),
            }
            let value = input.trim();
            if value.eq_ignore_ascii_case("q") {
                writeln!(writer, "Canceled.")
                    .map_err(|error| io_error("write target cancellation", &error))?;
                return Ok(None);
            }
            if value.eq_ignore_ascii_case("n") {
                if page_index + 1 < page_count {
                    page_index += 1;
                    break;
                }
                writeln!(writer, "Already on the last page.")
                    .map_err(|error| io_error("write selector error", &error))?;
                continue;
            }
            if value.eq_ignore_ascii_case("p") {
                if page_index > 0 {
                    page_index -= 1;
                    break;
                }
                writeln!(writer, "Already on the first page.")
                    .map_err(|error| io_error("write selector error", &error))?;
                continue;
            }
            if value.is_empty() {
                continue;
            }
            if let Ok(number) = value.parse::<usize>()
                && (start + 1..=end).contains(&number)
            {
                return Ok(Some(candidates[number - 1].clone()));
            }
            writeln!(writer, "Enter a displayed number or q to cancel.")
                .map_err(|error| io_error("write selector error", &error))?;
        }
    }
}

fn format_candidate_table(
    action: ResolveAction,
    candidates: &[Candidate],
    first_number: usize,
    ids: Option<&DisplayIds>,
    time: &mut LocalTimeFormatter,
) -> String {
    let model_count = candidates
        .iter()
        .take_while(|candidate| candidate.resource_type == CandidateResourceType::Model)
        .count();
    if model_count > 0 && model_count < candidates.len() {
        let models =
            format_candidate_table(action, &candidates[..model_count], first_number, ids, time);
        let tasks = format_candidate_table(
            action,
            &candidates[model_count..],
            first_number + model_count,
            ids,
            time,
        );
        return format!("Models:\n{models}\n\nTasks:\n{tasks}");
    }
    if candidates
        .iter()
        .all(|candidate| candidate.resource_type == CandidateResourceType::Model)
    {
        let rows = candidates
            .iter()
            .enumerate()
            .map(|(offset, candidate)| {
                vec![
                    (first_number + offset).to_string(),
                    candidate_display_id(action, candidate, ids),
                    candidate.name.clone(),
                    candidate
                        .source
                        .map_or_else(|| "-".to_owned(), |source| source.to_string()),
                    optional(candidate.resolved_revision.as_deref()).to_owned(),
                    enum_name(candidate.state),
                    candidate
                        .size_bytes
                        .map_or_else(|| "-".to_owned(), format_bytes),
                    time.date(&candidate.created_at),
                ]
            })
            .collect::<Vec<_>>();
        return format_table(
            &[
                "#", "MODEL ID", "NAME", "SOURCE", "REVISION", "STATE", "SIZE", "CREATED",
            ],
            &rows,
        );
    }

    let retry = action == ResolveAction::TaskRetry;
    let rows = candidates
        .iter()
        .enumerate()
        .map(|(offset, candidate)| {
            let mut row = vec![
                (first_number + offset).to_string(),
                candidate_display_id(action, candidate, ids),
                candidate
                    .kind
                    .map_or_else(|| "-".to_owned(), |kind| kind.to_string()),
                candidate.name.clone(),
                candidate_origin(candidate),
                enum_name(candidate.state),
            ];
            if retry {
                row.extend([
                    optional(candidate.error_code.as_deref()).to_owned(),
                    optional(candidate.error_message.as_deref()).to_owned(),
                    time.optional_full(candidate.finished_at.as_deref()),
                ]);
            } else {
                row.extend([
                    format_percent(candidate.progress),
                    time.full(&candidate.updated_at),
                ]);
            }
            row
        })
        .collect::<Vec<_>>();
    if retry {
        format_table(
            &[
                "#",
                "TASK ID",
                "KIND",
                "MODEL",
                "ORIGIN",
                "STATE",
                "ERROR CODE",
                "ERROR",
                "FINISHED",
            ],
            &rows,
        )
    } else {
        format_table(
            &[
                "#", "TASK ID", "KIND", "MODEL", "ORIGIN", "STATE", "PROGRESS", "UPDATED",
            ],
            &rows,
        )
    }
}

fn candidate_display_id(
    action: ResolveAction,
    candidate: &Candidate,
    ids: Option<&DisplayIds>,
) -> String {
    if action == ResolveAction::TaskDelete {
        return candidate.exact_target.clone();
    }
    ids.map_or_else(
        || candidate.exact_target.clone(),
        |ids| ids.display(&candidate.exact_target),
    )
}

fn candidate_origin(candidate: &Candidate) -> String {
    match (
        candidate.source,
        candidate.resolved_revision.as_deref(),
        candidate.path.as_ref(),
    ) {
        (Some(ModelSource::Local), _, Some(path)) | (None, None, Some(path)) => path.to_string(),
        (Some(source), Some(revision), _) => format!("{source}@{revision}"),
        (Some(source), None, _) => source.to_string(),
        (None, Some(revision), _) => revision.to_owned(),
        (None, None, None) => "-".to_owned(),
    }
}

fn candidate_model_id(candidate: &Candidate) -> Result<ModelId, CliError> {
    if candidate.resource_type != CandidateResourceType::Model || candidate.task_id.is_some() {
        return Err(protocol_error(
            "model candidate has inconsistent resource identity",
        ));
    }
    let model_id = candidate
        .model_id
        .clone()
        .ok_or_else(|| protocol_error("model candidate has no model ID"))?;
    if candidate.exact_target != model_id.as_str() {
        return Err(protocol_error(
            "model candidate exact target does not match its model ID",
        ));
    }
    Ok(model_id)
}

fn candidate_task_id(candidate: &Candidate) -> Result<TaskId, CliError> {
    if candidate.resource_type != CandidateResourceType::Task {
        return Err(protocol_error(
            "task candidate has inconsistent resource identity",
        ));
    }
    let task_id = candidate
        .task_id
        .clone()
        .ok_or_else(|| protocol_error("task candidate has no task ID"))?;
    if candidate.exact_target != task_id.as_str() {
        return Err(protocol_error(
            "task candidate exact target does not match its task ID",
        ));
    }
    Ok(task_id)
}

fn action_name(action: ResolveAction) -> &'static str {
    match action {
        ResolveAction::Show => "show",
        ResolveAction::Remove => "remove",
        ResolveAction::RemoveGroup => "remove_group",
        ResolveAction::TaskWatch => "task_watch",
        ResolveAction::TaskCancel => "task_cancel",
        ResolveAction::TaskRetry => "task_retry",
        ResolveAction::TaskDelete => "task_delete",
        ResolveAction::List | ResolveAction::TaskList => "list",
    }
}

fn exact_action_command(
    action: ResolveAction,
    candidate: &Candidate,
    options: ResolutionOptions,
) -> String {
    let target = shell_quote(&candidate.exact_target);
    let filter = match candidate.resource_type {
        CandidateResourceType::Model => format!("--model-id {target}"),
        CandidateResourceType::Task => format!("--task-id {target}"),
    };
    let mut command = match action {
        ResolveAction::Show | ResolveAction::List | ResolveAction::TaskList => {
            format!("modelship show {filter}")
        }
        ResolveAction::Remove => format!("modelship remove {filter}"),
        ResolveAction::RemoveGroup => unreachable!("remove groups do not use resource candidates"),
        ResolveAction::TaskWatch => format!("modelship task {filter} --watch"),
        ResolveAction::TaskCancel => format!("modelship task {filter} --cancel"),
        ResolveAction::TaskRetry => format!("modelship task {filter} --retry"),
        ResolveAction::TaskDelete => format!("modelship task {filter} --delete"),
    };
    if options.yes && action == ResolveAction::Remove {
        command.push_str(" --yes");
    }
    if options.yes && action == ResolveAction::TaskDelete {
        command.push_str(" --yes");
    }
    if options.dry_run && action == ResolveAction::TaskDelete {
        command.push_str(" --dry-run");
    }
    if options.fresh && action == ResolveAction::TaskRetry {
        command.push_str(" --fresh");
    }
    if options.background && action == ResolveAction::TaskRetry {
        command.push_str(" --background");
    }
    if options.json {
        command.push_str(" --json");
    }
    command
}

fn discovery_command(query: &TargetQuery, action: ResolveAction) -> String {
    match action {
        ResolveAction::Show | ResolveAction::Remove | ResolveAction::RemoveGroup => {
            let target = match query.mode {
                TargetQueryMode::NameFilter => name_discovery_selector(query, "--name"),
                _ => shell_quote(query.selector_text()),
            };
            format!("modelship list {target}")
        }
        ResolveAction::TaskWatch
        | ResolveAction::TaskCancel
        | ResolveAction::TaskRetry
        | ResolveAction::TaskDelete => {
            let target = match query.mode {
                TargetQueryMode::NameFilter => name_discovery_selector(query, "--name"),
                TargetQueryMode::ModelIdFilter => {
                    format!("--model-id {}", shell_quote(query.selector_text()))
                }
                TargetQueryMode::TaskIdFilter => {
                    format!("--task-id {}", shell_quote(query.selector_text()))
                }
                TargetQueryMode::Universal => shell_quote(query.selector_text()),
            };
            format!("modelship task {target}")
        }
        ResolveAction::List | ResolveAction::TaskList => "modelship list".to_owned(),
    }
}

fn name_discovery_selector(query: &TargetQuery, option: &str) -> String {
    let mut selector = format!("{option} {}", posix_single_quote(query.selector_text()));
    if let Some(source) = query.source_filter {
        write!(selector, " --source {source}").expect("writing to a String cannot fail");
    }
    selector
}

fn shell_quote(value: &str) -> String {
    if !value.is_empty()
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.' | b'/' | b':' | b'@')
        })
    {
        return value.to_owned();
    }
    format!("'{}'", value.replace('\'', "'\\''"))
}

fn posix_single_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

fn ambiguity_error(
    query: &TargetQuery,
    action: ResolveAction,
    candidates: &[Candidate],
    options: ResolutionOptions,
) -> CliError {
    let selector = query.selector_text();
    let alternatives = candidates
        .iter()
        .map(|candidate| exact_action_command(action, candidate, options))
        .collect::<Vec<_>>();
    let mut details = BTreeMap::new();
    details.insert("selector".to_owned(), json!(&selector));
    details.insert("action".to_owned(), json!(action_name(action)));
    details.insert("candidate_count".to_owned(), json!(candidates.len()));
    details.insert("candidates".to_owned(), json!(candidates));
    details.insert("alternative_actions".to_owned(), json!(alternatives));
    CliError {
        code: ErrorCode::TargetAmbiguous,
        message: "target matched more than one eligible resource".to_owned(),
        retryable: false,
        action: Some(discovery_command(query, action)),
        details,
    }
}

fn format_remove_plan(
    plan: &RemovePlanPage,
    all_revisions: bool,
    time: &mut LocalTimeFormatter,
) -> String {
    if !all_revisions && plan.items.len() == 1 {
        let item = &plan.items[0];
        let rows = [
            ("Model ID:", item.model_id.to_string()),
            ("Name:", item.name.clone()),
            ("Source:", item.source.to_string()),
            ("Revision:", item.resolved_revision.clone()),
            (
                "Storage root:",
                item.storage_root
                    .as_ref()
                    .map_or_else(|| "-".to_owned(), ToString::to_string),
            ),
            ("Path:", item.retained_path.to_string()),
            (
                "Size:",
                item.size_bytes.map_or_else(|| "-".to_owned(), format_bytes),
            ),
            ("State:", enum_name(item.state)),
            (
                "Will change:",
                if item.changed { "yes" } else { "no" }.to_owned(),
            ),
            ("Created:", time.full(&item.created_at)),
            ("Updated:", time.full(&item.updated_at)),
        ];
        return format!(
            "Registration to remove:\n\n{}\n\nModel files and task history will be kept.\nNo disk space will be freed.",
            format_fields(&rows)
        );
    }

    let mut output = format!("{} registrations will be removed:", plan.total_count);
    for (index, item) in plan.items.iter().enumerate() {
        let rows = [
            ("Model ID:", item.model_id.to_string()),
            ("Name:", item.name.clone()),
            ("Source:", item.source.to_string()),
            ("Revision:", item.resolved_revision.clone()),
            (
                "Storage root:",
                item.storage_root
                    .as_ref()
                    .map_or_else(|| "-".to_owned(), ToString::to_string),
            ),
            ("Path:", item.retained_path.to_string()),
            (
                "Size:",
                item.size_bytes.map_or_else(|| "-".to_owned(), format_bytes),
            ),
            ("State:", enum_name(item.state)),
            (
                "Will change:",
                if item.changed { "yes" } else { "no" }.to_owned(),
            ),
            ("Created:", time.full(&item.created_at)),
            ("Updated:", time.full(&item.updated_at)),
        ];
        write!(output, "\n\n[{}]\n{}", index + 1, format_fields(&rows))
            .expect("writing to a String cannot fail");
    }
    let total_size = plan
        .items
        .iter()
        .filter_map(|item| item.size_bytes)
        .fold(0_u64, u64::saturating_add);
    write!(
        output,
        "\n\nTotal: {} registrations, {} will change, {} registered\nModel files and task history will be kept.\nNo disk space will be freed.",
        plan.total_count,
        plan.changed_count,
        format_bytes(total_size)
    )
    .expect("writing to a String cannot fail");
    output
}

fn remove_confirmation_command(query: &TargetQuery, all_revisions: bool, json: bool) -> String {
    let selector = match query.mode {
        TargetQueryMode::Universal => shell_quote(query.selector_text()),
        TargetQueryMode::NameFilter => {
            let mut selector = format!("--name {}", posix_single_quote(query.selector_text()));
            if let Some(source) = query.source_filter {
                write!(selector, " --source {source}").expect("writing to a String cannot fail");
            }
            selector
        }
        TargetQueryMode::ModelIdFilter => {
            format!("--model-id {}", shell_quote(query.selector_text()))
        }
        TargetQueryMode::TaskIdFilter => {
            format!("--task-id {}", shell_quote(query.selector_text()))
        }
    };
    let mut command = format!("modelship remove {selector}");
    if all_revisions {
        command.push_str(" --all-revisions");
    }
    command.push_str(" --yes");
    if json {
        command.push_str(" --json");
    }
    command
}

#[allow(clippy::too_many_lines)]
async fn remove_models(
    client: &V1Client,
    emitter: &mut Emitter,
    request: RemoveRequest,
    interactive: bool,
    json: bool,
) -> Result<ExitCode, CliError> {
    let RemoveRequest {
        query,
        all_revisions,
        yes,
    } = request;
    let plan_target = if all_revisions {
        let Some(group) = resolve_remove_group(client, &query, interactive, json).await? else {
            return Ok(ExitCode::SUCCESS);
        };
        group.query
    } else {
        let options = ResolutionOptions {
            json,
            yes,
            ..ResolutionOptions::default()
        };
        let Some(candidate) = resolve_for_action(
            client,
            &query,
            ResolveAction::Remove,
            interactive,
            &emitter.ids,
            &mut emitter.time,
            options,
        )
        .await?
        else {
            return Ok(ExitCode::SUCCESS);
        };
        let model_id = candidate_model_id(&candidate)?;
        TargetQuery::model_id_filter(
            model_id
                .as_str()
                .parse()
                .expect("a full model ID is a valid model selector"),
        )
    };
    let plan = collect_remove_plan(client, plan_target.clone(), all_revisions).await?;
    if !json {
        let preview = format_remove_plan(&plan, all_revisions, &mut emitter.time);
        write_stderr(&format!("{preview}\n"))
            .map_err(|error| io_error("write remove preview", &error))?;
        emitter.emit_time_warning()?;
    }
    if plan.changed_count > 0 && !yes {
        if !interactive {
            let mut details = BTreeMap::new();
            details.insert("plan_digest".to_owned(), json!(plan.plan_digest));
            return Err(CliError {
                code: ErrorCode::ConfirmationRequired,
                message: "model removal requires confirmation".to_owned(),
                retryable: false,
                action: Some(remove_confirmation_command(
                    &plan_target,
                    all_revisions,
                    json,
                )),
                details,
            });
        }
        if !confirm_remove(plan.total_count > 1)? {
            return Ok(ExitCode::SUCCESS);
        }
    }
    let commit = if all_revisions {
        RemoveCommitRequest::All {
            query: plan_target,
            plan_digest: plan.plan_digest,
        }
    } else {
        let item = plan
            .items
            .first()
            .ok_or_else(|| protocol_error("single remove plan is empty"))?;
        RemoveCommitRequest::One {
            model_id: item.model_id.clone(),
            expected_state_version: item.expected_state_version,
        }
    };
    let document = result_document(
        client
            .request(IpcMethod::ModelRemove(commit))
            .await
            .map_err(client_error)?,
    )?;
    emitter.emit(&document)?;
    Ok(ExitCode::SUCCESS)
}

async fn collect_remove_plan(
    client: &V1Client,
    query: TargetQuery,
    all_revisions: bool,
) -> Result<RemovePlanPage, CliError> {
    match collect_remove_plan_attempt(client, query.clone(), all_revisions).await {
        Err(error) if error.code == ErrorCode::StateConflict => {
            collect_remove_plan_attempt(client, query, all_revisions).await
        }
        result => result,
    }
}

async fn collect_remove_plan_attempt(
    client: &V1Client,
    query: TargetQuery,
    all_revisions: bool,
) -> Result<RemovePlanPage, CliError> {
    let mut cursor = None;
    let mut digest = None;
    let mut tracker = CursorTracker::default();
    let mut combined: Option<RemovePlanPage> = None;
    loop {
        let result = client
            .request(IpcMethod::ModelRemovePlan(RemovePlanRequest {
                query: query.clone(),
                all_revisions,
                cursor: cursor.clone(),
                limit: MAX_PAGE_SIZE,
                expected_plan_digest: digest.clone(),
            }))
            .await
            .map_err(client_error)?;
        let IpcResult::RemovePlan(mut page) = result else {
            return Err(protocol_error(
                "model.remove.plan returned an unexpected result",
            ));
        };
        if digest
            .as_ref()
            .is_some_and(|expected| expected != &page.plan_digest)
        {
            return Err(protocol_error(
                "model.remove.plan digest changed within one page sequence",
            ));
        }
        digest.get_or_insert(page.plan_digest.clone());
        tracker
            .observe(cursor.as_deref(), page.next_cursor.as_deref())
            .map_err(client_error)?;
        let next = page.next_cursor.clone();
        if let Some(output) = &mut combined {
            if output.total_count != page.total_count
                || output.changed_count != page.changed_count
                || output.plan_digest != page.plan_digest
            {
                return Err(protocol_error(
                    "model.remove.plan metadata changed within one page sequence",
                ));
            }
            output.items.append(&mut page.items);
            output.next_cursor.clone_from(&next);
        } else {
            combined = Some(page);
        }
        let Some(next) = next else {
            let mut output = combined.expect("at least one remove plan page was returned");
            if output.items.len() != output.total_count {
                return Err(protocol_error(
                    "model.remove.plan total does not match collected items",
                ));
            }
            output.next_cursor = None;
            return Ok(output);
        };
        cursor = Some(next);
    }
}

#[allow(clippy::too_many_lines)]
async fn delete_task(
    client: &V1Client,
    emitter: &mut Emitter,
    request: TaskDeleteRequest,
    interactive: bool,
    json: bool,
) -> Result<ExitCode, RunError> {
    let TaskDeleteRequest {
        query,
        yes,
        dry_run,
    } = request;
    let options = ResolutionOptions {
        json,
        yes,
        dry_run,
        ..ResolutionOptions::default()
    };
    let resolved = resolve_for_action(
        client,
        &query,
        ResolveAction::TaskDelete,
        interactive,
        &emitter.ids,
        &mut emitter.time,
        options,
    )
    .await;
    let task_id = match resolved {
        Ok(Some(candidate)) => candidate_task_id(&candidate)?,
        Ok(None) => return Ok(ExitCode::SUCCESS),
        Err(error) if error.code == ErrorCode::TaskNotFound => {
            let Some(task_id) = query_exact_task_id(&query) else {
                return Err(error.into());
            };
            task_id
        }
        Err(error) => return Err(error.into()),
    };
    if !interactive && !yes {
        return Err(task_delete_confirmation_required(Some(&task_id), json).into());
    }
    let plan_result = client
        .request(IpcMethod::TaskDelete(TaskDeleteParams {
            task_id: task_id.clone(),
            dry_run: true,
            expected_state_version: None,
        }))
        .await
        .map_err(client_error)
        .map_err(|error| RunError::task_delete(error, task_id.clone(), Vec::new()))?;
    let plan_document = result_document(plan_result)
        .map_err(|error| RunError::task_delete(error, task_id.clone(), Vec::new()))?;
    if matches!(plan_document, OutputDocument::TaskDeleted(_)) {
        emitter.emit(&plan_document)?;
        return Ok(ExitCode::SUCCESS);
    }
    let OutputDocument::TaskDeletePlan(plan) = &plan_document else {
        return Err(RunError::task_delete(
            protocol_error("task.delete preview returned an unexpected result"),
            task_id,
            Vec::new(),
        ));
    };
    if dry_run {
        emitter.emit(&plan_document)?;
        return Ok(ExitCode::SUCCESS);
    }
    if !json {
        emitter.emit_stderr(&plan_document)?;
    }
    if let Some(reason) = plan.data.blocking_reasons.first() {
        let mut error = CliError {
            code: ErrorCode::TaskNotDeletable,
            message: "task deletion is blocked by related state".to_owned(),
            retryable: false,
            action: None,
            details: BTreeMap::new(),
        };
        error
            .details
            .insert("reason".to_owned(), json!(reason.as_str()));
        error.details.insert(
            "blocking_reasons".to_owned(),
            json!(&plan.data.blocking_reasons),
        );
        return Err(RunError::task_delete(
            error,
            task_id,
            plan.data.blocking_reasons.clone(),
        ));
    }
    if !yes && !confirm_task_delete()? {
        return Ok(ExitCode::SUCCESS);
    }
    let expected_state_version = i64::try_from(plan.data.state_version).map_err(|_| {
        RunError::task_delete(
            protocol_error("task delete state version overflow"),
            task_id.clone(),
            Vec::new(),
        )
    })?;
    let result = client
        .request(IpcMethod::TaskDelete(TaskDeleteParams {
            task_id: task_id.clone(),
            dry_run: false,
            expected_state_version: Some(expected_state_version),
        }))
        .await
        .map_err(client_error)
        .map_err(|error| RunError::task_delete(error, task_id.clone(), Vec::new()))?;
    let document = result_document(result)
        .map_err(|error| RunError::task_delete(error, task_id.clone(), Vec::new()))?;
    if !matches!(document, OutputDocument::TaskDeleted(_)) {
        return Err(RunError::task_delete(
            protocol_error("task.delete returned an unexpected result"),
            task_id,
            Vec::new(),
        ));
    }
    emitter.emit(&document)?;
    Ok(ExitCode::SUCCESS)
}

fn query_exact_task_id(query: &TargetQuery) -> Option<TaskId> {
    match query.mode {
        TargetQueryMode::TaskIdFilter => {
            let selector = query.task_id.as_ref()?;
            selector
                .is_exact()
                .then(|| selector.as_str().parse().ok())?
        }
        TargetQueryMode::Universal => query.raw.as_deref()?.parse().ok(),
        TargetQueryMode::NameFilter | TargetQueryMode::ModelIdFilter => None,
    }
}

fn task_delete_confirmation_required(task_id: Option<&TaskId>, json: bool) -> CliError {
    let mut details = BTreeMap::new();
    if let Some(task_id) = task_id {
        details.insert("task_id".to_owned(), json!(task_id));
    }
    CliError {
        code: ErrorCode::ConfirmationRequired,
        message: "task deletion requires confirmation".to_owned(),
        retryable: false,
        action: Some(format!(
            "modelship task --task-id {} --delete --yes{}",
            task_id.map_or("FULL_TASK_ID", TaskId::as_str),
            if json { " --json" } else { "" }
        )),
        details,
    }
}

async fn list_models(
    client: &V1Client,
    emitter: &mut Emitter,
    request: ListRequest,
) -> Result<ExitCode, CliError> {
    if emitter.json || request.limit.is_some() {
        return unary(client, emitter, IpcMethod::ModelsList(request)).await;
    }
    let document = OutputDocument::ModelList(collect_model_pages(client, request).await?);
    emitter.emit(&document)?;
    Ok(ExitCode::SUCCESS)
}

async fn list_models_from(
    client: &V1Client,
    emitter: &mut Emitter,
    request: ModelListFromRequest,
) -> Result<ExitCode, CliError> {
    let peer_document = result_document(
        client
            .request(IpcMethod::PeerShow(PeerShowParams {
                remote: request.remote,
            }))
            .await
            .map_err(client_error)?,
    )?;
    let OutputDocument::RemoteInfo(peer) = peer_document else {
        return Err(protocol_error("peer.show returned an unexpected document"));
    };
    let peer_id = peer.data.node_id;
    let requested_limit = request.list.limit.map(usize::from);
    let mut list = request.list;
    let mut cursor = list.cursor.clone();
    let mut tracker = CursorTracker::default();
    let mut items = Vec::new();
    let mut next_cursor = None;
    loop {
        let remaining = requested_limit.map_or(usize::from(MAX_PAGE_SIZE), |limit| {
            limit.saturating_sub(items.len())
        });
        if remaining == 0 {
            break;
        }
        list.cursor.clone_from(&cursor);
        list.limit = Some(u16::try_from(remaining.min(usize::from(MAX_PAGE_SIZE))).unwrap());
        let document = result_document(
            client
                .request(IpcMethod::ModelsList(list.clone()))
                .await
                .map_err(client_error)?,
        )?;
        let OutputDocument::ModelList(page) = document else {
            return Err(protocol_error(
                "models.list returned an unexpected document",
            ));
        };
        tracker
            .observe(cursor.as_deref(), page.data.next_cursor.as_deref())
            .map_err(client_error)?;
        items.extend(
            page.data
                .items
                .into_iter()
                .filter(|item| item.source_peer_id.as_ref() == Some(&peer_id)),
        );
        next_cursor = page.data.next_cursor;
        if requested_limit.is_some_and(|limit| items.len() >= limit) || next_cursor.is_none() {
            break;
        }
        cursor.clone_from(&next_cursor);
    }
    let document = OutputDocument::ModelList(ModelListEnvelope {
        schema_version: modelship_core::v1::contract::ModelListSchemaVersion::V3,
        kind: modelship_core::v1::contract::ModelListKind::Value,
        data: modelship_core::v1::contract::ModelListData {
            scope: modelship_core::v1::contract::OutputScope::Local,
            remote_peer_id: None,
            items,
            next_cursor,
        },
    });
    emitter.emit(&document)?;
    Ok(ExitCode::SUCCESS)
}

async fn list_remote_models(
    client: &V1Client,
    emitter: &mut Emitter,
    request: RemoteModelListRequest,
) -> Result<ExitCode, CliError> {
    if emitter.json || request.limit.is_some() {
        return unary(
            client,
            emitter,
            IpcMethod::RemoteModelsList(RemoteQueryParams {
                remote: request.remote,
                query: request.query,
                model_id: None,
                content_digest: None,
                cursor: request.cursor,
                limit: request.limit.unwrap_or(REMOTE_JSON_LIST_DEFAULT_LIMIT),
                expected_set_digest: None,
            }),
        )
        .await;
    }
    let document = OutputDocument::ModelList(collect_remote_model_pages(client, request).await?);
    emitter.emit(&document)?;
    Ok(ExitCode::SUCCESS)
}

async fn show_remote_model(
    client: &V1Client,
    emitter: &mut Emitter,
    request: RemoteModelShowRequest,
) -> Result<ExitCode, CliError> {
    let (query, model_id) =
        match request.query.model_id.as_ref() {
            Some(selector) if selector.is_exact() => (
                None,
                Some(selector.as_str().parse::<ModelId>().map_err(|error| {
                    input_error(format!("invalid exact remote model ID: {error}"))
                })?),
            ),
            _ if request.query.mode != TargetQueryMode::Universal => (
                None,
                Some(resolve_filtered_remote_model(client, &request).await?),
            ),
            _ => (Some(request.query.selector_text().to_owned()), None),
        };
    unary(
        client,
        emitter,
        IpcMethod::RemoteModelsResolve(RemoteQueryParams {
            remote: request.remote,
            query,
            model_id,
            content_digest: None,
            cursor: None,
            limit: 2,
            expected_set_digest: None,
        }),
    )
    .await
}

async fn resolve_filtered_remote_model(
    client: &V1Client,
    request: &RemoteModelShowRequest,
) -> Result<ModelId, CliError> {
    let mut cursor = None;
    let mut tracker = CursorTracker::default();
    let mut peer_id = None;
    let mut matched = None;
    loop {
        let page = fetch_remote_model_page(
            client,
            &request.remote,
            Some(request.query.selector_text()),
            cursor.as_deref(),
        )
        .await?;
        if peer_id
            .as_ref()
            .is_some_and(|previous| page.data.remote_peer_id.as_ref() != Some(previous))
        {
            return Err(protocol_error(
                "remote.models.list changed peer identity while paging",
            ));
        }
        peer_id = page.data.remote_peer_id;
        tracker
            .observe(cursor.as_deref(), page.data.next_cursor.as_deref())
            .map_err(client_error)?;
        for item in page.data.items {
            let selected = match request.query.mode {
                TargetQueryMode::NameFilter => {
                    request.query.normalized_name.as_deref()
                        == Some(nfkc_casefold(&item.name).as_str())
                }
                TargetQueryMode::ModelIdFilter => request
                    .query
                    .model_id
                    .as_ref()
                    .zip(item.model_id.as_ref())
                    .is_some_and(|(selector, id)| id.as_str().starts_with(selector.as_str())),
                TargetQueryMode::Universal | TargetQueryMode::TaskIdFilter => false,
            };
            if selected && let Some(id) = item.model_id {
                if matched.as_ref().is_some_and(|previous| previous != &id) {
                    return Err(CliError {
                        code: ErrorCode::TargetAmbiguous,
                        message: "the remote model selector did not resolve to exactly one model"
                            .to_owned(),
                        retryable: false,
                        action: None,
                        details: BTreeMap::from([(
                            "candidate_count_lower_bound".to_owned(),
                            json!(2),
                        )]),
                    });
                }
                matched = Some(id);
            }
        }
        let Some(next) = page.data.next_cursor else {
            return matched.ok_or_else(|| CliError {
                code: ErrorCode::ModelNotFound,
                message: "No exportable remote model matches the requested selector.".to_owned(),
                retryable: false,
                action: None,
                details: BTreeMap::new(),
            });
        };
        cursor = Some(next);
    }
}

async fn handle_pull_submission(
    client: &V1Client,
    emitter: &mut Emitter,
    result: IpcResult,
    background: bool,
) -> Result<ExitCode, RunError> {
    let documents = result_documents(result)?;
    let mut task_targets = Vec::new();
    for document in documents {
        if let OutputDocument::TaskSubmitted(envelope) = &document {
            task_targets.push(envelope.data.task.task_id.clone());
        }
        emitter.emit(&document)?;
        if matches!(document, OutputDocument::ModelAvailable(_)) {
            return Ok(ExitCode::SUCCESS);
        }
    }
    if background {
        return Ok(ExitCode::SUCCESS);
    }
    observe_tasks(client, emitter, task_targets, ObservationMode::Attached)
        .await
        .map_err(RunError::from)
}

async fn submit_remote_pull(
    client: &V1Client,
    store: &ConfigStore,
    request: &RemotePullRequest,
) -> Result<IpcResult, CliError> {
    let (remote_model_id, content_digest) = match resolve_remote_pull_target(client, request).await
    {
        Ok(target) => target,
        Err(error) if request.alias_shorthand && error.code == ErrorCode::RemoteNotFound => {
            return Err(CliError {
                code: ErrorCode::InvalidModelRef,
                message: format!(
                    "{} is not a configured remote alias; two-segment models remain Hub pulls",
                    request.remote
                ),
                retryable: false,
                action: Some(format!(
                    "Use `modelship pull {} --remote REMOTE` after login.",
                    request.model
                )),
                details: BTreeMap::new(),
            });
        }
        Err(error) => return Err(error),
    };
    let storage_root = match request.storage_root.clone() {
        Some(storage_root) => storage_root,
        None => store.load().map_err(|error| config_error(&error))?.storage,
    };
    client
        .request(IpcMethod::RemotePullSubmit(RemotePullSubmitParams {
            remote: request.remote.clone(),
            remote_model_id,
            content_digest: Some(content_digest),
            storage_root,
            replace: request.replace,
            background: request.background,
        }))
        .await
        .map_err(client_error)
}

async fn submit_push(
    client: &V1Client,
    emitter: &mut Emitter,
    request: PushRequest,
    interactive: bool,
) -> Result<ExitCode, RunError> {
    let Some(candidate) = resolve_for_action(
        client,
        &request.query,
        ResolveAction::Show,
        interactive,
        &emitter.ids,
        &mut emitter.time,
        ResolutionOptions {
            json: emitter.json,
            background: request.background,
            ..ResolutionOptions::default()
        },
    )
    .await?
    else {
        return Ok(ExitCode::SUCCESS);
    };
    if candidate.resource_type != CandidateResourceType::Model {
        return Err(CliError {
            code: ErrorCode::ModelNotFound,
            message: "push target must resolve to a local model".to_owned(),
            retryable: false,
            action: Some("Use `modelship list` and select a ready model ID.".to_owned()),
            details: BTreeMap::new(),
        }
        .into());
    }
    let model_id = candidate_model_id(&candidate)?;
    let result = client
        .request(IpcMethod::PushSubmit(PushSubmitParams {
            model_id,
            remote: request.remote,
            background: request.background,
        }))
        .await
        .map_err(client_error)?;
    handle_pull_submission(client, emitter, result, request.background).await
}

async fn resolve_remote_pull_target(
    client: &V1Client,
    request: &RemotePullRequest,
) -> Result<(ModelId, ContentDigest), CliError> {
    if let Some((name, digest)) = remote_model_digest_selector(&request.model) {
        return resolve_remote_pull_digest(client, request, name, digest).await;
    }
    let model_id = request.model.parse::<ModelId>().ok();
    let query = model_id.is_none().then(|| request.model.clone());
    let document = result_document(
        client
            .request(IpcMethod::RemoteModelsResolve(RemoteQueryParams {
                remote: request.remote.clone(),
                query,
                model_id,
                content_digest: None,
                cursor: None,
                limit: 2,
                expected_set_digest: None,
            }))
            .await
            .map_err(client_error)?,
    )?;
    let OutputDocument::ModelInfo(envelope) = document else {
        return Err(protocol_error(
            "remote.models.resolve returned an unexpected document",
        ));
    };
    let digest = envelope
        .data
        .model
        .content_digest
        .ok_or_else(|| protocol_error("remote model detail omitted its content digest"))?
        .value;
    Ok((envelope.data.model.model_id, digest))
}

fn remote_model_digest_selector(value: &str) -> Option<(&str, ContentDigest)> {
    let (name, digest) = value.rsplit_once('@')?;
    if name.is_empty() {
        return None;
    }
    Some((name, digest.parse().ok()?))
}

async fn resolve_remote_pull_digest(
    client: &V1Client,
    request: &RemotePullRequest,
    name: &str,
    digest: ContentDigest,
) -> Result<(ModelId, ContentDigest), CliError> {
    let mut cursor = None;
    let mut tracker = CursorTracker::default();
    let mut matches = Vec::new();
    loop {
        let page =
            fetch_remote_model_page(client, &request.remote, Some(name), cursor.as_deref()).await?;
        tracker
            .observe(cursor.as_deref(), page.data.next_cursor.as_deref())
            .map_err(client_error)?;
        matches.extend(page.data.items.into_iter().filter_map(|item| {
            (item.name == name && item.content_digest.as_ref() == Some(&digest))
                .then_some(item.model_id)
                .flatten()
        }));
        if matches.len() > 1 || page.data.next_cursor.is_none() {
            break;
        }
        cursor = page.data.next_cursor;
    }
    match matches.as_slice() {
        [model_id] => Ok((model_id.clone(), digest)),
        [] => Err(CliError {
            code: ErrorCode::ModelNotFound,
            message: "no remote model matches the requested name and content digest".to_owned(),
            retryable: false,
            action: None,
            details: BTreeMap::new(),
        }),
        _ => Err(CliError {
            code: ErrorCode::TargetAmbiguous,
            message: "the remote name and content digest matched multiple model IDs".to_owned(),
            retryable: false,
            action: Some("Use the full remote model ID with --remote.".to_owned()),
            details: BTreeMap::from([("candidate_count".to_owned(), json!(matches.len()))]),
        }),
    }
}

async fn list_tasks(
    client: &V1Client,
    emitter: &mut Emitter,
    request: TaskListRequest,
) -> Result<ExitCode, CliError> {
    if emitter.json || request.limit.is_some() || request.state == TaskListState::Default {
        return unary(client, emitter, IpcMethod::TasksList(request)).await;
    }
    let document = OutputDocument::TaskList(collect_task_pages(client, request).await?);
    emitter.emit(&document)?;
    Ok(ExitCode::SUCCESS)
}

async fn collect_model_pages(
    client: &V1Client,
    mut request: ListRequest,
) -> Result<ModelListEnvelope, CliError> {
    request.limit = Some(request.limit.unwrap_or(MAX_PAGE_SIZE));
    let mut tracker = CursorTracker::default();
    let mut combined: Option<ModelListEnvelope> = None;
    loop {
        let current = request.cursor.clone();
        let document = result_document(
            client
                .request(IpcMethod::ModelsList(request.clone()))
                .await
                .map_err(client_error)?,
        )?;
        let OutputDocument::ModelList(mut page) = document else {
            return Err(protocol_error(
                "models.list returned an unexpected document",
            ));
        };
        let next = page.data.next_cursor.clone();
        tracker
            .observe(current.as_deref(), next.as_deref())
            .map_err(client_error)?;
        if let Some(output) = &mut combined {
            output.data.items.append(&mut page.data.items);
            output.data.next_cursor.clone_from(&next);
        } else {
            combined = Some(page);
        }
        let Some(next) = next else {
            let mut output = combined.expect("at least one model page was returned");
            output.data.next_cursor = None;
            return Ok(output);
        };
        request.cursor = Some(next);
    }
}

async fn fetch_remote_model_page(
    client: &V1Client,
    remote: &str,
    query: Option<&str>,
    cursor: Option<&str>,
) -> Result<ModelListEnvelope, CliError> {
    let document = result_document(
        client
            .request(IpcMethod::RemoteModelsList(RemoteQueryParams {
                remote: remote.to_owned(),
                query: query.map(str::to_owned),
                model_id: None,
                content_digest: None,
                cursor: cursor.map(str::to_owned),
                limit: MAX_PAGE_SIZE,
                expected_set_digest: None,
            }))
            .await
            .map_err(client_error)?,
    )?;
    match document {
        OutputDocument::ModelList(page) => Ok(page),
        _ => Err(protocol_error(
            "remote.models.list returned an unexpected document",
        )),
    }
}

async fn collect_remote_model_pages(
    client: &V1Client,
    request: RemoteModelListRequest,
) -> Result<ModelListEnvelope, CliError> {
    let mut cursor = request.cursor;
    let mut tracker = CursorTracker::default();
    let mut combined: Option<ModelListEnvelope> = None;
    loop {
        let mut page = fetch_remote_model_page(
            client,
            &request.remote,
            request.query.as_deref(),
            cursor.as_deref(),
        )
        .await?;
        let next = page.data.next_cursor.clone();
        tracker
            .observe(cursor.as_deref(), next.as_deref())
            .map_err(client_error)?;
        if let Some(output) = &mut combined {
            if output.data.remote_peer_id != page.data.remote_peer_id {
                return Err(protocol_error(
                    "remote.models.list changed peer identity while paging",
                ));
            }
            output.data.items.append(&mut page.data.items);
            output.data.next_cursor.clone_from(&next);
        } else {
            combined = Some(page);
        }
        let Some(next) = next else {
            let mut output = combined.expect("at least one remote model page was returned");
            output.data.next_cursor = None;
            return Ok(output);
        };
        cursor = Some(next);
    }
}

async fn collect_task_pages(
    client: &V1Client,
    mut request: TaskListRequest,
) -> Result<TaskListEnvelope, CliError> {
    request.limit = Some(request.limit.unwrap_or(MAX_PAGE_SIZE));
    let mut tracker = CursorTracker::default();
    let mut combined: Option<TaskListEnvelope> = None;
    loop {
        let current = request.cursor.clone();
        let document = result_document(
            client
                .request(IpcMethod::TasksList(request.clone()))
                .await
                .map_err(client_error)?,
        )?;
        let OutputDocument::TaskList(mut page) = document else {
            return Err(protocol_error("tasks.list returned an unexpected document"));
        };
        let next = page.data.next_cursor.clone();
        tracker
            .observe(current.as_deref(), next.as_deref())
            .map_err(client_error)?;
        if let Some(output) = &mut combined {
            output.data.items.append(&mut page.data.items);
            output.data.next_cursor.clone_from(&next);
        } else {
            combined = Some(page);
        }
        let Some(next) = next else {
            let mut output = combined.expect("at least one task page was returned");
            output.data.next_cursor = None;
            return Ok(output);
        };
        request.cursor = Some(next);
    }
}

async fn fetch_registry_ids(client: &V1Client) -> Result<DisplayIds, CliError> {
    let mut ids = DisplayIds::default();
    let mut cursor = None;
    let mut tracker = CursorTracker::default();
    loop {
        let page = client
            .request(IpcMethod::IdsList(IdListParams {
                limit: MAX_PAGE_SIZE,
                cursor: cursor.clone(),
            }))
            .await
            .map_err(client_error)?;
        let IpcResult::Ids(page) = page else {
            return Err(protocol_error("ids.list returned an unexpected result"));
        };
        tracker
            .observe(cursor.as_deref(), page.next_cursor.as_deref())
            .map_err(client_error)?;
        ids.observe_ids(page.items.iter().map(String::as_str));
        let Some(next) = page.next_cursor else {
            return Ok(ids);
        };
        cursor = Some(next);
    }
}

async fn observe_tasks(
    client: &V1Client,
    emitter: &mut Emitter,
    targets: Vec<TaskId>,
    mode: ObservationMode,
) -> Result<ExitCode, CliError> {
    let mut failed = false;
    for target in targets {
        let code = observe_one(client, emitter, target, mode).await?;
        if code == ExitCode::from(130) {
            return Ok(code);
        }
        if code != ExitCode::SUCCESS {
            failed = true;
        }
    }
    Ok(if failed {
        ExitCode::from(1)
    } else {
        ExitCode::SUCCESS
    })
}

async fn observe_one(
    client: &V1Client,
    emitter: &mut Emitter,
    task_id: TaskId,
    mode: ObservationMode,
) -> Result<ExitCode, CliError> {
    let mut interrupted = false;
    let mut output_error = None;
    let tick_interval = (!emitter.json && emitter.progress_tty).then_some(STORING_INTERVAL);
    let future = client.watch_with_updates(task_id, None, tick_interval, |update| {
        if output_error.is_some() {
            return false;
        }
        let result = match update {
            WatchUpdate::Document(document) => emitter.emit_progress(document, mode),
            WatchUpdate::Tick => emitter.tick_progress(),
        };
        if let Err(error) = result {
            output_error = Some(error);
        }
        output_error.is_none()
    });
    let result = tokio::select! {
        result = future => result,
        signal = tokio::signal::ctrl_c() => {
            if signal.is_ok() { interrupted = true; }
            Err(ClientError::UnexpectedResult("watch interrupted".to_owned()))
        }
    };
    if interrupted {
        emitter.finish_progress()?;
        emitter.emit_detached()?;
        return Ok(ExitCode::from(130));
    }
    if let Some(error) = output_error {
        // The watcher has stopped. Drop its frame without writing to a failed sink again.
        emitter.terminal = TtyRenderer::default();
        return Err(error);
    }
    let terminal = match result {
        Ok(terminal) => terminal,
        Err(error) => {
            emitter.finish_progress()?;
            return Err(client_error(error));
        }
    };
    Ok(match task_terminal_status(&terminal) {
        Some(
            modelship_core::v1::domain::TaskStatus::Failed
            | modelship_core::v1::domain::TaskStatus::Canceled,
        ) => ExitCode::from(1),
        _ => ExitCode::SUCCESS,
    })
}

#[derive(Clone, Copy)]
enum ObservationMode {
    Attached,
    Standalone,
}

impl ObservationMode {
    const fn shows_identity(self) -> bool {
        matches!(self, Self::Standalone)
    }
}

fn result_documents(result: IpcResult) -> Result<Vec<OutputDocument>, CliError> {
    match result {
        IpcResult::Document(document) => Ok(vec![*document]),
        IpcResult::Documents(documents) => Ok(documents),
        _ => Err(protocol_error("command returned a non-document result")),
    }
}

fn result_document(result: IpcResult) -> Result<OutputDocument, CliError> {
    let mut documents = result_documents(result)?;
    if documents.len() == 1 {
        Ok(documents.remove(0))
    } else {
        Err(protocol_error("command returned more than one document"))
    }
}

async fn fetch_overview(client: &V1Client) -> Result<OutputDocument, CliError> {
    let requests = super::client::overview_requests();
    let IpcMethod::ModelsList(model_request) = requests[0].clone() else {
        unreachable!("overview model request is fixed")
    };
    let IpcMethod::TasksList(active_request) = requests[1].clone() else {
        unreachable!("overview active task request is fixed")
    };
    let IpcMethod::TasksList(failed_request) = requests[2].clone() else {
        unreachable!("overview failed task request is fixed")
    };
    let models = collect_model_pages(client, model_request).await?;
    let active_tasks = collect_task_pages(client, active_request).await?;
    let failed_tasks = collect_task_pages(client, failed_request).await?;
    Ok(build_overview(
        models.data.items,
        &active_tasks.data.items,
        failed_tasks.data.items.len() as u64,
    ))
}

fn build_overview(
    models: Vec<ModelListItem>,
    active_tasks: &[TaskSummary],
    failed_task_count: u64,
) -> OutputDocument {
    let active_states = active_tasks
        .iter()
        .map(|task| (task.task_id.as_str(), task.status))
        .collect::<HashMap<_, _>>();
    let ready = models
        .iter()
        .filter(|item| {
            item.state == ModelAvailability::Ready
                && !active_states.contains_key(item.latest_task_id.as_str())
        })
        .count() as u64;
    let failed = models
        .iter()
        .filter(|item| {
            item.state == ModelAvailability::Missing
                && !active_states.contains_key(item.latest_task_id.as_str())
        })
        .count() as u64;
    let mut active_items = models
        .into_iter()
        .filter_map(|item| {
            active_states
                .get(item.latest_task_id.as_str())
                .copied()
                .map(|status| ModelSummary {
                    model_id: item.model_id,
                    latest_task_id: item.latest_task_id,
                    name: item.name,
                    source: item.source,
                    source_display: item.source_display,
                    source_peer_id: item.source_peer_id,
                    source_alias: item.source_alias,
                    source_ip: item.source_ip,
                    source_endpoint: item.source_endpoint,
                    remote_origin: item.remote_origin,
                    requested_revision: item.requested_revision,
                    resolved_revision: item.resolved_revision,
                    content_digest: item.content_digest.map(|value| {
                        modelship_core::v1::contract::ContentDigest {
                            algorithm: modelship_core::v1::contract::DigestAlgorithm::Sha256,
                            value,
                        }
                    }),
                    label: item.label,
                    state: active_output_model_state(status),
                    ownership: item.ownership,
                    storage_root: item.storage_root,
                    final_path: item.final_path,
                    size_bytes: item.size_bytes,
                    file_count: item.file_count,
                    progress: item.progress,
                    created_at: item.created_at,
                    updated_at: item.updated_at,
                    removed_at: item.removed_at,
                    superseded_at: item.superseded_at,
                })
        })
        .collect::<Vec<_>>();
    active_items.sort_by(|left, right| {
        right
            .updated_at
            .cmp(&left.updated_at)
            .then_with(|| right.latest_task_id.cmp(&left.latest_task_id))
    });
    let active_total = active_items.len() as u64;
    active_items.truncate(5);
    OutputDocument::ModelshipOverview(ModelshipOverviewEnvelope {
        schema_version: modelship_core::v1::contract::SchemaVersion::V2,
        kind: ModelshipOverviewKind::Value,
        data: ModelshipOverviewData {
            models: modelship_core::v1::contract::ModelCounts {
                ready,
                active: active_total,
                failed,
            },
            tasks: modelship_core::v1::contract::TaskCounts {
                active: active_tasks.len() as u64,
                failed: failed_task_count,
            },
            active_total,
            active_items,
        },
    })
}

fn active_output_model_state(status: TaskStatus) -> OutputModelState {
    match status {
        TaskStatus::Queued => OutputModelState::Queued,
        TaskStatus::Resolving => OutputModelState::Resolving,
        TaskStatus::Downloading => OutputModelState::Downloading,
        TaskStatus::Copying => OutputModelState::Copying,
        TaskStatus::Uploading => OutputModelState::Uploading,
        TaskStatus::Receiving => OutputModelState::Receiving,
        TaskStatus::Committing => OutputModelState::Committing,
        TaskStatus::Verifying => OutputModelState::Verifying,
        TaskStatus::Completed | TaskStatus::Failed | TaskStatus::Canceled => {
            unreachable!("overview active task query returned a terminal task")
        }
    }
}

fn task_terminal_status(document: &OutputDocument) -> Option<TaskStatus> {
    match document {
        OutputDocument::TaskCompleted(_) => Some(TaskStatus::Completed),
        OutputDocument::TaskFailed(_) => Some(TaskStatus::Failed),
        OutputDocument::TaskCanceled(_) => Some(TaskStatus::Canceled),
        _ => None,
    }
}

fn confirm_remove(batch: bool) -> Result<bool, CliError> {
    let _interrupt = PromptInterruptGuard::install()?;
    let stdin = io::stdin();
    let stderr = io::stderr();
    confirm_remove_from(&mut stdin.lock(), &mut stderr.lock(), batch)
}

fn confirm_task_delete() -> Result<bool, CliError> {
    let _interrupt = PromptInterruptGuard::install()?;
    let stdin = io::stdin();
    let stderr = io::stderr();
    confirm_task_delete_from(&mut stdin.lock(), &mut stderr.lock())
}

fn confirm_task_delete_from<R: BufRead, W: Write>(
    reader: &mut R,
    writer: &mut W,
) -> Result<bool, CliError> {
    write!(
        writer,
        "Type \"yes\" to delete this task, or anything else to cancel: "
    )
    .map_err(|error| io_error("write task deletion confirmation", &error))?;
    writer
        .flush()
        .map_err(|error| io_error("flush task deletion confirmation", &error))?;
    let mut input = String::new();
    match reader.read_line(&mut input) {
        Ok(0) => {}
        Ok(_) if input.trim_end_matches(['\r', '\n']) == "yes" => return Ok(true),
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::Interrupted => {
            return Err(interrupted_error());
        }
        Err(error) => return Err(io_error("read task deletion confirmation", &error)),
    }
    writeln!(writer, "Task deletion canceled.")
        .map_err(|error| io_error("write task deletion cancellation", &error))?;
    Ok(false)
}

fn confirm_remove_from<R: BufRead, W: Write>(
    reader: &mut R,
    writer: &mut W,
    batch: bool,
) -> Result<bool, CliError> {
    let noun = if batch {
        "these registrations"
    } else {
        "this registration"
    };
    loop {
        write!(
            writer,
            "Type \"yes\" to remove {noun}, or \"no\" to cancel: "
        )
        .map_err(|error| io_error("write confirmation prompt", &error))?;
        writer
            .flush()
            .map_err(|error| io_error("flush confirmation prompt", &error))?;
        let mut input = String::new();
        match reader.read_line(&mut input) {
            Ok(0) => {
                writeln!(writer, "Removal canceled.")
                    .map_err(|error| io_error("write removal cancellation", &error))?;
                return Ok(false);
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {
                return Err(interrupted_error());
            }
            Err(error) => return Err(io_error("read confirmation", &error)),
        }
        match input.trim() {
            "yes" => return Ok(true),
            "" | "no" | "n" | "q" => {
                writeln!(writer, "Removal canceled.")
                    .map_err(|error| io_error("write removal cancellation", &error))?;
                return Ok(false);
            }
            _ => writeln!(writer, "Enter \"yes\" to continue or \"no\" to cancel.")
                .map_err(|error| io_error("write confirmation guidance", &error))?,
        }
    }
}

fn error_to_cli(error: &ParseError) -> CliError {
    CliError {
        code: error.code,
        message: error.message.clone(),
        retryable: false,
        action: None,
        details: BTreeMap::new(),
    }
}

fn config_error(error: &ConfigError) -> CliError {
    CliError {
        code: error.code(),
        message: error.to_string(),
        retryable: false,
        action: None,
        details: BTreeMap::new(),
    }
}

fn client_error(error: ClientError) -> CliError {
    match error {
        ClientError::Remote(error) => error,
        error => CliError {
            code: error.code(),
            message: error.to_string(),
            retryable: false,
            action: None,
            details: BTreeMap::new(),
        },
    }
}

fn protocol_error(message: impl Into<String>) -> CliError {
    CliError {
        code: ErrorCode::IpcProtocolError,
        message: message.into(),
        retryable: false,
        action: None,
        details: BTreeMap::new(),
    }
}

fn input_error(message: impl Into<String>) -> CliError {
    CliError {
        code: ErrorCode::InvalidArgument,
        message: message.into(),
        retryable: false,
        action: None,
        details: BTreeMap::new(),
    }
}

fn read_bootstrap_key(path: &CanonicalPath) -> Result<String, CliError> {
    let metadata = fs::metadata(path.as_path())
        .map_err(|error| secret_file_error("inspect bootstrap key file", path, &error))?;
    if !metadata.is_file() {
        return Err(input_error(format!(
            "bootstrap key path is not a regular file: {path}"
        )));
    }
    if metadata.len() > 1024 {
        return Err(input_error("bootstrap key file exceeds 1024 bytes"));
    }
    let contents = fs::read_to_string(path.as_path())
        .map_err(|error| secret_file_error("read bootstrap key file", path, &error))?;
    let value = contents
        .strip_suffix("\r\n")
        .or_else(|| contents.strip_suffix('\n'))
        .unwrap_or(&contents);
    if value.is_empty() || value.contains(['\r', '\n']) {
        return Err(input_error(
            "bootstrap key file must contain exactly one non-empty key line",
        ));
    }
    Ok(value.to_owned())
}

fn secret_file_error(operation: &str, path: &CanonicalPath, error: &io::Error) -> CliError {
    let code = match error.kind() {
        io::ErrorKind::NotFound => ErrorCode::PathNotFound,
        io::ErrorKind::PermissionDenied => ErrorCode::Forbidden,
        io::ErrorKind::IsADirectory => ErrorCode::PathNotDirectory,
        _ => ErrorCode::InternalError,
    };
    CliError {
        code,
        message: format!("{operation} failed for {path}: {error}"),
        retryable: code.default_retryable(),
        action: None,
        details: BTreeMap::new(),
    }
}

fn io_error(operation: &'static str, error: &io::Error) -> CliError {
    let mut details = BTreeMap::new();
    if error.kind() == io::ErrorKind::BrokenPipe {
        details.insert(BROKEN_PIPE_DETAIL.to_owned(), true.into());
    }
    CliError {
        code: ErrorCode::InternalError,
        message: format!("{operation} failed: {error}"),
        retryable: false,
        action: None,
        details,
    }
}

fn interrupted_error() -> CliError {
    let mut details = BTreeMap::new();
    details.insert(INTERRUPTED_DETAIL.to_owned(), true.into());
    CliError {
        code: ErrorCode::InternalError,
        message: "operation interrupted".to_owned(),
        retryable: false,
        action: None,
        details,
    }
}

fn is_broken_pipe(error: &CliError) -> bool {
    error
        .details
        .get(BROKEN_PIPE_DETAIL)
        .and_then(serde_json::Value::as_bool)
        == Some(true)
}

fn is_interrupted(error: &CliError) -> bool {
    error
        .details
        .get(INTERRUPTED_DETAIL)
        .and_then(serde_json::Value::as_bool)
        == Some(true)
}

fn write_stdout(text: &str) -> io::Result<()> {
    let stdout = io::stdout();
    let mut writer = stdout.lock();
    writer.write_all(text.as_bytes())?;
    writer.flush()
}

fn write_stderr(text: &str) -> io::Result<()> {
    let stderr = io::stderr();
    let mut writer = stderr.lock();
    writer.write_all(text.as_bytes())?;
    writer.flush()
}

#[derive(Debug, Clone, Copy)]
enum ResultStyle {
    Success,
    Failed,
}

fn format_result_line(style: ResultStyle, message: &str, color: bool) -> String {
    let (prefix, code) = match style {
        ResultStyle::Success => ("✓ Success:", "32"),
        ResultStyle::Failed => ("✗ Failed:", "31"),
    };
    format!("{} {message}", ansi(prefix, code, color))
}

fn task_delete_blocking_reason(reason: TaskDeleteBlockingReason) -> &'static str {
    match reason {
        TaskDeleteBlockingReason::StateNotTerminal => "task state is not failed or canceled",
        TaskDeleteBlockingReason::HasChildren => "child tasks must be deleted first",
        TaskDeleteBlockingReason::ActiveDescendant => "an active descendant task still exists",
        TaskDeleteBlockingReason::WorkerRunning => "a worker is still running",
        TaskDeleteBlockingReason::JournalPending => "task recovery is still pending",
        TaskDeleteBlockingReason::ActiveIntent => "another deletion is already in progress",
        TaskDeleteBlockingReason::SharedStagingInUse => {
            "shared staging is still used by an active or retryable task"
        }
        TaskDeleteBlockingReason::ModelReferenceConflict => {
            "model registration relationships do not permit deletion"
        }
    }
}

fn format_error_line(error: &CliError, context: Option<&HumanErrorContext>, color: bool) -> String {
    let message = match context {
        Some(HumanErrorContext::TaskDelete {
            task_id,
            blocking_reasons,
        }) => {
            let reason = if blocking_reasons.is_empty() {
                error.message.clone()
            } else {
                blocking_reasons
                    .iter()
                    .copied()
                    .map(task_delete_blocking_reason)
                    .collect::<Vec<_>>()
                    .join("; ")
            };
            format!("Task {task_id} could not be deleted: {reason}")
        }
        None => error.message.clone(),
    };
    format_result_line(ResultStyle::Failed, &message, color)
}

fn format_human_error(
    error: &CliError,
    context: Option<&HumanErrorContext>,
    color: bool,
) -> String {
    let mut text = format!("{}\n", format_error_line(error, context, color));
    if error.code == ErrorCode::TargetAmbiguous
        && let Some(value) = error.details.get("candidates")
        && let Ok(candidates) = serde_json::from_value::<Vec<Candidate>>(value.clone())
    {
        let mut time = LocalTimeFormatter::default();
        let action = error
            .details
            .get("action")
            .and_then(serde_json::Value::as_str)
            .map_or(ResolveAction::Show, resolve_action_from_name);
        write!(
            text,
            "\n{}\n",
            format_candidate_table(action, &candidates, 1, None, &mut time)
        )
        .expect("writing to a String cannot fail");
        if time.warning_pending && !time.warning_emitted {
            writeln!(text, "{LOCAL_TIME_WARNING}").expect("writing to a String cannot fail");
        }
    }
    if let Some(action) = &error.action {
        writeln!(text, "Action: {action}").expect("writing to a String cannot fail");
    }
    if let Some(alternatives) = error
        .details
        .get("alternative_actions")
        .and_then(serde_json::Value::as_array)
    {
        for alternative in alternatives.iter().filter_map(serde_json::Value::as_str) {
            writeln!(text, "Try: {alternative}").expect("writing to a String cannot fail");
        }
    }
    text
}

fn print_error(
    error: &CliError,
    context: Option<&HumanErrorContext>,
    json: bool,
) -> io::Result<()> {
    if json {
        let document = OutputDocument::Error(modelship_core::v1::contract::ErrorEnvelope {
            schema_version: modelship_core::v1::contract::SchemaVersion::V2,
            kind: modelship_core::v1::contract::ErrorKind::Value,
            error: error.clone(),
        });
        if let Ok(encoded) = serde_json::to_string(&document) {
            return write_stderr(&format!("{encoded}\n"));
        }
    } else {
        return write_stderr(&format_human_error(
            error,
            context,
            StreamStyles::detect().stderr_color,
        ));
    }
    Ok(())
}

fn resolve_action_from_name(name: &str) -> ResolveAction {
    match name {
        "remove" | "remove_one" => ResolveAction::Remove,
        "remove_group" => ResolveAction::RemoveGroup,
        "task_watch" => ResolveAction::TaskWatch,
        "task_cancel" => ResolveAction::TaskCancel,
        "task_retry" => ResolveAction::TaskRetry,
        "list" => ResolveAction::List,
        _ => ResolveAction::Show,
    }
}

const LOCAL_TIME_WARNING: &str = "WARNING: local timezone is unavailable; affected timestamps are shown as \"-\". Use --json for UTC timestamps.";

#[derive(Default)]
struct LocalTimeFormatter {
    warning_pending: bool,
    warning_emitted: bool,
    offset_override: Option<UtcOffset>,
}

impl LocalTimeFormatter {
    fn full(&mut self, value: &str) -> String {
        self.format(
            value,
            "[year]-[month]-[day] [hour]:[minute]:[second].[subsecond digits:3]",
        )
    }

    fn optional_full(&mut self, value: Option<&str>) -> String {
        value.map_or_else(|| "-".to_owned(), |value| self.full(value))
    }

    fn date(&mut self, value: &str) -> String {
        self.format(value, "[year]-[month]-[day]")
    }

    fn format(&mut self, value: &str, description: &str) -> String {
        let offset_override = self.offset_override;
        localize_timestamp_with(value, description, |timestamp| {
            offset_override.or_else(|| UtcOffset::local_offset_at(timestamp).ok())
        })
        .unwrap_or_else(|| {
            self.warning_pending = !self.warning_emitted;
            "-".to_owned()
        })
    }

    fn write_warning<W: Write>(&mut self, writer: &mut W) -> Result<(), CliError> {
        if !self.warning_pending || self.warning_emitted {
            return Ok(());
        }
        writeln!(writer, "{LOCAL_TIME_WARNING}")
            .map_err(|error| io_error("write local timezone warning", &error))?;
        self.warning_pending = false;
        self.warning_emitted = true;
        Ok(())
    }

    #[cfg(test)]
    fn with_offset(offset: UtcOffset) -> Self {
        Self {
            offset_override: Some(offset),
            ..Self::default()
        }
    }
}

fn localize_timestamp_with<F>(value: &str, description: &str, offset_at: F) -> Option<String>
where
    F: FnOnce(OffsetDateTime) -> Option<UtcOffset>,
{
    let timestamp = OffsetDateTime::parse(value, &Rfc3339).ok()?;
    let offset = offset_at(timestamp)?;
    let description = format_description::parse_borrowed::<3>(description).ok()?;
    timestamp.to_offset(offset).format(&description).ok()
}

struct Emitter {
    json: bool,
    progress_tty: bool,
    styles: StreamStyles,
    ids: DisplayIds,
    plain: PlainRenderer,
    terminal: TtyRenderer,
    retry_of: Option<modelship_core::v1::domain::TaskId>,
    last_task_id: Option<modelship_core::v1::domain::TaskId>,
    time: LocalTimeFormatter,
}

impl Emitter {
    fn new(json: bool, progress_tty: bool, styles: StreamStyles) -> Self {
        Self {
            json,
            progress_tty,
            styles,
            ids: DisplayIds::default(),
            plain: PlainRenderer::default(),
            terminal: TtyRenderer::default(),
            retry_of: None,
            last_task_id: None,
            time: LocalTimeFormatter::default(),
        }
    }

    fn emit(&mut self, document: &OutputDocument) -> Result<(), CliError> {
        self.ids.observe(document);
        self.remember_submitted_task(document);
        if self.json {
            let encoded = serde_json::to_string(document)
                .map_err(|error| io_error("encode JSON", &io::Error::other(error)))?;
            write_stdout(&format!("{encoded}\n"))
                .map_err(|error| io_error("write JSON", &error))?;
            return Ok(());
        }
        self.render_text(document)
    }

    fn set_retry_of(&mut self, retry_of: Option<modelship_core::v1::domain::TaskId>) {
        if let Some(task_id) = &retry_of {
            self.ids.observe_id(task_id.as_str());
        }
        self.retry_of = retry_of;
    }

    fn emit_stderr(&mut self, document: &OutputDocument) -> Result<(), CliError> {
        if self.json {
            return self.emit(document);
        }
        self.ids.observe(document);
        let text = render_document(
            document,
            &self.ids,
            self.styles.stderr_color,
            &mut self.plain,
            self.retry_of.as_ref(),
            &mut self.time,
        );
        if !text.is_empty() {
            write_stderr(&format!("{text}\n"))
                .map_err(|error| io_error("write text output", &error))?;
        }
        self.emit_time_warning()?;
        Ok(())
    }

    fn emit_progress(
        &mut self,
        document: &OutputDocument,
        mode: ObservationMode,
    ) -> Result<(), CliError> {
        if self.json {
            if let Some(event) = task_event(document) {
                self.last_task_id = Some(event.task.task_id.clone());
            }
            return self.emit(document);
        }
        if matches!(document, OutputDocument::TransferReceipt(_)) {
            self.finish_progress()?;
            return self.emit(document);
        }
        self.ids.observe(document);
        let event = task_event(document)
            .ok_or_else(|| protocol_error("watch returned a non-task event document"))?;
        self.last_task_id = Some(event.task.task_id.clone());
        if self.progress_tty {
            let stderr = io::stderr();
            let mut writer = stderr.lock();
            self.terminal
                .render(
                    event,
                    &self.ids,
                    self.styles.stderr_color,
                    mode.shows_identity(),
                    &mut writer,
                )
                .map_err(|error| io_error("write TTY progress", &error))?;
        } else {
            let text = self
                .plain
                .render(event, &self.ids, false, mode.shows_identity());
            if !text.is_empty() {
                write_stderr(&format!("{text}\n"))
                    .map_err(|error| io_error("write progress", &error))?;
            }
        }
        Ok(())
    }

    fn remember_submitted_task(&mut self, document: &OutputDocument) {
        match document {
            OutputDocument::TaskSubmitted(envelope) => {
                self.last_task_id = Some(envelope.data.task.task_id.clone());
            }
            OutputDocument::ImportSubmitted(envelope) => {
                if let Some(item) = envelope.data.items.first() {
                    self.last_task_id = Some(item.task_id.clone());
                }
            }
            _ => {}
        }
    }

    fn emit_detached(&self) -> Result<(), CliError> {
        let Some(task_id) = &self.last_task_id else {
            return Ok(());
        };
        write_stderr(&format_detached(task_id.as_str()))
            .map_err(|error| io_error("write detach guidance", &error))
    }

    fn finish_progress(&mut self) -> Result<(), CliError> {
        if self.progress_tty {
            let stderr = io::stderr();
            let mut writer = stderr.lock();
            self.terminal
                .clear(&mut writer)
                .map_err(|error| io_error("clear TTY progress", &error))?;
        }
        Ok(())
    }

    fn tick_progress(&mut self) -> Result<(), CliError> {
        if self.json || !self.progress_tty {
            return Ok(());
        }
        let stderr = io::stderr();
        let mut writer = stderr.lock();
        self.terminal
            .tick(&mut writer)
            .map_err(|error| io_error("write TTY progress tick", &error))
    }

    fn emit_time_warning(&mut self) -> Result<(), CliError> {
        let stderr = io::stderr();
        self.time.write_warning(&mut stderr.lock())
    }

    fn render_text(&mut self, document: &OutputDocument) -> Result<(), CliError> {
        let text = render_document(
            document,
            &self.ids,
            self.styles.stdout_color,
            &mut self.plain,
            self.retry_of.as_ref(),
            &mut self.time,
        );
        if !text.is_empty() {
            write_stdout(&format!("{text}\n"))
                .map_err(|error| io_error("write text output", &error))?;
        }
        self.emit_time_warning()?;
        Ok(())
    }
}

fn format_detached(task_id: &str) -> String {
    format!(
        "Detached; task continues.\n\
         Watch:  modelship task --task-id {task_id} --watch\n\
         Cancel: modelship task --task-id {task_id} --cancel\n"
    )
}

fn task_event(document: &OutputDocument) -> Option<&TaskEventData> {
    match document {
        OutputDocument::TaskSnapshot(envelope) => Some(&envelope.data),
        OutputDocument::TaskCompleted(envelope) => Some(&envelope.data),
        OutputDocument::TaskFailed(envelope) => Some(&envelope.data),
        OutputDocument::TaskCanceled(envelope) => Some(&envelope.data),
        _ => None,
    }
}

#[derive(Default)]
struct DisplayIds {
    source_labels: BTreeMap<String, String>,
    ids: BTreeSet<String>,
    display_lengths: HashMap<String, usize>,
}

impl DisplayIds {
    fn observe(&mut self, document: &OutputDocument) {
        match document {
            OutputDocument::ModelshipOverview(envelope) => {
                for item in &envelope.data.active_items {
                    self.observe_model(item);
                }
            }
            OutputDocument::ModelAvailable(envelope) => self.observe_model(&envelope.data.model),
            OutputDocument::TaskSubmitted(envelope) => self.observe_task(&envelope.data.task),
            OutputDocument::ImportSubmitted(envelope) => {
                for item in &envelope.data.items {
                    self.observe_id(item.task_id.as_str());
                }
            }
            OutputDocument::ModelList(envelope) => {
                for item in &envelope.data.items {
                    self.observe_model_list_item(item);
                }
            }
            OutputDocument::ModelInfo(envelope) => {
                self.observe_id(envelope.data.model.model_id.as_str());
                if let Some(task) = &envelope.data.model.latest_task {
                    self.observe_task(task);
                }
            }
            OutputDocument::TaskInfo(envelope) => self.observe_task_detail(&envelope.data.task),
            OutputDocument::ModelsRemoved(envelope) => {
                for item in &envelope.data.items {
                    self.observe_id(item.model_id.as_str());
                }
            }
            OutputDocument::TaskList(envelope) => {
                for item in &envelope.data.items {
                    self.observe_task(item);
                }
            }
            OutputDocument::TaskAction(envelope) => self.observe_task(&envelope.data.task),
            OutputDocument::TaskDeletePlan(envelope) => {
                self.observe_id(envelope.data.task_id.as_str());
            }
            OutputDocument::TaskDeleted(envelope) => {
                self.observe_id(envelope.data.task_id.as_str());
            }
            OutputDocument::TaskSnapshot(envelope) => {
                self.observe_task_detail(&envelope.data.task);
            }
            OutputDocument::TaskCompleted(envelope) => {
                self.observe_task_detail(&envelope.data.task);
            }
            OutputDocument::TaskFailed(envelope) => {
                self.observe_task_detail(&envelope.data.task);
            }
            OutputDocument::TaskCanceled(envelope) => {
                self.observe_task_detail(&envelope.data.task);
            }
            OutputDocument::TransferReceipt(envelope) => {
                self.observe_ids([
                    envelope.data.operation_id.as_str(),
                    envelope.data.local_task_id.as_str(),
                    envelope.data.destination_peer_id.as_str(),
                    envelope.data.remote_task_id.as_str(),
                    envelope.data.remote_model_id.as_str(),
                ]);
            }
            OutputDocument::LoginResult(_)
            | OutputDocument::LogoutResult(_)
            | OutputDocument::RemoteList(_)
            | OutputDocument::RemoteInfo(_)
            | OutputDocument::RemoteAction(_)
            | OutputDocument::Config(_)
            | OutputDocument::ImportPlan(_)
            | OutputDocument::ServerStatus(_)
            | OutputDocument::ServerAction(_)
            | OutputDocument::Error(_) => {}
        }
    }

    fn observe_ids<'a>(&mut self, ids: impl IntoIterator<Item = &'a str>) {
        for id in ids {
            self.observe_id(id);
        }
    }

    fn observe_model(&mut self, model: &modelship_core::v1::contract::ModelSummary) {
        if let Some(model_id) = &model.model_id {
            self.observe_id(model_id.as_str());
        }
        self.observe_id(model.latest_task_id.as_str());
    }

    fn observe_model_list_item(&mut self, model: &ModelListItem) {
        if let Some(model_id) = &model.model_id {
            self.observe_id(model_id.as_str());
        }
        self.observe_id(model.latest_task_id.as_str());
    }

    fn observe_task(&mut self, task: &modelship_core::v1::contract::TaskSummary) {
        self.observe_id(task.task_id.as_str());
        if let Some(model_id) = &task.model_id {
            self.observe_id(model_id.as_str());
        }
    }

    fn observe_task_detail(&mut self, task: &TaskDetail) {
        self.observe_id(task.task_id.as_str());
        if let Some(model_id) = &task.model_id {
            self.observe_id(model_id.as_str());
        }
        if let Some(parent_task_id) = &task.parent_task_id {
            self.observe_id(parent_task_id.as_str());
        }
    }

    fn observe_id(&mut self, full: &str) {
        let full = full.to_owned();
        if !self.ids.insert(full.clone()) {
            return;
        }
        let previous = self.ids.range(..full.clone()).next_back().cloned();
        let next = self
            .ids
            .range((
                std::ops::Bound::Excluded(full.clone()),
                std::ops::Bound::Unbounded,
            ))
            .next()
            .cloned();
        let mut affected = vec![full];
        affected.extend(previous);
        affected.extend(next);
        for id in affected {
            let length = self.unique_suffix_length(&id);
            self.display_lengths.insert(id, length);
        }
    }

    fn unique_suffix_length(&self, full: &str) -> usize {
        let Some((prefix, suffix)) = full.split_once('_') else {
            return full.len();
        };
        let previous = self.ids.range(..full.to_owned()).next_back();
        let next = self
            .ids
            .range((
                std::ops::Bound::Excluded(full.to_owned()),
                std::ops::Bound::Unbounded,
            ))
            .next();
        previous
            .into_iter()
            .chain(next)
            .filter_map(|other| other.strip_prefix(&format!("{prefix}_")))
            .map(|other| common_prefix_length(suffix, other) + 1)
            .max()
            .unwrap_or(12)
            .max(12)
            .min(suffix.len())
    }

    fn display(&self, full: &str) -> String {
        let Some((prefix, suffix)) = full.split_once('_') else {
            return full.to_owned();
        };
        if suffix.len() <= 12 {
            return full.to_owned();
        }
        let length = self.display_lengths.get(full).copied().unwrap_or(12);
        format!("{prefix}_{}", &suffix[..length.min(suffix.len())])
    }
}

fn common_prefix_length(left: &str, right: &str) -> usize {
    left.as_bytes()
        .iter()
        .zip(right.as_bytes())
        .take_while(|(left, right)| left == right)
        .count()
}

fn enum_name<T: Serialize>(value: T) -> String {
    serde_json::to_value(value)
        .ok()
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_else(|| "unknown".to_owned())
}

fn render_document(
    document: &OutputDocument,
    ids: &DisplayIds,
    color: bool,
    progress: &mut PlainRenderer,
    retry_of: Option<&modelship_core::v1::domain::TaskId>,
    time: &mut LocalTimeFormatter,
) -> String {
    match document {
        OutputDocument::ModelshipOverview(envelope) => {
            let data = &envelope.data;
            if data.models.ready == 0 && data.models.active == 0 && data.models.failed == 0 {
                return concat!(
                    "No models are registered.\n",
                    "Pull one with: modelship pull <namespace/repository>\n",
                    "Import one with: modelship import <path>"
                )
                .to_owned();
            }
            let mut output = format!(
                "Models: {} ready, {} active, {} failed\nTasks:  {} active, {} failed",
                data.models.ready,
                data.models.active,
                data.models.failed,
                data.tasks.active,
                data.tasks.failed
            );
            if !data.active_items.is_empty() {
                output.push_str("\n\nACTIVE");
                for item in &data.active_items {
                    write!(
                        output,
                        "\n{}  {}  {}  {}/{}",
                        item.name,
                        enum_name(item.state),
                        progress_percent(&item.progress)
                            .map_or_else(|| "?".to_owned(), |value| format!("{value:.1}%")),
                        format_bytes(item.progress.bytes_completed),
                        item.progress
                            .bytes_total
                            .map_or_else(|| "?".to_owned(), format_bytes)
                    )
                    .expect("writing to a String cannot fail");
                }
            }
            output.push_str("\n\nRun `modelship list` for models or `modelship task` for tasks.");
            output
        }
        OutputDocument::Config(envelope) => format_config(&envelope.data, ids),
        OutputDocument::ModelAvailable(envelope) => format_model_available(envelope, color),
        OutputDocument::TaskSubmitted(envelope) => format_submitted(envelope, ids, retry_of, color),
        OutputDocument::ImportPlan(envelope) => format_import_plan(envelope),
        OutputDocument::ImportSubmitted(envelope) => format_import_submitted(envelope, ids, color),
        OutputDocument::ModelList(envelope) => format_model_list(envelope, ids, time),
        OutputDocument::ModelInfo(envelope) => format_model_info(envelope, ids, time),
        OutputDocument::TaskInfo(envelope) => format_task_info(envelope, ids, time),
        OutputDocument::ModelsRemoved(envelope) => format_removed(envelope, ids, color),
        OutputDocument::TaskList(envelope) => format_task_list(envelope, ids, time),
        OutputDocument::TaskAction(envelope) => format_task_action(envelope, ids, color),
        OutputDocument::TaskDeletePlan(envelope) => format_task_delete_plan(envelope),
        OutputDocument::TaskDeleted(envelope) => format_task_deleted(envelope, color),
        OutputDocument::TaskSnapshot(envelope) => progress.render(&envelope.data, ids, color, true),
        OutputDocument::TaskCompleted(envelope) => {
            progress.render(&envelope.data, ids, color, true)
        }
        OutputDocument::TaskFailed(envelope) => progress.render(&envelope.data, ids, color, true),
        OutputDocument::TaskCanceled(envelope) => progress.render(&envelope.data, ids, color, true),
        OutputDocument::TransferReceipt(envelope) => format!(
            "Transfer committed\nOperation: {}\nLocal task: {}\nDestination: {}\nRemote task: {}\nRemote model: {}\nDigest: {}\nCommitted: {}",
            ids.display(envelope.data.operation_id.as_str()),
            ids.display(envelope.data.local_task_id.as_str()),
            ids.display(envelope.data.destination_peer_id.as_str()),
            ids.display(envelope.data.remote_task_id.as_str()),
            ids.display(envelope.data.remote_model_id.as_str()),
            envelope.data.content_digest,
            time.full(&envelope.data.committed_at),
        ),
        OutputDocument::ServerStatus(envelope) => format_server_status(&envelope.data),
        OutputDocument::ServerAction(envelope) => {
            let mut output = format!(
                "{}: server {}",
                if envelope.data.changed {
                    "Success"
                } else {
                    "No-op"
                },
                enum_name(envelope.data.action)
            );
            output.push('\n');
            output.push_str(&format_server_status(&envelope.data.server));
            output
        }
        OutputDocument::LoginResult(envelope) => format_login_result(envelope, color),
        OutputDocument::LogoutResult(envelope) => format_logout_result(envelope, color),
        OutputDocument::RemoteList(envelope) => format_remote_list(envelope, time),
        OutputDocument::RemoteInfo(envelope) => format_remote_info(envelope, time),
        OutputDocument::RemoteAction(envelope) => format_remote_action(envelope, color, time),
        OutputDocument::Error(envelope) => format_error_line(&envelope.error, None, color),
    }
}

fn format_login_result(envelope: &LoginResultEnvelope, color: bool) -> String {
    let action = if envelope.data.created {
        "Logged in"
    } else {
        "Session reused"
    };
    let mut time = LocalTimeFormatter::default();
    format!(
        "{}\n{}",
        format_result_line(
            ResultStyle::Success,
            &format!("{action}: {}", envelope.data.peer.display),
            color,
        ),
        format_remote_peer(&envelope.data.peer, &mut time)
    )
}

fn format_logout_result(envelope: &LogoutResultEnvelope, color: bool) -> String {
    if envelope.data.items.is_empty() {
        return format_result_line(ResultStyle::Success, "Already logged out", color);
    }
    envelope
        .data
        .items
        .iter()
        .map(|item| {
            let style = if item.result == LogoutItemResult::Pending {
                ResultStyle::Failed
            } else {
                ResultStyle::Success
            };
            format_result_line(
                style,
                &format!("{}: {}", item.node_id, enum_name(item.result)),
                color,
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn format_remote_list(envelope: &RemoteListEnvelope, time: &mut LocalTimeFormatter) -> String {
    if envelope.data.items.is_empty() {
        return append_next_cursor(
            "No remotes.".to_owned(),
            envelope.data.next_cursor.as_deref(),
        );
    }
    let rows = envelope
        .data
        .items
        .iter()
        .map(|peer| {
            let endpoint = peer
                .endpoints
                .iter()
                .find(|endpoint| endpoint.preferred)
                .or_else(|| peer.endpoints.first());
            vec![
                peer.display.clone(),
                peer.node_id.to_string(),
                enum_name(peer.session_state),
                endpoint.map_or_else(|| "-".to_owned(), |endpoint| endpoint.url.clone()),
                endpoint.map_or_else(
                    || "-".to_owned(),
                    |endpoint| time.full(&endpoint.verified_at),
                ),
            ]
        })
        .collect::<Vec<_>>();
    append_next_cursor(
        format_table(
            &["REMOTE", "NODE ID", "SESSION", "ENDPOINT", "VERIFIED"],
            &rows,
        ),
        envelope.data.next_cursor.as_deref(),
    )
}

fn format_remote_info(envelope: &RemoteInfoEnvelope, time: &mut LocalTimeFormatter) -> String {
    format_remote_peer(&envelope.data, time)
}

fn format_remote_action(
    envelope: &RemoteActionEnvelope,
    color: bool,
    time: &mut LocalTimeFormatter,
) -> String {
    format!(
        "{}\n{}",
        format_result_line(
            ResultStyle::Success,
            &format!(
                "{}: {}",
                if envelope.data.changed {
                    "Updated"
                } else {
                    "No-op"
                },
                enum_name(envelope.data.action),
            ),
            color,
        ),
        format_remote_peer(&envelope.data.peer, time),
    )
}

fn format_remote_peer(peer: &RemotePeer, time: &mut LocalTimeFormatter) -> String {
    let endpoint_rows = if peer.endpoints.is_empty() {
        "-".to_owned()
    } else {
        peer.endpoints
            .iter()
            .map(|endpoint| {
                format!(
                    "{}{} [{}; {}; {}]",
                    endpoint.url,
                    if endpoint.preferred {
                        " (preferred)"
                    } else {
                        ""
                    },
                    enum_name(endpoint.trust_mode),
                    endpoint.last_verified_ip.as_deref().unwrap_or("unknown"),
                    time.full(&endpoint.verified_at),
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    };
    format_fields(&[
        ("Node ID:", peer.node_id.to_string()),
        ("Alias:", optional(peer.alias.as_deref()).to_owned()),
        ("Display:", peer.display.clone()),
        ("Session:", enum_name(peer.session_state)),
        (
            "Session expires:",
            peer.session_expires_at
                .as_deref()
                .map_or_else(|| "-".to_owned(), |value| time.full(value)),
        ),
        ("Server revocation:", enum_name(peer.server_revocation)),
        ("Catalog generation:", peer.catalog_generation.to_string()),
        ("Endpoints:", endpoint_rows),
    ])
}

fn format_config(config: &modelship_core::v1::contract::ConfigData, ids: &DisplayIds) -> String {
    format!(
        "Storage: {}\nSources: {}\nPull concurrency: {}",
        config.storage.as_path().display(),
        config
            .sources
            .iter()
            .map(|source| ids.source_labels.get(source).unwrap_or(source).clone())
            .collect::<Vec<_>>()
            .join(","),
        config.pull_concurrency,
    )
}

fn format_server_status(status: &modelship_core::v1::contract::ServerStatusData) -> String {
    let endpoints = if status.connect_endpoints.is_empty() {
        "-".to_owned()
    } else {
        status.connect_endpoints.join(", ")
    };
    format_fields(&[
        ("Node ID:", status.node_id.to_string()),
        ("State:", enum_name(status.runtime_state)),
        ("Desired running:", status.desired_running.to_string()),
        ("Listen:", format!("{}:{}", status.host, status.port)),
        ("Foreground:", status.foreground.to_string()),
        ("TLS mode:", enum_name(status.tls_mode)),
        ("TLS SPKI SHA-256:", status.tls_spki_sha256.clone()),
        ("Key generation:", status.key_generation.to_string()),
        ("Connect endpoints:", endpoints),
        (
            "Last error:",
            status.last_error.clone().unwrap_or_else(|| "-".to_owned()),
        ),
        (
            "Staging:",
            format!(
                "{} / {}",
                format_bytes(status.staging_bytes_used),
                format_bytes(status.staging_bytes_limit)
            ),
        ),
        ("Reclaimable:", status.reclaimable_operations.to_string()),
    ])
}

fn format_model_available(
    envelope: &modelship_core::v1::contract::ModelAvailableEnvelope,
    color: bool,
) -> String {
    let model = &envelope.data.model;
    format!(
        "{}\nRevision: {}\nPath: {}",
        format_result_line(
            ResultStyle::Success,
            &format!("Model {} already available", model.name),
            color,
        ),
        optional(model.resolved_revision.as_deref()),
        model.final_path.as_ref().map_or("-", |path| path.as_str())
    )
}

fn format_submitted(
    envelope: &TaskSubmittedEnvelope,
    ids: &DisplayIds,
    retry_of: Option<&modelship_core::v1::domain::TaskId>,
    color: bool,
) -> String {
    let task = &envelope.data.task;
    let display_task_id = ids.display(task.task_id.as_str());
    let mut message = format!("Task {display_task_id} created");
    if let Some(parent_task_id) = retry_of {
        write!(
            message,
            "; retry of {}",
            ids.display(parent_task_id.as_str())
        )
        .expect("writing to a String cannot fail");
    }
    let mut output = format_result_line(ResultStyle::Success, &message, color);
    if envelope.data.background {
        write!(
            output,
            "\nWatch:  {}\nCancel: {}",
            envelope.data.watch, envelope.data.cancel
        )
        .expect("writing to a String cannot fail");
    }
    output
}

fn format_import_plan(envelope: &ImportPlanEnvelope) -> String {
    let mut output = String::from("Model import plan:");
    for (index, item) in envelope.data.items.iter().enumerate() {
        let (mode, file_handling) = match item.ownership {
            modelship_core::v1::domain::Ownership::External => (
                "external (register in place)",
                "No files will be copied, moved, or deleted.",
            ),
            modelship_core::v1::domain::Ownership::Managed => (
                "managed (copy into ModelShip storage)",
                "Source files will remain unchanged after the copy.",
            ),
        };
        write!(
            output,
            concat!(
                "\n\n  Model {}:\n",
                "    Name:          {}\n",
                "    Source path:   {}\n",
                "    Import mode:   {}\n",
                "    Storage root:  {}\n",
                "    File handling: {}"
            ),
            index + 1,
            item.name,
            item.source_path.as_path().display(),
            mode,
            item.storage_root.as_path().display(),
            file_handling
        )
        .expect("writing to a String cannot fail");
    }
    output
}

fn format_import_submitted(
    envelope: &ImportSubmittedEnvelope,
    ids: &DisplayIds,
    color: bool,
) -> String {
    if envelope.data.background {
        return envelope
            .data
            .items
            .iter()
            .map(|item| {
                let display_task_id = ids.display(item.task_id.as_str());
                format!(
                    "{}\n\
                     Watch:  modelship task --task-id {} --watch\n\
                     Cancel: modelship task --task-id {} --cancel",
                    format_result_line(
                        ResultStyle::Success,
                        &format!("Task {display_task_id} created"),
                        color,
                    ),
                    item.task_id,
                    item.task_id
                )
            })
            .collect::<Vec<_>>()
            .join("\n\n");
    }
    if let [item] = envelope.data.items.as_slice() {
        return format_result_line(
            ResultStyle::Success,
            &format!("Task {} created", ids.display(item.task_id.as_str())),
            color,
        );
    }

    let items = envelope
        .data
        .items
        .iter()
        .map(|item| (ids.display(item.task_id.as_str()), item.name.as_str()))
        .collect::<Vec<_>>();
    let width = items
        .iter()
        .map(|(task_id, _)| measure_text_width(task_id))
        .max()
        .unwrap_or(0);
    let mut output = format_result_line(
        ResultStyle::Success,
        &format!("{} tasks created", envelope.data.items.len()),
        color,
    );
    for (task_id, name) in items {
        let padding = width.saturating_sub(measure_text_width(&task_id));
        write!(output, "\n  {task_id}{}  {name}", " ".repeat(padding))
            .expect("writing to a String cannot fail");
    }
    output
}

fn format_model_list(
    envelope: &ModelListEnvelope,
    ids: &DisplayIds,
    time: &mut LocalTimeFormatter,
) -> String {
    if envelope.data.items.is_empty() {
        return append_next_cursor(
            "No models.".to_owned(),
            envelope.data.next_cursor.as_deref(),
        );
    }
    let rows = envelope
        .data
        .items
        .iter()
        .map(|item| {
            let revision = if matches!(item.state, ModelAvailability::Pending) {
                item.requested_revision
                    .as_deref()
                    .or(item.resolved_revision.as_deref())
            } else {
                item.resolved_revision.as_deref()
            };
            vec![
                ids.display(item.model_id.as_ref().map_or("-", |id| id.as_str())),
                ids.display(item.latest_task_id.as_str()),
                item.name.clone(),
                item.source_display.clone(),
                revision.map_or_else(|| "-".to_owned(), short_revision),
                enum_name(item.state),
                format_percent(progress_percent(&item.progress)),
                item.size_bytes
                    .or(item.progress.bytes_total)
                    .map_or_else(|| "-".to_owned(), format_bytes),
                time.date(&item.created_at),
            ]
        })
        .collect::<Vec<_>>();
    let output = format_table(
        &[
            "MODEL ID", "TASK ID", "MODEL", "SOURCE", "REVISION", "STATE", "PROGRESS", "SIZE",
            "CREATED",
        ],
        &rows,
    );
    append_next_cursor(output, envelope.data.next_cursor.as_deref())
}

fn format_model_info(
    envelope: &ModelInfoEnvelope,
    ids: &DisplayIds,
    time: &mut LocalTimeFormatter,
) -> String {
    let model = &envelope.data.model;
    let (digest_algorithm, content_digest) =
        model
            .content_digest
            .as_ref()
            .map_or(("-".to_owned(), "-".to_owned()), |digest| {
                (
                    enum_name(digest.algorithm.clone()),
                    digest.value.to_string(),
                )
            });
    let rows = [
        ("Model ID:", ids.display(model.model_id.as_str())),
        ("Name:", model.name.clone()),
        ("Source:", model.source_display.clone()),
        ("Label:", optional(model.label.as_deref()).to_owned()),
        (
            "Requested revision:",
            optional(model.requested_revision.as_deref()).to_owned(),
        ),
        ("Resolved revision:", model.resolved_revision.clone()),
        ("State:", enum_name(model.state)),
        ("Created:", time.full(&model.created_at)),
        ("Updated:", time.full(&model.updated_at)),
        (
            "Path:",
            model
                .final_path
                .as_ref()
                .map_or_else(|| "-".to_owned(), ToString::to_string),
        ),
        ("Size:", format_bytes(model.size_bytes)),
        ("Files:", model.file_count.to_string()),
        ("Digest algorithm:", digest_algorithm),
        ("Content digest:", content_digest),
        (
            "Latest task ID:",
            model
                .latest_task
                .as_ref()
                .map_or_else(|| "-".to_owned(), |task| ids.display(task.task_id.as_str())),
        ),
        (
            "Latest task kind:",
            model
                .latest_task
                .as_ref()
                .map_or_else(|| "-".to_owned(), |task| task.kind.to_string()),
        ),
        (
            "Latest task state:",
            model
                .latest_task
                .as_ref()
                .map_or_else(|| "-".to_owned(), |task| task.status.to_string()),
        ),
        ("Ownership:", model.ownership.to_string()),
    ];
    format_fields(&rows)
}

fn format_task_info(
    envelope: &TaskInfoEnvelope,
    ids: &DisplayIds,
    time: &mut LocalTimeFormatter,
) -> String {
    let task = &envelope.data.task;
    let files = format_count_progress(task.progress.files_completed, task.progress.files_total);
    let bytes = format_bytes_progress(task.progress.bytes_completed, task.progress.bytes_total);
    let error_code = task
        .error
        .as_ref()
        .map_or("-".to_owned(), |error| error.code.to_string());
    let error_message = task
        .error
        .as_ref()
        .map_or("-", |error| error.message.as_str());
    let rows = [
        ("Task ID:", ids.display(task.task_id.as_str())),
        ("Kind:", task.kind.to_string()),
        (
            "Model ID:",
            task.model_id
                .as_ref()
                .map_or_else(|| "-".to_owned(), |id| ids.display(id.as_str())),
        ),
        ("State:", task.status.to_string()),
        ("Created:", time.full(&task.created_at)),
        ("Started:", time.optional_full(task.started_at.as_deref())),
        ("Finished:", time.optional_full(task.finished_at.as_deref())),
        (
            "Source:",
            task.source
                .map_or_else(|| "-".to_owned(), |source| source.to_string()),
        ),
        (
            "Import path:",
            task.source_path
                .as_ref()
                .map_or("-", |path| path.as_str())
                .to_owned(),
        ),
        (
            "Target path:",
            task.target_path
                .as_ref()
                .map_or("-", |path| path.as_str())
                .to_owned(),
        ),
        ("Files:", files),
        ("Bytes:", bytes),
        (
            "Speed:",
            task.progress.speed_bytes_per_second.map_or_else(
                || "-".to_owned(),
                |speed| format!("{}/s", format_bytes(speed)),
            ),
        ),
        (
            "ETA:",
            task.progress
                .eta_seconds
                .map_or_else(|| "-".to_owned(), format_eta),
        ),
        (
            "Current file:",
            optional(task.progress.current_file.as_deref()).to_owned(),
        ),
        ("Error code:", error_code),
        ("Error:", error_message.to_owned()),
        (
            "Retryable:",
            if task.retryable { "yes" } else { "no" }.to_owned(),
        ),
    ];
    let mut output = format_fields(&rows);
    for action in &task.actions {
        output.push('\n');
        append_field(&mut output, "Action:", action);
    }
    if !task.files.is_empty() {
        let mut files = task.files.iter().collect::<Vec<_>>();
        files.sort_by(|left, right| {
            left.relative_path
                .as_bytes()
                .cmp(right.relative_path.as_bytes())
        });
        let file_rows = files
            .into_iter()
            .map(|file| {
                vec![
                    enum_name(file.status),
                    file.relative_path.clone(),
                    format_file_progress(file),
                ]
            })
            .collect::<Vec<_>>();
        output.push_str("\n\nFILES\n");
        output.push_str(&format_table(&["STATE", "FILE", "PROGRESS"], &file_rows));
    }
    output
}

fn format_removed(envelope: &ModelsRemovedEnvelope, ids: &DisplayIds, color: bool) -> String {
    envelope
        .data
        .items
        .iter()
        .map(|item| {
            let model_id = ids.display(item.model_id.as_str());
            let action = if item.changed {
                "unregistered"
            } else {
                "already unregistered"
            };
            let path = item.retained_path.as_path().display();
            let message = if item.path_existed {
                format!("Model {model_id} {action}; files kept at {path}")
            } else {
                format!("Model {model_id} {action}; retained path already absent: {path}")
            };
            format_result_line(ResultStyle::Success, &message, color)
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn format_task_list(
    envelope: &TaskListEnvelope,
    ids: &DisplayIds,
    time: &mut LocalTimeFormatter,
) -> String {
    if envelope.data.items.is_empty() {
        return append_next_cursor("No tasks.".to_owned(), envelope.data.next_cursor.as_deref());
    }
    let rows = envelope
        .data
        .items
        .iter()
        .map(|item| {
            vec![
                ids.display(item.task_id.as_str()),
                item.kind.to_string(),
                item.model_name.clone(),
                item.status.to_string(),
                format_percent(progress_percent(&item.progress)),
                time.full(&item.updated_at),
            ]
        })
        .collect::<Vec<_>>();
    let output = format_table(
        &["TASK", "KIND", "MODEL", "STATE", "PROGRESS", "UPDATED"],
        &rows,
    );
    append_next_cursor(output, envelope.data.next_cursor.as_deref())
}

fn append_next_cursor(mut output: String, next_cursor: Option<&str>) -> String {
    if let Some(cursor) = next_cursor {
        output.push_str("\nNext cursor: ");
        output.push_str(cursor);
    }
    output
}

fn format_task_action(envelope: &TaskActionEnvelope, ids: &DisplayIds, color: bool) -> String {
    let task = &envelope.data.task;
    let task_id = ids.display(task.task_id.as_str());
    let message = if envelope.data.changed {
        format!("Task {task_id} canceled")
    } else if task.status == TaskStatus::Canceled {
        format!("Task {task_id} already canceled")
    } else {
        format!("Task {task_id} already completed")
    };
    format_result_line(ResultStyle::Success, &message, color)
}

fn format_task_delete_plan(envelope: &TaskDeletePlanEnvelope) -> String {
    let plan = &envelope.data;
    let reasons = if plan.blocking_reasons.is_empty() {
        "none".to_owned()
    } else {
        plan.blocking_reasons
            .iter()
            .map(|reason| reason.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    };
    format_fields(&[
        ("Task ID:", plan.task_id.to_string()),
        ("Current state:", plan.current_state.to_string()),
        ("State version:", plan.state_version.to_string()),
        (
            "Staging path:",
            plan.staging_path
                .as_ref()
                .map_or_else(|| "-".to_owned(), ToString::to_string),
        ),
        (
            "Staging exists:",
            if plan.staging_existed { "yes" } else { "no" }.to_owned(),
        ),
        ("Staging action:", plan.staging_action.to_string()),
        (
            "Estimated release:",
            format_bytes(plan.staging_bytes_estimate),
        ),
        ("Model registration:", plan.model_registration.to_string()),
        ("Blocking reasons:", reasons),
    ])
}

fn format_task_deleted(envelope: &TaskDeletedEnvelope, color: bool) -> String {
    let result = &envelope.data;
    let action = if result.changed {
        "deleted"
    } else {
        "already deleted"
    };
    format_result_line(
        ResultStyle::Success,
        &format!("Task {} {action}", result.task_id),
        color,
    )
}

fn optional(value: Option<&str>) -> &str {
    value.unwrap_or("-")
}

fn short_revision(value: &str) -> String {
    value.chars().take(8).collect()
}

fn format_percent(percent: Option<f64>) -> String {
    percent.map_or_else(|| "-".to_owned(), |value| format!("{value:.1}%"))
}

fn format_count_progress(completed: u64, total: Option<u64>) -> String {
    total.map_or_else(
        || format!("{completed}/-"),
        |total| format!("{completed}/{total}"),
    )
}

fn format_bytes_progress(completed: u64, total: Option<u64>) -> String {
    total.map_or_else(
        || format!("{}/-", format_bytes(completed)),
        |total| format!("{}/{}", format_bytes(completed), format_bytes(total)),
    )
}

fn format_file_progress(file: &FileProgress) -> String {
    let percent = file.bytes_total.and_then(|total| {
        (total > 0).then(|| {
            #[allow(clippy::cast_precision_loss)]
            let value = (file.bytes_completed.min(total) as f64 / total as f64) * 100.0;
            value
        })
    });
    format!(
        "{}  {}",
        format_percent(percent),
        format_bytes_progress(file.bytes_completed, file.bytes_total)
    )
}

fn format_fields(rows: &[(&str, String)]) -> String {
    let mut output = String::new();
    for (index, (label, value)) in rows.iter().enumerate() {
        if index > 0 {
            output.push('\n');
        }
        append_field(&mut output, label, value);
    }
    output
}

fn append_field(output: &mut String, label: &str, value: &str) {
    output.push_str(label);
    output.extend(std::iter::repeat_n(
        ' ',
        19_usize.saturating_sub(measure_text_width(label)).max(1),
    ));
    output.push_str(value);
}

fn format_table(headers: &[&str], rows: &[Vec<String>]) -> String {
    let mut widths = headers
        .iter()
        .map(|header| measure_text_width(header))
        .collect::<Vec<_>>();
    for row in rows {
        for (index, value) in row.iter().enumerate() {
            widths[index] = widths[index].max(measure_text_width(value));
        }
    }
    let mut output = String::new();
    append_table_row(
        &mut output,
        &headers
            .iter()
            .map(|value| (*value).to_owned())
            .collect::<Vec<_>>(),
        &widths,
    );
    for row in rows {
        output.push('\n');
        append_table_row(&mut output, row, &widths);
    }
    output
}

fn append_table_row(output: &mut String, row: &[String], widths: &[usize]) {
    for (index, value) in row.iter().enumerate() {
        output.push_str(value);
        if index + 1 < row.len() {
            let padding = widths[index]
                .saturating_sub(measure_text_width(value))
                .saturating_add(2);
            output.extend(std::iter::repeat_n(' ', padding));
        }
    }
}

#[path = "progress.rs"]
mod progress;
use progress::{PlainRenderer, TtyRenderer};

fn task_identity(task: &TaskDetail, _ids: &DisplayIds) -> String {
    let mut lines = vec![
        format!("Task:        {}", task.task_id),
        format!("Operation:   {}", task.kind),
        format!("Model:       {}", task.model_name),
    ];
    match task.kind {
        TaskKind::Pull => {
            if let Some(source) = task.source {
                lines.push(format!("Source:      {source}"));
            }
            if let Some(revision) = task
                .resolved_revision
                .as_deref()
                .or(task.requested_revision.as_deref())
            {
                lines.push(format!("Revision:    {revision}"));
            }
        }
        TaskKind::Import => {
            if let Some(source_path) = &task.source_path {
                lines.push(format!("Source path: {}", source_path.as_path().display()));
            }
        }
        TaskKind::Push | TaskKind::Receive => {
            if let Some(peer_id) = &task.remote_peer_id {
                lines.push(format!("Remote peer: {peer_id}"));
            }
        }
    }
    lines.join("\n")
}

#[cfg(test)]
fn show_storing(task: &TaskDetail) -> bool {
    task.kind == TaskKind::Pull
        && task.status == TaskStatus::Downloading
        && !task.files.is_empty()
        && task
            .files
            .iter()
            .all(|file| matches!(file.status, FileStatus::Cached | FileStatus::Completed))
}

#[allow(clippy::cast_precision_loss)]
fn progress_percent(progress: &Progress) -> Option<f64> {
    progress.percent.or_else(|| {
        progress
            .bytes_total
            .filter(|total| *total > 0)
            .map(|total| progress.bytes_completed as f64 * 100.0 / total as f64)
    })
}

#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss
)]
fn bar(percent: Option<f64>, color: bool) -> String {
    let filled = percent
        .map_or(0, |value| {
            ((value.clamp(0.0, 100.0) / 100.0) * BAR_WIDTH as f64).round() as usize
        })
        .min(BAR_WIDTH);
    let downloaded = "━".repeat(filled);
    let remaining = BAR_WIDTH - filled;
    if !color {
        return format!("{downloaded}{}", "─".repeat(remaining));
    }

    format!(
        "{}{}",
        ansi(&downloaded, "32", true),
        ansi(&"━".repeat(remaining), "38;5;8", true)
    )
}

fn format_eta(seconds: u64) -> String {
    format!(
        "{:02}:{:02}:{:02}",
        seconds / 3600,
        (seconds % 3600) / 60,
        seconds % 60
    )
}

fn verification_summary(task: &TaskDetail, color: bool) -> String {
    match task.status {
        TaskStatus::Completed => format_result_line(
            ResultStyle::Success,
            &format!(
                "Task completed: {} files, {} verified",
                task.progress
                    .files_total
                    .unwrap_or(task.progress.files_completed),
                format_bytes(
                    task.progress
                        .bytes_total
                        .unwrap_or(task.progress.bytes_completed)
                )
            ),
            color,
        ),
        TaskStatus::Failed => format_result_line(
            ResultStyle::Failed,
            &format!(
                "Task failed: {}",
                task.error
                    .as_ref()
                    .map_or("verification failed", |error| error.message.as_str())
            ),
            color,
        ),
        TaskStatus::Canceled => format_result_line(
            ResultStyle::Failed,
            "Task did not complete: canceled",
            color,
        ),
        _ => String::new(),
    }
}

fn task_summary_line(task: &TaskDetail, color: bool) -> String {
    match task.status {
        TaskStatus::Completed => format_result_line(
            ResultStyle::Success,
            &format!(
                "Task completed: {} files, {}",
                task.progress
                    .files_total
                    .unwrap_or(task.progress.files_completed),
                format_bytes(
                    task.progress
                        .bytes_total
                        .unwrap_or(task.progress.bytes_completed)
                )
            ),
            color,
        ),
        TaskStatus::Failed => format_result_line(
            ResultStyle::Failed,
            &format!(
                "Task failed: {}",
                task.error
                    .as_ref()
                    .map_or("task failed", |error| error.message.as_str())
            ),
            color,
        ),
        TaskStatus::Canceled => format_result_line(
            ResultStyle::Failed,
            "Task did not complete: canceled",
            color,
        ),
        _ => format!("Task {}", task.status),
    }
}

#[allow(clippy::cast_precision_loss)]
fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

fn ansi(value: &str, code: &str, enabled: bool) -> String {
    if enabled {
        format!("\x1b[{code}m{value}\x1b[0m")
    } else {
        value.to_owned()
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::{self, BufRead, Read};
    use std::path::PathBuf;

    use super::*;
    use modelship_core::v1::contract::CandidateState;
    use modelship_core::v1::ipc::MAX_CANDIDATES;
    use modelship_core::v1::request::local_model_name;
    use serde_json::Value;

    pub(super) const TASK_A: &str = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const TASK_B: &str = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW";

    fn frozen_examples() -> Value {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../docs/contracts/cli-output-v2.examples.json");
        serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap()
    }

    fn model_list_v3_examples() -> Value {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../docs/contracts/cli-model-list-v3.examples.json");
        serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap()
    }

    fn config_v3_examples() -> Value {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../docs/contracts/cli-config-v3.examples.json");
        serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap()
    }

    fn frozen_value(name: &str) -> Value {
        frozen_examples()["examples"]
            .as_array()
            .unwrap()
            .iter()
            .find(|example| example["name"] == name)
            .unwrap()["document"]
            .clone()
    }

    fn model_list_v3_value() -> Value {
        model_list_v3_examples()["examples"][0]["document"].clone()
    }

    fn config_v3_value() -> Value {
        config_v3_examples()["examples"][0]["document"].clone()
    }

    fn frozen_document(name: &str) -> OutputDocument {
        serde_json::from_value(frozen_value(name)).unwrap()
    }

    fn test_time_formatter() -> LocalTimeFormatter {
        LocalTimeFormatter::with_offset(UtcOffset::UTC)
    }

    fn selection_candidate(index: usize) -> Candidate {
        let exact_target = format!("mdl_{index:012}{}", "0".repeat(14));
        Candidate {
            resource_type: CandidateResourceType::Model,
            exact_target: exact_target.clone(),
            model_id: Some(exact_target.parse().unwrap()),
            task_id: None,
            name: "Acme/Fixture".to_owned(),
            kind: None,
            source: Some(modelship_core::v1::domain::ModelSource::Modelscope),
            resolved_revision: Some(format!("{index:040x}")),
            state: CandidateState::Ready,
            progress: None,
            error_code: None,
            error_message: None,
            storage_root: Some(modelship_core::v1::domain::CanonicalPath::new("/models").unwrap()),
            path: Some(
                modelship_core::v1::domain::CanonicalPath::new(format!(
                    "/models/Acme/Fixture-{index}"
                ))
                .unwrap(),
            ),
            size_bytes: Some(index as u64),
            created_at: "2026-08-27T13:07:48.508Z".to_owned(),
            updated_at: "2026-08-27T13:08:48.508Z".to_owned(),
            finished_at: None,
        }
    }

    fn selection_candidates(count: usize) -> Vec<Candidate> {
        (1..=count).map(selection_candidate).collect()
    }

    fn task_selection_candidate(index: usize) -> Candidate {
        let mut candidate = selection_candidate(index);
        let exact_target = format!("tsk_{index:012}{}", "0".repeat(14));
        candidate.resource_type = CandidateResourceType::Task;
        candidate.exact_target = exact_target.clone();
        candidate.model_id = None;
        candidate.task_id = Some(exact_target.parse().unwrap());
        candidate.kind = Some(TaskKind::Pull);
        candidate
    }

    fn task_selection_candidates(count: usize) -> Vec<Candidate> {
        (1..=count).map(task_selection_candidate).collect()
    }

    fn selection_display_ids(candidates: &[Candidate]) -> DisplayIds {
        let mut ids = DisplayIds::default();
        ids.observe_ids(
            candidates
                .iter()
                .map(|candidate| candidate.exact_target.as_str()),
        );
        ids
    }

    #[test]
    fn model_candidate_table_is_compact_and_keeps_full_revisions() {
        let candidates = selection_candidates(5);
        let ids = selection_display_ids(&candidates);
        let rendered = format_candidate_table(
            ResolveAction::Show,
            &candidates,
            1,
            Some(&ids),
            &mut test_time_formatter(),
        );

        assert_eq!(rendered.lines().count(), 6);
        assert!(rendered.starts_with("#  MODEL ID"));
        assert!(rendered.contains("NAME"));
        assert!(rendered.contains("Acme/Fixture"));
        assert!(rendered.contains("0000000000000000000000000000000000000005"));
        assert!(rendered.contains("mdl_000000000005"));
        for omitted in ["STORAGE ROOT", "PATH", "UPDATED"] {
            assert!(!rendered.contains(omitted));
        }
    }

    #[test]
    fn mixed_show_candidates_use_two_sections_and_one_global_numbering_sequence() {
        let mut candidates = vec![selection_candidate(1), task_selection_candidate(2)];
        candidates[0].name = "Same/Name".to_owned();
        candidates[1].name = "Same/Name".to_owned();
        let ids = selection_display_ids(&candidates);

        let rendered = format_candidate_table(
            ResolveAction::Show,
            &candidates,
            7,
            Some(&ids),
            &mut test_time_formatter(),
        );

        assert!(rendered.starts_with("Models:\n#  MODEL ID"));
        assert!(rendered.contains("\nTasks:\n#  TASK ID"));
        assert!(rendered.lines().any(|line| line.starts_with("7  ")));
        assert!(rendered.lines().any(|line| line.starts_with("8  ")));
    }

    #[test]
    fn retry_candidate_renders_error_code_and_summary() {
        let mut candidate = task_selection_candidate(1);
        candidate.state = CandidateState::Failed;
        candidate.error_code = Some(ErrorCode::NetworkError.to_string());
        candidate.error_message = Some("connection reset while downloading weights".to_owned());
        candidate.finished_at = Some("2026-08-27T13:09:48.508Z".to_owned());
        let candidates = [candidate];
        let ids = selection_display_ids(&candidates);

        let rendered = format_candidate_table(
            ResolveAction::TaskRetry,
            &candidates,
            1,
            Some(&ids),
            &mut test_time_formatter(),
        );

        assert!(rendered.contains("ERROR CODE"));
        assert!(rendered.contains("NETWORK_ERROR"));
        assert!(rendered.contains("ERROR"));
        assert!(rendered.contains("connection reset while downloading weights"));
        assert!(rendered.contains("FINISHED"));
        assert!(!rendered.contains("PROGRESS"));
        assert!(!rendered.contains("UPDATED"));
    }

    #[test]
    fn task_candidate_table_uses_full_remote_revision_and_local_origin() {
        let remote_revision = "a".repeat(40);
        let mut remote = task_selection_candidate(1);
        remote.resolved_revision = Some(remote_revision.clone());
        remote.progress = Some(37.5);
        let mut local = task_selection_candidate(2);
        local.source = Some(ModelSource::Local);
        local.resolved_revision = None;
        local.path =
            Some(modelship_core::v1::domain::CanonicalPath::new("/imports/local-fixture").unwrap());
        local.progress = Some(12.0);
        let candidates = [remote, local];
        let ids = selection_display_ids(&candidates);

        let rendered = format_candidate_table(
            ResolveAction::TaskWatch,
            &candidates,
            1,
            Some(&ids),
            &mut test_time_formatter(),
        );

        assert!(rendered.starts_with("#  TASK ID"));
        assert!(rendered.contains(&format!("modelscope@{remote_revision}")));
        assert!(rendered.contains("/imports/local-fixture"));
        assert!(rendered.contains("PROGRESS"));
        assert!(rendered.contains("UPDATED"));
        assert!(!rendered.contains("ERROR CODE"));
        assert!(!rendered.contains("FINISHED"));
    }

    struct InterruptedReader;

    impl Read for InterruptedReader {
        fn read(&mut self, _buffer: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::from(io::ErrorKind::Interrupted))
        }
    }

    impl BufRead for InterruptedReader {
        fn fill_buf(&mut self) -> io::Result<&[u8]> {
            Err(io::Error::from(io::ErrorKind::Interrupted))
        }

        fn consume(&mut self, _amount: usize) {}

        fn read_line(&mut self, _buffer: &mut String) -> io::Result<usize> {
            Err(io::Error::from(io::ErrorKind::Interrupted))
        }
    }

    fn render_frozen(name: &str) -> String {
        render_value(frozen_value(name))
    }

    fn render_value(value: Value) -> String {
        let document: OutputDocument = serde_json::from_value(value).unwrap();
        let mut ids = DisplayIds::default();
        ids.observe(&document);
        render_document(
            &document,
            &ids,
            false,
            &mut PlainRenderer::default(),
            None,
            &mut test_time_formatter(),
        )
    }

    fn terminal_event(task_id: &str) -> TaskEventData {
        TaskEventData {
            task: TaskDetail {
                task_id: task_id.parse().unwrap(),
                kind: modelship_core::v1::domain::TaskKind::Import,
                model_id: None,
                parent_task_id: None,
                model_name: "fixture".to_owned(),
                status: TaskStatus::Completed,
                state_version: 1,
                source: Some(modelship_core::v1::domain::ModelSource::Local),
                source_path: Some(
                    modelship_core::v1::domain::CanonicalPath::new("/data/models/fixture").unwrap(),
                ),
                storage_root: modelship_core::v1::domain::CanonicalPath::new("/models").unwrap(),
                target_path: None,
                requested_model_ref: None,
                requested_revision: None,
                resolved_revision: None,
                progress: Progress {
                    bytes_total: Some(4),
                    bytes_completed: 4,
                    files_total: Some(1),
                    files_completed: 1,
                    speed_bytes_per_second: None,
                    eta_seconds: None,
                    percent: Some(100.0),
                    current_file: None,
                },
                files: Vec::new(),
                files_page_complete: true,
                files_next_cursor: None,
                error: None,
                retryable: false,
                actions: Vec::new(),
                remote_peer_id: None,
                remote_task_id: None,
                remote_model_id: None,
                operation_id: None,
                remote_commit_status: None,
                remote_cancel_pending: false,
                progress_phase: None,
                created_at: "2026-08-21T00:00:00.000Z".to_owned(),
                updated_at: "2026-08-21T00:00:01.000Z".to_owned(),
                started_at: Some("2026-08-21T00:00:00.000Z".to_owned()),
                finished_at: Some("2026-08-21T00:00:01.000Z".to_owned()),
            },
        }
    }

    fn pull_event(task_id: &str) -> TaskEventData {
        let mut event = terminal_event(task_id);
        event.task.kind = TaskKind::Pull;
        event.task.model_name = "Qwen/Qwen3.6-27B".to_owned();
        event.task.source = Some(modelship_core::v1::domain::ModelSource::Modelscope);
        event.task.source_path = None;
        event.task.requested_model_ref = Some("Qwen/Qwen3.6-27B@main".to_owned());
        event.task.requested_revision = Some("main".to_owned());
        event.task.resolved_revision = Some("a17c9d1e".to_owned());
        event
    }

    pub(super) fn downloading_pull_event(task_id: &str, statuses: &[FileStatus]) -> TaskEventData {
        let mut event = pull_event(task_id);
        event.task.status = TaskStatus::Downloading;
        event.task.finished_at = None;
        event.task.progress = Progress {
            bytes_total: Some(statuses.len() as u64 * 7),
            bytes_completed: statuses
                .iter()
                .filter(|status| matches!(status, FileStatus::Cached | FileStatus::Completed))
                .count() as u64
                * 7,
            files_total: Some(statuses.len() as u64),
            files_completed: statuses
                .iter()
                .filter(|status| matches!(status, FileStatus::Cached | FileStatus::Completed))
                .count() as u64,
            speed_bytes_per_second: None,
            eta_seconds: None,
            percent: None,
            current_file: None,
        };
        event.task.files = statuses
            .iter()
            .enumerate()
            .map(|(index, status)| FileProgress {
                file_index: Some(index as u64),
                relative_path: format!("weights-{index}.bin"),
                status: *status,
                bytes_total: Some(7),
                bytes_completed: if matches!(status, FileStatus::Cached | FileStatus::Completed) {
                    7
                } else {
                    0
                },
                speed_bytes_per_second: None,
                eta_seconds: None,
                checksum_algorithm: modelship_core::v1::contract::ChecksumAlgorithm::None,
                checksum_value: None,
            })
            .collect();
        event
    }

    fn active_model(task_id: &str) -> ModelListItem {
        ModelListItem {
            model_id: None,
            latest_task_id: task_id.parse().unwrap(),
            name: "fixture".to_owned(),
            source: modelship_core::v1::domain::ModelSource::Local,
            source_display: "local".to_owned(),
            source_peer_id: None,
            source_alias: None,
            source_ip: None,
            source_endpoint: None,
            remote_origin: None,
            requested_revision: None,
            resolved_revision: None,
            content_digest: None,
            label: None,
            state: ModelAvailability::Pending,
            ownership: modelship_core::v1::domain::Ownership::External,
            storage_root: Some(modelship_core::v1::domain::CanonicalPath::new("/models").unwrap()),
            final_path: None,
            size_bytes: None,
            file_count: None,
            progress: Progress {
                bytes_total: None,
                bytes_completed: 0,
                files_total: None,
                files_completed: 0,
                speed_bytes_per_second: None,
                eta_seconds: None,
                percent: None,
                current_file: None,
            },
            created_at: "2026-08-21T00:00:00.000Z".to_owned(),
            updated_at: "2026-08-21T00:00:01.000Z".to_owned(),
            removed_at: None,
            superseded_at: None,
        }
    }

    fn active_task(task_id: &str) -> TaskSummary {
        let mut task: TaskSummary =
            serde_json::from_value(frozen_value("pull-submitted")["data"]["task"].clone()).unwrap();
        task.task_id = task_id.parse().unwrap();
        task.status = TaskStatus::Resolving;
        task
    }

    #[test]
    fn selector_closes_zero_one_and_interrupted_boundaries() {
        let mut output = Vec::new();
        let error = select_candidate_from(
            &mut io::Cursor::new(Vec::<u8>::new()),
            &mut output,
            "Acme/Fixture",
            ResolveAction::Show,
            &[],
            &DisplayIds::default(),
            &mut test_time_formatter(),
        )
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::IpcProtocolError);
        assert!(output.is_empty());

        let one = selection_candidates(1);
        let one_ids = selection_display_ids(&one);
        let selected = select_candidate_from(
            &mut io::Cursor::new(b"q\n"),
            &mut output,
            "Acme/Fixture",
            ResolveAction::Show,
            &one,
            &one_ids,
            &mut test_time_formatter(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            selected.exact_target,
            format!("mdl_{:012}{}", 1, "0".repeat(14))
        );
        assert!(output.is_empty());

        let interrupted = selection_candidates(2);
        let interrupted_ids = selection_display_ids(&interrupted);
        let error = select_candidate_from(
            &mut InterruptedReader,
            &mut output,
            "Acme/Fixture",
            ResolveAction::Show,
            &interrupted,
            &interrupted_ids,
            &mut test_time_formatter(),
        )
        .unwrap_err();
        assert_eq!(
            error.details[INTERRUPTED_DETAIL],
            serde_json::Value::Bool(true)
        );
    }

    #[test]
    fn selector_handles_single_page_sizes_and_explicit_cancellation() {
        for count in [2, 5, 20] {
            let candidates = selection_candidates(count);
            let ids = selection_display_ids(&candidates);
            let mut output = Vec::new();
            let selected = select_candidate_from(
                &mut io::Cursor::new(format!("{count}\n")),
                &mut output,
                "Acme/Fixture",
                ResolveAction::Show,
                &candidates,
                &ids,
                &mut test_time_formatter(),
            )
            .unwrap()
            .unwrap();
            assert_eq!(
                selected.exact_target,
                format!("mdl_{count:012}{}", "0".repeat(14))
            );
            let output = String::from_utf8(output).unwrap();
            assert!(output.contains(&format!("Select [1-{count}] or q to cancel:")));
            assert!(!output.contains("n for next"));
            if count == 5 {
                assert_eq!(output.lines().filter(|line| !line.is_empty()).count(), 8);
            }
        }

        for input in [b"q\n".as_slice(), b"".as_slice()] {
            let candidates = selection_candidates(2);
            let ids = selection_display_ids(&candidates);
            let mut output = Vec::new();
            let selected = select_candidate_from(
                &mut io::Cursor::new(input),
                &mut output,
                "Acme/Fixture",
                ResolveAction::Remove,
                &candidates,
                &ids,
                &mut test_time_formatter(),
            )
            .unwrap();
            assert!(selected.is_none());
            assert!(String::from_utf8(output).unwrap().contains("Canceled."));
        }
    }

    #[test]
    fn selector_pages_with_global_numbers_and_reprompts_invalid_input() {
        let candidates = task_selection_candidates(21);
        let ids = selection_display_ids(&candidates);
        let mut output = Vec::new();
        let selected = select_candidate_from(
            &mut io::Cursor::new(b"p\n22\n\nn\n1\np\nn\n21\n"),
            &mut output,
            "Acme/Fixture",
            ResolveAction::TaskRetry,
            &candidates,
            &ids,
            &mut test_time_formatter(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            selected.exact_target,
            format!("tsk_{:012}{}", 21, "0".repeat(14))
        );
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains("Select [1-20], n for next, p for previous, or q to cancel:"));
        assert!(output.contains("Select [21-21], n for next, p for previous, or q to cancel:"));
        assert!(output.contains("Already on the first page."));
        assert!(
            output
                .matches("Enter a displayed number or q to cancel.")
                .count()
                >= 2
        );
    }

    #[test]
    fn selector_accepts_the_safe_maximum_without_rendering_hidden_pages() {
        let candidates = selection_candidates(MAX_CANDIDATES);
        let ids = selection_display_ids(&candidates);
        let mut output = Vec::new();
        assert!(
            select_candidate_from(
                &mut io::Cursor::new(b"q\n"),
                &mut output,
                "Acme/Fixture",
                ResolveAction::Show,
                &candidates,
                &ids,
                &mut test_time_formatter(),
            )
            .unwrap()
            .is_none()
        );
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains("mdl_000000000020"));
        assert!(!output.contains("mdl_000000000021"));
        assert!(output.contains("Select [1-20], n for next, p for previous, or q to cancel:"));
    }

    #[test]
    fn delete_candidate_table_keeps_full_task_ids() {
        let candidates = task_selection_candidates(2);
        let ids = selection_display_ids(&candidates);
        let rendered = format_candidate_table(
            ResolveAction::TaskDelete,
            &candidates,
            0,
            Some(&ids),
            &mut test_time_formatter(),
        );
        assert!(rendered.contains(&candidates[0].exact_target));
        assert!(rendered.contains(&candidates[1].exact_target));
    }

    #[test]
    fn task_delete_confirmation_accepts_only_one_exact_lowercase_yes() {
        for (input, expected) in [
            ("yes\n", true),
            ("YES\n", false),
            ("yes \n", false),
            ("\n", false),
        ] {
            let mut output = Vec::new();
            assert_eq!(
                confirm_task_delete_from(&mut io::Cursor::new(input.as_bytes()), &mut output,)
                    .unwrap(),
                expected,
            );
            assert!(String::from_utf8(output).unwrap().contains("this task"));
        }
    }

    #[test]
    fn remove_confirmation_accepts_only_exact_lowercase_yes() {
        let mut output = Vec::new();
        assert!(
            confirm_remove_from(
                &mut io::Cursor::new(b"YES\ninvalid\nyes\n"),
                &mut output,
                false
            )
            .unwrap()
        );
        let output = String::from_utf8(output).unwrap();
        assert_eq!(
            output
                .matches("Enter \"yes\" to continue or \"no\" to cancel.")
                .count(),
            2
        );

        for input in ["no\n", "n\n", "q\n", "\n", ""] {
            let mut output = Vec::new();
            assert!(
                !confirm_remove_from(&mut io::Cursor::new(input.as_bytes()), &mut output, true,)
                    .unwrap()
            );
            let output = String::from_utf8(output).unwrap();
            assert!(output.contains("these registrations"));
            assert!(output.contains("Removal canceled."));
        }
    }

    #[test]
    fn core_id_collision_alternatives_preserve_cli_behavior_options() {
        let candidates = selection_candidates(2);
        let mut remove = ambiguity_error(
            &TargetQuery::universal("mdl_01ARZ3NDEKTS"),
            ResolveAction::Remove,
            &candidates,
            ResolutionOptions::default(),
        );
        preserve_resolution_options(
            &mut remove,
            ResolveAction::Remove,
            ResolutionOptions {
                json: true,
                yes: true,
                ..ResolutionOptions::default()
            },
        );
        for alternative in remove.details["alternative_actions"].as_array().unwrap() {
            assert!(alternative.as_str().unwrap().ends_with(" --yes --json"));
        }

        let mut retry = ambiguity_error(
            &TargetQuery::universal("tsk_01ARZ3NDEKTS"),
            ResolveAction::TaskRetry,
            &candidates,
            ResolutionOptions::default(),
        );
        preserve_resolution_options(
            &mut retry,
            ResolveAction::TaskRetry,
            ResolutionOptions {
                json: true,
                fresh: true,
                background: true,
                ..ResolutionOptions::default()
            },
        );
        for alternative in retry.details["alternative_actions"].as_array().unwrap() {
            assert!(
                alternative
                    .as_str()
                    .unwrap()
                    .ends_with(" --fresh --background --json")
            );
        }
    }

    #[test]
    fn remove_group_alternatives_posix_quote_visible_shell_metacharacters() {
        let name = local_model_name("O'Brien;$(touch)").unwrap();
        let query = TargetQuery::name_filter(&name, Some(ModelSource::Local));

        assert_eq!(
            remove_confirmation_command(&query, true, false),
            "modelship remove --name 'O'\\''Brien;$(touch)' --source local --all-revisions --yes"
        );

        let safe = TargetQuery::name_filter(
            &local_model_name("Qwen/Qwen3").unwrap(),
            Some(ModelSource::Modelscope),
        );
        assert_eq!(
            remove_confirmation_command(&safe, true, true),
            "modelship remove --name 'Qwen/Qwen3' --source modelscope --all-revisions --yes --json"
        );
    }

    #[test]
    fn discovery_commands_preserve_explicit_name_filters() {
        let name = local_model_name("Qwen/Qwen3").unwrap();
        let query = TargetQuery::name_filter(&name, Some(ModelSource::Local));
        assert_eq!(
            discovery_command(&query, ResolveAction::Show),
            "modelship list --name 'Qwen/Qwen3' --source local"
        );
        assert_eq!(
            discovery_command(&query, ResolveAction::TaskWatch),
            "modelship task --name 'Qwen/Qwen3' --source local"
        );

        let universal = TargetQuery::universal("Qwen/Qwen3");
        assert_eq!(
            discovery_command(&universal, ResolveAction::Show),
            "modelship list Qwen/Qwen3"
        );
        assert_eq!(
            discovery_command(&universal, ResolveAction::TaskWatch),
            "modelship task Qwen/Qwen3"
        );
    }

    #[test]
    fn local_time_uses_historical_offsets_crosses_dates_and_warns_once() {
        let shanghai = UtcOffset::from_hms(8, 0, 0).unwrap();
        assert_eq!(
            localize_timestamp_with(
                "2026-08-27T13:07:48.508Z",
                "[year]-[month]-[day] [hour]:[minute]:[second].[subsecond digits:3]",
                |_| Some(shanghai),
            )
            .unwrap(),
            "2026-08-27 21:07:48.508"
        );
        assert_eq!(
            localize_timestamp_with(
                "2026-08-27T18:30:00.000Z",
                "[year]-[month]-[day]",
                |_| Some(shanghai),
            )
            .unwrap(),
            "2026-08-28"
        );

        let winter = localize_timestamp_with(
            "2026-01-15T12:00:00.000Z",
            "[year]-[month]-[day] [hour]:[minute]:[second].[subsecond digits:3]",
            |timestamp| {
                assert_eq!(timestamp.month(), time::Month::January);
                UtcOffset::from_hms(-5, 0, 0).ok()
            },
        )
        .unwrap();
        let summer = localize_timestamp_with(
            "2026-07-15T12:00:00.000Z",
            "[year]-[month]-[day] [hour]:[minute]:[second].[subsecond digits:3]",
            |timestamp| {
                assert_eq!(timestamp.month(), time::Month::July);
                UtcOffset::from_hms(-4, 0, 0).ok()
            },
        )
        .unwrap();
        assert_eq!(winter, "2026-01-15 07:00:00.000");
        assert_eq!(summer, "2026-07-15 08:00:00.000");
        assert!(!winter.contains('Z') && !winter.contains('+'));
        assert!(!summer.contains('Z') && !summer.contains('+'));

        let mut formatter = LocalTimeFormatter::default();
        assert_eq!(formatter.full("invalid"), "-");
        assert_eq!(formatter.full("also-invalid"), "-");
        let mut warnings = Vec::new();
        formatter.write_warning(&mut warnings).unwrap();
        formatter.write_warning(&mut warnings).unwrap();
        assert_eq!(
            String::from_utf8(warnings)
                .unwrap()
                .matches(LOCAL_TIME_WARNING)
                .count(),
            1
        );
    }

    #[test]
    fn display_ids_extend_only_on_prefix_collision() {
        let mut ids = DisplayIds::default();
        ids.observe_ids([
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "mdl_01ARZ3NDEKTSW4RRFFQ69G5FAW",
        ]);
        assert_eq!(
            ids.display("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV"),
            "mdl_01ARZ3NDEKTSV"
        );
    }

    #[test]
    fn ansi_is_disabled_for_plain_output() {
        assert!(!ansi("x", "31", false).contains('\x1b'));
    }

    #[test]
    fn result_prefix_color_is_scoped_to_the_prefix() {
        assert_eq!(
            format_result_line(ResultStyle::Success, "Task tsk_full deleted", true),
            "\x1b[32m✓ Success:\x1b[0m Task tsk_full deleted"
        );
        assert_eq!(
            format_result_line(ResultStyle::Failed, "permission denied", true),
            "\x1b[31m✗ Failed:\x1b[0m permission denied"
        );
        assert_eq!(
            format_result_line(ResultStyle::Success, "done", false),
            "✓ Success: done"
        );
    }

    #[test]
    fn stream_styles_are_independent_and_no_color_wins() {
        let styles = StreamStyles::new(true, false, false);
        assert!(styles.stdout_color);
        assert!(!styles.stderr_color);

        let styles = StreamStyles::new(false, true, false);
        assert!(!styles.stdout_color);
        assert!(styles.stderr_color);

        let styles = StreamStyles::new(true, true, false);
        assert!(styles.stdout_color);
        assert!(styles.stderr_color);

        let styles = StreamStyles::new(true, true, true);
        assert!(!styles.stdout_color);
        assert!(!styles.stderr_color);
    }

    #[test]
    fn task_delete_blockers_have_complete_order_preserving_human_mapping() {
        use modelship_core::v1::domain::TaskDeleteBlockingReason as Reason;

        let reasons = [
            (
                Reason::StateNotTerminal,
                "task state is not failed or canceled",
            ),
            (Reason::HasChildren, "child tasks must be deleted first"),
            (
                Reason::ActiveDescendant,
                "an active descendant task still exists",
            ),
            (Reason::WorkerRunning, "a worker is still running"),
            (Reason::JournalPending, "task recovery is still pending"),
            (
                Reason::ActiveIntent,
                "another deletion is already in progress",
            ),
            (
                Reason::SharedStagingInUse,
                "shared staging is still used by an active or retryable task",
            ),
            (
                Reason::ModelReferenceConflict,
                "model registration relationships do not permit deletion",
            ),
        ];
        for (reason, expected) in reasons {
            assert_eq!(task_delete_blocking_reason(reason), expected);
        }

        let error = CliError {
            code: ErrorCode::TaskNotDeletable,
            message: "machine message remains unchanged".to_owned(),
            retryable: false,
            action: None,
            details: BTreeMap::new(),
        };
        let context = HumanErrorContext::TaskDelete {
            task_id: TASK_A.parse().unwrap(),
            blocking_reasons: vec![Reason::HasChildren, Reason::ActiveDescendant],
        };
        assert_eq!(
            format_error_line(&error, Some(&context), false),
            concat!(
                "✗ Failed: Task tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV could not be deleted: ",
                "child tasks must be deleted first; an active descendant task still exists"
            )
        );
        assert_eq!(error.message, "machine message remains unchanged");
        assert!(error.details.is_empty());
    }

    #[test]
    fn progress_bar_preserves_the_legacy_continuous_track() {
        assert_eq!(bar(Some(0.0), false), "─".repeat(BAR_WIDTH));
        assert_eq!(
            bar(Some(50.0), false),
            format!("{}{}", "━".repeat(BAR_WIDTH / 2), "─".repeat(BAR_WIDTH / 2))
        );
        assert_eq!(bar(Some(100.0), false), "━".repeat(BAR_WIDTH));
    }

    #[test]
    fn colored_progress_bar_distinguishes_downloaded_and_remaining_segments() {
        let track = bar(Some(50.0), true);
        let plain = console::strip_ansi_codes(&track);

        assert!(track.contains("\x1b[32m"));
        assert!(track.contains("\x1b[38;5;8m"));
        assert_eq!(plain, "━".repeat(BAR_WIDTH));
        assert!(!plain.contains('#'));
        assert!(!plain.contains('.'));
    }

    #[test]
    fn json_mode_is_detected_before_request_parsing() {
        let arguments = ["modelship", "list", "--limit", "0", "--json"].map(OsString::from);
        assert!(raw_json_requested(&arguments));
        let escaped = ["modelship", "list", "--", "--json"].map(OsString::from);
        assert!(!raw_json_requested(&escaped));
    }

    #[test]
    fn plain_renderer_keeps_terminal_state_per_task() {
        let mut renderer = PlainRenderer::default();
        let ids = DisplayIds::default();
        assert!(
            !renderer
                .render(&terminal_event(TASK_A), &ids, false, true)
                .is_empty()
        );
        assert!(
            !renderer
                .render(&terminal_event(TASK_B), &ids, false, true)
                .is_empty()
        );
    }

    #[test]
    fn plain_watch_identifies_import_once() {
        let mut renderer = PlainRenderer::default();
        let ids = DisplayIds::default();
        let mut event = terminal_event(TASK_A);
        event.task.status = TaskStatus::Verifying;
        event.task.finished_at = None;
        event.task.progress.percent = Some(10.0);
        event.task.progress.current_file = Some("model.bin".to_owned());

        let first = renderer.render(&event, &ids, false, true);
        for expected in [
            "Task:        tsk_01ARZ3NDEKTS",
            "Operation:   import",
            "Model:       fixture",
            "Source path: /data/models/fixture",
            "Current file: model.bin",
        ] {
            assert!(first.contains(expected), "missing {expected}:\n{first}");
        }
        assert_eq!(first.matches("tsk_01ARZ3NDEKTS").count(), 1);

        event.task.state_version += 1;
        event.task.progress.percent = Some(20.0);
        let second = renderer.render(&event, &ids, false, true);
        assert!(!second.contains("Operation:"));
        assert!(!second.contains("Model:"));
        assert!(!second.contains("Source path:"));
    }

    #[test]
    fn plain_watch_identifies_pull_when_first_snapshot_is_terminal() {
        let mut renderer = PlainRenderer::default();
        let ids = DisplayIds::default();
        let output = renderer.render(&pull_event(TASK_A), &ids, false, true);
        for expected in [
            "Task:        tsk_01ARZ3NDEKTS",
            "Operation:   pull",
            "Model:       Qwen/Qwen3.6-27B",
            "Source:      modelscope",
            "Revision:    a17c9d1e",
            "✓ Success: Task completed:",
        ] {
            assert!(output.contains(expected), "missing {expected}:\n{output}");
        }
    }

    #[test]
    fn attached_plain_progress_omits_identity_and_uses_status_label() {
        let mut renderer = PlainRenderer::default();
        let ids = DisplayIds::default();
        let mut event = terminal_event(TASK_A);
        event.task.status = TaskStatus::Resolving;
        event.task.finished_at = None;

        let output = renderer.render(&event, &ids, false, false);
        assert_eq!(output, "Status: resolving");
        for marker in ["Task:", "Operation:", "Model:", "Source path:"] {
            assert!(!output.contains(marker), "unexpected {marker}:\n{output}");
        }
        assert!(!output.contains("tsk_01ARZ3NDEKTS"));
    }

    #[test]
    fn plain_download_storing_is_emitted_once_per_entry() {
        let mut renderer = PlainRenderer::default();
        let ids = DisplayIds::default();
        let mut event =
            downloading_pull_event(TASK_A, &[FileStatus::Cached, FileStatus::Completed]);

        let first = renderer.render(&event, &ids, false, false);
        assert_eq!(first.matches("storing").count(), 1);
        event.task.state_version += 1;
        assert!(renderer.render(&event, &ids, false, false).is_empty());

        event.task.files[0].status = FileStatus::Downloading;
        event.task.state_version += 1;
        assert!(
            !renderer
                .render(&event, &ids, false, false)
                .contains("storing")
        );

        event.task.files[0].status = FileStatus::Completed;
        event.task.files[0].bytes_completed = 7;
        event.task.state_version += 1;
        assert_eq!(
            renderer
                .render(&event, &ids, false, false)
                .matches("storing")
                .count(),
            1
        );
    }

    #[test]
    fn standalone_plain_download_storing_follows_the_task_identity() {
        let mut renderer = PlainRenderer::default();
        let ids = DisplayIds::default();
        let event = downloading_pull_event(TASK_A, &[FileStatus::Cached, FileStatus::Completed]);

        let output = renderer.render(&event, &ids, false, true);
        let identity = output.find("Operation:   pull").unwrap();
        let storing = output.find("storing").unwrap();
        assert!(identity < storing, "{output}");
        assert_eq!(output.matches("storing").count(), 1);
    }

    #[test]
    fn storing_requires_a_nonempty_successful_download_manifest() {
        for statuses in [
            Vec::new(),
            vec![FileStatus::Pending],
            vec![FileStatus::Downloading],
            vec![FileStatus::Retrying],
            vec![FileStatus::Failed],
        ] {
            let event = downloading_pull_event(TASK_A, &statuses);
            assert!(
                !show_storing(&event.task),
                "unexpected storing for {statuses:?}"
            );
        }
        let event = downloading_pull_event(TASK_A, &[FileStatus::Cached, FileStatus::Completed]);
        assert!(show_storing(&event.task));

        let mut wrong_phase = event.clone();
        wrong_phase.task.status = TaskStatus::Verifying;
        assert!(!show_storing(&wrong_phase.task));

        let mut wrong_kind = event;
        wrong_kind.task.kind = TaskKind::Import;
        assert!(!show_storing(&wrong_kind.task));
    }

    #[test]
    fn submitted_task_text_separates_foreground_receipt_from_background_handoff() {
        let mut foreground = frozen_value("pull-submitted");
        foreground["data"]["background"] = Value::Bool(false);
        let foreground: OutputDocument = serde_json::from_value(foreground).unwrap();
        let mut ids = DisplayIds::default();
        ids.observe(&foreground);
        assert_eq!(
            render_document(
                &foreground,
                &ids,
                false,
                &mut PlainRenderer::default(),
                None,
                &mut test_time_formatter(),
            ),
            "✓ Success: Task tsk_01ARZ3NDEKTS created"
        );

        assert_eq!(
            render_frozen("pull-submitted"),
            concat!(
                "✓ Success: Task tsk_01ARZ3NDEKTS created\n",
                "Watch:  modelship task --task-id tsk_01ARZ3NDEKTSV4RRFFQ69G5FAX --watch\n",
                "Cancel: modelship task --task-id tsk_01ARZ3NDEKTSV4RRFFQ69G5FAX --cancel"
            )
        );
    }

    #[test]
    fn foreground_import_text_uses_one_receipt_or_one_recursive_mapping() {
        let mut single = frozen_value("recursive-import-submitted");
        single["data"]["background"] = Value::Bool(false);
        let single_document: OutputDocument = serde_json::from_value(single.clone()).unwrap();
        let mut ids = DisplayIds::default();
        ids.observe(&single_document);
        assert_eq!(
            render_document(
                &single_document,
                &ids,
                false,
                &mut PlainRenderer::default(),
                None,
                &mut test_time_formatter(),
            ),
            "✓ Success: Task tsk_01ARZ3NDEKTS created"
        );

        let mut second = single["data"]["items"][0].clone();
        second["task_id"] = Value::String("tsk_01BRZ3NDEKTSV4RRFFQ69G5FAX".to_owned());
        second["name"] = Value::String("qwen-vision".to_owned());
        single["data"]["items"].as_array_mut().unwrap().push(second);
        let recursive: OutputDocument = serde_json::from_value(single).unwrap();
        let mut ids = DisplayIds::default();
        ids.observe(&recursive);
        assert_eq!(
            render_document(
                &recursive,
                &ids,
                false,
                &mut PlainRenderer::default(),
                None,
                &mut test_time_formatter(),
            ),
            concat!(
                "✓ Success: 2 tasks created\n",
                "  tsk_01ARZ3NDEKTS  qwen-local\n",
                "  tsk_01BRZ3NDEKTS  qwen-vision"
            )
        );
    }

    #[test]
    fn detach_guidance_is_actionable_without_replaying_submission() {
        assert_eq!(
            format_detached("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV"),
            concat!(
                "Detached; task continues.\n",
                "Watch:  modelship task --task-id tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV --watch\n",
                "Cancel: modelship task --task-id tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV --cancel\n"
            )
        );
    }

    #[test]
    fn explicit_page_appends_next_cursor() {
        assert_eq!(
            append_next_cursor("table".to_owned(), Some("opaque")),
            "table\nNext cursor: opaque"
        );
        assert_eq!(append_next_cursor("table".to_owned(), None), "table");
    }

    #[test]
    fn config_v3_text_includes_pull_concurrency() {
        assert_eq!(
            render_document(
                &serde_json::from_value(config_v3_value()).unwrap(),
                &DisplayIds::default(),
                false,
                &mut PlainRenderer::default(),
                None,
                &mut test_time_formatter(),
            ),
            concat!(
                "Storage: /home/alice/.modelship/models\n",
                "Sources: modelscope,huggingface\n",
                "Pull concurrency: 5"
            )
        );
    }

    #[test]
    fn config_text_displays_alias_without_changing_machine_identity() {
        let peer = format!("node_{}", "a".repeat(64));
        let config = modelship_core::v1::contract::ConfigData {
            storage: CanonicalPath::new("/models").unwrap(),
            sources: vec![peer.clone(), "modelscope".to_owned()],
            pull_concurrency: 5,
        };
        let mut ids = DisplayIds::default();
        ids.source_labels.insert(peer.clone(), "gpu-19".to_owned());
        assert!(format_config(&config, &ids).contains("Sources: gpu-19,modelscope"));
        assert_eq!(serde_json::to_value(config).unwrap()["sources"][0], peer);
    }

    #[test]
    fn stable_text_templates_render_complete_fields_and_actions() {
        assert_eq!(
            render_frozen("idempotent-pull"),
            concat!(
                "✓ Success: Model Qwen/Qwen3 already available\n",
                "Revision: a17c9d1e4b694d52a9f8d36db597c0c8ef5a416d\n",
                "Path: /models/modelscope/Qwen/Qwen3/",
                "a17c9d1e4b694d52a9f8d36db597c0c8ef5a416d"
            )
        );
        assert_eq!(
            render_frozen("recursive-import-submitted"),
            concat!(
                "✓ Success: Task tsk_01ARZ3NDEKTS created\n",
                "Watch:  modelship task --task-id tsk_01ARZ3NDEKTSV4RRFFQ69G5FAZ --watch\n",
                "Cancel: modelship task --task-id tsk_01ARZ3NDEKTSV4RRFFQ69G5FAZ --cancel"
            )
        );

        assert_eq!(
            render_frozen("recursive-import-plan"),
            concat!(
                "Model import plan:\n\n",
                "  Model 1:\n",
                "    Name:          qwen-local\n",
                "    Source path:   /data/models/qwen-local\n",
                "    Import mode:   external (register in place)\n",
                "    Storage root:  /data/models\n",
                "    File handling: No files will be copied, moved, or deleted."
            )
        );

        let model = render_frozen("model-info");
        let model_labels = model
            .lines()
            .map(|line| line.split(':').next().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            model_labels,
            [
                "Model ID",
                "Name",
                "Source",
                "Label",
                "Requested revision",
                "Resolved revision",
                "State",
                "Created",
                "Updated",
                "Path",
                "Size",
                "Files",
                "Digest algorithm",
                "Content digest",
                "Latest task ID",
                "Latest task kind",
                "Latest task state",
                "Ownership",
            ]
        );
        assert!(model.contains("Requested revision: main"));
        assert!(model.contains("Size:              1.0 KiB"));

        let task = render_frozen("task-info");
        for expected in [
            "Kind:              pull",
            "Files:             0/1",
            "Bytes:             512 B/1.0 KiB",
            "Speed:             128 B/s",
            "ETA:               00:00:04",
            "Error code:        -",
            "Retryable:         no",
            "Action:            modelship task --task-id tsk_01ARZ3NDEKTSV4RRFFQ69G5FAX --watch",
            "Action:            modelship task --task-id tsk_01ARZ3NDEKTSV4RRFFQ69G5FAX --cancel",
            "FILES\nSTATE",
            "model.safetensors",
            "50.0%  512 B/1.0 KiB",
        ] {
            assert!(
                task.contains(expected),
                "missing task text: {expected}\n{task}"
            );
        }

        assert_eq!(
            render_frozen("task-cancel-action"),
            "✓ Success: Task tsk_01ARZ3NDEKTS canceled"
        );
    }

    #[test]
    fn action_result_templates_cover_idempotency_and_path_state() {
        let deleted = frozen_value("task-deleted");
        assert_eq!(
            render_value(deleted.clone()),
            "✓ Success: Task tsk_01ARZ3NDEKTSV4RRFFQ69G5FAZ deleted"
        );
        let mut already_deleted = deleted;
        already_deleted["data"]["changed"] = Value::Bool(false);
        assert_eq!(
            render_value(already_deleted),
            "✓ Success: Task tsk_01ARZ3NDEKTSV4RRFFQ69G5FAZ already deleted"
        );

        let removed = frozen_value("models-removed");
        let path = concat!(
            "/models/modelscope/Qwen/Qwen3/",
            "a17c9d1e4b694d52a9f8d36db597c0c8ef5a416d"
        );
        for (changed, path_existed, expected) in [
            (
                true,
                true,
                format!("✓ Success: Model mdl_01ARZ3NDEKTS unregistered; files kept at {path}"),
            ),
            (
                false,
                true,
                format!(
                    "✓ Success: Model mdl_01ARZ3NDEKTS already unregistered; files kept at {path}"
                ),
            ),
            (
                true,
                false,
                format!(
                    "✓ Success: Model mdl_01ARZ3NDEKTS unregistered; retained path already absent: {path}"
                ),
            ),
            (
                false,
                false,
                format!(
                    "✓ Success: Model mdl_01ARZ3NDEKTS already unregistered; retained path already absent: {path}"
                ),
            ),
        ] {
            let mut value = removed.clone();
            value["data"]["items"][0]["changed"] = Value::Bool(changed);
            value["data"]["items"][0]["path_existed"] = Value::Bool(path_existed);
            assert_eq!(render_value(value), expected);
        }

        let mut batch = removed;
        let mut second = batch["data"]["items"][0].clone();
        second["model_id"] = Value::String("mdl_01BRZ3NDEKTSV4RRFFQ69G5FAV".to_owned());
        second["changed"] = Value::Bool(false);
        batch["data"]["items"].as_array_mut().unwrap().push(second);
        let batch = render_value(batch);
        assert_eq!(batch.lines().count(), 2);
        assert!(!batch.contains("\n\n"));

        let canceled = frozen_value("task-cancel-action");
        assert_eq!(
            render_value(canceled.clone()),
            "✓ Success: Task tsk_01ARZ3NDEKTS canceled"
        );
        let mut already_canceled = canceled.clone();
        already_canceled["data"]["changed"] = Value::Bool(false);
        assert_eq!(
            render_value(already_canceled),
            "✓ Success: Task tsk_01ARZ3NDEKTS already canceled"
        );
        let mut completed = canceled;
        completed["data"]["changed"] = Value::Bool(false);
        completed["data"]["task"]["status"] = Value::String("completed".to_owned());
        assert_eq!(
            render_value(completed),
            "✓ Success: Task tsk_01ARZ3NDEKTS already completed"
        );

        for removed_text in [
            "Task deleted:",
            "Previous state:",
            "Changed:",
            "Model removed:",
            "State: canceled",
            "Retry:",
        ] {
            assert!(!batch.contains(removed_text), "unexpected {removed_text}");
        }
    }

    #[test]
    fn task_terminal_templates_are_exact() {
        let completed = terminal_event(TASK_A);
        assert_eq!(
            task_summary_line(&completed.task, false),
            "✓ Success: Task completed: 1 files, 4 B"
        );
        assert_eq!(
            verification_summary(&completed.task, false),
            "✓ Success: Task completed: 1 files, 4 B verified"
        );

        let failed = frozen_document("task-failed-event");
        let failed = &task_event(&failed).unwrap().task;
        assert_eq!(
            task_summary_line(failed, false),
            "✗ Failed: Task failed: model.safetensors changed while it was hashed"
        );

        let canceled = frozen_document("task-canceled-event");
        let canceled = &task_event(&canceled).unwrap().task;
        assert_eq!(
            task_summary_line(canceled, false),
            "✗ Failed: Task did not complete: canceled"
        );
    }

    #[test]
    fn human_error_prefix_changes_without_changing_json() {
        let document = frozen_document("target-ambiguous-error");
        let before = serde_json::to_string(&document).unwrap();
        let rendered = render_document(
            &document,
            &DisplayIds::default(),
            false,
            &mut PlainRenderer::default(),
            None,
            &mut test_time_formatter(),
        );
        assert!(rendered.starts_with("✗ Failed: two storage copies match"));
        assert!(!rendered.contains("ERROR ["));
        assert_eq!(serde_json::to_string(&document).unwrap(), before);
    }

    #[test]
    fn human_error_keeps_action_and_alternatives_after_one_failed_line() {
        let mut details = BTreeMap::new();
        details.insert(
            "alternative_actions".to_owned(),
            json!(["modelship show --model-id mdl_full"]),
        );
        let error = CliError {
            code: ErrorCode::TargetAmbiguous,
            message: "target matched more than one eligible resource".to_owned(),
            retryable: false,
            action: Some("modelship list fixture".to_owned()),
            details,
        };
        assert_eq!(
            format_human_error(&error, None, false),
            concat!(
                "✗ Failed: target matched more than one eligible resource\n",
                "Action: modelship list fixture\n",
                "Try: modelship show --model-id mdl_full\n"
            )
        );

        let context = HumanErrorContext::TaskDelete {
            task_id: TASK_A.parse().unwrap(),
            blocking_reasons: Vec::new(),
        };
        assert_eq!(
            format_error_line(&error, Some(&context), false),
            concat!(
                "✗ Failed: Task tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV could not be deleted: ",
                "target matched more than one eligible resource"
            )
        );
    }

    #[test]
    fn managed_import_plan_explains_copy_behavior() {
        let mut value = frozen_value("recursive-import-plan");
        value["data"]["items"][0]["ownership"] = Value::String("managed".to_owned());
        value["data"]["items"][0]["copy"] = Value::Bool(true);
        value["data"]["items"][0]["storage_root"] = Value::String("/models".to_owned());
        let document: OutputDocument = serde_json::from_value(value).unwrap();
        let mut ids = DisplayIds::default();
        ids.observe(&document);

        assert_eq!(
            render_document(
                &document,
                &ids,
                false,
                &mut PlainRenderer::default(),
                None,
                &mut test_time_formatter(),
            ),
            concat!(
                "Model import plan:\n\n",
                "  Model 1:\n",
                "    Name:          qwen-local\n",
                "    Source path:   /data/models/qwen-local\n",
                "    Import mode:   managed (copy into ModelShip storage)\n",
                "    Storage root:  /models\n",
                "    File handling: Source files will remain unchanged after the copy."
            )
        );
    }

    #[test]
    fn list_remove_and_retry_templates_include_contract_fields() {
        let model_list = model_list_v3_value();
        let model_list: OutputDocument = serde_json::from_value(model_list).unwrap();
        let mut ids = DisplayIds::default();
        ids.observe(&model_list);
        let text = render_document(
            &model_list,
            &ids,
            false,
            &mut PlainRenderer::default(),
            None,
            &mut test_time_formatter(),
        );
        for header in [
            "MODEL ID", "TASK ID", "MODEL", "SOURCE", "REVISION", "STATE", "PROGRESS", "SIZE",
            "CREATED",
        ] {
            assert!(text.lines().next().unwrap().contains(header));
        }

        let mut task_list = frozen_value("task-list");
        task_list["data"]["items"] =
            Value::Array(vec![frozen_value("pull-submitted")["data"]["task"].clone()]);
        let task_list: OutputDocument = serde_json::from_value(task_list).unwrap();
        let mut ids = DisplayIds::default();
        ids.observe(&task_list);
        let text = render_document(
            &task_list,
            &ids,
            false,
            &mut PlainRenderer::default(),
            None,
            &mut test_time_formatter(),
        );
        for header in ["TASK", "KIND", "MODEL", "STATE", "PROGRESS", "UPDATED"] {
            assert!(text.lines().next().unwrap().contains(header));
        }

        let mut removed = frozen_value("models-removed");
        removed["data"]["items"][0]["path_existed"] = Value::Bool(false);
        let removed: OutputDocument = serde_json::from_value(removed).unwrap();
        let mut ids = DisplayIds::default();
        ids.observe(&removed);
        let text = render_document(
            &removed,
            &ids,
            false,
            &mut PlainRenderer::default(),
            None,
            &mut test_time_formatter(),
        );
        assert_eq!(
            text,
            concat!(
                "✓ Success: Model mdl_01ARZ3NDEKTS unregistered; ",
                "retained path already absent: /models/modelscope/Qwen/Qwen3/",
                "a17c9d1e4b694d52a9f8d36db597c0c8ef5a416d"
            )
        );

        let mut retry = frozen_value("task-retry-submitted");
        retry["data"]["background"] = Value::Bool(false);
        let retry: OutputDocument = serde_json::from_value(retry).unwrap();
        let parent: modelship_core::v1::domain::TaskId =
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAZ".parse().unwrap();
        let mut ids = DisplayIds::default();
        ids.observe(&retry);
        ids.observe_id(parent.as_str());
        let text = render_document(
            &retry,
            &ids,
            false,
            &mut PlainRenderer::default(),
            Some(&parent),
            &mut test_time_formatter(),
        );
        assert!(text.contains(&format!("; retry of {parent}")));
        assert!(!text.contains("Watch:"));
        assert!(!text.contains("Cancel:"));
    }

    #[test]
    fn overview_counts_all_active_models_but_emits_at_most_five() {
        let task_ids = [
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW",
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAX",
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAY",
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAZ",
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FB0",
        ];
        let models = task_ids.into_iter().map(active_model).collect();
        let mut active_tasks = task_ids.into_iter().map(active_task).collect::<Vec<_>>();
        active_tasks.push(active_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FB1"));
        let OutputDocument::ModelshipOverview(overview) = build_overview(models, &active_tasks, 23)
        else {
            panic!("expected overview")
        };
        assert_eq!(overview.data.models.active, 6);
        assert_eq!(overview.data.active_total, 6);
        assert_eq!(overview.data.active_items.len(), 5);
        assert_eq!(overview.data.tasks.active, 7);
        assert_eq!(overview.data.tasks.failed, 23);
    }

    #[test]
    fn overview_keeps_ready_snapshot_replacements_in_the_active_group() {
        let active_id = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let ready_id = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW";
        let mut replacing = active_model(active_id);
        replacing.model_id = Some("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap());
        replacing.state = ModelAvailability::Ready;
        let mut ready = active_model(ready_id);
        ready.model_id = Some("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW".parse().unwrap());
        ready.state = ModelAvailability::Ready;
        let active_tasks = [active_task(active_id)];

        let OutputDocument::ModelshipOverview(overview) =
            build_overview(vec![ready, replacing], &active_tasks, 0)
        else {
            panic!("expected overview")
        };

        assert_eq!(overview.data.models.ready, 1);
        assert_eq!(overview.data.models.active, 1);
        assert_eq!(overview.data.active_total, 1);
        assert_eq!(
            overview.data.active_items[0].latest_task_id.as_str(),
            active_id
        );
        assert_eq!(
            overview.data.active_items[0].state,
            OutputModelState::Resolving
        );
    }

    #[test]
    fn tty_renderer_clears_progress_before_one_terminal_summary() {
        let mut renderer = TtyRenderer::for_test();
        let ids = DisplayIds::default();
        let mut event = terminal_event(TASK_A);
        event.task.status = TaskStatus::Verifying;
        event.task.finished_at = None;
        event.task.progress.current_file = Some("model.bin".to_owned());
        let mut output = Vec::new();
        renderer
            .render(&event, &ids, false, true, &mut output)
            .unwrap();
        event.task.status = TaskStatus::Completed;
        renderer
            .render(&event, &ids, false, true, &mut output)
            .unwrap();
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains("\x1b[2K"));
        assert_eq!(output.matches("Operation:   import").count(), 1);
        assert_eq!(output.matches("tsk_01ARZ3NDEKTS").count(), 1);
        assert_eq!(output.matches("Model:       fixture").count(), 1);
        assert_eq!(
            output.matches("Source path: /data/models/fixture").count(),
            1
        );
        assert_eq!(output.matches("✓ Success: Task completed:").count(), 1);
        assert!(output.contains("verified"));
    }

    #[test]
    fn tty_download_storing_is_cleared_before_verification() {
        let mut renderer = TtyRenderer::for_test();
        let ids = DisplayIds::default();
        let mut event =
            downloading_pull_event(TASK_A, &[FileStatus::Cached, FileStatus::Completed]);
        let mut output = Vec::new();
        renderer
            .render(&event, &ids, false, false, &mut output)
            .unwrap();
        event.task.status = TaskStatus::Verifying;
        event.task.state_version += 1;
        renderer
            .render(&event, &ids, false, false, &mut output)
            .unwrap();

        let output = String::from_utf8(output).unwrap();
        assert_eq!(output.matches("storing").count(), 1);
        assert!(
            !output.contains("\x1b[1A"),
            "single-line storing: {output:?}"
        );
        assert!(output.ends_with("Current file: -"), "{output:?}");
    }

    #[test]
    fn tty_download_storing_ticks_rewrite_only_the_last_line() {
        let mut renderer = TtyRenderer::for_test();
        let ids = DisplayIds::default();
        let mut event =
            downloading_pull_event(TASK_A, &[FileStatus::Cached, FileStatus::Completed]);
        let mut output = Vec::new();
        renderer
            .render(&event, &ids, false, false, &mut output)
            .unwrap();
        assert!(String::from_utf8_lossy(&output).ends_with("⠋ storing"));

        let initial_len = output.len();
        for _ in 0..3 {
            renderer.tick(&mut output).unwrap();
        }
        let ticks = String::from_utf8(output[initial_len..].to_vec()).unwrap();
        assert_eq!(
            ticks,
            "\r\x1b[2K⠙ storing\r\x1b[2K⠹ storing\r\x1b[2K⠸ storing"
        );
        assert!(!ticks.contains("\x1b[1A"));
        assert!(!ticks.contains("weights-"));

        event.task.status = TaskStatus::Verifying;
        renderer
            .render(&event, &ids, false, false, &mut output)
            .unwrap();
        let after_verifying = output.len();
        renderer.tick(&mut output).unwrap();
        assert_eq!(output.len(), after_verifying);
    }

    #[test]
    fn standalone_tty_download_storing_follows_the_task_identity() {
        let mut renderer = TtyRenderer::for_test();
        let ids = DisplayIds::default();
        let event = downloading_pull_event(TASK_A, &[FileStatus::Cached, FileStatus::Completed]);
        let mut output = Vec::new();
        renderer
            .render(&event, &ids, false, true, &mut output)
            .unwrap();

        let output = String::from_utf8(output).unwrap();
        let identity = output.find("Operation:   pull").unwrap();
        let storing = output.find("storing").unwrap();
        assert!(identity < storing, "{output:?}");
        assert_eq!(output.matches("storing").count(), 1);
    }

    #[test]
    fn tty_watch_identifies_a_terminal_task_before_its_summary() {
        let mut renderer = TtyRenderer::for_test();
        let ids = DisplayIds::default();
        let mut output = Vec::new();
        renderer
            .render(&pull_event(TASK_A), &ids, false, true, &mut output)
            .unwrap();
        let output = String::from_utf8(output).unwrap();
        let identity = output.find("Operation:   pull").unwrap();
        let summary = output.find("✓ Success: Task completed:").unwrap();
        assert!(identity < summary);
        assert!(output.contains("Model:       Qwen/Qwen3.6-27B"));
        assert!(output.contains("Source:      modelscope"));
        assert!(output.contains("Revision:    a17c9d1e"));
    }

    #[test]
    fn attached_tty_progress_omits_identity_and_uses_status_label() {
        let mut renderer = TtyRenderer::for_test();
        let ids = DisplayIds::default();
        let mut event = terminal_event(TASK_A);
        event.task.status = TaskStatus::Resolving;
        event.task.finished_at = None;
        let mut output = Vec::new();
        renderer
            .render(&event, &ids, false, false, &mut output)
            .unwrap();
        let output = String::from_utf8(output).unwrap();
        assert_eq!(output, "Status: resolving");
        for marker in ["Task:", "Operation:", "Model:", "Source path:"] {
            assert!(!output.contains(marker), "unexpected {marker}:\n{output}");
        }
        assert!(!output.contains("tsk_01ARZ3NDEKTS"));
    }
}
