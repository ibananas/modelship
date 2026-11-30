#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fmt::Write as _;
use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::process::{Command as ProcessCommand, ExitCode, Stdio};
use std::time::{Duration, Instant};

use clap::{Args, Parser, Subcommand, ValueEnum};
use console::{Alignment, Style, Term, colors_enabled, measure_text_width, pad_str};
use fs2::FileExt;
use indicatif::{MultiProgress, ProgressBar, ProgressDrawTarget, ProgressStyle};
use modelship_core::config::{ConfigError, ConfigKey, ConfigStore};
use modelship_core::domain::{
    ErrorCode, FileProgressStatus, ModelId, ModelListStatus, ModelSelector, ModelSource, RequestId,
    TaskId, TaskIdSelector, TaskSelector, TaskStatus, VerificationStatus,
};
use modelship_core::ipc::{
    DisplayIdsParams, IPC_PROTOCOL_VERSION, ImportSubmitParams, IpcError, IpcMethod, IpcRequest,
    IpcResponse, IpcResponseKind, ModelInfoParams, ModelRemoveParams, ModelResolveParams,
    ModelsListParams, PullConfirmParams, PullSubmitParams, TaskFileProgress, TaskIdParams,
    TaskResolveParams, TaskRetryParams, read_json_frame, write_json_frame,
};
use modelship_core::output::{IdDisplayMap, ModelListDocument};
use modelship_core::registry::{ModelCandidate, TaskDetails, TaskRecord};
use thiserror::Error;
use tokio::io::BufReader;
use tokio::net::UnixStream;
use tokio::time::sleep;

const DAEMON_SOCKET: &str = "daemon.sock";
const DAEMON_LOCK: &str = "daemon.lock";
const DAEMON_LOG: &str = "logs/modelshipd.log";
const START_TIMEOUT: Duration = Duration::from_secs(5);
const PROGRESS_BAR_WIDTH: usize = 28;
const FILE_SIZE_WIDTH: usize = 12;
const BYTE_PROGRESS_WIDTH: usize = 17;
const SPEED_WIDTH: usize = 12;
const ETA_WIDTH: usize = 12;
const PLAIN_VERIFICATION_INTERVAL: Duration = Duration::from_secs(10);
const PLAIN_VERIFICATION_STEP_TENTHS: i128 = 50;
const RESOLVE_PAGE_SIZE: u32 = 64;
const DISPLAY_ID_BATCH_SIZE: usize = 2_048;

#[derive(Debug, Parser)]
#[command(
    name = "modelship",
    version,
    about = "Download and manage AI models locally"
)]
struct Cli {
    /// Never prompt for interactive input.
    #[arg(long, global = true)]
    no_input: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Read or update local configuration.
    Config {
        #[command(subcommand)]
        command: ConfigCommand,
    },
    /// Create a background model download task and follow its progress.
    Pull(PullCommand),
    /// Register an existing local model directory.
    Import(ImportCommand),
    /// List local models and their latest tasks.
    List(ListCommand),
    /// Show details for one local model.
    Info(InfoCommand),
    /// Unregister a local model without deleting its files.
    Remove(RemoveCommand),
    /// Inspect, watch, or cancel a task.
    Task {
        #[command(subcommand)]
        command: TaskCommand,
    },
    /// Retry a failed pull task.
    Retry(RetryCommand),
}

#[derive(Debug, Subcommand)]
enum ConfigCommand {
    /// Set one configuration value.
    Set { key: CliConfigKey, value: String },
    /// Print one effective configuration value.
    Get { key: CliConfigKey },
    /// Print the effective configuration as YAML.
    List,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliConfigKey {
    #[value(name = "storage.path")]
    StoragePath,
    #[value(name = "pull.sources")]
    PullSources,
}

#[derive(Debug, Args)]
#[allow(clippy::struct_excessive_bools)]
struct PullCommand {
    model_ref: String,
    #[arg(long)]
    source: Option<ModelSource>,
    #[arg(long)]
    dir: Option<PathBuf>,
    #[arg(long)]
    revision: Option<String>,
    #[arg(long)]
    detach: bool,
    #[arg(long)]
    force: bool,
    #[arg(long = "yes")]
    assume_yes: bool,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
#[allow(clippy::struct_excessive_bools)]
struct ImportCommand {
    /// A local model directory, or a root containing models with --recursive.
    path: PathBuf,
    /// Discover model roots recursively below PATH.
    #[arg(short = 'r', long)]
    recursive: bool,
    /// Logical model name. Defaults to the directory name.
    #[arg(long)]
    model: Option<String>,
    /// Imported model source. V1 supports local only.
    #[arg(long, default_value = "local")]
    source: ModelSource,
    /// Optional human-readable label; resolved revision is a SHA-256-derived commit ID.
    #[arg(long)]
    revision: Option<String>,
    /// Create import tasks without following their progress.
    #[arg(long)]
    detach: bool,
    /// Copy the model into `ModelShip` storage instead of registering it in place.
    #[arg(long)]
    copy: bool,
    /// Storage root used with --copy. Defaults to storage.path.
    #[arg(long)]
    dir: Option<PathBuf>,
    /// Replace a changed registration. Requires --yes.
    #[arg(long)]
    force: bool,
    /// Confirm replacement without prompting. Requires --force.
    #[arg(long = "yes")]
    assume_yes: bool,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct ListCommand {
    /// Filter by MODEL, MODEL@revision, or a full or unique short model ID.
    #[arg(value_name = "MODEL")]
    model: Option<ModelSelector>,
    /// Filter by completed, active, failed, or all. Defaults to completed, or all with MODEL.
    #[arg(long)]
    status: Option<ModelListStatus>,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct InfoCommand {
    /// MODEL, MODEL@revision, or a full or unique short model ID.
    #[arg(value_name = "MODEL")]
    model: ModelSelector,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct RemoveCommand {
    /// MODEL, MODEL@revision, or a full or unique short model ID.
    #[arg(value_name = "MODEL")]
    model: ModelSelector,
    /// Confirm removal without prompting.
    #[arg(long = "yes")]
    assume_yes: bool,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Subcommand)]
enum TaskCommand {
    /// Follow persisted snapshots until the task reaches a terminal state.
    Watch {
        /// A full or unique short task ID, MODEL, MODEL@revision, or model ID.
        #[arg(value_name = "TASK_OR_MODEL")]
        target: TaskSelector,
        #[arg(long)]
        json: bool,
    },
    /// Print one persisted task snapshot.
    Info {
        /// A full or unique short task ID, MODEL, MODEL@revision, or model ID.
        #[arg(value_name = "TASK_OR_MODEL")]
        target: TaskSelector,
        #[arg(long)]
        json: bool,
    },
    /// Explicitly cancel a queued or active task.
    Cancel {
        /// A full or unique short task ID, MODEL, MODEL@revision, or model ID.
        #[arg(value_name = "TASK_OR_MODEL")]
        target: TaskSelector,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Args)]
struct RetryCommand {
    /// A failed full or unique short task ID, MODEL, MODEL@revision, or model ID.
    #[arg(value_name = "TASK_OR_MODEL")]
    target: TaskSelector,
    #[arg(long)]
    restart: bool,
    #[arg(long)]
    json: bool,
}

impl From<CliConfigKey> for ConfigKey {
    fn from(key: CliConfigKey) -> Self {
        match key {
            CliConfigKey::StoragePath => Self::StoragePath,
            CliConfigKey::PullSources => Self::PullSources,
        }
    }
}

#[derive(Debug, Error)]
enum CliError {
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error("{0}")]
    Io(#[from] io::Error),
    #[error("daemon did not become ready within 5 seconds; inspect {0}")]
    DaemonStart(PathBuf),
    #[error("IPC failed: {0}")]
    Ipc(String),
    #[error("{0}")]
    Remote(IpcError),
    #[error("model re-download requires interactive confirmation or --force --yes")]
    InteractionRequired,
}

impl CliError {
    fn code(&self) -> ErrorCode {
        match self {
            Self::Config(error) => error.code(),
            Self::Io(_) => ErrorCode::PathNotWritable,
            Self::DaemonStart(_) => ErrorCode::DaemonStartFailed,
            Self::Ipc(_) => ErrorCode::DaemonUnavailable,
            Self::Remote(error) => error.code,
            Self::InteractionRequired => ErrorCode::InteractionRequired,
        }
    }

    fn exit_code(&self) -> u8 {
        match self.code() {
            ErrorCode::InvalidArgument
            | ErrorCode::InvalidModelRef
            | ErrorCode::InvalidSource
            | ErrorCode::ConfigInvalid
            | ErrorCode::PathNotWritable
            | ErrorCode::InteractionRequired
            | ErrorCode::SelectionRequired
            | ErrorCode::PullPlanExpired => 2,
            ErrorCode::DaemonStartFailed
            | ErrorCode::DaemonUnavailable
            | ErrorCode::ProtocolVersionMismatch
            | ErrorCode::RegistryOpenFailed
            | ErrorCode::RegistryMigrationFailed
            | ErrorCode::StateConflict => 3,
            ErrorCode::ModelNotFound
            | ErrorCode::RevisionNotFound
            | ErrorCode::AuthRequired
            | ErrorCode::Forbidden
            | ErrorCode::LicenseRequired
            | ErrorCode::RateLimited
            | ErrorCode::NetworkError
            | ErrorCode::ServerError => 4,
            ErrorCode::DiskFull
            | ErrorCode::IntegrityError
            | ErrorCode::AtomicReplaceUnsupported
            | ErrorCode::CommitRecoveryRequired => 5,
            ErrorCode::WorkerStartFailed
            | ErrorCode::WorkerCrashed
            | ErrorCode::WorkerProtocolError
            | ErrorCode::TaskNotFound
            | ErrorCode::ModelNotFoundLocal => 6,
        }
    }
}

#[derive(Debug, Clone)]
struct DaemonClient {
    home: PathBuf,
    socket: PathBuf,
}

impl DaemonClient {
    fn new(home: PathBuf) -> Self {
        Self {
            socket: home.join(DAEMON_SOCKET),
            home,
        }
    }

    async fn ensure_running(&self) -> Result<(), CliError> {
        match self.health().await {
            Ok(()) => return Ok(()),
            Err(error) if protocol_version_mismatch(&error) => return Err(error),
            Err(_) => {}
        }
        fs::create_dir_all(&self.home)?;
        let should_spawn = daemon_lock_is_free(&self.home.join(DAEMON_LOCK))?;
        if should_spawn {
            let daemon = daemon_executable()?;
            ProcessCommand::new(daemon)
                .arg("--detach-session")
                .arg("--home")
                .arg(&self.home)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()?;
        }
        let deadline = Instant::now() + START_TIMEOUT;
        let mut delay = Duration::from_millis(50);
        while Instant::now() < deadline {
            match self.health().await {
                Ok(()) => return Ok(()),
                Err(error) if protocol_version_mismatch(&error) => return Err(error),
                Err(_) => {}
            }
            sleep(delay).await;
            delay = (delay * 2).min(Duration::from_millis(500));
        }
        Err(CliError::DaemonStart(self.home.join(DAEMON_LOG)))
    }

    async fn health(&self) -> Result<(), CliError> {
        let response = self.request_without_start(IpcMethod::DaemonHealth).await?;
        match response.response {
            IpcResponseKind::Health { .. } => Ok(()),
            IpcResponseKind::Error { error } => Err(CliError::Remote(error)),
            other => Err(CliError::Ipc(format!(
                "unexpected health response: {other:?}"
            ))),
        }
    }

    async fn request(&self, method: IpcMethod) -> Result<IpcResponse, CliError> {
        self.ensure_running().await?;
        self.request_without_start(method).await
    }

    async fn request_without_start(&self, method: IpcMethod) -> Result<IpcResponse, CliError> {
        let request = IpcRequest {
            protocol_version: IPC_PROTOCOL_VERSION,
            request_id: RequestId::new(),
            method,
        };
        let stream = UnixStream::connect(&self.socket).await?;
        let (read_half, mut write_half) = stream.into_split();
        write_json_frame(&mut write_half, &request)
            .await
            .map_err(|error| CliError::Ipc(error.to_string()))?;
        let response = read_json_frame::<_, IpcResponse>(&mut BufReader::new(read_half))
            .await
            .map_err(|error| CliError::Ipc(error.to_string()))?
            .ok_or_else(|| CliError::Ipc("daemon closed without a response".to_owned()))?;
        validate_response_envelope(&response, &request.request_id)?;
        if let IpcResponseKind::Error { error } = &response.response {
            return Err(CliError::Remote(error.clone()));
        }
        Ok(response)
    }

    async fn model_candidates(
        &self,
        selector: &ModelSelector,
    ) -> Result<Vec<ModelCandidate>, CliError> {
        let mut candidates = Vec::new();
        let mut offset = 0_u64;
        loop {
            let response = self
                .request(IpcMethod::ModelsResolve(ModelResolveParams {
                    selector: selector.clone(),
                    offset,
                    limit: Some(RESOLVE_PAGE_SIZE),
                }))
                .await?;
            let IpcResponseKind::ModelCandidates {
                candidates: page,
                next_offset,
            } = response.response
            else {
                return Err(CliError::Ipc(
                    "unexpected model resolution response".to_owned(),
                ));
            };
            let page_is_empty = page.is_empty();
            candidates.extend(page);
            let Some(next) = next_offset else {
                return Ok(candidates);
            };
            if page_is_empty || next <= offset {
                return Err(CliError::Ipc(
                    "model resolution pagination did not advance".to_owned(),
                ));
            }
            offset = next;
        }
    }

    async fn task_ids(&self, selector: &TaskIdSelector) -> Result<Vec<TaskId>, CliError> {
        let mut task_ids = Vec::new();
        let mut offset = 0_u64;
        loop {
            let response = self
                .request(IpcMethod::TasksResolve(TaskResolveParams {
                    selector: selector.clone(),
                    offset,
                    limit: Some(RESOLVE_PAGE_SIZE),
                }))
                .await?;
            let IpcResponseKind::TaskCandidates {
                task_ids: page,
                next_offset,
            } = response.response
            else {
                return Err(CliError::Ipc(
                    "unexpected task resolution response".to_owned(),
                ));
            };
            let page_is_empty = page.is_empty();
            task_ids.extend(page);
            let Some(next) = next_offset else {
                return Ok(task_ids);
            };
            if page_is_empty || next <= offset {
                return Err(CliError::Ipc(
                    "task resolution pagination did not advance".to_owned(),
                ));
            }
            offset = next;
        }
    }

    async fn display_ids(
        &self,
        model_ids: Vec<ModelId>,
        task_ids: Vec<TaskId>,
    ) -> Result<IdDisplayMap, CliError> {
        let model_ids = model_ids
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let task_ids = task_ids
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let mut display_ids = IdDisplayMap::default();
        let mut model_offset = 0;
        let mut task_offset = 0;
        while model_offset < model_ids.len() || task_offset < task_ids.len() {
            let model_end = (model_offset + DISPLAY_ID_BATCH_SIZE).min(model_ids.len());
            let task_end = (task_offset + DISPLAY_ID_BATCH_SIZE).min(task_ids.len());
            let response = self
                .request(IpcMethod::IdsDisplay(DisplayIdsParams {
                    model_ids: model_ids[model_offset..model_end].to_vec(),
                    task_ids: task_ids[task_offset..task_end].to_vec(),
                }))
                .await?;
            let IpcResponseKind::DisplayIds {
                model_ids: model_entries,
                task_ids: task_entries,
            } = response.response
            else {
                return Err(CliError::Ipc("unexpected display ID response".to_owned()));
            };
            for entry in model_entries {
                display_ids.insert_model(entry.model_id, entry.display_id);
            }
            for entry in task_entries {
                display_ids.insert_task(entry.task_id, entry.display_id);
            }
            model_offset = model_end;
            task_offset = task_end;
        }
        Ok(display_ids)
    }

    async fn watch(
        &self,
        task_id: TaskId,
        expected_model_id: Option<ModelId>,
        json: bool,
    ) -> Result<ExitCode, CliError> {
        self.ensure_running().await?;
        let display_ids = if json {
            IdDisplayMap::default()
        } else {
            self.display_ids(Vec::new(), vec![task_id.clone()]).await?
        };
        let display_task_id = display_ids.task(&task_id).to_owned();
        let request = IpcRequest {
            protocol_version: IPC_PROTOCOL_VERSION,
            request_id: RequestId::new(),
            method: IpcMethod::TaskWatch(TaskIdParams {
                task_id: task_id.clone(),
                expected_model_id,
            }),
        };
        let stream = UnixStream::connect(&self.socket).await?;
        let (read_half, mut write_half) = stream.into_split();
        write_json_frame(&mut write_half, &request)
            .await
            .map_err(|error| CliError::Ipc(error.to_string()))?;
        let mut reader = BufReader::new(read_half);
        let terminal = io::stdout().is_terminal();
        let mut renderer = (!json).then(|| ProgressRenderer::new(terminal));
        loop {
            tokio::select! {
                result = tokio::signal::ctrl_c() => {
                    result?;
                    if let Some(renderer) = &mut renderer {
                        renderer.interrupt()?;
                    }
                    eprintln!("Detached from {display_task_id}; the task is still running in the background.");
                    eprintln!("Reconnect with: modelship task watch {display_task_id}");
                    return Ok(ExitCode::from(130));
                }
                response = read_json_frame::<_, IpcResponse>(&mut reader) => {
                    let response = response
                        .map_err(|error| CliError::Ipc(error.to_string()))?
                        .ok_or_else(|| CliError::Ipc("daemon closed watch before a terminal snapshot".to_owned()))?;
                    validate_response_envelope(&response, &request.request_id)?;
                    if json {
                        println!("{}", serde_json::to_string(&response).map_err(|error| CliError::Ipc(error.to_string()))?);
                    }
                    match response.response {
                        IpcResponseKind::TaskSnapshot { task, files, .. } => {
                            if let Some(renderer) = &mut renderer {
                                renderer.render(&task, &files, &display_ids)?;
                            }
                            if task.task.status.is_terminal() {
                                return Ok(if task.task.status == TaskStatus::Completed {
                                    ExitCode::SUCCESS
                                } else {
                                    ExitCode::from(6)
                                });
                            }
                        }
                        IpcResponseKind::Error { error } => return Err(CliError::Remote(error)),
                        other => return Err(CliError::Ipc(format!("unexpected watch response: {other:?}"))),
                    }
                }
            }
        }
    }
}

fn validate_response_envelope(
    response: &IpcResponse,
    expected_request_id: &RequestId,
) -> Result<(), CliError> {
    if response.protocol_version != IPC_PROTOCOL_VERSION {
        return Err(CliError::Remote(IpcError {
            code: ErrorCode::ProtocolVersionMismatch,
            message: format!(
                "daemon IPC protocol version mismatch: expected {IPC_PROTOCOL_VERSION}, received {}",
                response.protocol_version
            ),
            retryable: false,
            action: Some("Install matching ModelShip CLI and daemon versions.".to_owned()),
        }));
    }
    if response.request_id != *expected_request_id {
        return Err(CliError::Ipc(
            "daemon response request_id mismatch".to_owned(),
        ));
    }
    Ok(())
}

fn protocol_version_mismatch(error: &CliError) -> bool {
    matches!(
        error,
        CliError::Remote(remote) if remote.code == ErrorCode::ProtocolVersionMismatch
    )
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    if std::env::var_os("MODELSHIP_LEGACY_CLI").is_some_and(|value| value == "1") {
        return match run(Cli::parse()).await {
            Ok(code) => code,
            Err(error) => {
                eprintln!("ERROR [{}]: {error}", error.code());
                if let CliError::Remote(remote) = &error
                    && let Some(action) = &remote.action
                {
                    eprintln!("Action: {action}");
                }
                ExitCode::from(error.exit_code())
            }
        };
    }
    modelship_cli::v1::runner::run_cli().await
}

async fn run(cli: Cli) -> Result<ExitCode, CliError> {
    let Cli { no_input, command } = cli;
    let store = ConfigStore::discover()?;
    let cwd = env::current_dir()?;
    match command {
        Command::Config { command } => {
            println!("{}", execute_config(command, &store, &cwd)?);
            Ok(ExitCode::SUCCESS)
        }
        command => {
            let client = DaemonClient::new(store.home().to_path_buf());
            match command {
                Command::Pull(command) => pull(&client, &store, &cwd, command, no_input).await,
                Command::Import(command) => import(&client, &store, &cwd, command).await,
                Command::List(command) => list(&client, command).await,
                Command::Info(command) => info(&client, command, no_input).await,
                Command::Remove(command) => remove(&client, command, no_input).await,
                Command::Task { command } => task(&client, command, no_input).await,
                Command::Retry(command) => retry(&client, command, no_input).await,
                Command::Config { .. } => unreachable!(),
            }
        }
    }
}

#[allow(clippy::too_many_lines)]
async fn import(
    client: &DaemonClient,
    store: &ConfigStore,
    cwd: &Path,
    command: ImportCommand,
) -> Result<ExitCode, CliError> {
    if command.assume_yes && !command.force {
        return Err(CliError::Remote(IpcError {
            code: ErrorCode::InvalidArgument,
            message: "--yes requires --force".to_owned(),
            retryable: false,
            action: None,
        }));
    }
    if command.force && !command.assume_yes {
        return Err(CliError::Remote(IpcError {
            code: ErrorCode::InvalidArgument,
            message: "--force requires --yes for import".to_owned(),
            retryable: false,
            action: None,
        }));
    }
    if command.recursive && command.model.is_some() {
        return Err(CliError::Remote(IpcError {
            code: ErrorCode::InvalidArgument,
            message: "--model cannot be used with --recursive".to_owned(),
            retryable: false,
            action: None,
        }));
    }
    if !command.copy && command.dir.is_some() {
        return Err(CliError::Remote(IpcError {
            code: ErrorCode::InvalidArgument,
            message: "--dir requires --copy".to_owned(),
            retryable: false,
            action: None,
        }));
    }
    let path = if command.path.is_absolute() {
        command.path
    } else {
        cwd.join(command.path)
    };
    let storage_root = if command.copy {
        Some(resolve_storage_root(command.dir, store, cwd)?)
    } else {
        None
    };
    let response = client
        .request(IpcMethod::ImportSubmit(ImportSubmitParams {
            path,
            recursive: command.recursive,
            model: command.model,
            revision: command.revision,
            source: command.source,
            copy: command.copy,
            storage_root,
            force: command.force,
            assume_yes: command.assume_yes,
        }))
        .await?;
    let IpcResponseKind::ImportSubmitted { imports } = &response.response else {
        return Err(CliError::Ipc("unexpected import response".to_owned()));
    };
    if command.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&response)
                .map_err(|error| CliError::Ipc(error.to_string()))?
        );
    }
    let display_ids = if command.json {
        IdDisplayMap::default()
    } else {
        client
            .display_ids(
                imports.iter().map(|item| item.model_id.clone()).collect(),
                imports.iter().map(|item| item.task_id.clone()).collect(),
            )
            .await?
    };
    if !command.json {
        for item in imports {
            println!(
                "{} task created: {}",
                match item.status {
                    modelship_core::ipc::ImportStatus::Created
                    | modelship_core::ipc::ImportStatus::Unchanged => "Import",
                    modelship_core::ipc::ImportStatus::Updated => "Update",
                },
                display_ids.task(&item.task_id),
            );
            println!(
                "Model: {} ({})",
                item.model,
                display_ids.model(&item.model_id)
            );
            println!("Source: {}", item.source_path.display());
        }
    }
    if command.detach {
        if !command.json {
            for item in imports {
                println!(
                    "Watch with: modelship task watch {}",
                    display_ids.task(&item.task_id)
                );
            }
        }
        return Ok(ExitCode::SUCCESS);
    }
    for item in imports {
        let code = client
            .watch(item.task_id.clone(), None, command.json)
            .await?;
        if code != ExitCode::SUCCESS {
            return Ok(code);
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn execute_config(
    command: ConfigCommand,
    store: &ConfigStore,
    cwd: &Path,
) -> Result<String, ConfigError> {
    match command {
        ConfigCommand::Set { key, value } => {
            let key = ConfigKey::from(key);
            store.set(key, &value, cwd)?;
            store.get(key)
        }
        ConfigCommand::Get { key } => store.get(key.into()),
        ConfigCommand::List => store.to_yaml().map(|yaml| yaml.trim_end().to_owned()),
    }
}

async fn pull(
    client: &DaemonClient,
    store: &ConfigStore,
    cwd: &Path,
    command: PullCommand,
    no_input: bool,
) -> Result<ExitCode, CliError> {
    if command.assume_yes && !command.force {
        return Err(CliError::Remote(IpcError {
            code: ErrorCode::InvalidArgument,
            message: "--yes requires --force".to_owned(),
            retryable: false,
            action: None,
        }));
    }
    let storage_root = resolve_storage_root(command.dir, store, cwd)?;
    let method = IpcMethod::PullSubmit(PullSubmitParams {
        model_ref: command.model_ref,
        revision: command.revision,
        source: command.source,
        storage_root,
        detach: command.detach,
        force: command.force,
        assume_yes: command.assume_yes,
    });
    let mut response = client.request(method).await?;
    if let IpcResponseKind::ConfirmationRequired {
        final_path,
        plan_token,
        ..
    } = &response.response
    {
        if no_input || !io::stdin().is_terminal() {
            return Err(CliError::InteractionRequired);
        }
        eprintln!("Model already exists at:\n{}", final_path.display());
        eprint!("Re-download this model? Type \"yes\" to continue: ");
        io::stderr().flush()?;
        let mut answer = String::new();
        io::stdin().read_line(&mut answer)?;
        if answer.trim_end() != "yes" {
            return Ok(ExitCode::SUCCESS);
        }
        response = client
            .request(IpcMethod::PullConfirm(PullConfirmParams {
                plan_token: plan_token.clone(),
            }))
            .await?;
    }
    let (model_id, task_id) = match &response.response {
        IpcResponseKind::PullSubmitted { model_id, task_id } => (model_id.clone(), task_id.clone()),
        other => {
            return Err(CliError::Ipc(format!(
                "unexpected pull response: {other:?}"
            )));
        }
    };
    let display_ids = if command.json {
        IdDisplayMap::default()
    } else {
        client
            .display_ids(vec![model_id.clone()], vec![task_id.clone()])
            .await?
    };
    if command.json {
        println!(
            "{}",
            serde_json::to_string(&response).map_err(|error| CliError::Ipc(error.to_string()))?
        );
    } else {
        println!("Task created: {}", display_ids.task(&task_id));
        println!("Model ID: {}", display_ids.model(&model_id));
    }
    if command.detach {
        if !command.json {
            println!(
                "Watch with: modelship task watch {}",
                display_ids.task(&task_id)
            );
        }
        return Ok(ExitCode::SUCCESS);
    }
    client.watch(task_id, None, command.json).await
}

async fn list(client: &DaemonClient, command: ListCommand) -> Result<ExitCode, CliError> {
    if let Some(selector) = command.model {
        let status = command.status.unwrap_or(ModelListStatus::All);
        let candidates = client
            .model_candidates(&selector)
            .await?
            .into_iter()
            .filter(|candidate| candidate_matches_status(candidate, status))
            .collect::<Vec<_>>();
        if command.json {
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "schema_version": 1,
                    "models": candidates,
                }))
                .map_err(|error| CliError::Ipc(error.to_string()))?
            );
        } else {
            let display_ids = candidate_display_ids(client, &candidates).await?;
            print!(
                "{}",
                render_model_candidates(&candidates, false, &display_ids)
            );
        }
        return Ok(ExitCode::SUCCESS);
    }

    let status = command.status.unwrap_or(ModelListStatus::Completed);
    let (mut document, mut next_offset) = list_page(client, status, 0).await?;
    if command.json {
        print!(
            "{{\"schema_version\":{},\"models\":[",
            document.schema_version
        );
        io::stdout().flush()?;
        let mut first = true;
        loop {
            for model in document.models {
                if !first {
                    print!(",");
                }
                print!(
                    "{}",
                    serde_json::to_string(&model)
                        .map_err(|error| CliError::Ipc(error.to_string()))?
                );
                first = false;
            }
            let Some(offset) = next_offset else {
                break;
            };
            io::stdout().flush()?;
            (document, next_offset) = list_page(client, status, offset).await?;
        }
        println!("]}}");
    } else {
        let mut models = document.models;
        while let Some(offset) = next_offset {
            let (page, following_offset) = list_page(client, status, offset).await?;
            models.extend(page.models);
            next_offset = following_offset;
        }
        let display_ids = client
            .display_ids(
                models.iter().map(|model| model.model_id.clone()).collect(),
                models.iter().map(|model| model.task_id.clone()).collect(),
            )
            .await?;
        print!("{}", ModelListDocument::new(models).to_text(&display_ids));
    }
    Ok(ExitCode::SUCCESS)
}

async fn list_page(
    client: &DaemonClient,
    status: ModelListStatus,
    offset: u64,
) -> Result<(ModelListDocument, Option<u64>), CliError> {
    let response = client
        .request(IpcMethod::ModelsList(ModelsListParams {
            status,
            offset,
            limit: None,
        }))
        .await?;
    let IpcResponseKind::ModelsList {
        document,
        next_offset,
    } = response.response
    else {
        return Err(CliError::Ipc("unexpected list response".to_owned()));
    };
    Ok((document, next_offset))
}

async fn info(
    client: &DaemonClient,
    command: InfoCommand,
    no_input: bool,
) -> Result<ExitCode, CliError> {
    let candidate = match resolve_model(client, &command.model, command.json, no_input).await? {
        Resolution::Selected(candidate) => candidate,
        Resolution::Exit(code) => return Ok(code),
    };
    let response = client
        .request(IpcMethod::ModelInfo(ModelInfoParams {
            model: candidate.model_id.to_string(),
        }))
        .await?;
    let IpcResponseKind::ModelInfo { document } = response.response else {
        return Err(CliError::Ipc("unexpected model info response".to_owned()));
    };
    if command.json {
        println!(
            "{}",
            document
                .to_pretty_json()
                .map_err(|error| CliError::Ipc(error.to_string()))?
        );
    } else {
        let display_ids = client
            .display_ids(
                vec![document.model.model.model_id.clone()],
                vec![document.model.model.latest_task_id.clone()],
            )
            .await?;
        print!("{}", document.to_text(&display_ids));
    }
    Ok(ExitCode::SUCCESS)
}

async fn remove(
    client: &DaemonClient,
    command: RemoveCommand,
    no_input: bool,
) -> Result<ExitCode, CliError> {
    let candidate = match resolve_model(client, &command.model, command.json, no_input).await? {
        Resolution::Selected(candidate) => candidate,
        Resolution::Exit(code) => return Ok(code),
    };
    let display_ids = if command.json {
        IdDisplayMap::default()
    } else {
        client
            .display_ids(
                vec![candidate.model_id.clone()],
                vec![candidate.latest_task_id.clone()],
            )
            .await?
    };
    if !command.assume_yes {
        if command.json || no_input || !io::stdin().is_terminal() {
            return Err(CliError::Remote(IpcError {
                code: ErrorCode::InteractionRequired,
                message: "model removal requires interactive confirmation or --yes".to_owned(),
                retryable: false,
                action: Some("Rerun modelship remove with --yes.".to_owned()),
            }));
        }
        eprintln!("Model:     {}", candidate.model_ref);
        eprintln!("Model ID:  {}", display_ids.model(&candidate.model_id));
        eprintln!("Source:    {}", candidate.source);
        eprintln!("Revision:  {}", candidate.resolved_revision);
        eprintln!("Path:      {}", candidate.final_path.display());
        eprintln!(
            "Size:      {}",
            candidate
                .size_bytes
                .map_or_else(|| "-".to_owned(), format_bytes)
        );
        eprintln!("\nModel files will be kept.");
        eprint!("Remove this model from ModelShip? Type \"yes\" to continue: ");
        io::stderr().flush()?;
        let mut answer = String::new();
        io::stdin().read_line(&mut answer)?;
        if answer.trim_end() != "yes" {
            return Ok(ExitCode::SUCCESS);
        }
    }
    let response = client
        .request(IpcMethod::ModelRemove(ModelRemoveParams {
            model_id: candidate.model_id.clone(),
            expected_latest_task_id: candidate.latest_task_id,
            expected_state_version: candidate.latest_task_state_version,
        }))
        .await?;
    let IpcResponseKind::ModelRemoved { model } = &response.response else {
        return Err(CliError::Ipc("unexpected model remove response".to_owned()));
    };
    if command.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&response)
                .map_err(|error| CliError::Ipc(error.to_string()))?
        );
    } else {
        println!(
            "Removed {} from ModelShip.",
            display_ids.model(&model.model_id)
        );
        if model.path_existed {
            println!("Model files were kept at {}", model.final_path.display());
        } else {
            println!(
                "No files were deleted. Registered path does not exist: {}",
                model.final_path.display()
            );
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn task(
    client: &DaemonClient,
    command: TaskCommand,
    no_input: bool,
) -> Result<ExitCode, CliError> {
    match command {
        TaskCommand::Watch { target, json } => {
            let target = match resolve_task(client, &target, json, no_input).await? {
                Resolution::Selected(target) => target,
                Resolution::Exit(code) => return Ok(code),
            };
            client
                .watch(target.task_id, target.expected_model_id, json)
                .await
        }
        TaskCommand::Info { target, json } => {
            let target = match resolve_task(client, &target, json, no_input).await? {
                Resolution::Selected(target) => target,
                Resolution::Exit(code) => return Ok(code),
            };
            let response = client
                .request(IpcMethod::TaskInfo(TaskIdParams {
                    task_id: target.task_id,
                    expected_model_id: target.expected_model_id,
                }))
                .await?;
            let IpcResponseKind::TaskInfo { document } = response.response else {
                return Err(CliError::Ipc("unexpected task info response".to_owned()));
            };
            if json {
                println!(
                    "{}",
                    document
                        .to_pretty_json()
                        .map_err(|error| CliError::Ipc(error.to_string()))?
                );
            } else {
                let display_ids = client
                    .display_ids(
                        vec![document.task.task.model_id.clone()],
                        vec![document.task.task.task_id.clone()],
                    )
                    .await?;
                print!("{}", document.to_text(&display_ids));
            }
            Ok(ExitCode::SUCCESS)
        }
        TaskCommand::Cancel { target, json } => {
            let target = match resolve_task(client, &target, json, no_input).await? {
                Resolution::Selected(target) => target,
                Resolution::Exit(code) => return Ok(code),
            };
            let response = client
                .request(IpcMethod::TaskCancel(TaskIdParams {
                    task_id: target.task_id,
                    expected_model_id: target.expected_model_id,
                }))
                .await?;
            let IpcResponseKind::TaskSnapshot { task, .. } = response.response else {
                return Err(CliError::Ipc("unexpected task cancel response".to_owned()));
            };
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&task)
                        .map_err(|error| CliError::Ipc(error.to_string()))?
                );
            } else {
                let display_ids = client
                    .display_ids(Vec::new(), vec![task.task.task_id.clone()])
                    .await?;
                println!(
                    "Task {}: {}",
                    display_ids.task(&task.task.task_id),
                    task.task.status
                );
            }
            Ok(ExitCode::SUCCESS)
        }
    }
}

async fn retry(
    client: &DaemonClient,
    command: RetryCommand,
    no_input: bool,
) -> Result<ExitCode, CliError> {
    let target = match resolve_task(client, &command.target, command.json, no_input).await? {
        Resolution::Selected(target) => target,
        Resolution::Exit(code) => return Ok(code),
    };
    let response = client
        .request(IpcMethod::TaskRetry(TaskRetryParams {
            task_id: target.task_id,
            restart: command.restart,
            expected_model_id: target.expected_model_id,
        }))
        .await?;
    let (model_id, task_id) = match &response.response {
        IpcResponseKind::PullSubmitted { model_id, task_id } => (model_id.clone(), task_id.clone()),
        _ => return Err(CliError::Ipc("unexpected retry response".to_owned())),
    };
    let display_ids = if command.json {
        IdDisplayMap::default()
    } else {
        client
            .display_ids(vec![model_id.clone()], vec![task_id.clone()])
            .await?
    };
    if command.json {
        println!(
            "{}",
            serde_json::to_string(&response).map_err(|error| CliError::Ipc(error.to_string()))?
        );
    } else {
        println!("Retry task created: {}", display_ids.task(&task_id));
        println!("Model ID: {}", display_ids.model(&model_id));
    }
    client.watch(task_id, Some(model_id), command.json).await
}

#[derive(Debug)]
enum Resolution<T> {
    Selected(T),
    Exit(ExitCode),
}

#[derive(Debug)]
struct ResolvedTask {
    task_id: TaskId,
    expected_model_id: Option<ModelId>,
}

async fn resolve_model(
    client: &DaemonClient,
    selector: &ModelSelector,
    json: bool,
    no_input: bool,
) -> Result<Resolution<ModelCandidate>, CliError> {
    let candidates = client.model_candidates(selector).await?;
    match candidates.as_slice() {
        [] => Err(CliError::Remote(IpcError {
            code: ErrorCode::ModelNotFoundLocal,
            message: format!("local model not found: {selector}"),
            retryable: false,
            action: None,
        })),
        [candidate] => Ok(Resolution::Selected(candidate.clone())),
        _ if matches!(selector, ModelSelector::Id(_)) => {
            let display_ids = if json {
                IdDisplayMap::default()
            } else {
                candidate_display_ids(client, &candidates).await?
            };
            emit_model_selection_required(selector, &candidates, json, &display_ids);
            Ok(Resolution::Exit(ExitCode::from(2)))
        }
        _ if json || no_input || !selection_terminal() => {
            let display_ids = if json {
                IdDisplayMap::default()
            } else {
                candidate_display_ids(client, &candidates).await?
            };
            emit_model_selection_required(selector, &candidates, json, &display_ids);
            Ok(Resolution::Exit(ExitCode::from(2)))
        }
        _ => {
            let display_ids = candidate_display_ids(client, &candidates).await?;
            select_model_interactively(selector, &candidates, &display_ids)
        }
    }
}

async fn resolve_task(
    client: &DaemonClient,
    selector: &TaskSelector,
    json: bool,
    no_input: bool,
) -> Result<Resolution<ResolvedTask>, CliError> {
    match selector {
        TaskSelector::Id(selector) => {
            let task_ids = client.task_ids(selector).await?;
            match task_ids.as_slice() {
                [] => Err(CliError::Remote(IpcError {
                    code: ErrorCode::TaskNotFound,
                    message: format!("task not found: {selector}"),
                    retryable: false,
                    action: None,
                })),
                [task_id] => Ok(Resolution::Selected(ResolvedTask {
                    task_id: task_id.clone(),
                    expected_model_id: None,
                })),
                _ => {
                    let display_ids = if json {
                        IdDisplayMap::default()
                    } else {
                        client.display_ids(Vec::new(), task_ids.clone()).await?
                    };
                    emit_task_selection_required(selector.as_str(), &task_ids, json, &display_ids);
                    Ok(Resolution::Exit(ExitCode::from(2)))
                }
            }
        }
        TaskSelector::Model(selector) => {
            let candidate = match resolve_model(client, selector, json, no_input).await? {
                Resolution::Selected(candidate) => candidate,
                Resolution::Exit(code) => return Ok(Resolution::Exit(code)),
            };
            Ok(Resolution::Selected(ResolvedTask {
                task_id: candidate.latest_task_id,
                expected_model_id: Some(candidate.model_id),
            }))
        }
    }
}

fn selection_terminal() -> bool {
    io::stdin().is_terminal() && io::stderr().is_terminal()
}

fn select_model_interactively(
    selector: &ModelSelector,
    candidates: &[ModelCandidate],
    display_ids: &IdDisplayMap,
) -> Result<Resolution<ModelCandidate>, CliError> {
    let stdin = io::stdin();
    let stderr = io::stderr();
    select_model_from(
        selector,
        candidates,
        display_ids,
        &mut stdin.lock(),
        &mut stderr.lock(),
    )
}

fn select_model_from<R: BufRead, W: Write>(
    selector: &ModelSelector,
    candidates: &[ModelCandidate],
    display_ids: &IdDisplayMap,
    input: &mut R,
    output: &mut W,
) -> Result<Resolution<ModelCandidate>, CliError> {
    writeln!(output, "Multiple local models match \"{selector}\":\n")?;
    write!(
        output,
        "{}",
        render_model_candidates(candidates, true, display_ids)
    )?;
    loop {
        write!(
            output,
            "Select a model [1-{}] (q to cancel): ",
            candidates.len()
        )?;
        output.flush()?;
        let mut answer = String::new();
        if input.read_line(&mut answer)? == 0 {
            return Ok(Resolution::Exit(ExitCode::SUCCESS));
        }
        let answer = answer.trim();
        if answer.is_empty() || answer.eq_ignore_ascii_case("q") {
            return Ok(Resolution::Exit(ExitCode::SUCCESS));
        }
        if let Ok(index) = answer.parse::<usize>()
            && let Some(candidate) = index.checked_sub(1).and_then(|index| candidates.get(index))
        {
            return Ok(Resolution::Selected(candidate.clone()));
        }
        writeln!(
            output,
            "Enter a number from 1 to {} or q.",
            candidates.len()
        )?;
    }
}

fn emit_model_selection_required(
    selector: &ModelSelector,
    candidates: &[ModelCandidate],
    json: bool,
    display_ids: &IdDisplayMap,
) {
    if json {
        println!(
            "{}",
            serde_json::json!({
                "schema_version": 1,
                "type": "selection_required",
                "code": ErrorCode::SelectionRequired,
                "resource": "model",
                "selector": selector.to_string(),
                "candidates": candidates,
            })
        );
        return;
    }
    eprintln!(
        "ERROR [{}]: {} local models match \"{}\"",
        ErrorCode::SelectionRequired,
        candidates.len(),
        selector
    );
    eprint!("{}", render_model_candidates(candidates, true, display_ids));
    eprintln!("Action: rerun with one of the unique model IDs shown above.");
}

fn emit_task_selection_required(
    selector: &str,
    task_ids: &[TaskId],
    json: bool,
    display_ids: &IdDisplayMap,
) {
    if json {
        println!(
            "{}",
            serde_json::json!({
                "schema_version": 1,
                "type": "selection_required",
                "code": ErrorCode::SelectionRequired,
                "resource": "task",
                "selector": selector,
                "candidates": task_ids
                    .iter()
                    .map(|task_id| serde_json::json!({"task_id": task_id}))
                    .collect::<Vec<_>>(),
            })
        );
        return;
    }
    eprintln!(
        "ERROR [{}]: {} tasks match \"{}\"",
        ErrorCode::SelectionRequired,
        task_ids.len(),
        selector
    );
    for task_id in task_ids {
        eprintln!("  {}", display_ids.task(task_id));
    }
    eprintln!("Action: rerun with one of the unique task IDs shown above.");
}

fn candidate_matches_status(candidate: &ModelCandidate, status: ModelListStatus) -> bool {
    match status {
        ModelListStatus::Completed => candidate.verification_status == VerificationStatus::Verified,
        ModelListStatus::Failed => candidate.latest_task_status == TaskStatus::Failed,
        ModelListStatus::Active => !candidate.latest_task_status.is_terminal(),
        ModelListStatus::All => true,
    }
}

async fn candidate_display_ids(
    client: &DaemonClient,
    candidates: &[ModelCandidate],
) -> Result<IdDisplayMap, CliError> {
    client
        .display_ids(
            candidates
                .iter()
                .map(|candidate| candidate.model_id.clone())
                .collect(),
            candidates
                .iter()
                .map(|candidate| candidate.latest_task_id.clone())
                .collect(),
        )
        .await
}

fn render_model_candidates(
    candidates: &[ModelCandidate],
    numbered: bool,
    display_ids: &IdDisplayMap,
) -> String {
    if candidates.is_empty() {
        return "No models found.\n".to_owned();
    }
    let mut output = String::new();
    for (index, candidate) in candidates.iter().enumerate() {
        let prefix = if numbered {
            format!("{}. ", index + 1)
        } else {
            String::new()
        };
        let requested = candidate.requested_revision.as_deref().unwrap_or("default");
        let size = candidate
            .size_bytes
            .map_or_else(|| "-".to_owned(), format_bytes);
        let _ = writeln!(output, "{prefix}{}", candidate.model_ref);
        let _ = writeln!(
            output,
            "   Model ID: {}",
            display_ids.model(&candidate.model_id)
        );
        let _ = writeln!(
            output,
            "   Source: {}  Requested: {}  Resolved: {}",
            candidate.source, requested, candidate.resolved_revision
        );
        let _ = writeln!(
            output,
            "   Snapshot: {}  Latest task: {} ({})  Size: {}",
            candidate.verification_status,
            display_ids.task(&candidate.latest_task_id),
            candidate.latest_task_status,
            size
        );
        let _ = writeln!(output, "   Updated: {}", candidate.updated_at);
        let _ = writeln!(output, "   Path: {}", candidate.final_path.display());
        if index + 1 < candidates.len() {
            output.push('\n');
        }
    }
    output
}

fn resolve_storage_root(
    override_path: Option<PathBuf>,
    store: &ConfigStore,
    cwd: &Path,
) -> Result<PathBuf, CliError> {
    let path = override_path.unwrap_or(store.load()?.storage.path);
    let path = if path.is_absolute() {
        path
    } else {
        cwd.join(path)
    };
    fs::create_dir_all(&path)?;
    path.canonicalize().map_err(Into::into)
}

fn daemon_lock_is_free(path: &Path) -> Result<bool, CliError> {
    if !path.exists() {
        return Ok(true);
    }
    let lock = OpenOptions::new().read(true).write(true).open(path)?;
    match lock.try_lock_exclusive() {
        Ok(()) => {
            FileExt::unlock(&lock)?;
            Ok(true)
        }
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn daemon_executable() -> Result<PathBuf, CliError> {
    if let Some(path) = env::var_os("MODELSHIP_DAEMON_PATH") {
        return Ok(PathBuf::from(path));
    }
    let sibling = env::current_exe()?.with_file_name("modelshipd");
    if sibling.exists() {
        return Ok(sibling);
    }
    Ok(PathBuf::from("modelshipd"))
}

enum ProgressRenderer {
    Terminal(TerminalProgressRenderer),
    Plain(PlainProgressRenderer),
}

impl ProgressRenderer {
    fn new(terminal: bool) -> Self {
        if terminal {
            Self::Terminal(TerminalProgressRenderer::new())
        } else {
            Self::Plain(PlainProgressRenderer::default())
        }
    }

    fn render(
        &mut self,
        details: &TaskDetails,
        files: &[TaskFileProgress],
        display_ids: &IdDisplayMap,
    ) -> Result<(), CliError> {
        match self {
            Self::Terminal(renderer) => renderer.render(details, files, display_ids),
            Self::Plain(renderer) => {
                renderer.render(details, files, display_ids);
                Ok(())
            }
        }
    }

    fn interrupt(&mut self) -> Result<(), CliError> {
        match self {
            Self::Terminal(renderer) => renderer.interrupt(),
            Self::Plain(_) => Ok(()),
        }
    }
}

struct TerminalProgressRenderer {
    progress: MultiProgress,
    bars: BTreeMap<String, ProgressBar>,
    files: BTreeMap<String, TaskFileProgress>,
    status_bar: Option<ProgressBar>,
    current_file_bar: Option<ProgressBar>,
    status_message: Option<String>,
    current_file_message: Option<String>,
    showed_verification: bool,
    layout: FileProgressLayout,
    colors: bool,
}

impl TerminalProgressRenderer {
    fn new() -> Self {
        Self {
            progress: MultiProgress::with_draw_target(ProgressDrawTarget::term_like_with_hz(
                Box::new(Term::buffered_stdout()),
                20,
            )),
            bars: BTreeMap::new(),
            files: BTreeMap::new(),
            status_bar: None,
            current_file_bar: None,
            status_message: None,
            current_file_message: None,
            showed_verification: false,
            layout: FileProgressLayout::default(),
            colors: colors_enabled(),
        }
    }

    fn render(
        &mut self,
        details: &TaskDetails,
        files: &[TaskFileProgress],
        display_ids: &IdDisplayMap,
    ) -> Result<(), CliError> {
        let verifying = details.task.status == TaskStatus::Verifying;
        if verifying {
            self.showed_verification = true;
            self.clear_file_bars();
        }
        if verifying || files.is_empty() {
            let bar = self.status_bar.get_or_insert_with(|| {
                let bar = self.progress.add(ProgressBar::new_spinner());
                bar.set_style(
                    ProgressStyle::with_template("{spinner:.cyan} {wide_msg}")
                        .expect("static progress template is valid"),
                );
                bar.enable_steady_tick(Duration::from_millis(100));
                bar
            });
            let message = if verifying {
                verification_progress_line(details, display_ids, self.colors, false)
            } else {
                format!(
                    "Task {}  {}",
                    display_ids.task(&details.task.task_id),
                    details.task.status
                )
            };
            if self.status_message.as_deref() != Some(&message) {
                bar.set_message(message.clone());
                self.status_message = Some(message);
            }
        } else if let Some(bar) = self.status_bar.take() {
            bar.finish_and_clear();
            self.status_message = None;
        }
        if verifying {
            if let Some(path) = details.task.current_file.as_deref() {
                let message = format!("   Current: {path}");
                let bar = self.current_file_bar.get_or_insert_with(|| {
                    let bar = self.progress.add(ProgressBar::new_spinner());
                    bar.set_style(
                        ProgressStyle::with_template("{wide_msg}")
                            .expect("static progress template is valid"),
                    );
                    bar
                });
                if self.current_file_message.as_deref() != Some(&message) {
                    bar.set_message(message.clone());
                    self.current_file_message = Some(message);
                }
            } else {
                self.clear_current_file_bar();
            }
        } else {
            self.clear_current_file_bar();
            if !(details.task.status.is_terminal() && self.showed_verification) {
                self.render_files(files);
            }
        }

        if details.task.status.is_terminal() {
            if let Some(bar) = self.status_bar.take() {
                bar.finish_and_clear();
            }
            self.clear_current_file_bar();
            for bar in self.bars.values() {
                if !bar.is_finished() {
                    bar.finish_and_clear();
                }
            }
            self.progress.clear()?;
            if !self.showed_verification {
                let layout = FileProgressLayout::from_files(files);
                for file in files {
                    println!("{}", file_progress_line(file, layout, self.colors));
                }
            }
            println!(
                "{}",
                if self.showed_verification {
                    verification_task_summary(details)
                } else {
                    task_summary(details, files)
                }
            );
            io::stdout().flush()?;
        }
        Ok(())
    }

    fn render_files(&mut self, files: &[TaskFileProgress]) {
        let layout = FileProgressLayout::from_files(files);
        let layout_changed = self.layout != layout;
        let paths = files
            .iter()
            .map(|file| file.relative_path.clone())
            .collect::<BTreeSet<_>>();
        let removed = self
            .bars
            .keys()
            .filter(|path| !paths.contains(*path))
            .cloned()
            .collect::<Vec<_>>();
        for path in removed {
            if let Some(bar) = self.bars.remove(&path) {
                bar.finish_and_clear();
            }
            self.files.remove(&path);
        }
        for file in files {
            let bar = self
                .bars
                .entry(file.relative_path.clone())
                .or_insert_with(|| {
                    let bar = self.progress.add(ProgressBar::new_spinner());
                    bar.set_style(
                        ProgressStyle::with_template("{wide_msg}")
                            .expect("static progress template is valid"),
                    );
                    bar
                });
            if layout_changed || self.files.get(&file.relative_path) != Some(file) {
                bar.set_message(file_progress_line(file, layout, self.colors));
                self.files.insert(file.relative_path.clone(), file.clone());
            }
        }
        self.layout = layout;
    }

    fn clear_file_bars(&mut self) {
        for (_, bar) in std::mem::take(&mut self.bars) {
            bar.finish_and_clear();
        }
        self.files.clear();
        self.layout = FileProgressLayout::default();
    }

    fn clear_current_file_bar(&mut self) {
        if let Some(bar) = self.current_file_bar.take() {
            bar.finish_and_clear();
        }
        self.current_file_message = None;
    }

    fn interrupt(&mut self) -> Result<(), CliError> {
        if let Some(bar) = self.status_bar.take() {
            bar.abandon();
        }
        if let Some(bar) = self.current_file_bar.take() {
            bar.abandon();
        }
        for bar in self.bars.values() {
            if !bar.is_finished() {
                bar.abandon();
            }
        }
        io::stdout().flush()?;
        Ok(())
    }
}

#[derive(Default)]
struct PlainProgressRenderer {
    files: BTreeMap<String, TaskFileProgress>,
    task_status: Option<TaskStatus>,
    verification: Option<PlainVerificationState>,
    showed_verification: bool,
}

struct PlainVerificationState {
    snapshot: VerificationSnapshot,
    percent_bucket: Option<i128>,
    emitted_at: Instant,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct VerificationSnapshot {
    bytes_total: Option<i64>,
    bytes_verified: i64,
    files_total: Option<i64>,
    files_verified: i64,
    current_file: Option<String>,
}

impl From<&TaskDetails> for VerificationSnapshot {
    fn from(details: &TaskDetails) -> Self {
        Self {
            bytes_total: details.task.bytes_total,
            bytes_verified: details.task.bytes_downloaded,
            files_total: details.task.files_total,
            files_verified: details.task.files_downloaded,
            current_file: details.task.current_file.clone(),
        }
    }
}

impl PlainProgressRenderer {
    fn render(
        &mut self,
        details: &TaskDetails,
        files: &[TaskFileProgress],
        display_ids: &IdDisplayMap,
    ) {
        if details.task.status == TaskStatus::Verifying {
            self.showed_verification = true;
            self.files.clear();
            let snapshot = VerificationSnapshot::from(details);
            let percent_bucket = verification_tenths(&details.task)
                .map(|tenths| tenths / PLAIN_VERIFICATION_STEP_TENTHS);
            let now = Instant::now();
            let should_emit = self.verification.as_ref().is_none_or(|previous| {
                previous.snapshot != snapshot
                    && (previous.percent_bucket != percent_bucket
                        || now.duration_since(previous.emitted_at) >= PLAIN_VERIFICATION_INTERVAL
                        || (verification_complete(&details.task)
                            && !verification_snapshot_complete(&previous.snapshot)))
            });
            if should_emit {
                println!(
                    "{}",
                    verification_progress_line(details, display_ids, false, true)
                );
                self.verification = Some(PlainVerificationState {
                    snapshot,
                    percent_bucket,
                    emitted_at: now,
                });
            }
            self.task_status = Some(details.task.status);
            return;
        }
        self.verification = None;
        if details.task.status.is_terminal() && self.showed_verification {
            self.task_status = Some(details.task.status);
            println!("{}", verification_task_summary(details));
            return;
        }
        if files.is_empty() && self.task_status != Some(details.task.status) {
            println!(
                "Task {}  {}",
                display_ids.task(&details.task.task_id),
                details.task.status
            );
        }
        self.task_status = Some(details.task.status);
        let layout = FileProgressLayout::from_files(files);
        let paths = files
            .iter()
            .map(|file| file.relative_path.clone())
            .collect::<BTreeSet<_>>();
        self.files.retain(|path, _| paths.contains(path));
        for file in files {
            if self.files.get(&file.relative_path) == Some(file) {
                continue;
            }
            println!("{}", file_progress_line(file, layout, false));
            self.files.insert(file.relative_path.clone(), file.clone());
        }
        if details.task.status.is_terminal() {
            println!("{}", task_summary(details, files));
        }
    }
}

fn verification_progress_line(
    details: &TaskDetails,
    display_ids: &IdDisplayMap,
    colors: bool,
    include_current_file: bool,
) -> String {
    let task = &details.task;
    let task_id = display_ids.task(&task.task_id);
    let Some(tenths) = verification_tenths(task) else {
        return format!("Task {task_id}  verifying  scanning model files");
    };
    let phase = if verification_complete(task) {
        "verifying (finalizing)"
    } else {
        "verifying"
    };
    let total = task.bytes_total.unwrap_or(0).max(0);
    let verified = task.bytes_downloaded.clamp(0, total);
    let mut line = format!(
        "Task {task_id}  {phase}  {}  {}.{:01}%  {}",
        active_progress_bar(tenths, colors),
        tenths / 10,
        tenths % 10,
        format_byte_progress(verified, total),
    );
    if let Some(files_total) = task.files_total {
        let files_total = files_total.max(0);
        let files_verified = task.files_downloaded.clamp(0, files_total);
        write!(&mut line, "  {files_verified}/{files_total} files")
            .expect("writing to String cannot fail");
    }
    if let Some(speed) = task.speed_bytes_per_second {
        write!(&mut line, "  {}/s", format_bytes(speed)).expect("writing to String cannot fail");
    }
    if let Some(eta) = task.eta_seconds {
        write!(&mut line, "  ETA {}", format_duration(eta)).expect("writing to String cannot fail");
    }
    if include_current_file && let Some(path) = task.current_file.as_deref() {
        write!(&mut line, "  current={path}").expect("writing to String cannot fail");
    }
    line
}

fn verification_tenths(task: &TaskRecord) -> Option<i128> {
    match task.bytes_total {
        Some(total) if total > 0 => Some(percentage_tenths(task.bytes_downloaded, total)),
        Some(0) => match task.files_total {
            Some(total) if total > 0 => Some(percentage_tenths(task.files_downloaded, total)),
            Some(0) => Some(1_000),
            _ => None,
        },
        _ => None,
    }
}

fn verification_complete(task: &TaskRecord) -> bool {
    task.bytes_total
        .is_some_and(|total| task.bytes_downloaded >= total)
        && task
            .files_total
            .is_some_and(|total| task.files_downloaded >= total)
}

fn verification_snapshot_complete(snapshot: &VerificationSnapshot) -> bool {
    snapshot
        .bytes_total
        .is_some_and(|total| snapshot.bytes_verified >= total)
        && snapshot
            .files_total
            .is_some_and(|total| snapshot.files_verified >= total)
}

fn verification_task_summary(details: &TaskDetails) -> String {
    let task = &details.task;
    let bytes = format_bytes(task.bytes_total.unwrap_or(task.bytes_downloaded));
    let files = task.files_total.unwrap_or(task.files_downloaded).max(0);
    match task.status {
        TaskStatus::Completed => format!(
            "Completed: {files} {}, {bytes} verified",
            if files == 1 { "file" } else { "files" }
        ),
        TaskStatus::Failed => format!(
            "Failed at {}: {}",
            verification_summary_progress(task),
            task.error_message
                .as_deref()
                .unwrap_or("verification failed")
        ),
        TaskStatus::Canceled => {
            format!("Canceled at {}", verification_summary_progress(task))
        }
        status => format!("Task {status}"),
    }
}

fn verification_summary_progress(task: &TaskRecord) -> String {
    let Some(tenths) = verification_tenths(task) else {
        return "unknown progress".to_owned();
    };
    let total = task.bytes_total.unwrap_or(0).max(0);
    let verified = task.bytes_downloaded.clamp(0, total);
    let mut progress = format!(
        "{}.{:01}% ({})",
        tenths / 10,
        tenths % 10,
        format_byte_progress(verified, total)
    );
    if let Some(files_total) = task.files_total {
        let files_total = files_total.max(0);
        let files_verified = task.files_downloaded.clamp(0, files_total);
        write!(&mut progress, ", {files_verified}/{files_total} files")
            .expect("writing to String cannot fail");
    }
    progress
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct FileProgressLayout {
    path_width: usize,
}

impl FileProgressLayout {
    fn from_files(files: &[TaskFileProgress]) -> Self {
        Self {
            path_width: files
                .iter()
                .map(|file| measure_text_width(&file.relative_path))
                .max()
                .unwrap_or_default(),
        }
    }

    fn path(self, path: &str) -> String {
        pad_str(path, self.path_width, Alignment::Left, None).into_owned()
    }
}

fn file_progress_line(file: &TaskFileProgress, layout: FileProgressLayout, colors: bool) -> String {
    let status = file_progress_status_label(file.status, colors);
    let active = matches!(
        file.status,
        FileProgressStatus::Downloading | FileProgressStatus::Retrying
    );
    let path = layout.path(&file.relative_path);
    let mut line = if active {
        let (track, percent, bytes) = match file.bytes_total {
            Some(total) => {
                let tenths = if total > 0 {
                    percentage_tenths(file.bytes_downloaded, total)
                } else {
                    0
                };
                (
                    active_progress_bar(tenths, colors),
                    format!("{}.{:01}%", tenths / 10, tenths % 10),
                    format_byte_progress(file.bytes_downloaded, total),
                )
            }
            None => (
                pad_str(
                    &activity_indicator(file.bytes_downloaded).to_string(),
                    PROGRESS_BAR_WIDTH,
                    Alignment::Left,
                    None,
                )
                .into_owned(),
                String::new(),
                format_bytes(file.bytes_downloaded),
            ),
        };
        format!("{status}  {path}  {track}  {percent:>6}  {bytes:>BYTE_PROGRESS_WIDTH$}")
    } else {
        let metric = match (file.status, file.bytes_total) {
            (FileProgressStatus::Pending, Some(total)) => format_bytes(total),
            (FileProgressStatus::Pending, None) => "--".to_owned(),
            (FileProgressStatus::Cached | FileProgressStatus::Completed, total) => {
                format_bytes(total.unwrap_or(file.bytes_downloaded))
            }
            (FileProgressStatus::Failed, Some(total)) => {
                format_byte_progress(file.bytes_downloaded, total)
            }
            (FileProgressStatus::Failed, None) => format_bytes(file.bytes_downloaded),
            (FileProgressStatus::Downloading | FileProgressStatus::Retrying, _) => {
                unreachable!("active file status was handled above")
            }
        };
        format!("{status}  {path}  {metric:>FILE_SIZE_WIDTH$}")
    };
    if active {
        let speed = file
            .speed_bytes_per_second
            .map(|speed| format!("{}/s", format_bytes(speed)));
        let eta = file
            .eta_seconds
            .map(|eta| format!("ETA {}", format_duration(eta)));
        if speed.is_some() || eta.is_some() {
            write!(
                &mut line,
                "  {:>SPEED_WIDTH$}",
                speed.as_deref().unwrap_or_default()
            )
            .expect("writing to String cannot fail");
        }
        if let Some(eta) = eta {
            write!(&mut line, "  {eta:>ETA_WIDTH$}").expect("writing to String cannot fail");
        }
    }
    line
}

const fn file_progress_status(status: FileProgressStatus) -> &'static str {
    match status {
        FileProgressStatus::Pending => "pending",
        FileProgressStatus::Downloading => "downloading",
        FileProgressStatus::Cached => "cached",
        FileProgressStatus::Completed => "completed",
        FileProgressStatus::Retrying => "retrying",
        FileProgressStatus::Failed => "failed",
    }
}

fn file_progress_status_label(status: FileProgressStatus, colors: bool) -> String {
    let label = format!("{:<11}", file_progress_status(status));
    if !colors {
        return label;
    }

    let style = match status {
        FileProgressStatus::Pending => Style::new().dim(),
        FileProgressStatus::Downloading => Style::new().cyan(),
        FileProgressStatus::Cached | FileProgressStatus::Completed => Style::new().green(),
        FileProgressStatus::Retrying => Style::new().yellow(),
        FileProgressStatus::Failed => Style::new().red(),
    };
    style.force_styling(true).apply_to(label).to_string()
}

fn task_summary(details: &TaskDetails, files: &[TaskFileProgress]) -> String {
    match details.task.status {
        TaskStatus::Completed => format!(
            "Completed: {} files, {}",
            files.len(),
            format_bytes(details.task.bytes_downloaded)
        ),
        TaskStatus::Failed => format!(
            "Failed: {}",
            details
                .task
                .error_message
                .as_deref()
                .unwrap_or("download failed")
        ),
        TaskStatus::Canceled => "Canceled".to_owned(),
        status => format!("Task {status}"),
    }
}

fn percentage_tenths(downloaded: i64, total: i64) -> i128 {
    (i128::from(downloaded.max(0)) * 1_000 / i128::from(total)).min(1_000)
}

fn active_progress_bar(tenths: i128, colors: bool) -> String {
    let tenths = tenths.clamp(0, 1_000);
    let completed = usize::try_from((tenths * PROGRESS_BAR_WIDTH as i128 + 500) / 1_000)
        .expect("progress bar width fits usize");
    let downloaded = "━".repeat(completed);
    let remaining_width = PROGRESS_BAR_WIDTH - completed;
    if !colors {
        return format!("{downloaded}{}", "─".repeat(remaining_width));
    }

    let downloaded = Style::new()
        .green()
        .force_styling(true)
        .apply_to(downloaded)
        .to_string();
    let remaining = Style::new()
        .black()
        .bright()
        .force_styling(true)
        .apply_to("━".repeat(remaining_width))
        .to_string();
    format!("{downloaded}{remaining}")
}

fn activity_indicator(state_version: i64) -> char {
    const FRAMES: [char; 4] = ['◐', '◓', '◑', '◒'];
    let index = usize::try_from(state_version.rem_euclid(4)).expect("spinner index fits usize");
    FRAMES[index]
}

fn format_byte_progress(downloaded: i64, total: i64) -> String {
    let (divisor, unit) = byte_unit(downloaded.max(total));
    if divisor == 1 {
        return format!("{}/{} {unit}", downloaded.max(0), total.max(0));
    }
    let downloaded_tenths = i128::from(downloaded.max(0)) * 10 / i128::from(divisor);
    let total_tenths = i128::from(total.max(0)) * 10 / i128::from(divisor);
    format!(
        "{}.{:01}/{}.{:01} {unit}",
        downloaded_tenths / 10,
        downloaded_tenths % 10,
        total_tenths / 10,
        total_tenths % 10
    )
}

fn format_bytes(bytes: i64) -> String {
    let bytes = bytes.max(0);
    let (divisor, unit) = byte_unit(bytes);
    if divisor == 1 {
        format!("{bytes} {unit}")
    } else {
        let tenths = i128::from(bytes) * 10 / i128::from(divisor);
        format!("{}.{:01} {unit}", tenths / 10, tenths % 10)
    }
}

fn byte_unit(bytes: i64) -> (i64, &'static str) {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut divisor = 1_i64;
    let mut unit = 0;
    while bytes / divisor >= 1024 && unit + 1 < UNITS.len() {
        divisor *= 1024;
        unit += 1;
    }
    (divisor, UNITS[unit])
}

fn format_duration(seconds: i64) -> String {
    let seconds = seconds.max(0);
    if seconds < 60 {
        format!("{seconds}s")
    } else if seconds < 3_600 {
        format!("{}m {:02}s", seconds / 60, seconds % 60)
    } else if seconds < 86_400 {
        format!("{}h {:02}m", seconds / 3_600, seconds % 3_600 / 60)
    } else {
        format!("{}d {:02}h", seconds / 86_400, seconds % 86_400 / 3_600)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use modelship_core::domain::{ModelId, ModelSource, TaskStatus, VerificationStatus};
    use modelship_core::registry::{ModelCandidate, TaskDetails, TaskRecord};
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn response_envelope_accepts_matching_protocol_and_request() {
        let request_id = RequestId::new();
        let response = IpcResponse::new(request_id.clone(), IpcResponseKind::Acknowledged);

        validate_response_envelope(&response, &request_id).unwrap();
    }

    #[test]
    fn response_envelope_reports_protocol_version_mismatch() {
        let request_id = RequestId::new();
        let mut response = IpcResponse::new(request_id.clone(), IpcResponseKind::Acknowledged);
        response.protocol_version = IPC_PROTOCOL_VERSION - 1;

        let error = validate_response_envelope(&response, &request_id).unwrap_err();
        assert!(matches!(
            error,
            CliError::Remote(IpcError {
                code: ErrorCode::ProtocolVersionMismatch,
                ..
            })
        ));
    }

    #[test]
    fn response_envelope_rejects_request_id_mismatch() {
        let response = IpcResponse::new(RequestId::new(), IpcResponseKind::Acknowledged);
        let error = validate_response_envelope(&response, &RequestId::new()).unwrap_err();

        assert!(matches!(error, CliError::Ipc(message) if message.contains("request_id mismatch")));
    }

    #[test]
    fn clap_accepts_mvp_phase_two_commands() {
        for arguments in [
            vec!["modelship", "config", "get", "storage.path"],
            vec!["modelship", "pull", "Qwen/Qwen3.6-27B", "--detach"],
            vec!["modelship", "import", "/models/Qwen3.6-27B"],
            vec!["modelship", "import", "-r", "/models/Qwen"],
            vec![
                "modelship",
                "import",
                "/models/Qwen3.6-27B",
                "--copy",
                "--dir",
                "/managed",
            ],
            vec!["modelship", "list", "--status", "active"],
            vec!["modelship", "list", "Qwen/Qwen3.6-27B", "--json"],
            vec!["modelship", "info", "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV"],
            vec!["modelship", "info", "mdl_01ARZ3NDEKTS"],
            vec!["modelship", "remove", "mdl_01ARZ3NDEKTS", "--yes"],
            vec![
                "modelship",
                "remove",
                "Qwen/Qwen3.6-27B@main",
                "--yes",
                "--json",
            ],
            vec![
                "modelship",
                "task",
                "watch",
                "pull_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            ],
            vec![
                "modelship",
                "task",
                "cancel",
                "Qwen/Qwen3.6-27B",
                "--no-input",
            ],
            vec!["modelship", "retry", "pull_01ARZ3NDEKTSV4RRFFQ69G5FAV"],
            vec!["modelship", "retry", "pull_01ARZ3NDEKTS"],
        ] {
            assert!(Cli::try_parse_from(arguments).is_ok());
        }
    }

    #[test]
    fn clap_rejects_underspecified_short_ids() {
        assert!(Cli::try_parse_from(["modelship", "info", "mdl_01ARZ3NDEKT"]).is_err());
        assert!(Cli::try_parse_from(["modelship", "task", "info", "pull_01ARZ3NDEKT"]).is_err());
    }

    #[test]
    fn interactive_model_selection_lists_all_and_reprompts() {
        let candidates = vec![
            model_candidate(
                "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                "pull_01ARZ3NDEKTSV4RRFFQ69G5FAY",
                "rev-a",
            ),
            model_candidate(
                "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW",
                "pull_01ARZ3NDEKTSV4RRFFQ69G5FAZ",
                "rev-b",
            ),
        ];
        let selector: ModelSelector = "owner/repo".parse().unwrap();
        let mut input = Cursor::new(b"invalid\n2\n");
        let mut output = Vec::new();
        let mut display_ids = IdDisplayMap::default();
        for candidate in &candidates {
            display_ids.insert_model(candidate.model_id.clone(), candidate.model_id.to_string());
            display_ids.insert_task(
                candidate.latest_task_id.clone(),
                candidate.latest_task_id.to_string(),
            );
        }

        let selected = select_model_from(
            &selector,
            &candidates,
            &display_ids,
            &mut input,
            &mut output,
        )
        .unwrap();

        let Resolution::Selected(selected) = selected else {
            panic!("expected a selected model");
        };
        assert_eq!(selected.model_id, candidates[1].model_id);
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains(candidates[0].model_id.as_str()));
        assert!(output.contains(candidates[1].model_id.as_str()));
        assert!(output.contains("Enter a number from 1 to 2 or q."));
    }

    #[test]
    fn candidate_status_filters_use_snapshot_and_latest_task_state() {
        let mut candidate = model_candidate(
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "pull_01ARZ3NDEKTSV4RRFFQ69G5FAY",
            "rev-a",
        );
        candidate.verification_status = VerificationStatus::Verified;
        candidate.latest_task_status = TaskStatus::Failed;

        assert!(candidate_matches_status(
            &candidate,
            ModelListStatus::Completed
        ));
        assert!(candidate_matches_status(
            &candidate,
            ModelListStatus::Failed
        ));
        assert!(!candidate_matches_status(
            &candidate,
            ModelListStatus::Active
        ));
    }

    fn model_candidate(model_id: &str, task_id: &str, revision: &str) -> ModelCandidate {
        ModelCandidate {
            model_id: model_id.parse().unwrap(),
            model_ref: "owner/repo".to_owned(),
            requested_revision: Some("main".to_owned()),
            resolved_revision: revision.to_owned(),
            source: ModelSource::Modelscope,
            final_path: PathBuf::from(format!("/models/owner/repo/{revision}")),
            verification_status: VerificationStatus::Pending,
            size_bytes: Some(1_048_576),
            updated_at: "2026-08-11T00:00:00.000Z".to_owned(),
            latest_task_id: task_id.parse().unwrap(),
            latest_task_status: TaskStatus::Queued,
            latest_task_state_version: 0,
        }
    }

    #[test]
    fn config_commands_share_persisted_effective_values() {
        let directory = TempDir::new().unwrap();
        let store = ConfigStore::from_home(directory.path().join(".modelship"));
        let set_output = execute_config(
            ConfigCommand::Set {
                key: CliConfigKey::PullSources,
                value: "huggingface,modelscope".to_owned(),
            },
            &store,
            directory.path(),
        )
        .unwrap();
        assert_eq!(set_output, "huggingface,modelscope");
        assert!(
            execute_config(ConfigCommand::List, &store, directory.path())
                .unwrap()
                .contains("- huggingface")
        );
    }

    #[test]
    fn file_progress_contains_no_ansi_escape() {
        let text = render_progress_file(&progress_file(), false);
        assert!(text.starts_with(&format!(
            "downloading  weights.bin  {}{}   50.0%",
            "━".repeat(PROGRESS_BAR_WIDTH / 2),
            "─".repeat(PROGRESS_BAR_WIDTH / 2)
        )));
        assert!(text.contains("50.0%"));
        assert!(text.contains("1.0/2.0 KiB"));
        assert!(text.contains("1.5 KiB/s"));
        assert!(text.contains("ETA 7s"));
        assert!(!text.contains('\u{1b}'));
        assert!(!text.contains('\r'));
    }

    #[test]
    fn cached_file_has_a_stable_completed_line() {
        let mut file = progress_file();
        file.bytes_downloaded = 2_048;
        file.status = FileProgressStatus::Cached;
        file.speed_bytes_per_second = None;
        file.eta_seconds = None;

        let text = render_progress_file(&file, false);

        assert!(text.starts_with("cached       weights.bin"));
        assert!(text.ends_with("2.0 KiB"));
        assert!(!text.contains('%'));
        assert!(!text.contains('━'));
        assert!(!text.contains('─'));
    }

    #[test]
    fn pending_file_has_no_progress_track_or_active_metrics() {
        let mut file = progress_file();
        file.bytes_downloaded = 0;
        file.status = FileProgressStatus::Pending;

        let text = render_progress_file(&file, false);

        assert!(text.starts_with("pending      weights.bin"));
        assert!(text.ends_with("2.0 KiB"));
        assert!(!text.contains('%'));
        assert!(!text.contains("/s"));
        assert!(!text.contains("ETA"));
        assert!(!text.contains('━'));
        assert!(!text.contains('─'));
    }

    #[test]
    fn retrying_file_keeps_the_active_progress_track() {
        let mut file = progress_file();
        file.status = FileProgressStatus::Retrying;

        let text = render_progress_file(&file, false);

        assert!(text.starts_with(&format!(
            "retrying     weights.bin  {}{}   50.0%",
            "━".repeat(PROGRESS_BAR_WIDTH / 2),
            "─".repeat(PROGRESS_BAR_WIDTH / 2)
        )));
        assert!(text.contains("1.5 KiB/s"));
        assert!(text.contains("ETA 7s"));
    }

    #[test]
    fn failed_file_has_partial_size_without_an_active_track() {
        let mut file = progress_file();
        file.status = FileProgressStatus::Failed;

        let text = render_progress_file(&file, false);

        assert!(text.starts_with("failed       weights.bin"));
        assert!(text.ends_with("1.0/2.0 KiB"));
        assert!(!text.contains("/s"));
        assert!(!text.contains("ETA"));
        assert!(!text.contains('━'));
        assert!(!text.contains('─'));
    }

    #[test]
    fn active_progress_track_has_distinct_states() {
        assert_eq!(
            active_progress_bar(0, false),
            "─".repeat(PROGRESS_BAR_WIDTH)
        );
        assert_eq!(
            active_progress_bar(500, false),
            format!(
                "{}{}",
                "━".repeat(PROGRESS_BAR_WIDTH / 2),
                "─".repeat(PROGRESS_BAR_WIDTH / 2)
            )
        );
        assert_eq!(
            active_progress_bar(1_000, false),
            "━".repeat(PROGRESS_BAR_WIDTH)
        );
    }

    #[test]
    fn file_and_metric_columns_align_for_different_path_lengths() {
        let mut short = progress_file();
        short.relative_path = "a".to_owned();
        short.status = FileProgressStatus::Completed;
        short.bytes_downloaded = 57;
        short.bytes_total = Some(57);
        short.speed_bytes_per_second = None;
        short.eta_seconds = None;

        let mut long = short.clone();
        long.relative_path = "nested/model.safetensors".to_owned();
        long.bytes_downloaded = 1_024 * 1_024 * 1_024;
        long.bytes_total = Some(long.bytes_downloaded);

        let files = vec![short.clone(), long.clone()];
        let layout = FileProgressLayout::from_files(&files);
        let short_line = file_progress_line(&short, layout, false);
        let long_line = file_progress_line(&long, layout, false);

        assert!(short_line[13..].starts_with('a'));
        assert!(long_line[13..].starts_with("nested/model.safetensors"));
        assert_eq!(
            measure_text_width(&short_line),
            measure_text_width(&long_line)
        );

        short.status = FileProgressStatus::Downloading;
        long.status = FileProgressStatus::Downloading;
        let short_line = file_progress_line(&short, layout, false);
        let long_line = file_progress_line(&long, layout, false);
        assert_eq!(short_line.find('━'), long_line.find('━'));
        assert_eq!(short_line.find('%'), long_line.find('%'));
    }

    #[test]
    fn terminal_progress_uses_a_continuous_colored_track() {
        let text = render_progress_file(&progress_file(), true);
        let plain = console::strip_ansi_codes(&text);

        assert!(text.contains("\u{1b}[36m"));
        assert!(text.contains("\u{1b}[32m"));
        assert_eq!(plain.matches('━').count(), PROGRESS_BAR_WIDTH);
        assert!(!plain.contains('╸'));
        assert!(plain.contains("  50.0%"));
    }

    #[test]
    fn terminal_file_statuses_use_semantic_colors() {
        let mut file = progress_file();
        file.status = FileProgressStatus::Completed;
        assert!(render_progress_file(&file, true).contains("\u{1b}[32m"));

        file.status = FileProgressStatus::Retrying;
        assert!(render_progress_file(&file, true).contains("\u{1b}[33m"));

        file.status = FileProgressStatus::Failed;
        assert!(render_progress_file(&file, true).contains("\u{1b}[31m"));
    }

    #[test]
    fn completed_task_has_one_summary_without_an_aggregate_bar() {
        let mut details = progress_details();
        details.task.status = TaskStatus::Completed;
        details.task.bytes_downloaded = 2_048;
        let files = vec![progress_file(), progress_file()];

        assert_eq!(
            task_summary(&details, &files),
            "Completed: 2 files, 2.0 KiB"
        );
    }

    #[test]
    fn verifying_task_uses_aggregate_byte_and_file_progress() {
        let mut details = progress_details();
        details.task.status = TaskStatus::Verifying;
        details.task.bytes_total = Some(2_048);
        details.task.bytes_downloaded = 1_024;
        details.task.files_total = Some(2);
        details.task.files_downloaded = 1;
        details.task.current_file = Some("weights.bin".to_owned());
        details.task.speed_bytes_per_second = None;
        details.task.eta_seconds = None;
        let mut display_ids = IdDisplayMap::default();
        display_ids.insert_task(details.task.task_id.clone(), "pull_example".to_owned());

        let line = verification_progress_line(&details, &display_ids, false, true);

        assert!(line.starts_with("Task pull_example  verifying"));
        assert!(line.contains("50.0%"));
        assert!(line.contains("1.0/2.0 KiB"));
        assert!(line.contains("1/2 files"));
        assert!(line.ends_with("current=weights.bin"));
    }

    #[test]
    fn completed_verification_is_labeled_finalizing() {
        let mut details = progress_details();
        details.task.status = TaskStatus::Verifying;
        details.task.bytes_downloaded = 2_048;
        details.task.files_downloaded = 2;
        let display_ids = IdDisplayMap::default();

        let line = verification_progress_line(&details, &display_ids, false, false);

        assert!(line.contains("verifying (finalizing)"));
        assert!(line.contains("100.0%"));
    }

    #[test]
    fn verification_terminal_summary_uses_aggregate_task_metrics() {
        let mut details = progress_details();
        details.task.status = TaskStatus::Completed;
        details.task.bytes_downloaded = 2_048;
        details.task.files_downloaded = 2;

        assert_eq!(
            verification_task_summary(&details),
            "Completed: 2 files, 2.0 KiB verified"
        );

        details.task.files_total = Some(1);
        details.task.files_downloaded = 1;
        assert_eq!(
            verification_task_summary(&details),
            "Completed: 1 file, 2.0 KiB verified"
        );

        details.task.status = TaskStatus::Failed;
        details.task.bytes_downloaded = 1_024;
        details.task.files_downloaded = 1;
        details.task.error_message = Some("checksum mismatch".to_owned());
        let summary = verification_task_summary(&details);
        assert!(summary.starts_with("Failed at 50.0%"));
        assert!(summary.ends_with("checksum mismatch"));
    }

    fn progress_file() -> TaskFileProgress {
        TaskFileProgress {
            relative_path: "weights.bin".to_owned(),
            bytes_downloaded: 1_024,
            bytes_total: Some(2_048),
            status: FileProgressStatus::Downloading,
            speed_bytes_per_second: Some(1_536),
            eta_seconds: Some(7),
        }
    }

    fn render_progress_file(file: &TaskFileProgress, colors: bool) -> String {
        file_progress_line(
            file,
            FileProgressLayout::from_files(std::slice::from_ref(file)),
            colors,
        )
    }

    fn progress_details() -> TaskDetails {
        TaskDetails {
            task: TaskRecord {
                task_id: TaskId::new(),
                model_id: ModelId::new(),
                parent_task_id: None,
                staging_key: "stg_progress".to_owned(),
                status: TaskStatus::Downloading,
                state_version: 2,
                current_source: Some(ModelSource::Huggingface),
                requested_revision: Some("main".to_owned()),
                requested_sources: vec![ModelSource::Huggingface],
                temp_path: None,
                resolved_revision: "fixture-commit".to_owned(),
                final_path: PathBuf::from("/models/huggingface/owner/repository/fixture-commit"),
                bytes_total: Some(2_048),
                bytes_downloaded: 1_024,
                files_total: Some(2),
                files_downloaded: 1,
                current_file: Some("weights.bin".to_owned()),
                speed_bytes_per_second: Some(1_536),
                eta_seconds: Some(7),
                error_code: None,
                error_message: None,
                created_at: "2026-08-07T00:00:00.000Z".to_owned(),
                started_at: Some("2026-08-07T00:00:00.000Z".to_owned()),
                last_heartbeat_at: Some("2026-08-07T00:00:01.000Z".to_owned()),
                finished_at: None,
            },
            source_attempts: Vec::new(),
            events: Vec::new(),
        }
    }
}
