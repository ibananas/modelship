use std::ffi::OsString;
use std::fmt::{self, Display};
use std::path::{Component, Path, PathBuf};
use std::str::FromStr;

use clap::error::ErrorKind;
use clap::{Args, Parser, Subcommand, ValueEnum};
use modelship_core::v1::config::{ConfigReset, ConfigUpdate};
use modelship_core::v1::domain::{
    CanonicalPath, ErrorCode, ModelIdSelector, ModelSource, NodeId, RemoteModelRef, RemoteSource,
    TaskIdSelector, TaskKind,
};
use modelship_core::v1::request::{
    AuthLoginRequest, AuthLogoutRequest, CliRequest, CommandRequest, ConfigRequest, ImportRequest,
    ListRequest, ModelLabel, ModelListFromRequest, ModelListState, OutputMode, PullRequest,
    PushRequest, RemoteAliasRequest, RemoteListRequest, RemoteModelListRequest,
    RemoteModelShowRequest, RemotePullRequest, RemoteSetUrlRequest, RemoteShowRequest,
    RemoveRequest, SearchTerm, ServerKeyRotateRequest, ServerStartRequest, ShowRequest,
    TargetQuery, TaskDeleteRequest, TaskListRequest, TaskListState, TaskRetryRequest,
    TaskTargetRequest, local_model_name,
};
use url::Url;

pub mod client;
pub mod runner;

const JSON_LIST_DEFAULT_LIMIT: u16 = 100;
const TASK_DEFAULT_LIMIT: u16 = 20;
const PULL_HELP_EXAMPLES: &str = r"--remote selects the service for this pull: modelscope, huggingface, or a ModelShip peer.
An explicit service never falls back to another service. For Hub services, omit source prefixes from MODEL.
Without an explicit source, use the configured Hub/peer order; successful login appends the peer.
Peer shorthand REMOTE:MODEL_TARGET accepts a name, full model ID, or NAME@CONTENT_DIGEST.

Examples:
  modelship pull Qwen/Qwen3-0.6B --remote modelscope
  modelship pull Qwen/Qwen3-0.6B --remote huggingface
  modelship pull Qwen/Qwen3-0.6B --remote gpu-19
  modelship pull gpu-19:Qwen/Qwen3-0.6B
  modelship pull gpu-19:Fun-ASR-Nano-2512";
const PUSH_HELP_EXAMPLES: &str = r"Select one local model with MODEL_TARGET or --model-id.
Select one receiver with REMOTE or --remote; do not combine them.
The receiver must be a ModelShip peer; modelscope and huggingface do not support push.

Examples:
  modelship push MODEL_TARGET --remote REMOTE
  modelship push --model-id MODEL_ID --remote REMOTE
  modelship push MODEL_TARGET REMOTE
  modelship push --model-id MODEL_ID REMOTE";
const HELP_EXAMPLES: &str = r"Examples:
  First pull:
    modelship pull Qwen/Qwen3.6-27B

  Continue a pull in the background:
    modelship pull Qwen/Qwen3.6-27B --background
    modelship list
    modelship task Qwen/Qwen3.6-27B --watch

  Import a local model:
    modelship import ./Qwen3.6-27B
    modelship show qwen3.6-27b
    modelship import ./Qwen3.6-27B --copy

  Recover a failed task:
    modelship task
    modelship show Qwen/Qwen3.6-27B
    modelship task Qwen/Qwen3.6-27B --retry

  Retry without reusing staging:
    modelship task Qwen/Qwen3.6-27B --retry --fresh

  Delete a failed task and its exclusive staging:
    modelship task --task-id tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV --delete --yes

  Remove a registration while keeping its files:
    modelship remove modelscope:Qwen/Qwen3.6-27B@a17c9d1e";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseOutcome {
    Request(CliRequest),
    Meta(MetaOutput),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetaOutput {
    pub kind: MetaKind,
    pub text: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetaKind {
    Help,
    Version,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseError {
    pub code: ErrorCode,
    pub message: String,
}

impl ParseError {
    #[must_use]
    pub const fn exit_code(&self) -> u8 {
        self.code.shell_exit_code()
    }

    fn invalid(message: impl Into<String>) -> Self {
        Self {
            code: ErrorCode::InvalidArgument,
            message: message.into(),
        }
    }

    fn with_code(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl Display for ParseError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for ParseError {}

/// Parses one fresh v1 invocation without starting or connecting to a daemon.
///
/// # Errors
///
/// Returns a stable input error for invalid grammar, values, conflicts, paths,
/// or confirmation requirements that are decidable at submission time.
pub fn parse_from<I, T>(arguments: I, cwd: &Path) -> Result<ParseOutcome, ParseError>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let arguments = arguments.into_iter().map(Into::into).collect::<Vec<_>>();
    let raw = match parse_raw(arguments)? {
        RawParseOutcome::Request(raw) => raw,
        RawParseOutcome::Meta(meta) => return Ok(ParseOutcome::Meta(meta)),
    };
    let output = if raw.json {
        OutputMode::Json
    } else {
        OutputMode::Text
    };
    let command = build_request(raw.command, raw.json, cwd)?;
    Ok(ParseOutcome::Request(CliRequest { output, command }))
}

/// Parses only command grammar and meta output without consulting the cwd.
///
/// # Errors
///
/// Returns the same stable grammar error as [`parse_from`].
pub fn parse_meta_from<I, T>(arguments: I) -> Result<Option<MetaOutput>, ParseError>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let arguments = arguments.into_iter().map(Into::into).collect::<Vec<_>>();
    match parse_raw(arguments)? {
        RawParseOutcome::Meta(meta) => Ok(Some(meta)),
        RawParseOutcome::Request(_) => Ok(None),
    }
}

enum RawParseOutcome {
    Request(RawCli),
    Meta(MetaOutput),
}

fn parse_raw(arguments: Vec<OsString>) -> Result<RawParseOutcome, ParseError> {
    if validate_global_occurrences(&arguments)? == Some(MetaKind::Version) {
        return Ok(RawParseOutcome::Meta(MetaOutput {
            kind: MetaKind::Version,
            text: format!("modelship {}\n", env!("CARGO_PKG_VERSION")),
        }));
    }
    reject_old_task_syntax(&arguments)?;
    let raw = match RawCli::try_parse_from(arguments) {
        Ok(raw) => raw,
        Err(error) => {
            return match error.kind() {
                ErrorKind::DisplayHelp => Ok(RawParseOutcome::Meta(MetaOutput {
                    kind: MetaKind::Help,
                    text: error.to_string(),
                })),
                ErrorKind::DisplayVersion => Ok(RawParseOutcome::Meta(MetaOutput {
                    kind: MetaKind::Version,
                    text: error.to_string(),
                })),
                _ => Err(ParseError::invalid(error.to_string())),
            };
        }
    };
    Ok(RawParseOutcome::Request(raw))
}

fn reject_old_task_syntax(arguments: &[OsString]) -> Result<(), ParseError> {
    let values = arguments
        .iter()
        .filter_map(|argument| argument.to_str())
        .collect::<Vec<_>>();
    let Some(task_index) = values.iter().position(|argument| *argument == "task") else {
        return Ok(());
    };
    let task_arguments = &values[task_index + 1..];
    if task_arguments.iter().any(|argument| {
        matches!(*argument, "--model" | "--model-name")
            || argument.starts_with("--model=")
            || argument.starts_with("--model-name=")
    }) {
        return Err(ParseError::invalid(
            "removed task syntax; use P16 syntax: `modelship task QUERY` or `modelship task --name NAME`",
        ));
    }

    let Some(action_index) = task_arguments
        .iter()
        .position(|argument| matches!(*argument, "watch" | "cancel" | "retry"))
    else {
        return Ok(());
    };
    let action = task_arguments[action_index];
    let tail = &task_arguments[action_index + 1..];
    let has_second_positional = tail.iter().any(|argument| !argument.starts_with('-'));
    let has_old_selector = tail.iter().any(|argument| {
        matches!(*argument, "--name" | "--model-id" | "--task-id")
            || argument.starts_with("--name=")
            || argument.starts_with("--model-id=")
            || argument.starts_with("--task-id=")
    });
    if has_second_positional || has_old_selector {
        return Err(ParseError::invalid(format!(
            "removed task action subcommand; use P16 syntax: `modelship task TARGET --{action}`"
        )));
    }
    Ok(())
}

#[derive(Debug, Parser)]
#[command(
    name = "modelship",
    version,
    propagate_version = true,
    disable_help_subcommand = true,
    about = "Download and manage AI models locally",
    after_help = HELP_EXAMPLES
)]
struct RawCli {
    /// Emit the frozen machine-readable JSON or JSONL contract.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Option<RawCommand>,
}

#[derive(Debug, Subcommand)]
enum RawCommand {
    /// Pull an immutable model snapshot from a configured source.
    Pull(RawPull),
    /// Upload one ready local model to an authenticated remote peer.
    Push(RawPush),
    /// Register or copy one or more local model directories.
    Import(RawImport),
    /// List registered models and model acquisition state.
    List(RawList),
    /// Show one model or task.
    Show(RawShow),
    /// Remove model registrations while keeping all files.
    Remove(RawRemove),
    /// List or control persisted tasks.
    Task(RawTask),
    /// Show or atomically update local configuration.
    Config(RawConfig),
    /// Manage the local `ModelShip` HTTPS service.
    Server {
        #[command(subcommand)]
        command: RawServerCommand,
    },
    /// Create or reuse an authenticated session with one remote peer.
    Login(RawLogin),
    /// Remove local access and revoke sessions owned by this node.
    Logout(RawLogout),
    /// Inspect or update configured remote peers.
    Remote {
        #[command(subcommand)]
        command: RawRemoteCommand,
    },
}

#[derive(Debug, Subcommand)]
enum RawServerCommand {
    /// Start the HTTPS listener in the existing daemon.
    Start(RawServerStart),
    /// Stop the HTTPS listener without stopping the daemon.
    Stop,
    /// Show persisted and runtime server state.
    Status,
    /// Manage the bootstrap key.
    Key {
        #[command(subcommand)]
        command: RawServerKeyCommand,
    },
}

#[derive(Debug, Args)]
struct RawServerStart {
    #[arg(long)]
    host: Option<String>,
    #[arg(long, value_parser = clap::value_parser!(u16))]
    port: Option<u16>,
    #[arg(long)]
    foreground: bool,
    #[arg(long, conflicts_with = "key_file")]
    key: Option<String>,
    #[arg(long, value_name = "FILE", conflicts_with = "key")]
    key_file: Option<PathBuf>,
    #[arg(long, value_name = "FILE", requires = "tls_key")]
    tls_cert: Option<PathBuf>,
    #[arg(long, value_name = "FILE", requires = "tls_cert")]
    tls_key: Option<PathBuf>,
}

#[derive(Debug, Subcommand)]
enum RawServerKeyCommand {
    /// Print the bootstrap key on an attached terminal.
    Show,
    /// Replace the bootstrap key or generate a new one.
    Rotate {
        #[arg(long, value_name = "FILE")]
        key_file: Option<PathBuf>,
    },
}

#[derive(Debug, Args)]
struct RawLogin {
    #[arg(value_name = "REMOTE")]
    remote: String,
    #[arg(long)]
    alias: Option<String>,
    #[arg(long, value_name = "FILE", conflicts_with = "key_stdin")]
    key_file: Option<PathBuf>,
    #[arg(long, conflicts_with = "key_file")]
    key_stdin: bool,
    #[arg(long, conflicts_with = "ca_file")]
    fingerprint: Option<String>,
    #[arg(long, value_name = "FILE", conflicts_with = "fingerprint")]
    ca_file: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct RawLogout {
    #[arg(value_name = "REMOTE", conflicts_with = "all")]
    remote: Option<String>,
    #[arg(long, conflicts_with = "remote")]
    all: bool,
}

#[derive(Debug, Subcommand)]
enum RawRemoteCommand {
    /// List configured peers.
    List(RawRemoteList),
    /// Show one configured peer.
    Show(RawRemoteShow),
    /// Set or clear a local peer alias.
    Alias(RawRemoteAlias),
    /// Verify and prefer another HTTPS endpoint for a peer.
    SetUrl(RawRemoteSetUrl),
}

#[derive(Debug, Args)]
struct RawRemoteList {
    #[arg(long)]
    cursor: Option<String>,
    #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u16).range(1..=256))]
    limit: u16,
}

#[derive(Debug, Args)]
struct RawRemoteShow {
    #[arg(value_name = "REMOTE")]
    remote: String,
}

#[derive(Debug, Args)]
struct RawRemoteAlias {
    #[arg(value_name = "REMOTE")]
    remote: String,
    #[arg(value_name = "ALIAS", conflicts_with = "clear")]
    alias: Option<String>,
    #[arg(long, conflicts_with = "alias")]
    clear: bool,
}

#[derive(Debug, Args)]
struct RawRemoteSetUrl {
    #[arg(value_name = "REMOTE")]
    remote: String,
    #[arg(value_name = "HTTPS_URL")]
    url: String,
    #[arg(long, conflicts_with = "ca_file")]
    fingerprint: Option<String>,
    #[arg(long, value_name = "FILE", conflicts_with = "fingerprint")]
    ca_file: Option<PathBuf>,
}

#[derive(Debug, Args)]
#[command(after_help = PULL_HELP_EXAMPLES)]
struct RawPull {
    #[arg(value_name = "MODEL")]
    model: String,
    /// Remote service: modelscope, huggingface, or a `ModelShip` peer
    #[arg(long, value_name = "REMOTE")]
    remote: Option<String>,
    #[arg(long, value_name = "STORAGE_ROOT")]
    to: Option<PathBuf>,
    #[arg(short = 'b', long)]
    background: bool,
    #[arg(long)]
    replace: bool,
}

#[derive(Debug, Args)]
#[command(after_help = PUSH_HELP_EXAMPLES)]
struct RawPush {
    #[arg(value_names = ["MODEL_TARGET", "REMOTE"], num_args = 0..=2)]
    positionals: Vec<String>,
    #[arg(long, value_name = "MODEL_ID")]
    model_id: Option<String>,
    /// Receiving `ModelShip` peer (alias, node ID, or verified endpoint)
    #[arg(long, value_name = "REMOTE")]
    remote: Option<String>,
    #[arg(short = 'b', long)]
    background: bool,
}

#[derive(Debug, Args)]
#[allow(clippy::struct_excessive_bools)]
struct RawImport {
    #[arg(value_name = "PATH")]
    path: PathBuf,
    #[arg(short = 'r', long, conflicts_with_all = ["name", "label"])]
    recursive: bool,
    #[arg(long)]
    name: Option<String>,
    #[arg(long)]
    label: Option<String>,
    #[arg(long)]
    copy: bool,
    #[arg(long, value_name = "STORAGE_ROOT")]
    to: Option<PathBuf>,
    #[arg(short = 'b', long)]
    background: bool,
    #[arg(long)]
    replace: bool,
}

#[derive(Debug, Args)]
struct RawList {
    #[arg(value_name = "QUERY", conflicts_with = "name")]
    query: Option<String>,
    #[arg(long, conflicts_with = "query")]
    name: Option<String>,
    #[arg(long, value_enum, default_value_t = RawModelListState::All)]
    state: RawModelListState,
    #[arg(long, conflicts_with_all = ["remote", "from_remote"])]
    source: Option<String>,
    #[arg(long, conflicts_with_all = ["from_remote", "source"])]
    remote: Option<String>,
    #[arg(long = "from", conflicts_with_all = ["remote", "source"])]
    from_remote: Option<String>,
    #[arg(long, value_parser = clap::value_parser!(u16).range(1..=256))]
    limit: Option<u16>,
    #[arg(long)]
    cursor: Option<String>,
}

#[derive(Debug, Args)]
struct RawShow {
    #[arg(value_name = "TARGET")]
    target: Option<String>,
    #[arg(long)]
    name: Option<String>,
    #[arg(long)]
    model_id: Option<String>,
    #[arg(long)]
    task_id: Option<String>,
    #[arg(long, conflicts_with = "remote")]
    source: Option<String>,
    #[arg(long, conflicts_with_all = ["source", "task_id"])]
    remote: Option<String>,
}

#[derive(Debug, Args)]
struct RawRemove {
    #[arg(value_name = "MODEL_TARGET")]
    target: Option<String>,
    #[arg(long)]
    name: Option<String>,
    #[arg(long, conflicts_with = "all_revisions")]
    model_id: Option<String>,
    #[arg(long)]
    source: Option<String>,
    #[arg(long)]
    all_revisions: bool,
    #[arg(long)]
    yes: bool,
}

#[derive(Debug, Args)]
#[allow(clippy::struct_excessive_bools)]
struct RawTask {
    #[arg(value_name = "QUERY")]
    query: Option<String>,
    #[arg(long)]
    name: Option<String>,
    #[arg(long)]
    model_id: Option<String>,
    #[arg(long)]
    task_id: Option<String>,
    #[arg(long)]
    source: Option<String>,
    #[arg(long, value_enum)]
    state: Option<RawTaskListState>,
    #[arg(long, value_enum)]
    kind: Option<RawTaskKind>,
    #[arg(long, value_parser = clap::value_parser!(u16).range(1..=256))]
    limit: Option<u16>,
    #[arg(long)]
    cursor: Option<String>,
    /// Follow one selected task until it reaches a terminal state.
    #[arg(long)]
    watch: bool,
    /// Cancel one selected eligible task.
    #[arg(long)]
    cancel: bool,
    /// Create a retry task from one selected failed or canceled task.
    #[arg(long)]
    retry: bool,
    /// Delete one failed or canceled task and its exclusive staging.
    #[arg(long)]
    delete: bool,
    #[arg(long)]
    fresh: bool,
    #[arg(short = 'b', long)]
    background: bool,
    #[arg(long)]
    yes: bool,
    #[arg(long)]
    dry_run: bool,
}

#[derive(Debug, Args)]
struct RawConfig {
    #[arg(long, value_name = "PATH")]
    storage: Option<PathBuf>,
    /// Ordered Hub names or logged-in peers, separated by commas.
    #[arg(long, value_name = "SOURCE_LIST")]
    sources: Option<String>,
    #[arg(
        long,
        value_name = "COUNT",
        value_parser = clap::value_parser!(u16).range(1..=65535)
    )]
    pull_concurrency: Option<u16>,
    #[arg(long, value_enum)]
    reset: Option<RawConfigReset>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum RawModelListState {
    Ready,
    Pending,
    Missing,
    All,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum RawTaskListState {
    Active,
    Failed,
    Completed,
    Canceled,
    All,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum RawTaskKind {
    Pull,
    Import,
    Push,
    Receive,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum RawConfigReset {
    Storage,
    Sources,
    PullConcurrency,
    All,
}

fn build_request(
    command: Option<RawCommand>,
    json: bool,
    cwd: &Path,
) -> Result<CommandRequest, ParseError> {
    match command {
        None => Ok(CommandRequest::Overview),
        Some(RawCommand::Pull(raw)) => build_pull(raw, cwd),
        Some(RawCommand::Push(raw)) => build_push(raw).map(CommandRequest::Push),
        Some(RawCommand::Import(raw)) => build_import(raw, cwd).map(CommandRequest::Import),
        Some(RawCommand::List(raw)) => build_list(raw, json),
        Some(RawCommand::Show(raw)) => build_show(raw),
        Some(RawCommand::Remove(raw)) => build_remove(&raw, json).map(CommandRequest::Remove),
        Some(RawCommand::Task(raw)) => build_task(raw, json),
        Some(RawCommand::Config(raw)) => build_config(raw, cwd).map(CommandRequest::Config),
        Some(RawCommand::Server { command }) => build_server(command, json, cwd),
        Some(RawCommand::Login(raw)) => build_login(raw, cwd).map(CommandRequest::AuthLogin),
        Some(RawCommand::Logout(raw)) => build_logout(raw).map(CommandRequest::AuthLogout),
        Some(RawCommand::Remote { command }) => build_remote(command, cwd),
    }
}

fn build_push(raw: RawPush) -> Result<PushRequest, ParseError> {
    let (target, model_id, remote) = match (raw.model_id, raw.remote, raw.positionals.as_slice()) {
        (None, None, [target, remote]) => (Some(target.clone()), None, remote.clone()),
        (Some(model_id), None, [remote]) => (None, Some(model_id), remote.clone()),
        (None, Some(remote), [target]) => (Some(target.clone()), None, remote),
        (Some(model_id), Some(remote), []) => (None, Some(model_id), remote),
        (_, Some(_), [_, _]) | (Some(_), Some(_), [_]) => {
            return Err(ParseError::invalid(
                "positional REMOTE cannot be combined with --remote",
            ));
        }
        (Some(_), None, [_, _]) => {
            return Err(ParseError::invalid(
                "MODEL_TARGET cannot be combined with --model-id",
            ));
        }
        _ => {
            return Err(ParseError::invalid(
                "push requires MODEL_TARGET or --model-id MODEL_ID, and REMOTE or --remote REMOTE",
            ));
        }
    };
    validate_remote_selector(&remote)?;
    if builtin_hub_source(&remote).is_some() {
        return Err(ParseError::invalid(
            "push requires a ModelShip peer; modelscope and huggingface do not support push",
        ));
    }
    Ok(PushRequest {
        query: build_model_query(target, None, model_id, None)?,
        remote,
        background: raw.background,
    })
}

fn build_pull(raw: RawPull, cwd: &Path) -> Result<CommandRequest, ParseError> {
    let source = raw.remote.as_deref().and_then(builtin_hub_source);
    let shorthand = if source.is_none() {
        remote_pull_shorthand(&raw.model)?
    } else {
        None
    };
    let storage_root = raw.to.map(|path| absolute_path(&path, cwd)).transpose()?;
    if let Some(source) = source {
        // Parse revisions containing '/' before considering peer shorthand syntax.
        let mut model = match raw.model.parse::<RemoteModelRef>() {
            Ok(model) => model,
            Err(error) => {
                if remote_pull_shorthand(&raw.model)?.is_some() {
                    return Err(ParseError::invalid(
                        "--remote cannot be combined with a remote shorthand MODEL",
                    ));
                }
                return Err(ParseError::with_code(
                    ErrorCode::InvalidModelRef,
                    error.to_string(),
                ));
            }
        };
        if model.source.is_some() {
            return Err(ParseError::invalid(
                "a Hub source prefix cannot be combined with --remote modelscope or huggingface",
            ));
        }
        model.source = Some(source);
        return Ok(CommandRequest::Pull(PullRequest {
            model,
            storage_root,
            background: raw.background,
            replace: raw.replace,
        }));
    }
    if let Some(remote) = raw.remote {
        if shorthand.is_some() {
            return Err(ParseError::invalid(
                "--remote cannot be combined with a remote shorthand MODEL",
            ));
        }
        validate_remote_selector(&remote)?;
        return Ok(CommandRequest::RemotePull(RemotePullRequest {
            model: raw.model,
            remote,
            alias_shorthand: false,
            storage_root,
            background: raw.background,
            replace: raw.replace,
        }));
    }
    if let Some((remote, model, alias_shorthand)) = shorthand {
        return Ok(CommandRequest::RemotePull(RemotePullRequest {
            model,
            remote,
            alias_shorthand,
            storage_root,
            background: raw.background,
            replace: raw.replace,
        }));
    }
    Ok(CommandRequest::Pull(PullRequest {
        model: raw.model.parse::<RemoteModelRef>().map_err(|error| {
            ParseError::with_code(ErrorCode::InvalidModelRef, error.to_string())
        })?,
        storage_root,
        background: raw.background,
        replace: raw.replace,
    }))
}

fn builtin_hub_source(value: &str) -> Option<RemoteSource> {
    match value {
        "modelscope" => Some(RemoteSource::Modelscope),
        "huggingface" => Some(RemoteSource::Huggingface),
        _ => None,
    }
}

fn remote_pull_shorthand(value: &str) -> Result<Option<(String, String, bool)>, ParseError> {
    if value.starts_with("https://") {
        let mut url = Url::parse(value).map_err(|error| {
            ParseError::with_code(
                ErrorCode::InvalidModelRef,
                format!("invalid remote pull URL: {error}"),
            )
        })?;
        if url.scheme() != "https"
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(ParseError::with_code(
                ErrorCode::InvalidModelRef,
                "remote pull URL must be HTTPS and cannot contain credentials, query, or fragment",
            ));
        }
        let segments = url
            .path_segments()
            .map(std::iter::Iterator::collect::<Vec<_>>)
            .unwrap_or_default();
        if segments.len() != 2
            || segments
                .iter()
                .any(|segment| segment.is_empty() || segment.contains('%'))
        {
            return Err(ParseError::with_code(
                ErrorCode::InvalidModelRef,
                "remote pull URL path must contain exactly namespace/repository",
            ));
        }
        let model = format!("{}/{}", segments[0], segments[1]);
        model.parse::<RemoteModelRef>().map_err(|error| {
            ParseError::with_code(ErrorCode::InvalidModelRef, error.to_string())
        })?;
        url.set_path("");
        let endpoint = url.as_str().trim_end_matches('/').to_owned();
        return Ok(Some((endpoint, model, false)));
    }
    let Some((remote, model)) = value.split_once(':') else {
        let slash_segments = value.split('/').collect::<Vec<_>>();
        if slash_segments.len() == 3 && slash_segments.iter().all(|segment| !segment.is_empty()) {
            return Err(ParseError::with_code(
                ErrorCode::InvalidModelRef,
                "peer slash shorthand is no longer supported; use REMOTE:MODEL_TARGET or --remote",
            ));
        }
        return Ok(None);
    };
    if remote.is_empty() || model.is_empty() || model.contains(':') {
        return Err(ParseError::with_code(
            ErrorCode::InvalidModelRef,
            "peer shorthand must be REMOTE:MODEL_TARGET",
        ));
    }
    if builtin_hub_source(remote).is_some() {
        return Ok(None);
    }
    let name = model.split_once('@').map_or(model, |(name, _)| name);
    if name.split('/').count() > 2 {
        return Err(ParseError::with_code(
            ErrorCode::InvalidModelRef,
            "peer shorthand model names accept at most namespace/repository; use a full model ID for other names",
        ));
    }
    // DNS endpoints use the explicit remote selector, not alias shorthand.
    if remote.contains('.') {
        return Err(ParseError::with_code(
            ErrorCode::InvalidModelRef,
            "peer shorthand requires an alias or full node ID; use --remote for endpoints",
        ));
    }
    SearchTerm::new(model)
        .map_err(|error| ParseError::with_code(ErrorCode::InvalidModelRef, error.to_string()))?;
    let alias_shorthand = remote.parse::<NodeId>().is_err();
    if alias_shorthand {
        validate_alias(remote)?;
    }
    Ok(Some((remote.to_owned(), model.to_owned(), alias_shorthand)))
}

fn build_login(raw: RawLogin, cwd: &Path) -> Result<AuthLoginRequest, ParseError> {
    validate_remote_selector(&raw.remote)?;
    let alias = raw.alias.map(|value| validate_alias(&value)).transpose()?;
    let fingerprint = raw
        .fingerprint
        .map(|value| validate_fingerprint(&value))
        .transpose()?;
    Ok(AuthLoginRequest {
        remote: raw.remote,
        alias,
        bootstrap_key_file: raw
            .key_file
            .map(|path| absolute_path(&path, cwd))
            .transpose()?,
        bootstrap_key_stdin: raw.key_stdin,
        fingerprint,
        ca_file: raw
            .ca_file
            .map(|path| absolute_path(&path, cwd))
            .transpose()?,
    })
}

fn build_logout(raw: RawLogout) -> Result<AuthLogoutRequest, ParseError> {
    if raw.remote.is_none() != raw.all {
        return Err(ParseError::invalid(
            "logout requires exactly one of REMOTE or --all",
        ));
    }
    if let Some(remote) = raw.remote.as_deref() {
        validate_remote_selector(remote)?;
    }
    Ok(AuthLogoutRequest {
        remote: raw.remote,
        all: raw.all,
    })
}

fn build_remote(command: RawRemoteCommand, cwd: &Path) -> Result<CommandRequest, ParseError> {
    match command {
        RawRemoteCommand::List(raw) => Ok(CommandRequest::RemoteList(RemoteListRequest {
            cursor: validate_cursor(raw.cursor)?,
            limit: raw.limit,
        })),
        RawRemoteCommand::Show(raw) => {
            validate_remote_selector(&raw.remote)?;
            Ok(CommandRequest::RemoteShow(RemoteShowRequest {
                remote: raw.remote,
            }))
        }
        RawRemoteCommand::Alias(raw) => {
            validate_remote_selector(&raw.remote)?;
            if raw.alias.is_none() != raw.clear {
                return Err(ParseError::invalid(
                    "remote alias requires exactly one of ALIAS or --clear",
                ));
            }
            Ok(CommandRequest::RemoteAlias(RemoteAliasRequest {
                remote: raw.remote,
                alias: raw.alias.map(|value| validate_alias(&value)).transpose()?,
            }))
        }
        RawRemoteCommand::SetUrl(raw) => {
            validate_remote_selector(&raw.remote)?;
            if !raw.url.starts_with("https://") {
                return Err(ParseError::invalid("remote URL must use https://"));
            }
            Ok(CommandRequest::RemoteSetUrl(RemoteSetUrlRequest {
                remote: raw.remote,
                url: raw.url,
                fingerprint: raw
                    .fingerprint
                    .map(|value| validate_fingerprint(&value))
                    .transpose()?,
                ca_file: raw
                    .ca_file
                    .map(|path| absolute_path(&path, cwd))
                    .transpose()?,
            }))
        }
    }
}

fn build_server(
    command: RawServerCommand,
    json: bool,
    cwd: &Path,
) -> Result<CommandRequest, ParseError> {
    match command {
        RawServerCommand::Start(raw) => {
            if raw.host.as_deref().is_some_and(str::is_empty) {
                return Err(ParseError::invalid("--host cannot be empty"));
            }
            Ok(CommandRequest::ServerStart(ServerStartRequest {
                host: raw.host,
                port: raw.port,
                foreground: raw.foreground,
                bootstrap_key: raw.key,
                bootstrap_key_file: raw
                    .key_file
                    .map(|path| absolute_path(&path, cwd))
                    .transpose()?,
                tls_cert: raw
                    .tls_cert
                    .map(|path| absolute_path(&path, cwd))
                    .transpose()?,
                tls_key: raw
                    .tls_key
                    .map(|path| absolute_path(&path, cwd))
                    .transpose()?,
            }))
        }
        RawServerCommand::Stop => Ok(CommandRequest::ServerStop),
        RawServerCommand::Status => Ok(CommandRequest::ServerStatus),
        RawServerCommand::Key {
            command: RawServerKeyCommand::Show,
        } => {
            if json {
                return Err(ParseError::invalid(
                    "--json cannot be used with `server key show`",
                ));
            }
            Ok(CommandRequest::ServerKeyShow)
        }
        RawServerCommand::Key {
            command: RawServerKeyCommand::Rotate { key_file },
        } => Ok(CommandRequest::ServerKeyRotate(ServerKeyRotateRequest {
            bootstrap_key_file: key_file.map(|path| absolute_path(&path, cwd)).transpose()?,
        })),
    }
}

fn build_import(raw: RawImport, cwd: &Path) -> Result<ImportRequest, ParseError> {
    let source_path = absolute_path(&raw.path, cwd)?;
    let name =
        if raw.recursive {
            None
        } else if let Some(name) = raw.name {
            Some(local_model_name(&name).map_err(|error| {
                ParseError::with_code(ErrorCode::InvalidName, error.to_string())
            })?)
        } else {
            let name = source_path
                .as_path()
                .file_name()
                .and_then(|value| value.to_str())
                .ok_or_else(|| {
                    ParseError::with_code(
                        ErrorCode::InvalidName,
                        "import path does not have a valid UTF-8 directory name",
                    )
                })?;
            Some(local_model_name(name).map_err(|error| {
                ParseError::with_code(ErrorCode::InvalidName, error.to_string())
            })?)
        };
    let label = raw
        .label
        .map(|label| {
            label
                .parse::<ModelLabel>()
                .map_err(|error| ParseError::with_code(ErrorCode::InvalidName, error.to_string()))
        })
        .transpose()?;
    let storage_root = raw.to.map(|path| absolute_path(&path, cwd)).transpose()?;
    Ok(ImportRequest {
        source_path,
        recursive: raw.recursive,
        name,
        label,
        copy: raw.copy || storage_root.is_some(),
        storage_root,
        background: raw.background,
        replace: raw.replace,
    })
}

fn build_list(raw: RawList, json: bool) -> Result<CommandRequest, ParseError> {
    let source = raw
        .source
        .map(|source| parse_model_source(&source))
        .transpose()?;
    let cursor = validate_cursor(raw.cursor)?;
    let (query_text, exact_name) = match (raw.query, raw.name) {
        (Some(query), None) => {
            let query =
                SearchTerm::new(query).map_err(|error| ParseError::invalid(error.to_string()))?;
            (Some(query.display), None)
        }
        (None, Some(name)) => (None, Some(parse_local_name(&name)?)),
        (None, None) => (None, None),
        (Some(_), Some(_)) => unreachable!("clap rejects query/name conflicts"),
    };
    let state = match raw.state {
        RawModelListState::Ready => ModelListState::Ready,
        RawModelListState::Pending => ModelListState::Pending,
        RawModelListState::Missing => ModelListState::Missing,
        RawModelListState::All => ModelListState::All,
    };
    if let Some(remote) = raw.remote {
        validate_remote_selector(&remote)?;
        if !matches!(state, ModelListState::Ready | ModelListState::All) {
            return Err(ParseError::invalid(
                "remote catalogs contain ready models only; use --state ready or all",
            ));
        }
        return Ok(CommandRequest::RemoteModelList(RemoteModelListRequest {
            remote,
            query: query_text.or_else(|| exact_name.map(|name| name.display().to_owned())),
            cursor,
            limit: raw
                .limit
                .or_else(|| json.then_some(JSON_LIST_DEFAULT_LIMIT)),
        }));
    }
    let from_remote = raw.from_remote;
    if let Some(remote) = from_remote.as_deref() {
        validate_remote_selector(remote)?;
    }
    let effective_source = from_remote
        .as_ref()
        .map_or(source, |_| Some(ModelSource::Modelship));
    let query = match (query_text, exact_name) {
        (Some(query), None) => Some(TargetQuery::universal_discovery(query, effective_source)),
        (None, Some(name)) => Some(TargetQuery::name_filter(&name, effective_source)),
        (None, None) => None,
        (Some(_), Some(_)) => unreachable!("list query forms are mutually exclusive"),
    };
    let list = ListRequest {
        query,
        state,
        source: effective_source,
        limit: raw
            .limit
            .or_else(|| json.then_some(JSON_LIST_DEFAULT_LIMIT)),
        cursor,
    };
    Ok(match from_remote {
        Some(remote) => CommandRequest::ModelListFrom(ModelListFromRequest { remote, list }),
        None => CommandRequest::List(list),
    })
}

fn build_show(raw: RawShow) -> Result<CommandRequest, ParseError> {
    let query = build_target_query(raw.target, raw.name, raw.model_id, raw.task_id, raw.source)?;
    match raw.remote {
        Some(remote) => {
            validate_remote_selector(&remote)?;
            if query.mode == modelship_core::v1::request::TargetQueryMode::TaskIdFilter {
                return Err(ParseError::invalid(
                    "--remote cannot be combined with --task-id",
                ));
            }
            Ok(CommandRequest::RemoteModelShow(RemoteModelShowRequest {
                remote,
                query,
            }))
        }
        None => Ok(CommandRequest::Show(ShowRequest { query })),
    }
}

fn build_remove(raw: &RawRemove, _json: bool) -> Result<RemoveRequest, ParseError> {
    let query = build_model_query(
        raw.target.clone(),
        raw.name.clone(),
        raw.model_id.clone(),
        raw.source.clone(),
    )?;
    Ok(RemoveRequest {
        query,
        all_revisions: raw.all_revisions,
        yes: raw.yes,
    })
}

#[allow(clippy::too_many_lines)]
fn build_task(raw: RawTask, json: bool) -> Result<CommandRequest, ParseError> {
    let action_count = usize::from(raw.watch)
        + usize::from(raw.cancel)
        + usize::from(raw.retry)
        + usize::from(raw.delete);
    if action_count > 1 {
        return Err(ParseError::invalid(
            "--watch, --cancel, --retry, and --delete are mutually exclusive",
        ));
    }
    let target_count = usize::from(raw.query.is_some())
        + usize::from(raw.name.is_some())
        + usize::from(raw.model_id.is_some())
        + usize::from(raw.task_id.is_some());
    if target_count > 1 {
        return Err(ParseError::invalid(
            "at most one task target query form may be supplied",
        ));
    }
    if raw.source.is_some()
        && (raw.model_id.is_some() || raw.task_id.is_some() || target_count == 0)
    {
        return Err(ParseError::invalid(
            "--source requires QUERY or --name and conflicts with ID filters",
        ));
    }
    if action_count == 1
        && (raw.state.is_some()
            || raw.kind.is_some()
            || raw.limit.is_some()
            || raw.cursor.is_some())
    {
        return Err(ParseError::invalid(
            "task list options cannot be combined with task action options",
        ));
    }
    if !raw.retry && (raw.fresh || raw.background) {
        return Err(ParseError::invalid(
            "--fresh and --background require --retry",
        ));
    }
    if !raw.delete && (raw.yes || raw.dry_run) {
        return Err(ParseError::invalid("--yes and --dry-run require --delete"));
    }
    if action_count == 1 && target_count != 1 {
        return Err(ParseError::invalid(
            "task action options require exactly one target query form",
        ));
    }

    if action_count == 1 {
        let query = build_target_query(
            raw.query.clone(),
            raw.name.clone(),
            raw.model_id.clone(),
            raw.task_id.clone(),
            raw.source.clone(),
        )?;
        return if raw.watch {
            Ok(CommandRequest::TaskWatch(TaskTargetRequest { query }))
        } else if raw.cancel {
            Ok(CommandRequest::TaskCancel(TaskTargetRequest { query }))
        } else if raw.delete {
            Ok(CommandRequest::TaskDelete(TaskDeleteRequest {
                query,
                yes: raw.yes,
                dry_run: raw.dry_run,
            }))
        } else {
            Ok(CommandRequest::TaskRetry(TaskRetryRequest {
                query,
                fresh: raw.fresh,
                background: raw.background,
            }))
        };
    }

    let default_state = raw.state.is_none();
    let state = match raw.state {
        None => TaskListState::Default,
        Some(RawTaskListState::Active) => TaskListState::Active,
        Some(RawTaskListState::Failed) => TaskListState::Failed,
        Some(RawTaskListState::Completed) => TaskListState::Completed,
        Some(RawTaskListState::Canceled) => TaskListState::Canceled,
        Some(RawTaskListState::All) => TaskListState::All,
    };
    let kind = raw.kind.map(|kind| match kind {
        RawTaskKind::Pull => TaskKind::Pull,
        RawTaskKind::Import => TaskKind::Import,
        RawTaskKind::Push => TaskKind::Push,
        RawTaskKind::Receive => TaskKind::Receive,
    });
    let query = if target_count == 0 {
        None
    } else {
        Some(build_target_query(
            raw.query,
            raw.name,
            raw.model_id,
            raw.task_id,
            raw.source,
        )?)
    };
    Ok(CommandRequest::TaskList(TaskListRequest {
        state,
        kind,
        query,
        limit: raw
            .limit
            .or_else(|| (json || default_state).then_some(TASK_DEFAULT_LIMIT)),
        cursor: validate_cursor(raw.cursor)?,
    }))
}

fn build_config(raw: RawConfig, cwd: &Path) -> Result<ConfigRequest, ParseError> {
    let reset = raw.reset.map(|reset| match reset {
        RawConfigReset::Storage => ConfigReset::Storage,
        RawConfigReset::Sources => ConfigReset::Sources,
        RawConfigReset::PullConcurrency => ConfigReset::PullConcurrency,
        RawConfigReset::All => ConfigReset::All,
    });
    let conflict = match reset {
        Some(ConfigReset::Storage) => raw.storage.is_some(),
        Some(ConfigReset::Sources) => raw.sources.is_some(),
        Some(ConfigReset::PullConcurrency) => raw.pull_concurrency.is_some(),
        Some(ConfigReset::All) => {
            raw.storage.is_some() || raw.sources.is_some() || raw.pull_concurrency.is_some()
        }
        None => false,
    };
    if conflict {
        return Err(ParseError::invalid(
            "--reset conflicts with the corresponding explicit setting",
        ));
    }
    let storage = raw
        .storage
        .map(|path| absolute_path(&path, cwd))
        .transpose()?;
    let sources = raw
        .sources
        .map(|sources| parse_sources(&sources))
        .transpose()?;
    Ok(ConfigRequest {
        update: ConfigUpdate {
            storage,
            sources,
            pull_concurrency: raw.pull_concurrency,
            reset,
        },
    })
}

fn build_target_query(
    target: Option<String>,
    name: Option<String>,
    model_id: Option<String>,
    task_id: Option<String>,
    source: Option<String>,
) -> Result<TargetQuery, ParseError> {
    let source = source
        .map(|source| parse_model_source(&source))
        .transpose()?;
    match (target, name, model_id, task_id) {
        (Some(target), None, None, None) => {
            let target =
                SearchTerm::new(target).map_err(|error| ParseError::invalid(error.to_string()))?;
            Ok(TargetQuery::universal_discovery(target.display, source))
        }
        (None, Some(name), None, None) => {
            Ok(TargetQuery::name_filter(&parse_local_name(&name)?, source))
        }
        (None, None, Some(model_id), None) if source.is_none() => model_id
            .parse::<ModelIdSelector>()
            .map(TargetQuery::model_id_filter)
            .map_err(|error| ParseError::invalid(error.to_string())),
        (None, None, None, Some(task_id)) if source.is_none() => task_id
            .parse::<TaskIdSelector>()
            .map(TargetQuery::task_id_filter)
            .map_err(|error| ParseError::invalid(error.to_string())),
        _ => Err(ParseError::invalid(
            "exactly one target query form is required",
        )),
    }
}

fn build_model_query(
    target: Option<String>,
    name: Option<String>,
    model_id: Option<String>,
    source: Option<String>,
) -> Result<TargetQuery, ParseError> {
    build_target_query(target, name, model_id, None, source)
}

fn parse_local_name(value: &str) -> Result<modelship_core::v1::domain::LocalModelName, ParseError> {
    local_model_name(value)
        .map_err(|error| ParseError::with_code(ErrorCode::InvalidName, error.to_string()))
}

fn parse_model_source(value: &str) -> Result<ModelSource, ParseError> {
    ModelSource::from_str(value).map_err(|_error| {
        ParseError::with_code(
            ErrorCode::InvalidSource,
            format!("unsupported model source: {value}"),
        )
    })
}

fn validate_remote_selector(value: &str) -> Result<(), ParseError> {
    if value.is_empty() || value.len() > 4096 || value.chars().any(char::is_whitespace) {
        return Err(ParseError::invalid(
            "remote selector must be non-empty, contain no whitespace, and fit in 4096 bytes",
        ));
    }
    Ok(())
}

fn validate_alias(value: &str) -> Result<String, ParseError> {
    let valid = (1..=32).contains(&value.len())
        && value.bytes().enumerate().all(|(index, byte)| match byte {
            b'a'..=b'z' => true,
            b'0'..=b'9' | b'_' | b'-' => index > 0,
            _ => false,
        })
        && !matches!(value, "local" | "modelscope" | "huggingface" | "modelship")
        && !value.starts_with("node_");
    if !valid {
        return Err(ParseError::invalid(
            "alias must match [a-z][a-z0-9_-]{0,31} and cannot be reserved",
        ));
    }
    Ok(value.to_owned())
}

fn validate_fingerprint(value: &str) -> Result<String, ParseError> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(ParseError::invalid(
            "TLS fingerprint must be exactly 64 lowercase hexadecimal characters",
        ));
    }
    Ok(value.to_owned())
}

fn parse_sources(value: &str) -> Result<Vec<String>, ParseError> {
    let values = value.split(',').map(str::trim).collect::<Vec<_>>();
    if values.is_empty() || values.iter().any(|value| value.is_empty()) {
        return Err(ParseError::with_code(
            ErrorCode::InvalidSource,
            "source list cannot be empty",
        ));
    }
    for value in &values {
        if matches!(*value, "local" | "modelship") {
            return Err(ParseError::with_code(
                ErrorCode::InvalidSource,
                "reserved source name",
            ));
        }
        validate_remote_selector(value)
            .map_err(|error| ParseError::with_code(ErrorCode::InvalidSource, error.message))?;
    }
    let sources = values
        .iter()
        .map(|value| (*value).to_owned())
        .collect::<Vec<_>>();
    let mut unique = sources.clone();
    unique.sort();
    unique.dedup();
    if unique.len() != sources.len() {
        return Err(ParseError::with_code(
            ErrorCode::InvalidSource,
            "source list cannot contain duplicates",
        ));
    }
    Ok(sources)
}

fn validate_cursor(cursor: Option<String>) -> Result<Option<String>, ParseError> {
    if cursor.as_deref() == Some("") {
        Err(ParseError::with_code(
            ErrorCode::InvalidCursor,
            "cursor cannot be empty",
        ))
    } else {
        Ok(cursor)
    }
}

fn absolute_path(path: &Path, cwd: &Path) -> Result<CanonicalPath, ParseError> {
    if !cwd.is_absolute() {
        return Err(ParseError::invalid(
            "the CLI current directory must be absolute",
        ));
    }
    let candidate = if path.is_absolute() {
        path.to_path_buf()
    } else {
        cwd.join(path)
    };
    let mut normalized = PathBuf::new();
    for component in candidate.components() {
        match component {
            Component::RootDir => normalized.push(component.as_os_str()),
            Component::Normal(value) => normalized.push(value),
            Component::CurDir => {}
            Component::ParentDir => {
                if !normalized.pop() {
                    return Err(ParseError::invalid(format!(
                        "path escapes the filesystem root: {}",
                        path.display()
                    )));
                }
            }
            Component::Prefix(_) => {
                return Err(ParseError::invalid(format!(
                    "unsupported path prefix: {}",
                    path.display()
                )));
            }
        }
    }
    CanonicalPath::new(normalized).map_err(|error| ParseError::invalid(error.to_string()))
}

fn validate_global_occurrences(arguments: &[OsString]) -> Result<Option<MetaKind>, ParseError> {
    let mut json = 0_u8;
    let mut help = 0_u8;
    let mut version = 0_u8;
    let mut first_meta = None;
    let mut parse_options = true;
    for argument in arguments.iter().skip(1) {
        let Some(argument) = argument.to_str() else {
            continue;
        };
        if parse_options && argument == "--" {
            parse_options = false;
            continue;
        }
        if !parse_options {
            continue;
        }
        match argument {
            "--json" => json = json.saturating_add(1),
            "--help" => {
                help = help.saturating_add(1);
                first_meta.get_or_insert(MetaKind::Help);
            }
            "--version" => {
                version = version.saturating_add(1);
                first_meta.get_or_insert(MetaKind::Version);
            }
            short if short.starts_with('-') && !short.starts_with("--") => {
                for option in short[1..].chars() {
                    match option {
                        'h' => {
                            help = help.saturating_add(1);
                            first_meta.get_or_insert(MetaKind::Help);
                        }
                        'V' => {
                            version = version.saturating_add(1);
                            first_meta.get_or_insert(MetaKind::Version);
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    for (name, count) in [("--json", json), ("--help", help), ("--version", version)] {
        if count > 1 {
            return Err(ParseError::invalid(format!(
                "global option {name} may appear at most once"
            )));
        }
    }
    Ok(first_meta)
}
