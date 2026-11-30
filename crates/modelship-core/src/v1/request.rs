use std::fmt::{self, Display};
use std::str::FromStr;

use caseless::Caseless;
use serde::{Deserialize, Serialize};
use unicode_normalization::UnicodeNormalization;

use super::config::ConfigUpdate;
use super::domain::{
    CanonicalPath, DomainError, LocalModelName, ModelIdSelector, ModelSource, RemoteModelRef,
    TaskIdSelector, TaskKind, is_default_ignorable,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputMode {
    Text,
    Json,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CliRequest {
    pub output: OutputMode,
    pub command: CommandRequest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "command", content = "request", rename_all = "snake_case")]
pub enum CommandRequest {
    Overview,
    Pull(PullRequest),
    RemotePull(RemotePullRequest),
    Push(PushRequest),
    Import(ImportRequest),
    List(ListRequest),
    Show(ShowRequest),
    Remove(RemoveRequest),
    TaskList(TaskListRequest),
    TaskWatch(TaskTargetRequest),
    TaskCancel(TaskTargetRequest),
    TaskRetry(TaskRetryRequest),
    TaskDelete(TaskDeleteRequest),
    Config(ConfigRequest),
    ServerStart(ServerStartRequest),
    ServerStop,
    ServerStatus,
    ServerKeyShow,
    ServerKeyRotate(ServerKeyRotateRequest),
    AuthLogin(AuthLoginRequest),
    AuthLogout(AuthLogoutRequest),
    RemoteList(RemoteListRequest),
    RemoteShow(RemoteShowRequest),
    RemoteAlias(RemoteAliasRequest),
    RemoteSetUrl(RemoteSetUrlRequest),
    RemoteModelList(RemoteModelListRequest),
    ModelListFrom(ModelListFromRequest),
    RemoteModelShow(RemoteModelShowRequest),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerStartRequest {
    pub host: Option<String>,
    pub port: Option<u16>,
    pub foreground: bool,
    pub bootstrap_key: Option<String>,
    pub bootstrap_key_file: Option<CanonicalPath>,
    pub tls_cert: Option<CanonicalPath>,
    pub tls_key: Option<CanonicalPath>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerKeyRotateRequest {
    pub bootstrap_key_file: Option<CanonicalPath>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthLoginRequest {
    pub remote: String,
    pub alias: Option<String>,
    pub bootstrap_key_file: Option<CanonicalPath>,
    pub bootstrap_key_stdin: bool,
    pub fingerprint: Option<String>,
    pub ca_file: Option<CanonicalPath>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthLogoutRequest {
    pub remote: Option<String>,
    pub all: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteListRequest {
    pub cursor: Option<String>,
    pub limit: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteShowRequest {
    pub remote: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteAliasRequest {
    pub remote: String,
    pub alias: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteSetUrlRequest {
    pub remote: String,
    pub url: String,
    pub fingerprint: Option<String>,
    pub ca_file: Option<CanonicalPath>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteModelListRequest {
    pub remote: String,
    pub query: Option<String>,
    pub cursor: Option<String>,
    pub limit: Option<u16>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelListFromRequest {
    pub remote: String,
    pub list: ListRequest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteModelShowRequest {
    pub remote: String,
    pub query: TargetQuery,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PullRequest {
    pub model: RemoteModelRef,
    pub storage_root: Option<CanonicalPath>,
    pub background: bool,
    pub replace: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemotePullRequest {
    pub model: String,
    pub remote: String,
    pub alias_shorthand: bool,
    pub storage_root: Option<CanonicalPath>,
    pub background: bool,
    pub replace: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PushRequest {
    pub query: TargetQuery,
    pub remote: String,
    pub background: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(clippy::struct_excessive_bools)]
pub struct ImportRequest {
    pub source_path: CanonicalPath,
    pub recursive: bool,
    pub name: Option<LocalModelName>,
    pub label: Option<ModelLabel>,
    pub copy: bool,
    pub storage_root: Option<CanonicalPath>,
    pub background: bool,
    pub replace: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelListState {
    Ready,
    Pending,
    Missing,
    All,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum ListQuery {
    ModelId(ModelIdSelector),
    TaskId(TaskIdSelector),
    RemoteModel(RemoteModelRef),
    Text(SearchTerm),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListRequest {
    pub query: Option<TargetQuery>,
    pub state: ModelListState,
    pub source: Option<ModelSource>,
    pub limit: Option<u16>,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetQueryMode {
    Universal,
    NameFilter,
    ModelIdFilter,
    TaskIdFilter,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetQuery {
    pub mode: TargetQueryMode,
    pub raw: Option<String>,
    pub normalized_name: Option<String>,
    pub model_id: Option<ModelIdSelector>,
    pub task_id: Option<TaskIdSelector>,
    pub source_filter: Option<ModelSource>,
}

impl TargetQuery {
    #[must_use]
    pub fn universal(raw: impl Into<String>) -> Self {
        Self {
            mode: TargetQueryMode::Universal,
            raw: Some(raw.into()),
            normalized_name: None,
            model_id: None,
            task_id: None,
            source_filter: None,
        }
    }

    #[must_use]
    pub fn universal_discovery(raw: impl Into<String>, source_filter: Option<ModelSource>) -> Self {
        Self {
            source_filter,
            ..Self::universal(raw)
        }
    }

    #[must_use]
    pub fn name_filter(name: &LocalModelName, source_filter: Option<ModelSource>) -> Self {
        Self {
            mode: TargetQueryMode::NameFilter,
            raw: Some(name.display().to_owned()),
            normalized_name: Some(name.normalized().to_owned()),
            model_id: None,
            task_id: None,
            source_filter,
        }
    }

    #[must_use]
    pub fn model_id_filter(model_id: ModelIdSelector) -> Self {
        Self {
            mode: TargetQueryMode::ModelIdFilter,
            raw: None,
            normalized_name: None,
            model_id: Some(model_id),
            task_id: None,
            source_filter: None,
        }
    }

    #[must_use]
    pub fn task_id_filter(task_id: TaskIdSelector) -> Self {
        Self {
            mode: TargetQueryMode::TaskIdFilter,
            raw: None,
            normalized_name: None,
            model_id: None,
            task_id: Some(task_id),
            source_filter: None,
        }
    }

    /// Validates the closed query-field matrix and the client supplied
    /// normalized name.
    ///
    /// # Errors
    ///
    /// Returns an error for an unknown field combination, an invalid universal
    /// input, or a mismatched normalized name.
    pub fn validate(&self) -> Result<(), TargetQueryError> {
        let valid = match self.mode {
            TargetQueryMode::Universal => {
                self.raw.is_some()
                    && self.normalized_name.is_none()
                    && self.model_id.is_none()
                    && self.task_id.is_none()
            }
            TargetQueryMode::NameFilter => {
                self.raw.is_some()
                    && self.normalized_name.is_some()
                    && self.model_id.is_none()
                    && self.task_id.is_none()
            }
            TargetQueryMode::ModelIdFilter => {
                self.raw.is_none()
                    && self.normalized_name.is_none()
                    && self.model_id.is_some()
                    && self.task_id.is_none()
                    && self.source_filter.is_none()
            }
            TargetQueryMode::TaskIdFilter => {
                self.raw.is_none()
                    && self.normalized_name.is_none()
                    && self.model_id.is_none()
                    && self.task_id.is_some()
                    && self.source_filter.is_none()
            }
        };
        if !valid {
            return Err(TargetQueryError("invalid target query field combination"));
        }
        if self.mode == TargetQueryMode::Universal {
            SearchTerm::new(self.raw.as_deref().unwrap_or_default())
                .map_err(|_| TargetQueryError("invalid universal target query"))?;
        }
        if self.mode == TargetQueryMode::NameFilter {
            let raw = self.raw.as_deref().unwrap_or_default();
            let normalized =
                local_model_name(raw).map_err(|_| TargetQueryError("invalid target query name"))?;
            if self.normalized_name.as_deref() != Some(normalized.normalized()) {
                return Err(TargetQueryError(
                    "target query normalized name does not match raw input",
                ));
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn selector_text(&self) -> &str {
        self.raw
            .as_deref()
            .or_else(|| self.model_id.as_ref().map(ModelIdSelector::as_str))
            .or_else(|| self.task_id.as_ref().map(TaskIdSelector::as_str))
            .unwrap_or("")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct TargetQueryError(&'static str);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum TargetSelector {
    ModelId(ModelIdSelector),
    TaskId(TaskIdSelector),
    RemoteModel(RemoteModelRef),
    LocalName(LocalModelName),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum ModelTarget {
    ModelId(ModelIdSelector),
    RemoteModel(RemoteModelRef),
    LocalName(LocalModelName),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShowRequest {
    pub query: TargetQuery,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    pub query: TargetQuery,
    pub all_revisions: bool,
    pub yes: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskListState {
    Default,
    Active,
    Failed,
    Completed,
    Canceled,
    All,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskListRequest {
    pub state: TaskListState,
    pub kind: Option<TaskKind>,
    pub query: Option<TargetQuery>,
    pub limit: Option<u16>,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskTargetRequest {
    pub query: TargetQuery,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskRetryRequest {
    pub query: TargetQuery,
    pub fresh: bool,
    pub background: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskDeleteRequest {
    pub query: TargetQuery,
    pub yes: bool,
    pub dry_run: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigRequest {
    pub update: ConfigUpdate,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ModelLabel(String);

impl ModelLabel {
    /// Validates a user-visible label without changing its display form.
    ///
    /// # Errors
    ///
    /// Returns an error when the label exceeds 256 Unicode scalar values or
    /// contains a control character.
    pub fn new(value: impl Into<String>) -> Result<Self, InputValueError> {
        let value = value.into();
        if value.chars().count() > 256 || value.chars().any(char::is_control) {
            return Err(InputValueError::InvalidLabel(value));
        }
        Ok(Self(value))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Display for ModelLabel {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for ModelLabel {
    type Err = InputValueError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchTerm {
    pub display: String,
    pub normalized: String,
}

impl SearchTerm {
    /// Constructs a non-empty query with its Unicode NFKC casefold form.
    ///
    /// # Errors
    ///
    /// Returns an error for empty, invisible, whitespace, or control input.
    pub fn new(value: impl Into<String>) -> Result<Self, InputValueError> {
        let display = value.into();
        if display.is_empty()
            || display.chars().any(|character| {
                character.is_whitespace()
                    || character.is_control()
                    || is_default_ignorable(character)
            })
        {
            return Err(InputValueError::InvalidSearch(display));
        }
        let normalized = nfkc_casefold(&display);
        if normalized.is_empty() {
            return Err(InputValueError::InvalidSearch(display));
        }
        Ok(Self {
            display,
            normalized,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InputValueError {
    #[error("invalid local model name: {}", escape_input(.0))]
    InvalidName(String),
    #[error("invalid model label: {0}")]
    InvalidLabel(String),
    #[error("invalid search query: {}", escape_input(.0))]
    InvalidSearch(String),
}

/// Builds the P2 local-name value using Unicode 16 NFKC and full default casefold.
///
/// # Errors
///
/// Returns an error when either the display or normalized form violates the
/// frozen local-name contract.
pub fn local_model_name(value: &str) -> Result<LocalModelName, InputValueError> {
    let normalized = nfkc_casefold(value);
    LocalModelName::from_normalized_parts(value, normalized)
        .map_err(|_error: DomainError| InputValueError::InvalidName(value.to_owned()))
}

#[must_use]
pub fn nfkc_casefold(value: &str) -> String {
    let mut current = value.to_owned();
    loop {
        let normalized = current.nfkc().collect::<String>();
        let next = normalized
            .chars()
            .default_case_fold()
            .filter(|character| !is_default_ignorable(*character))
            .nfkc()
            .collect::<String>();
        if next == current {
            return next;
        }
        current = next;
    }
}

fn escape_input(value: &str) -> String {
    value.chars().flat_map(char::escape_default).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nfkc_casefold_uses_full_unicode_mapping() {
        assert_eq!(nfkc_casefold("ＱＷＥＮ"), "qwen");
        assert_eq!(nfkc_casefold("Straße"), "strasse");
        assert_eq!(nfkc_casefold("\u{212b}"), "å");
        assert_eq!(nfkc_casefold("a\u{00ad}\u{200d}b"), "ab");
        assert_eq!(nfkc_casefold("\u{3164}"), "");
        assert_eq!(caseless::UNICODE_VERSION, (16, 0, 0));
        assert_eq!(unicode_normalization::UNICODE_VERSION, (16, 0, 0));
    }

    #[test]
    fn local_names_accept_visible_syntax_and_reject_invisible_input() {
        for value in [
            "Qwen/Qwen3-0.6B",
            "Qwen@main",
            "modelscope:Qwen/Qwen3",
            "mdl_custom",
            "tsk_custom",
            ".",
            "..",
            "中文模型",
            "model+chat(4bit)",
            "quoted'\\\"name",
            "emoji😀",
        ] {
            let name = local_model_name(value).unwrap();
            assert_eq!(name.display(), value);
        }

        for value in [
            "",
            "a b",
            " leading",
            "trailing ",
            "a\tb",
            "a\nb",
            "a\u{001b}b",
            "a\u{007f}b",
            "a\u{0085}b",
            "a\u{00a0}b",
            "a\u{3000}b",
            "a\u{00ad}b",
            "a\u{200c}b",
            "a\u{200d}b",
            "a\u{202e}b",
            "a\u{fe0f}b",
        ] {
            assert!(local_model_name(value).is_err(), "accepted {value:?}");
        }

        let name = local_model_name("ＱWEN-Straße").unwrap();
        assert_eq!(name.display(), "ＱWEN-Straße");
        assert_eq!(name.normalized(), "qwen-strasse");
        assert!(local_model_name(&"x".repeat(128)).is_ok());
        assert!(local_model_name(&"x".repeat(129)).is_err());
    }

    #[test]
    fn invalid_name_errors_escape_control_input() {
        let error = local_model_name("line\nbreak").unwrap_err().to_string();
        assert_eq!(error, "invalid local model name: line\\nbreak");
        assert!(!error.contains('\n'));
    }

    #[test]
    fn labels_enforce_v1_limits() {
        assert!(ModelLabel::new("x".repeat(256)).is_ok());
        assert!(ModelLabel::new("x".repeat(257)).is_err());
        assert!(ModelLabel::new("line\nbreak").is_err());
    }

    #[test]
    fn search_terms_use_strict_visible_input_and_unicode_casefold() {
        let term = SearchTerm::new("ＱWEN-Straße/模型😀").unwrap();
        assert_eq!(term.display, "ＱWEN-Straße/模型😀");
        assert_eq!(term.normalized, "qwen-strasse/模型😀");

        for value in [
            "",
            "two words",
            "line\nbreak",
            "a\u{00ad}b",
            "a\u{200d}b",
            "\u{3164}",
        ] {
            assert!(SearchTerm::new(value).is_err(), "accepted {value:?}");
        }
    }

    #[test]
    fn target_query_validates_closed_field_matrix() {
        let name = local_model_name("Qwen/Qwen3").unwrap();
        TargetQuery::universal("modelscope:Qwen/Qwen3")
            .validate()
            .unwrap();
        TargetQuery::universal_discovery("Qwen/Qwen3", Some(ModelSource::Local))
            .validate()
            .unwrap();
        TargetQuery::name_filter(&name, Some(ModelSource::Huggingface))
            .validate()
            .unwrap();
        TargetQuery::model_id_filter("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap())
            .validate()
            .unwrap();
        TargetQuery::task_id_filter("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap())
            .validate()
            .unwrap();

        let mut invalid = TargetQuery::name_filter(&name, None);
        invalid.normalized_name = Some("wrong".to_owned());
        assert!(invalid.validate().is_err());
        assert!(TargetQuery::universal("two words").validate().is_err());
    }

    #[test]
    fn target_query_id_filters_serialize_full_and_short_selectors_with_the_same_shape() {
        let full = TargetQuery::model_id_filter("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap());
        let short = TargetQuery::model_id_filter("mdl_01arz3ndekts".parse().unwrap());
        assert_eq!(
            serde_json::to_value(full).unwrap(),
            serde_json::json!({
                "mode": "model_id_filter",
                "raw": null,
                "normalized_name": null,
                "model_id": "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                "task_id": null,
                "source_filter": null
            })
        );
        assert_eq!(
            serde_json::to_value(short).unwrap(),
            serde_json::json!({
                "mode": "model_id_filter",
                "raw": null,
                "normalized_name": null,
                "model_id": "mdl_01ARZ3NDEKTS",
                "task_id": null,
                "source_filter": null
            })
        );

        let task = TargetQuery::task_id_filter("tsk_01arz3ndekts".parse().unwrap());
        assert_eq!(task.selector_text(), "tsk_01ARZ3NDEKTS");
        task.validate().unwrap();
    }
}
