use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::contract::{Candidate, CandidateResourceType, CandidateState, CliError};
use super::domain::{
    ErrorCode, LocalModelName, ModelIdSelector, ModelSource, TaskId, TaskIdSelector, TaskStatus,
};
use super::ipc::{
    CandidatePage, MAX_CANDIDATES, MAX_PAGE_SIZE, RemoveGroup, RemoveGroupPage, ResolveAction,
};
use super::registry::{ModelRecord, TaskInput, TaskRecord};
use super::request::{TargetQuery, TargetQueryMode, TargetSelector, nfkc_casefold};

const CURSOR_VERSION: &str = "v1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedTarget {
    Model(Box<ModelRecord>),
    Task(Box<TaskRecord>),
}

#[derive(Debug, Clone)]
pub struct TargetResolver {
    models: Vec<ModelRecord>,
    tasks: Vec<TaskRecord>,
    inputs: BTreeMap<TaskId, TaskInput>,
}

impl TargetResolver {
    #[must_use]
    pub fn new(
        models: Vec<ModelRecord>,
        tasks: Vec<TaskRecord>,
        inputs: BTreeMap<TaskId, TaskInput>,
    ) -> Self {
        Self {
            models,
            tasks,
            inputs,
        }
    }

    /// Returns a P15 bounded candidate page for a closed target query.
    ///
    /// # Errors
    ///
    /// Returns a stable protocol, cursor, ambiguity, not-found, or task-state
    /// error.
    pub fn candidate_page_query(
        &self,
        query: &TargetQuery,
        action: ResolveAction,
        cursor: Option<&str>,
        limit: u16,
        expected_set_digest: Option<&str>,
    ) -> Result<CandidatePage, CliError> {
        if action == ResolveAction::RemoveGroup {
            return Err(cli_error(
                ErrorCode::InvalidArgument,
                "remove group resolution requires a group page",
            ));
        }
        query
            .validate()
            .map_err(|error| cli_error(ErrorCode::IpcProtocolError, error.to_string()))?;
        if limit == 0 || limit > MAX_PAGE_SIZE {
            return Err(cli_error(
                ErrorCode::InvalidArgument,
                format!("candidate page limit must be 1..={MAX_PAGE_SIZE}"),
            ));
        }
        if cursor.is_some() != expected_set_digest.is_some() {
            return Err(invalid_cursor());
        }
        let filter = serde_json::to_string(&(query, action)).map_err(|error| {
            cli_error(
                ErrorCode::InternalError,
                format!("cannot encode candidate filter: {error}"),
            )
        })?;
        let position =
            decode_offset_cursor(cursor, "targets.resolve.v4", &filter, "candidate_offset")?;
        let items = allow_empty_continuation(
            self.query_action_candidates(query, action),
            position.is_some(),
        )?;
        let set_digest = query_candidate_set_digest(query, action, &items)?;
        if expected_set_digest.is_some_and(|expected| expected != set_digest) {
            return Err(cli_error(
                ErrorCode::StateConflict,
                "target candidate set changed during pagination",
            ));
        }
        let start = position.map_or(Ok(0), |position| {
            if position.updated_at != set_digest {
                return Err(cli_error(
                    ErrorCode::StateConflict,
                    "target candidate set changed during pagination",
                ));
            }
            position
                .identifier
                .parse::<usize>()
                .ok()
                .filter(|offset| *offset <= items.len())
                .ok_or_else(invalid_cursor)
        })?;
        let end = start.saturating_add(usize::from(limit)).min(items.len());
        let page = items[start..end].to_vec();
        if page.is_empty() && cursor.is_some() {
            return Err(cli_error(
                ErrorCode::InvalidCursor,
                "candidate cursor did not advance",
            ));
        }
        let next_cursor = if end < items.len() {
            Some(encode_bound_cursor(
                "targets.resolve.v4",
                &filter,
                &CursorPosition {
                    group: "candidate_offset".to_owned(),
                    updated_at: set_digest.clone(),
                    identifier: end.to_string(),
                },
            )?)
        } else {
            None
        };
        Ok(CandidatePage {
            items: page,
            total_count: items.len(),
            set_digest,
            next_cursor,
        })
    }

    /// Returns a bounded page of logical source groups for all-revisions remove.
    ///
    /// # Errors
    ///
    /// Returns a stable protocol, cursor, ambiguity, or not-found error.
    pub fn remove_group_page(
        &self,
        query: &TargetQuery,
        cursor: Option<&str>,
        limit: u16,
        expected_set_digest: Option<&str>,
    ) -> Result<RemoveGroupPage, CliError> {
        query
            .validate()
            .map_err(|error| cli_error(ErrorCode::IpcProtocolError, error.to_string()))?;
        if !matches!(
            query.mode,
            TargetQueryMode::Universal | TargetQueryMode::NameFilter
        ) {
            return Err(cli_error(
                ErrorCode::InvalidArgument,
                "remove group resolution requires a universal or name query",
            ));
        }
        if limit == 0 || limit > MAX_PAGE_SIZE {
            return Err(cli_error(
                ErrorCode::InvalidArgument,
                format!("remove group page limit must be 1..={MAX_PAGE_SIZE}"),
            ));
        }
        if cursor.is_some() != expected_set_digest.is_some() {
            return Err(invalid_cursor());
        }
        let filter =
            serde_json::to_string(&(query, ResolveAction::RemoveGroup)).map_err(|error| {
                cli_error(
                    ErrorCode::InternalError,
                    format!("cannot encode remove group filter: {error}"),
                )
            })?;
        let position = decode_offset_cursor(
            cursor,
            "targets.resolve.groups.v4",
            &filter,
            "remove_group_offset",
        )?;
        let items = allow_empty_continuation(self.remove_groups(query), position.is_some())?;
        let set_digest = remove_group_set_digest(query, &items)?;
        if expected_set_digest.is_some_and(|expected| expected != set_digest) {
            return Err(cli_error(
                ErrorCode::StateConflict,
                "remove group set changed during pagination",
            ));
        }
        let start = position.map_or(Ok(0), |position| {
            if position.updated_at != set_digest {
                return Err(cli_error(
                    ErrorCode::StateConflict,
                    "remove group set changed during pagination",
                ));
            }
            position
                .identifier
                .parse::<usize>()
                .ok()
                .filter(|offset| *offset <= items.len())
                .ok_or_else(invalid_cursor)
        })?;
        let end = start.saturating_add(usize::from(limit)).min(items.len());
        if start == end && cursor.is_some() {
            return Err(cli_error(
                ErrorCode::InvalidCursor,
                "remove group cursor did not advance",
            ));
        }
        let next_cursor = if end < items.len() {
            Some(encode_bound_cursor(
                "targets.resolve.groups.v4",
                &filter,
                &CursorPosition {
                    group: "remove_group_offset".to_owned(),
                    updated_at: set_digest.clone(),
                    identifier: end.to_string(),
                },
            )?)
        } else {
            None
        };
        Ok(RemoveGroupPage {
            items: items[start..end].to_vec(),
            total_count: items.len(),
            set_digest,
            next_cursor,
        })
    }

    /// Resolves a target using the action-specific frozen selection rules.
    ///
    /// # Errors
    ///
    /// Returns a stable not-found, ambiguity, or task-state error.
    pub fn resolve_one(
        &self,
        target: &TargetSelector,
        action: ResolveAction,
    ) -> Result<ResolvedTarget, CliError> {
        if matches!(action, ResolveAction::List | ResolveAction::TaskList) {
            return Err(cli_error(
                ErrorCode::InvalidArgument,
                "list discovery does not resolve to one target",
            ));
        }
        let candidates = self.action_candidates(target, action)?;
        match candidates.as_slice() {
            [candidate] => match candidate.resource_type {
                CandidateResourceType::Model => candidate
                    .model_id
                    .as_ref()
                    .and_then(|model_id| {
                        self.models.iter().find(|model| &model.model_id == model_id)
                    })
                    .cloned()
                    .map(Box::new)
                    .map(ResolvedTarget::Model)
                    .ok_or_else(|| {
                        cli_error(ErrorCode::InternalError, "model candidate is unavailable")
                    }),
                CandidateResourceType::Task => candidate
                    .task_id
                    .as_ref()
                    .and_then(|task_id| self.tasks.iter().find(|task| &task.task_id == task_id))
                    .cloned()
                    .map(Box::new)
                    .map(ResolvedTarget::Task)
                    .ok_or_else(|| {
                        cli_error(ErrorCode::InternalError, "task candidate is unavailable")
                    }),
            },
            _ => Err(ambiguous_error(target, action, &candidates)),
        }
    }

    /// Returns a bounded, stable candidate page with a cursor bound to the
    /// action and complete target filter.
    ///
    /// # Errors
    ///
    /// Returns `INVALID_CURSOR` for malformed, changed, or non-advancing
    /// cursors and `TARGET_AMBIGUOUS` when the safety cap is exceeded.
    pub fn candidate_page(
        &self,
        target: &TargetSelector,
        action: ResolveAction,
        cursor: Option<&str>,
        limit: u16,
        expected_set_digest: Option<&str>,
    ) -> Result<CandidatePage, CliError> {
        if limit == 0 || limit > MAX_PAGE_SIZE {
            return Err(cli_error(
                ErrorCode::InvalidArgument,
                format!("candidate page limit must be 1..={MAX_PAGE_SIZE}"),
            ));
        }
        let filter = serde_json::to_string(&(target, action)).map_err(|error| {
            cli_error(
                ErrorCode::InternalError,
                format!("cannot encode candidate filter: {error}"),
            )
        })?;
        if cursor.is_some() != expected_set_digest.is_some() {
            return Err(invalid_cursor());
        }
        let position =
            decode_offset_cursor(cursor, "targets.resolve.v2", &filter, "candidate_offset")?;
        let items =
            allow_empty_continuation(self.action_candidates(target, action), position.is_some())?;
        let set_digest = candidate_set_digest(target, action, &items)?;
        if expected_set_digest.is_some_and(|expected| expected != set_digest) {
            return Err(cli_error(
                ErrorCode::StateConflict,
                "target candidate set changed during pagination",
            ));
        }
        let start = position.map_or(Ok(0), |position| {
            if position.updated_at != set_digest {
                return Err(cli_error(
                    ErrorCode::StateConflict,
                    "target candidate set changed during pagination",
                ));
            }
            position
                .identifier
                .parse::<usize>()
                .ok()
                .filter(|offset| *offset <= items.len())
                .ok_or_else(invalid_cursor)
        })?;
        let end = start.saturating_add(usize::from(limit)).min(items.len());
        let page = items[start..end].to_vec();
        if page.is_empty() && cursor.is_some() {
            return Err(cli_error(
                ErrorCode::InvalidCursor,
                "candidate cursor did not advance",
            ));
        }
        let next_cursor = if end < items.len() {
            page.last().ok_or_else(|| {
                cli_error(
                    ErrorCode::InternalError,
                    "candidate pagination produced an empty non-final page",
                )
            })?;
            Some(encode_bound_cursor(
                "targets.resolve.v2",
                &filter,
                &CursorPosition {
                    group: "candidate_offset".to_owned(),
                    updated_at: set_digest.clone(),
                    identifier: end.to_string(),
                },
            )?)
        } else {
            None
        };
        Ok(CandidatePage {
            items: page,
            total_count: items.len(),
            set_digest,
            next_cursor,
        })
    }

    fn query_action_candidates(
        &self,
        query: &TargetQuery,
        action: ResolveAction,
    ) -> Result<Vec<Candidate>, CliError> {
        if matches!(action, ResolveAction::List | ResolveAction::TaskList) {
            return Err(cli_error(
                ErrorCode::InvalidArgument,
                "list discovery does not resolve candidates",
            ));
        }
        let matched = self.query_matched(query);
        let mut candidates = match action {
            ResolveAction::Show => self.show_query_candidates(&matched),
            ResolveAction::Remove => Self::remove_query_candidates(query, &matched),
            ResolveAction::TaskWatch => self.watch_query_candidates(&matched),
            ResolveAction::TaskCancel => self.cancel_query_candidates(&matched),
            ResolveAction::TaskRetry => self.retry_query_candidates(&matched)?,
            ResolveAction::TaskDelete => self.delete_query_candidates(&matched),
            ResolveAction::RemoveGroup | ResolveAction::List | ResolveAction::TaskList => {
                unreachable!()
            }
        };
        sort_candidates(&mut candidates, action);
        candidates.dedup_by(|left, right| {
            left.resource_type == right.resource_type && left.exact_target == right.exact_target
        });
        if candidates.len() > MAX_CANDIDATES {
            let mut error = cli_error(
                ErrorCode::TargetAmbiguous,
                "target candidate count exceeds the safe resolution limit",
            );
            error
                .details
                .insert("candidate_count".to_owned(), json!(candidates.len()));
            error
                .details
                .insert("candidate_limit".to_owned(), json!(MAX_CANDIDATES));
            return Err(error);
        }
        if candidates.is_empty() {
            return Err(empty_query_error(query, action, &matched));
        }
        Ok(candidates)
    }

    fn show_query_candidates(&self, matched: &QueryMatched<'_>) -> Vec<Candidate> {
        let mut candidates = matched
            .direct_models
            .iter()
            .map(|model| Self::model_candidate(model))
            .chain(
                matched
                    .direct_tasks
                    .iter()
                    .map(|task| self.task_candidate(task)),
            )
            .collect::<Vec<_>>();
        let visible_models = matched
            .scope
            .models
            .iter()
            .copied()
            .filter(|model| model.superseded_at.is_none() && model.removed_at.is_none())
            .collect::<Vec<_>>();
        if visible_models.is_empty() {
            candidates.extend(
                matched
                    .scope
                    .tasks
                    .iter()
                    .copied()
                    .filter(|task| task.model_id.is_none() && task.status.is_active())
                    .map(|task| self.task_candidate(task)),
            );
        } else {
            candidates.extend(visible_models.into_iter().map(Self::model_candidate));
        }
        candidates
    }

    fn remove_query_candidates(query: &TargetQuery, matched: &QueryMatched<'_>) -> Vec<Candidate> {
        let allow_removed = query.mode == TargetQueryMode::ModelIdFilter
            && query
                .model_id
                .as_ref()
                .is_some_and(ModelIdSelector::is_exact);
        matched
            .direct_models
            .iter()
            .chain(&matched.scope.models)
            .copied()
            .filter(|model| remove_candidate_is_eligible(model, allow_removed))
            .map(Self::model_candidate)
            .collect()
    }

    fn watch_query_candidates(&self, matched: &QueryMatched<'_>) -> Vec<Candidate> {
        let mut candidates = matched
            .direct_tasks
            .iter()
            .map(|task| self.task_candidate(task))
            .collect::<Vec<_>>();
        let scope = matched.model_scope();
        candidates.extend(self.watch_candidates(&query_scope_target(), &scope));
        candidates
    }

    fn cancel_query_candidates(&self, matched: &QueryMatched<'_>) -> Vec<Candidate> {
        let mut candidates = matched
            .direct_tasks
            .iter()
            .copied()
            .filter(|task| task.status != TaskStatus::Failed)
            .map(|task| self.task_candidate(task))
            .collect::<Vec<_>>();
        let scope = matched.model_scope();
        candidates.extend(
            self.tasks_for_target(&scope)
                .into_iter()
                .filter(|task| task.status.is_active())
                .map(|task| self.task_candidate(task)),
        );
        candidates
    }

    fn retry_query_candidates(
        &self,
        matched: &QueryMatched<'_>,
    ) -> Result<Vec<Candidate>, CliError> {
        let mut candidates = matched
            .direct_tasks
            .iter()
            .copied()
            .filter(|task| task_is_retryable(task))
            .map(|task| self.task_candidate(task))
            .collect::<Vec<_>>();
        let model_scope = matched.model_scope();
        match self.retry_candidates(&query_scope_target(), &model_scope) {
            Ok(task_scope) => candidates.extend(task_scope),
            Err(_error) if !candidates.is_empty() => {}
            Err(error) => return Err(error),
        }
        Ok(candidates)
    }

    fn delete_query_candidates(&self, matched: &QueryMatched<'_>) -> Vec<Candidate> {
        let mut candidates = matched
            .direct_tasks
            .iter()
            .map(|task| self.task_candidate(task))
            .collect::<Vec<_>>();
        let scope = matched.model_scope();
        candidates.extend(
            self.tasks_for_target(&scope)
                .into_iter()
                .map(|task| self.task_candidate(task)),
        );
        candidates
    }

    fn query_matched<'a>(&'a self, query: &TargetQuery) -> QueryMatched<'a> {
        match query.mode {
            TargetQueryMode::Universal => {
                let raw = query.raw.as_deref().unwrap_or_default();
                let normalized = nfkc_casefold(raw);
                let direct_models = raw
                    .parse::<ModelIdSelector>()
                    .ok()
                    .map(|selector| {
                        self.models
                            .iter()
                            .filter(|model| {
                                model.model_id.as_str().starts_with(selector.as_str())
                                    && query
                                        .source_filter
                                        .is_none_or(|source| source == model.source)
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let direct_tasks = raw
                    .parse::<TaskIdSelector>()
                    .ok()
                    .map(|selector| {
                        self.tasks
                            .iter()
                            .filter(|task| {
                                task.task_id.as_str().starts_with(selector.as_str())
                                    && query.source_filter.is_none_or(|source| {
                                        self.inputs.get(&task.task_id).is_some_and(|input| {
                                            task_input_source(Some(input)) == Some(source)
                                        })
                                    })
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let mut scope = self.name_matched(raw, &normalized, query.source_filter, true);
                if let Ok(reference) = raw.parse() {
                    scope.merge(self.matched(&TargetSelector::RemoteModel(reference)));
                }
                scope.models.retain(|model| {
                    query
                        .source_filter
                        .is_none_or(|source| source == model.source)
                });
                scope.tasks.retain(|task| {
                    query.source_filter.is_none_or(|source| {
                        self.inputs
                            .get(&task.task_id)
                            .is_some_and(|input| task_input_source(Some(input)) == Some(source))
                    })
                });
                QueryMatched {
                    direct_models,
                    direct_tasks,
                    scope,
                }
            }
            TargetQueryMode::NameFilter => QueryMatched {
                direct_models: Vec::new(),
                direct_tasks: Vec::new(),
                scope: self.name_matched(
                    query.raw.as_deref().unwrap_or_default(),
                    query.normalized_name.as_deref().unwrap_or_default(),
                    query.source_filter,
                    false,
                ),
            },
            TargetQueryMode::ModelIdFilter => QueryMatched {
                direct_models: query
                    .model_id
                    .as_ref()
                    .into_iter()
                    .flat_map(|model_id| {
                        self.models.iter().filter(move |model| {
                            model.model_id.as_str().starts_with(model_id.as_str())
                        })
                    })
                    .collect(),
                direct_tasks: Vec::new(),
                scope: Matched::default(),
            },
            TargetQueryMode::TaskIdFilter => QueryMatched {
                direct_models: Vec::new(),
                direct_tasks: query
                    .task_id
                    .as_ref()
                    .into_iter()
                    .flat_map(|task_id| {
                        self.tasks
                            .iter()
                            .filter(move |task| task.task_id.as_str().starts_with(task_id.as_str()))
                    })
                    .collect(),
                scope: Matched::default(),
            },
        }
    }

    fn remove_groups(&self, query: &TargetQuery) -> Result<Vec<RemoveGroup>, CliError> {
        let matched = self.query_matched(query);
        let selected_keys = matched
            .direct_models
            .iter()
            .chain(&matched.scope.models)
            .filter(|model| remove_group_member_is_eligible(model))
            .filter_map(|model| remove_group_key(model))
            .collect::<BTreeSet<_>>();

        // A revision or positional ID selects source groups. Their summaries
        // must cover the same complete membership as the subsequent remove plan.
        let mut grouped = BTreeMap::<(String, String), Vec<&ModelRecord>>::new();
        for model in &self.models {
            if remove_group_member_is_eligible(model)
                && let Some(key) = remove_group_key(model)
                && selected_keys.contains(&key)
            {
                grouped.entry(key).or_default().push(model);
            }
        }

        if grouped.len() > MAX_CANDIDATES {
            let mut error = cli_error(
                ErrorCode::TargetAmbiguous,
                "remove source group count exceeds the safe resolution limit",
            );
            error
                .details
                .insert("candidate_count".to_owned(), json!(grouped.len()));
            error
                .details
                .insert("candidate_limit".to_owned(), json!(MAX_CANDIDATES));
            return Err(error);
        }
        if grouped.is_empty() {
            return Err(cli_error(
                ErrorCode::ModelNotFound,
                "target did not match a removable model source group",
            ));
        }

        grouped.into_values().map(remove_group).collect()
    }

    fn name_matched<'a>(
        &'a self,
        raw: &str,
        normalized: &str,
        source_filter: Option<ModelSource>,
        contains: bool,
    ) -> Matched<'a> {
        let normalized_matches = |name: &str| {
            if contains {
                name.contains(normalized)
            } else {
                name == normalized
            }
        };
        let models = self
            .models
            .iter()
            .filter(|model| {
                source_filter.is_none_or(|source| source == model.source)
                    && match model.source {
                        ModelSource::Local | ModelSource::Modelship => model
                            .normalized_name
                            .as_deref()
                            .is_some_and(normalized_matches),
                        ModelSource::Huggingface | ModelSource::Modelscope => {
                            let name = model_name(model);
                            if contains {
                                nfkc_casefold(&name).contains(normalized)
                            } else {
                                name == raw
                            }
                        }
                    }
            })
            .collect();
        let tasks = self
            .tasks
            .iter()
            .filter(|task| {
                self.inputs.get(&task.task_id).is_some_and(|input| {
                    let source = task_input_source(Some(input));
                    source_filter.is_none_or(|filter| source == Some(filter))
                        && match input {
                            TaskInput::Import { name, .. } => normalized_matches(name.normalized()),
                            TaskInput::ModelshipPull(details) => {
                                normalized_matches(details.name.normalized())
                            }
                            TaskInput::ModelshipReceive(details) => {
                                normalized_matches(details.name.normalized())
                            }
                            TaskInput::ModelshipPush(..) => false,
                            TaskInput::Pull { model, .. } => {
                                let name = format!("{}/{}", model.namespace, model.repository);
                                if contains {
                                    nfkc_casefold(&name).contains(normalized)
                                } else {
                                    name == raw
                                }
                            }
                        }
                })
            })
            .collect();
        Matched { models, tasks }
    }

    fn matched<'a>(&'a self, target: &TargetSelector) -> Matched<'a> {
        match target {
            TargetSelector::ModelId(selector) => Matched {
                models: self
                    .models
                    .iter()
                    .filter(|model| model.model_id.as_str().starts_with(selector.as_str()))
                    .collect(),
                tasks: Vec::new(),
            },
            TargetSelector::TaskId(selector) => Matched {
                models: Vec::new(),
                tasks: self
                    .tasks
                    .iter()
                    .filter(|task| task.task_id.as_str().starts_with(selector.as_str()))
                    .collect(),
            },
            TargetSelector::RemoteModel(reference) => {
                let models = self
                    .models
                    .iter()
                    .filter(|model| self.remote_model_matches(model, reference))
                    .collect::<Vec<_>>();
                let tasks = self
                    .tasks
                    .iter()
                    .filter(|task| {
                        self.inputs.get(&task.task_id).is_some_and(|input| {
                            matches!(input, TaskInput::Pull { model, resolved_revision, .. } if remote_ref_matches(model, resolved_revision, reference))
                        })
                    })
                    .collect();
                Matched { models, tasks }
            }
            TargetSelector::LocalName(name) => {
                let models = self
                    .models
                    .iter()
                    .filter(|model| {
                        model
                            .normalized_name
                            .as_deref()
                            .is_some_and(|value| value == name.normalized())
                    })
                    .collect::<Vec<_>>();
                let tasks = self
                    .tasks
                    .iter()
                    .filter(|task| {
                        self.inputs.get(&task.task_id).is_some_and(|input| {
                            matches!(input, TaskInput::Import { name: input_name, .. } if input_name.normalized() == name.normalized())
                        })
                    })
                    .collect();
                Matched { models, tasks }
            }
        }
    }

    fn remote_model_matches(
        &self,
        model: &ModelRecord,
        reference: &super::domain::RemoteModelRef,
    ) -> bool {
        remote_model_matches(model, reference)
            || self.tasks.iter().any(|task| {
                task.model_id.as_ref() == Some(&model.model_id)
                    && self.inputs.get(&task.task_id).is_some_and(|input| {
                        matches!(input, TaskInput::Pull { model, resolved_revision, .. }
                            if remote_ref_matches(model, resolved_revision, reference))
                    })
            })
    }

    fn action_candidates(
        &self,
        target: &TargetSelector,
        action: ResolveAction,
    ) -> Result<Vec<Candidate>, CliError> {
        let matched = self.matched(target);
        self.reject_id_collision(target, action, &matched)?;
        let mut candidates = match action {
            ResolveAction::Show => self.show_candidates(target, &matched),
            ResolveAction::Remove => {
                let allow_removed = matches!(
                    target,
                    TargetSelector::ModelId(selector) if selector.is_exact()
                );
                matched
                    .models
                    .iter()
                    .copied()
                    .filter(|model| remove_candidate_is_eligible(model, allow_removed))
                    .map(Self::model_candidate)
                    .collect()
            }
            ResolveAction::TaskWatch => self.watch_candidates(target, &matched),
            ResolveAction::TaskCancel => self.cancel_candidates(target, &matched)?,
            ResolveAction::TaskRetry => self.retry_candidates(target, &matched)?,
            ResolveAction::TaskDelete => self.delete_candidates(target, &matched),
            ResolveAction::RemoveGroup | ResolveAction::List | ResolveAction::TaskList => {
                return Err(cli_error(
                    ErrorCode::InvalidArgument,
                    "list discovery does not resolve candidates",
                ));
            }
        };
        sort_candidates(&mut candidates, action);
        candidates.dedup_by(|left, right| {
            left.resource_type == right.resource_type && left.exact_target == right.exact_target
        });
        if candidates.len() > MAX_CANDIDATES {
            let mut error = cli_error(
                ErrorCode::TargetAmbiguous,
                "target candidate count exceeds the safe resolution limit",
            );
            error
                .details
                .insert("candidate_count".to_owned(), json!(candidates.len()));
            error
                .details
                .insert("candidate_limit".to_owned(), json!(MAX_CANDIDATES));
            return Err(error);
        }
        if matched.models.is_empty() && matched.tasks.is_empty() {
            let (code, message) = match target {
                TargetSelector::TaskId(_) => {
                    (ErrorCode::TaskNotFound, "target did not match a task")
                }
                TargetSelector::ModelId(_)
                | TargetSelector::RemoteModel(_)
                | TargetSelector::LocalName(_) => {
                    (ErrorCode::ModelNotFound, "target did not match a model")
                }
            };
            return Err(cli_error(code, message));
        }
        if candidates.is_empty() {
            let (code, message) = match action {
                ResolveAction::Show | ResolveAction::Remove => {
                    (ErrorCode::ModelNotFound, "target did not match a model")
                }
                ResolveAction::TaskWatch | ResolveAction::TaskDelete => {
                    (ErrorCode::TaskNotFound, "target did not match a task")
                }
                ResolveAction::TaskCancel => (
                    ErrorCode::TaskNotCancelable,
                    "target has no cancelable current task",
                ),
                ResolveAction::TaskRetry => (
                    ErrorCode::TaskNotRetryable,
                    "target has no retryable current task",
                ),
                ResolveAction::RemoveGroup | ResolveAction::List | ResolveAction::TaskList => {
                    unreachable!()
                }
            };
            return Err(cli_error(code, message));
        }
        Ok(candidates)
    }

    fn show_candidates(&self, target: &TargetSelector, matched: &Matched<'_>) -> Vec<Candidate> {
        match target {
            TargetSelector::TaskId(_) => matched
                .tasks
                .iter()
                .map(|task| self.task_candidate(task))
                .collect(),
            TargetSelector::ModelId(_) => matched
                .models
                .iter()
                .map(|model| Self::model_candidate(model))
                .collect(),
            TargetSelector::RemoteModel(_) | TargetSelector::LocalName(_) => {
                let models = matched
                    .models
                    .iter()
                    .copied()
                    .filter(|model| model.superseded_at.is_none() && model.removed_at.is_none())
                    .collect::<Vec<_>>();
                if models.is_empty() {
                    matched
                        .tasks
                        .iter()
                        .copied()
                        .filter(|task| task.model_id.is_none() && task.status.is_active())
                        .map(|task| self.task_candidate(task))
                        .collect()
                } else {
                    models.into_iter().map(Self::model_candidate).collect()
                }
            }
        }
    }

    fn watch_candidates(&self, target: &TargetSelector, matched: &Matched<'_>) -> Vec<Candidate> {
        if matches!(target, TargetSelector::TaskId(_)) {
            return matched
                .tasks
                .iter()
                .map(|task| self.task_candidate(task))
                .collect();
        }
        let tasks = self.tasks_for_target(matched);
        let active = tasks
            .iter()
            .copied()
            .filter(|task| task.status.is_active())
            .collect::<Vec<_>>();
        if !active.is_empty() {
            return active
                .into_iter()
                .map(|task| self.task_candidate(task))
                .collect();
        }
        let mut terminal = Vec::new();
        for model in &matched.models {
            if let Some(task) = tasks
                .iter()
                .copied()
                .filter(|task| task.model_id.as_ref() == Some(&model.model_id))
                .max_by(|left, right| terminal_task_key(left).cmp(&terminal_task_key(right)))
            {
                terminal.push(task);
            }
        }
        let roots = tasks
            .iter()
            .copied()
            .filter(|task| task.model_id.is_none())
            .map(|task| self.root_task_id(task))
            .collect::<BTreeSet<_>>();
        for root in roots {
            if let Some(task) = tasks
                .iter()
                .copied()
                .filter(|task| task.model_id.is_none() && self.root_task_id(task) == root)
                .max_by(|left, right| terminal_task_key(left).cmp(&terminal_task_key(right)))
            {
                terminal.push(task);
            }
        }
        terminal
            .into_iter()
            .map(|task| self.task_candidate(task))
            .collect()
    }

    fn cancel_candidates(
        &self,
        target: &TargetSelector,
        matched: &Matched<'_>,
    ) -> Result<Vec<Candidate>, CliError> {
        if matches!(target, TargetSelector::TaskId(_)) {
            return Ok(matched
                .tasks
                .iter()
                .copied()
                .filter(|task| task.status != TaskStatus::Failed)
                .map(|task| self.task_candidate(task))
                .collect());
        }
        let tasks = self.tasks_for_target(matched);
        let candidates = tasks
            .iter()
            .copied()
            .filter(|task| task.status.is_active())
            .map(|task| self.task_candidate(task))
            .collect::<Vec<_>>();
        if candidates.is_empty() && !tasks.is_empty() {
            return Err(cli_error(
                ErrorCode::TaskNotCancelable,
                "target has no cancelable current task",
            ));
        }
        Ok(candidates)
    }

    fn retry_candidates(
        &self,
        target: &TargetSelector,
        matched: &Matched<'_>,
    ) -> Result<Vec<Candidate>, CliError> {
        if matches!(target, TargetSelector::TaskId(_)) {
            return Ok(matched
                .tasks
                .iter()
                .copied()
                .filter(|task| task_is_retryable(task))
                .map(|task| self.task_candidate(task))
                .collect());
        }
        let tasks = self.tasks_for_target(matched);
        let mut current = Vec::new();
        for model in &matched.models {
            if let Some(latest_id) = &model.latest_task_id
                && let Some(task) = tasks
                    .iter()
                    .copied()
                    .find(|task| &task.task_id == latest_id)
            {
                current.push(task);
            }
        }
        let roots = tasks
            .iter()
            .copied()
            .filter(|task| task.model_id.is_none())
            .map(|task| self.root_task_id(task))
            .collect::<BTreeSet<_>>();
        for root in roots {
            if let Some(leaf) = tasks
                .iter()
                .copied()
                .filter(|task| {
                    task.model_id.is_none() && self.root_task_id(task) == root && self.is_leaf(task)
                })
                .max_by(|left, right| {
                    left.created_at
                        .cmp(&right.created_at)
                        .then_with(|| left.task_id.cmp(&right.task_id))
                })
            {
                current.push(leaf);
            }
        }
        current.sort_by(|left, right| left.task_id.cmp(&right.task_id));
        current.dedup_by(|left, right| left.task_id == right.task_id);
        let candidates = current
            .iter()
            .copied()
            .filter(|task| self.is_leaf(task) && task_is_retryable(task))
            .map(|task| self.task_candidate(task))
            .collect::<Vec<_>>();
        if candidates.is_empty() && current.iter().any(|task| task.status.is_active()) {
            let task = current
                .iter()
                .find(|task| task.status.is_active())
                .expect("active task was detected");
            let mut error = cli_error(ErrorCode::StateConflict, "the current task is still active");
            error.action = Some(format!("modelship task --task-id {} --watch", task.task_id));
            return Err(error);
        }
        Ok(candidates)
    }

    fn delete_candidates(&self, target: &TargetSelector, matched: &Matched<'_>) -> Vec<Candidate> {
        if matches!(target, TargetSelector::TaskId(_)) {
            return matched
                .tasks
                .iter()
                .map(|task| self.task_candidate(task))
                .collect();
        }
        self.tasks_for_target(matched)
            .into_iter()
            .map(|task| self.task_candidate(task))
            .collect()
    }

    fn tasks_for_target<'a>(&'a self, matched: &Matched<'a>) -> Vec<&'a TaskRecord> {
        let model_ids = matched
            .models
            .iter()
            .map(|model| &model.model_id)
            .collect::<BTreeSet<_>>();
        let mut tasks = matched.tasks.clone();
        tasks.extend(self.tasks.iter().filter(|task| {
            task.model_id
                .as_ref()
                .is_some_and(|model_id| model_ids.contains(model_id))
        }));
        tasks.sort_by(|left, right| left.task_id.cmp(&right.task_id));
        tasks.dedup_by(|left, right| left.task_id == right.task_id);
        tasks
    }

    fn reject_id_collision(
        &self,
        target: &TargetSelector,
        action: ResolveAction,
        matched: &Matched<'_>,
    ) -> Result<(), CliError> {
        let match_count = match target {
            TargetSelector::ModelId(_) => matched.models.len(),
            TargetSelector::TaskId(_) => matched.tasks.len(),
            TargetSelector::RemoteModel(_) | TargetSelector::LocalName(_) => 0,
        };
        if match_count > MAX_CANDIDATES {
            let mut error = cli_error(
                ErrorCode::TargetAmbiguous,
                "short ID candidate count exceeds the safe resolution limit",
            );
            error
                .details
                .insert("candidate_count".to_owned(), json!(match_count));
            error
                .details
                .insert("candidate_limit".to_owned(), json!(MAX_CANDIDATES));
            return Err(error);
        }
        let candidates: Vec<Candidate> = match target {
            TargetSelector::ModelId(_) if matched.models.len() > 1 => matched
                .models
                .iter()
                .map(|model| Self::model_candidate(model))
                .collect(),
            TargetSelector::TaskId(_) if matched.tasks.len() > 1 => matched
                .tasks
                .iter()
                .map(|task| self.task_candidate(task))
                .collect(),
            _ => return Ok(()),
        };
        if !candidates.is_empty() {
            let mut error = ambiguous_error(target, action, &candidates);
            "short ID matched more than one resource; increase the ID length"
                .clone_into(&mut error.message);
            return Err(error);
        }
        Ok(())
    }

    fn is_leaf(&self, task: &TaskRecord) -> bool {
        !self
            .tasks
            .iter()
            .any(|candidate| candidate.parent_task_id.as_ref() == Some(&task.task_id))
    }

    fn root_task_id(&self, task: &TaskRecord) -> TaskId {
        let mut current = task;
        let mut seen = BTreeSet::new();
        while let Some(parent_id) = &current.parent_task_id {
            if !seen.insert(current.task_id.clone()) {
                break;
            }
            let Some(parent) = self.tasks.iter().find(|task| &task.task_id == parent_id) else {
                break;
            };
            current = parent;
        }
        current.task_id.clone()
    }

    fn model_candidate(model: &ModelRecord) -> Candidate {
        Candidate {
            resource_type: CandidateResourceType::Model,
            exact_target: model.model_id.to_string(),
            model_id: Some(model.model_id.clone()),
            task_id: None,
            name: model_name(model),
            kind: None,
            source: Some(model.source),
            resolved_revision: Some(model.resolved_revision.clone()),
            state: model_candidate_state(model),
            progress: None,
            error_code: None,
            error_message: None,
            storage_root: model.canonical_storage_root.clone(),
            path: Some(model.final_path.clone()),
            size_bytes: model.size_bytes,
            created_at: model.created_at.clone(),
            updated_at: model.updated_at.clone(),
            finished_at: None,
        }
    }

    fn task_candidate(&self, task: &TaskRecord) -> Candidate {
        let input = self.inputs.get(&task.task_id);
        let model = task
            .model_id
            .as_ref()
            .and_then(|model_id| self.models.iter().find(|model| &model.model_id == model_id));
        Candidate {
            resource_type: CandidateResourceType::Task,
            exact_target: task.task_id.to_string(),
            model_id: task.model_id.clone(),
            task_id: Some(task.task_id.clone()),
            name: input.map_or_else(
                || model.map_or_else(|| "-".to_owned(), model_name),
                task_input_name,
            ),
            kind: Some(task.kind),
            source: task_input_source(input).or_else(|| model.map(|item| item.source)),
            resolved_revision: task_input_revision(input)
                .or_else(|| model.map(|item| item.resolved_revision.clone())),
            state: task_candidate_state(task.status),
            progress: task_progress(task),
            error_code: task.error_code.clone(),
            error_message: task.error_message.clone(),
            storage_root: task_input_storage(input)
                .or_else(|| model.and_then(|item| item.canonical_storage_root.clone())),
            path: model
                .map(|item| item.final_path.clone())
                .or_else(|| task_input_path(input)),
            size_bytes: task.bytes_total,
            created_at: task.created_at.clone(),
            updated_at: task.updated_at.clone(),
            finished_at: task.finished_at.clone(),
        }
    }
}

#[derive(Debug, Default)]
struct Matched<'a> {
    models: Vec<&'a ModelRecord>,
    tasks: Vec<&'a TaskRecord>,
}

impl Matched<'_> {
    fn merge(&mut self, other: Self) {
        self.models.extend(other.models);
        self.models
            .sort_by(|left, right| left.model_id.cmp(&right.model_id));
        self.models
            .dedup_by(|left, right| left.model_id == right.model_id);
        self.tasks.extend(other.tasks);
        self.tasks
            .sort_by(|left, right| left.task_id.cmp(&right.task_id));
        self.tasks
            .dedup_by(|left, right| left.task_id == right.task_id);
    }
}

#[derive(Debug)]
struct QueryMatched<'a> {
    direct_models: Vec<&'a ModelRecord>,
    direct_tasks: Vec<&'a TaskRecord>,
    scope: Matched<'a>,
}

impl<'a> QueryMatched<'a> {
    fn model_scope(&self) -> Matched<'a> {
        let mut scope = Matched {
            models: self.scope.models.clone(),
            tasks: self.scope.tasks.clone(),
        };
        scope.models.extend(self.direct_models.iter().copied());
        scope
            .models
            .sort_by(|left, right| left.model_id.cmp(&right.model_id));
        scope
            .models
            .dedup_by(|left, right| left.model_id == right.model_id);
        scope
    }
}

fn query_scope_target() -> TargetSelector {
    TargetSelector::LocalName(
        LocalModelName::from_normalized_parts("query", "query")
            .expect("static query name is valid"),
    )
}

fn remove_candidate_is_eligible(model: &ModelRecord, allow_removed: bool) -> bool {
    model.state == super::domain::ModelState::Ready
        && model.superseded_at.is_none()
        && (allow_removed || model.removed_at.is_none())
}

fn empty_query_error(
    query: &TargetQuery,
    action: ResolveAction,
    matched: &QueryMatched<'_>,
) -> CliError {
    let has_matches = !matched.direct_models.is_empty()
        || !matched.direct_tasks.is_empty()
        || !matched.scope.models.is_empty()
        || !matched.scope.tasks.is_empty();
    let (code, message) = if has_matches {
        match action {
            ResolveAction::TaskCancel => (
                ErrorCode::TaskNotCancelable,
                "target has no cancelable current task",
            ),
            ResolveAction::TaskRetry => (
                ErrorCode::TaskNotRetryable,
                "target has no retryable current task",
            ),
            ResolveAction::TaskWatch | ResolveAction::TaskDelete => {
                (ErrorCode::TaskNotFound, "target did not match a task")
            }
            ResolveAction::Show | ResolveAction::Remove => {
                (ErrorCode::ModelNotFound, "target did not match a model")
            }
            ResolveAction::RemoveGroup | ResolveAction::List | ResolveAction::TaskList => {
                unreachable!()
            }
        }
    } else if query.mode == TargetQueryMode::TaskIdFilter
        || (query.mode == TargetQueryMode::Universal
            && query
                .raw
                .as_deref()
                .is_some_and(|raw| raw.parse::<TaskIdSelector>().is_ok()))
    {
        (ErrorCode::TaskNotFound, "target did not match a task")
    } else {
        (ErrorCode::ModelNotFound, "target did not match a model")
    };
    cli_error(code, message)
}

fn remove_group_member_is_eligible(model: &ModelRecord) -> bool {
    model.state == super::domain::ModelState::Ready && model.superseded_at.is_none()
}

fn remove_group_key(model: &ModelRecord) -> Option<(String, String)> {
    let group_name = match model.source {
        ModelSource::Local | ModelSource::Modelship => model
            .normalized_name
            .clone()
            .unwrap_or_else(|| nfkc_casefold(&model.display_name)),
        ModelSource::Huggingface | ModelSource::Modelscope => {
            let (Some(namespace), Some(repository)) =
                (model.namespace.as_deref(), model.repository.as_deref())
            else {
                return None;
            };
            format!("{namespace}/{repository}")
        }
    };
    Some((model.source.as_str().to_owned(), group_name))
}

fn remove_group(mut models: Vec<&ModelRecord>) -> Result<RemoveGroup, CliError> {
    models.sort_by(|left, right| {
        left.created_at
            .cmp(&right.created_at)
            .then_with(|| left.model_id.cmp(&right.model_id))
    });
    let first = models.first().ok_or_else(|| {
        cli_error(
            ErrorCode::InternalError,
            "cannot build an empty remove source group",
        )
    })?;
    let name = match first.source {
        ModelSource::Local | ModelSource::Modelship => first.display_name.clone(),
        ModelSource::Huggingface | ModelSource::Modelscope => format!(
            "{}/{}",
            first.namespace.as_deref().unwrap_or_default(),
            first.repository.as_deref().unwrap_or_default()
        ),
    };
    let normalized_name = match first.source {
        ModelSource::Local | ModelSource::Modelship => first
            .normalized_name
            .clone()
            .unwrap_or_else(|| nfkc_casefold(&name)),
        ModelSource::Huggingface | ModelSource::Modelscope => nfkc_casefold(&name),
    };
    let query = TargetQuery {
        mode: TargetQueryMode::NameFilter,
        raw: Some(name.clone()),
        normalized_name: Some(normalized_name),
        model_id: None,
        task_id: None,
        source_filter: Some(first.source),
    };
    query.validate().map_err(|error| {
        cli_error(
            ErrorCode::InternalError,
            format!("cannot build remove source group query: {error}"),
        )
    })?;
    Ok(RemoveGroup {
        query,
        source: first.source,
        name,
        registration_count: models.len(),
        ready_count: models
            .iter()
            .filter(|model| model.removed_at.is_none())
            .count(),
        removed_count: models
            .iter()
            .filter(|model| model.removed_at.is_some())
            .count(),
        total_size_bytes: models.iter().fold(0_u64, |total, model| {
            total.saturating_add(model.size_bytes.unwrap_or(0))
        }),
    })
}

fn remote_model_matches(model: &ModelRecord, reference: &super::domain::RemoteModelRef) -> bool {
    let source_matches = reference
        .source
        .is_none_or(|source| model.source == ModelSource::from(source));
    source_matches
        && model.namespace.as_deref() == Some(reference.namespace.as_str())
        && model.repository.as_deref() == Some(reference.repository.as_str())
        && reference
            .revision
            .as_ref()
            .is_none_or(|revision| revision == &model.resolved_revision)
}

fn remote_ref_matches(
    input: &super::domain::RemoteModelRef,
    resolved_revision: &str,
    selector: &super::domain::RemoteModelRef,
) -> bool {
    selector
        .source
        .is_none_or(|source| input.source == Some(source))
        && input.namespace == selector.namespace
        && input.repository == selector.repository
        && selector.revision.as_ref().is_none_or(|revision| {
            input.revision.as_ref() == Some(revision) || revision == resolved_revision
        })
}

fn model_name(model: &ModelRecord) -> String {
    match (&model.namespace, &model.repository) {
        (Some(namespace), Some(repository)) => format!("{namespace}/{repository}"),
        _ => model.display_name.clone(),
    }
}

fn model_candidate_state(model: &ModelRecord) -> CandidateState {
    if model.superseded_at.is_some() {
        CandidateState::Superseded
    } else if model.removed_at.is_some() {
        CandidateState::Removed
    } else {
        match model.state {
            super::domain::ModelState::Pending => CandidateState::Queued,
            super::domain::ModelState::Ready => CandidateState::Ready,
            super::domain::ModelState::Failed => CandidateState::Failed,
        }
    }
}

fn task_candidate_state(status: TaskStatus) -> CandidateState {
    match status {
        TaskStatus::Queued => CandidateState::Queued,
        TaskStatus::Resolving => CandidateState::Resolving,
        TaskStatus::Downloading => CandidateState::Downloading,
        TaskStatus::Copying => CandidateState::Copying,
        TaskStatus::Uploading => CandidateState::Uploading,
        TaskStatus::Receiving => CandidateState::Receiving,
        TaskStatus::Committing => CandidateState::Committing,
        TaskStatus::Verifying => CandidateState::Verifying,
        TaskStatus::Completed => CandidateState::Completed,
        TaskStatus::Failed => CandidateState::Failed,
        TaskStatus::Canceled => CandidateState::Canceled,
    }
}

fn task_input_name(input: &TaskInput) -> String {
    match input {
        TaskInput::Pull { model, .. } => {
            format!("{}/{}", model.namespace, model.repository)
        }
        TaskInput::Import { name, .. } => name.display().to_owned(),
        TaskInput::ModelshipPull(details) => details.name.display().to_owned(),
        TaskInput::ModelshipPush(details) => details.source_model_id.to_string(),
        TaskInput::ModelshipReceive(details) => details.name.display().to_owned(),
    }
}

fn task_input_source(input: Option<&TaskInput>) -> Option<ModelSource> {
    input.and_then(|input| match input {
        TaskInput::Pull { source, .. } => Some(ModelSource::from(*source)),
        TaskInput::Import { .. } => Some(ModelSource::Local),
        TaskInput::ModelshipPull(..) | TaskInput::ModelshipReceive(..) => {
            Some(ModelSource::Modelship)
        }
        TaskInput::ModelshipPush(..) => None,
    })
}

fn task_input_revision(input: Option<&TaskInput>) -> Option<String> {
    input.and_then(|input| match input {
        TaskInput::Pull {
            resolved_revision, ..
        } => Some(resolved_revision.clone()),
        TaskInput::Import { .. } | TaskInput::ModelshipPush(..) => None,
        TaskInput::ModelshipPull(details) => details
            .expected_content_digest
            .as_ref()
            .map(|digest| digest.resolved_revision().to_owned()),
        TaskInput::ModelshipReceive(details) => {
            Some(details.content_digest.resolved_revision().to_owned())
        }
    })
}

fn task_input_storage(input: Option<&TaskInput>) -> Option<super::domain::CanonicalPath> {
    input.map(|input| match input {
        TaskInput::Pull { storage_root, .. } | TaskInput::Import { storage_root, .. } => {
            storage_root.clone()
        }
        TaskInput::ModelshipPull(details) => details.storage_root.clone(),
        TaskInput::ModelshipPush(details) => details.storage_root.clone(),
        TaskInput::ModelshipReceive(details) => details.storage_root.clone(),
    })
}

fn task_input_path(input: Option<&TaskInput>) -> Option<super::domain::CanonicalPath> {
    input.and_then(|input| match input {
        TaskInput::Import { source_path, .. } => Some(source_path.clone()),
        TaskInput::Pull { .. }
        | TaskInput::ModelshipPull(..)
        | TaskInput::ModelshipPush(..)
        | TaskInput::ModelshipReceive(..) => None,
    })
}

fn task_progress(task: &TaskRecord) -> Option<f64> {
    if let Some(total) = task.bytes_total
        && total > 0
    {
        #[allow(clippy::cast_precision_loss)]
        return Some((task.bytes_completed.min(total) as f64 / total as f64) * 100.0);
    }
    task.files_total.filter(|total| *total > 0).map(|total| {
        #[allow(clippy::cast_precision_loss)]
        let value = (task.files_completed.min(total) as f64 / total as f64) * 100.0;
        value
    })
}

fn terminal_task_key(task: &TaskRecord) -> (&str, &TaskId) {
    (
        task.finished_at.as_deref().unwrap_or(&task.created_at),
        &task.task_id,
    )
}

fn sort_candidates(candidates: &mut [Candidate], action: ResolveAction) {
    candidates.sort_by(|left, right| {
        let resource_order = if action == ResolveAction::Show {
            candidate_resource_order(left).cmp(&candidate_resource_order(right))
        } else {
            std::cmp::Ordering::Equal
        };
        let left_time = match action {
            ResolveAction::TaskRetry => left.finished_at.as_deref().unwrap_or(&left.created_at),
            ResolveAction::TaskWatch if left.finished_at.is_some() => {
                left.finished_at.as_deref().unwrap_or(&left.created_at)
            }
            _ => &left.created_at,
        };
        let right_time = match action {
            ResolveAction::TaskRetry => right.finished_at.as_deref().unwrap_or(&right.created_at),
            ResolveAction::TaskWatch if right.finished_at.is_some() => {
                right.finished_at.as_deref().unwrap_or(&right.created_at)
            }
            _ => &right.created_at,
        };
        resource_order.then_with(|| {
            right_time
                .cmp(left_time)
                .then_with(|| right.exact_target.cmp(&left.exact_target))
        })
    });
}

fn candidate_resource_order(candidate: &Candidate) -> u8 {
    match candidate.resource_type {
        CandidateResourceType::Model => 0,
        CandidateResourceType::Task => 1,
    }
}

fn query_candidate_set_digest(
    query: &TargetQuery,
    action: ResolveAction,
    candidates: &[Candidate],
) -> Result<String, CliError> {
    let search_key = target_query_search_key(query);
    let query = serde_json::to_vec(query).map_err(|error| {
        cli_error(
            ErrorCode::InternalError,
            format!("cannot encode candidate digest query: {error}"),
        )
    })?;
    let action = serde_json::to_vec(&action).map_err(|error| {
        cli_error(
            ErrorCode::InternalError,
            format!("cannot encode candidate digest action: {error}"),
        )
    })?;
    let mut hasher = Sha256::new();
    update_digest_frame(&mut hasher, b"modelship-target-set-v4");
    update_digest_frame(&mut hasher, &super::ipc::IPC_PROTOCOL_VERSION.to_be_bytes());
    update_digest_frame(&mut hasher, &action);
    update_digest_frame(&mut hasher, &query);
    update_digest_frame(&mut hasher, search_key.as_bytes());
    for candidate in candidates {
        update_digest_frame(&mut hasher, candidate.exact_target.as_bytes());
    }
    Ok(hex_encode(&hasher.finalize()))
}

fn remove_group_set_digest(
    query: &TargetQuery,
    groups: &[RemoveGroup],
) -> Result<String, CliError> {
    let search_key = target_query_search_key(query);
    let query = serde_json::to_vec(query).map_err(|error| {
        cli_error(
            ErrorCode::InternalError,
            format!("cannot encode remove group digest query: {error}"),
        )
    })?;
    let mut hasher = Sha256::new();
    update_digest_frame(&mut hasher, b"modelship-remove-group-set-v4");
    update_digest_frame(&mut hasher, &super::ipc::IPC_PROTOCOL_VERSION.to_be_bytes());
    update_digest_frame(&mut hasher, &query);
    update_digest_frame(&mut hasher, search_key.as_bytes());
    for group in groups {
        let encoded = serde_json::to_vec(group).map_err(|error| {
            cli_error(
                ErrorCode::InternalError,
                format!("cannot encode remove group digest item: {error}"),
            )
        })?;
        update_digest_frame(&mut hasher, &encoded);
    }
    Ok(hex_encode(&hasher.finalize()))
}

fn target_query_search_key(query: &TargetQuery) -> String {
    match query.mode {
        TargetQueryMode::Universal => nfkc_casefold(query.raw.as_deref().unwrap_or_default()),
        TargetQueryMode::NameFilter => query.normalized_name.clone().unwrap_or_default(),
        TargetQueryMode::ModelIdFilter | TargetQueryMode::TaskIdFilter => {
            query.selector_text().to_owned()
        }
    }
}

fn candidate_set_digest(
    target: &TargetSelector,
    action: ResolveAction,
    candidates: &[Candidate],
) -> Result<String, CliError> {
    let target = serde_json::to_vec(target).map_err(|error| {
        cli_error(
            ErrorCode::InternalError,
            format!("cannot encode candidate digest target: {error}"),
        )
    })?;
    let action = serde_json::to_vec(&action).map_err(|error| {
        cli_error(
            ErrorCode::InternalError,
            format!("cannot encode candidate digest action: {error}"),
        )
    })?;
    let mut hasher = Sha256::new();
    update_digest_frame(&mut hasher, b"modelship-target-set-v2");
    update_digest_frame(&mut hasher, &super::ipc::IPC_PROTOCOL_VERSION.to_be_bytes());
    update_digest_frame(&mut hasher, &action);
    update_digest_frame(&mut hasher, &target);
    for candidate in candidates {
        update_digest_frame(&mut hasher, candidate.exact_target.as_bytes());
    }
    Ok(hex_encode(&hasher.finalize()))
}

pub(crate) fn update_digest_frame(hasher: &mut Sha256, value: &[u8]) {
    hasher.update(u64::try_from(value.len()).unwrap_or(u64::MAX).to_be_bytes());
    hasher.update(value);
}

fn task_is_retryable(task: &TaskRecord) -> bool {
    if task.status == TaskStatus::Canceled {
        return true;
    }
    if task.status != TaskStatus::Failed {
        return false;
    }
    if let Some(retryable) = task.error_retryable {
        return retryable;
    }
    task.error_code.as_deref().is_some_and(|value| {
        ErrorCode::ALL
            .iter()
            .copied()
            .find(|code| code.as_str() == value)
            .is_some_and(ErrorCode::default_retryable)
    })
}

fn ambiguous_error(
    target: &TargetSelector,
    action: ResolveAction,
    candidates: &[Candidate],
) -> CliError {
    let mut error = cli_error(
        ErrorCode::TargetAmbiguous,
        "target matched more than one eligible resource",
    );
    let alternatives = candidates
        .iter()
        .map(|candidate| exact_candidate_command(action, candidate))
        .collect::<Vec<_>>();
    error.action = Some(match target {
        TargetSelector::TaskId(_) => "modelship task".to_owned(),
        TargetSelector::ModelId(_)
        | TargetSelector::RemoteModel(_)
        | TargetSelector::LocalName(_) => "modelship list".to_owned(),
    });
    error
        .details
        .insert("selector".to_owned(), json!(target_selector_text(target)));
    error
        .details
        .insert("action".to_owned(), json!(resolve_action_name(action)));
    error
        .details
        .insert("candidate_count".to_owned(), json!(candidates.len()));
    error.details.insert(
        "candidates".to_owned(),
        serde_json::to_value(candidates).unwrap_or(Value::Array(Vec::new())),
    );
    error
        .details
        .insert("alternative_actions".to_owned(), json!(alternatives));
    error
}

fn resolve_action_name(action: ResolveAction) -> &'static str {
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

fn exact_candidate_command(action: ResolveAction, candidate: &Candidate) -> String {
    let target = &candidate.exact_target;
    match action {
        ResolveAction::Show | ResolveAction::List | ResolveAction::TaskList => {
            format!("modelship show {target}")
        }
        ResolveAction::Remove => format!("modelship remove {target}"),
        ResolveAction::RemoveGroup => unreachable!("remove groups are not resource candidates"),
        ResolveAction::TaskWatch => format!("modelship task --task-id {target} --watch"),
        ResolveAction::TaskCancel => format!("modelship task --task-id {target} --cancel"),
        ResolveAction::TaskRetry => format!("modelship task --task-id {target} --retry"),
        ResolveAction::TaskDelete => format!("modelship task --task-id {target} --delete"),
    }
}

fn target_selector_text(target: &TargetSelector) -> String {
    match target {
        TargetSelector::ModelId(selector) => selector.to_string(),
        TargetSelector::TaskId(selector) => selector.to_string(),
        TargetSelector::RemoteModel(reference) => reference.to_string(),
        TargetSelector::LocalName(name) => name.display().to_owned(),
    }
}

fn cli_error(code: ErrorCode, message: impl Into<String>) -> CliError {
    CliError {
        code,
        message: message.into(),
        retryable: code.default_retryable(),
        action: None,
        details: BTreeMap::new(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CursorPosition {
    pub group: String,
    pub updated_at: String,
    pub identifier: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CursorPayload {
    method: String,
    filter: String,
    position: CursorPosition,
}

/// Encodes an opaque cursor bound to one method and complete filter value.
///
/// # Errors
///
/// Returns an internal error when the cursor payload cannot be serialized.
pub fn encode_bound_cursor(
    method: &str,
    filter: &str,
    position: &CursorPosition,
) -> Result<String, CliError> {
    let payload = CursorPayload {
        method: method.to_owned(),
        filter: filter.to_owned(),
        position: position.clone(),
    };
    let bytes = serde_json::to_vec(&payload).map_err(|error| {
        cli_error(
            ErrorCode::InternalError,
            format!("cannot encode cursor: {error}"),
        )
    })?;
    Ok(format!("{CURSOR_VERSION}.{}", hex_encode(&bytes)))
}

/// Decodes and validates a method/filter-bound opaque cursor.
///
/// # Errors
///
/// Returns `INVALID_CURSOR` for malformed, unsupported, empty, or mismatched values.
pub fn decode_bound_cursor(
    cursor: &str,
    method: &str,
    filter: &str,
) -> Result<CursorPosition, CliError> {
    let Some((version, payload)) = cursor.split_once('.') else {
        return Err(invalid_cursor());
    };
    if version != CURSOR_VERSION {
        return Err(invalid_cursor());
    }
    let bytes = hex_decode(payload).ok_or_else(invalid_cursor)?;
    let payload: CursorPayload = serde_json::from_slice(&bytes).map_err(|_| invalid_cursor())?;
    if payload.method != method
        || payload.filter != filter
        || payload.position.group.is_empty()
        || payload.position.updated_at.is_empty()
        || payload.position.identifier.is_empty()
    {
        return Err(invalid_cursor());
    }
    Ok(payload.position)
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(char::from(HEX[usize::from(byte >> 4)]));
        output.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    output
}

fn hex_decode(value: &str) -> Option<Vec<u8>> {
    if !value.len().is_multiple_of(2) {
        return None;
    }
    value
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| {
            let high = hex_value(pair[0])?;
            let low = hex_value(pair[1])?;
            Some((high << 4) | low)
        })
        .collect()
}

const fn hex_value(value: u8) -> Option<u8> {
    match value {
        b'0'..=b'9' => Some(value - b'0'),
        b'a'..=b'f' => Some(value - b'a' + 10),
        _ => None,
    }
}

// A first-page empty result keeps its action-specific error. On continuation,
// represent lost eligibility as an empty set so its digest is still checked.
fn allow_empty_continuation<T>(
    result: Result<Vec<T>, CliError>,
    continuing: bool,
) -> Result<Vec<T>, CliError> {
    match result {
        Err(error)
            if continuing
                && matches!(
                    error.code,
                    ErrorCode::ModelNotFound
                        | ErrorCode::TaskNotFound
                        | ErrorCode::TaskNotCancelable
                        | ErrorCode::TaskNotRetryable
                ) =>
        {
            Ok(Vec::new())
        }
        result => result,
    }
}

fn decode_offset_cursor(
    cursor: Option<&str>,
    method: &str,
    filter: &str,
    group: &str,
) -> Result<Option<CursorPosition>, CliError> {
    cursor
        .map(|cursor| {
            let position = decode_bound_cursor(cursor, method, filter)?;
            if position.group != group
                || !position
                    .identifier
                    .bytes()
                    .all(|byte| byte.is_ascii_digit())
                || position
                    .identifier
                    .parse::<usize>()
                    .ok()
                    .is_none_or(|offset| offset == 0 || offset > MAX_CANDIDATES)
            {
                return Err(invalid_cursor());
            }
            Ok(position)
        })
        .transpose()
}

fn invalid_cursor() -> CliError {
    cli_error(
        ErrorCode::InvalidCursor,
        "cursor is malformed or belongs to different filters",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v1::domain::{
        CanonicalPath, ModelState, Ownership, RemoteModelRef, RemoteSource, TaskKind,
    };

    const MODEL_A: &str = "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const MODEL_B: &str = "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW";
    const MODEL_C: &str = "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAX";
    const MODEL_D: &str = "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAY";
    const TASK_A: &str = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const TASK_B: &str = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW";
    const TASK_C: &str = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAX";

    fn path(value: &str) -> CanonicalPath {
        CanonicalPath::new(value).unwrap()
    }

    fn model(
        id: &str,
        source: ModelSource,
        revision: &str,
        root: &str,
        state: ModelState,
        updated_at: &str,
    ) -> ModelRecord {
        ModelRecord {
            model_id: id.parse().unwrap(),
            source,
            ownership: Ownership::Managed,
            namespace: Some("Acme".to_owned()),
            repository: Some("Fixture".to_owned()),
            display_name: "Acme/Fixture".to_owned(),
            normalized_name: None,
            resolved_revision: revision.to_owned(),
            content_digest: None,
            canonical_storage_root: Some(path(root)),
            canonical_source_path: None,
            final_path: path(&format!("{root}/Acme/Fixture/{revision}")),
            label: None,
            source_peer_id: None,
            source_ip_at_transfer: None,
            source_endpoint: None,
            remote_origin: None,
            state,
            state_version: 0,
            latest_task_id: None,
            file_count: None,
            size_bytes: None,
            created_at: updated_at.to_owned(),
            updated_at: updated_at.to_owned(),
            ready_at: (state == ModelState::Ready).then(|| "2026-08-20T00:00:00.000Z".to_owned()),
            removed_at: None,
            superseded_at: None,
        }
    }

    fn local_model(id: &str, display_name: &str, updated_at: &str) -> ModelRecord {
        let digest = "a".repeat(64);
        ModelRecord {
            model_id: id.parse().unwrap(),
            source: ModelSource::Local,
            ownership: Ownership::Managed,
            namespace: None,
            repository: None,
            display_name: display_name.to_owned(),
            normalized_name: Some(nfkc_casefold(display_name)),
            resolved_revision: digest[..40].to_owned(),
            content_digest: Some(digest.parse().unwrap()),
            canonical_storage_root: Some(path("/models")),
            canonical_source_path: None,
            final_path: path(&format!("/models/local/{digest}")),
            label: None,
            source_peer_id: None,
            source_ip_at_transfer: None,
            source_endpoint: None,
            remote_origin: None,
            state: ModelState::Ready,
            state_version: 0,
            latest_task_id: None,
            file_count: Some(1),
            size_bytes: Some(3),
            created_at: updated_at.to_owned(),
            updated_at: updated_at.to_owned(),
            ready_at: Some(updated_at.to_owned()),
            removed_at: None,
            superseded_at: None,
        }
    }

    fn task(id: &str, model_id: Option<&str>, status: TaskStatus, updated_at: &str) -> TaskRecord {
        TaskRecord {
            task_id: id.parse().unwrap(),
            kind: TaskKind::Pull,
            model_id: model_id.map(|value| value.parse().unwrap()),
            parent_task_id: None,
            import_ownership: None,
            remote_peer_id: None,
            remote_model_id: None,
            remote_task_id: None,
            operation_id: None,
            remote_commit_status: None,
            remote_cancel_pending: false,
            progress_phase: None,
            status,
            state_version: 0,
            bytes_total: None,
            bytes_completed: 0,
            files_total: None,
            files_completed: 0,
            current_file: None,
            speed_bytes_per_second: None,
            eta_seconds: None,
            error_code: None,
            error_message: None,
            error_retryable: None,
            error_action: None,
            created_at: "2026-08-20T00:00:00.000Z".to_owned(),
            updated_at: updated_at.to_owned(),
            started_at: status
                .is_active()
                .then(|| "2026-08-20T00:00:00.000Z".to_owned()),
            heartbeat_at: None,
            finished_at: status
                .is_terminal()
                .then(|| "2026-08-20T00:00:00.000Z".to_owned()),
        }
    }

    fn pull_input(source: RemoteSource, revision: &str, root: &str) -> TaskInput {
        TaskInput::Pull {
            model: RemoteModelRef {
                source: Some(source),
                namespace: "Acme".to_owned(),
                repository: "Fixture".to_owned(),
                revision: Some(revision.to_owned()),
            },
            source,
            resolved_revision: revision.to_owned(),
            storage_root: path(root),
            staging_key: "stg_01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
            replace: false,
        }
    }

    fn resolver_with(
        models: Vec<ModelRecord>,
        tasks: Vec<TaskRecord>,
        inputs: Vec<(&str, TaskInput)>,
    ) -> TargetResolver {
        TargetResolver::new(
            models,
            tasks,
            inputs
                .into_iter()
                .map(|(task_id, input)| (task_id.parse().unwrap(), input))
                .collect(),
        )
    }

    #[test]
    fn cursor_rejects_bad_versions_shapes_and_filter_changes() {
        let position = CursorPosition {
            group: "candidate".to_owned(),
            updated_at: "2026-08-20T00:00:04.000Z".to_owned(),
            identifier: MODEL_A.to_owned(),
        };
        let cursor = encode_bound_cursor("targets.resolve", "show:model", &position).unwrap();
        assert_eq!(
            decode_bound_cursor(&cursor, "targets.resolve", "show:model").unwrap(),
            position
        );
        assert!(decode_bound_cursor(&cursor, "targets.resolve", "watch:model").is_err());
        assert!(decode_bound_cursor("v2.00", "targets.resolve", "show:model").is_err());
        assert!(decode_bound_cursor("v1.not-hex", "targets.resolve", "show:model").is_err());
        assert!(decode_bound_cursor("v1.7b7d", "targets.resolve", "show:model").is_err());
    }

    #[test]
    fn universal_query_unions_three_sources_and_source_filter_is_only_a_filter() {
        let resolver = resolver_with(
            vec![
                local_model(MODEL_A, "Acme/Fixture", "2026-08-20T00:00:01.000Z"),
                model(
                    MODEL_B,
                    ModelSource::Modelscope,
                    "ms-revision",
                    "/models",
                    ModelState::Ready,
                    "2026-08-20T00:00:02.000Z",
                ),
                model(
                    MODEL_C,
                    ModelSource::Huggingface,
                    "hf-revision",
                    "/models",
                    ModelState::Ready,
                    "2026-08-20T00:00:03.000Z",
                ),
            ],
            Vec::new(),
            Vec::new(),
        );

        let page = resolver
            .candidate_page_query(
                &TargetQuery::universal("ＦＩＸture"),
                ResolveAction::Show,
                None,
                20,
                None,
            )
            .unwrap();
        assert_eq!(page.total_count, 3);
        assert_eq!(
            page.items
                .iter()
                .filter_map(|candidate| candidate.source.map(ModelSource::as_str))
                .collect::<BTreeSet<_>>(),
            BTreeSet::from(["local", "modelscope", "huggingface"])
        );

        let name = LocalModelName::from_normalized_parts("Acme/Fixture", "acme/fixture").unwrap();
        let local = resolver
            .candidate_page_query(
                &TargetQuery::name_filter(&name, Some(ModelSource::Local)),
                ResolveAction::Show,
                None,
                20,
                None,
            )
            .unwrap();
        assert_eq!(local.total_count, 1);
        assert_eq!(local.items[0].exact_target, MODEL_A);
    }

    #[test]
    fn universal_query_keeps_id_name_and_mixed_resource_matches_without_priority() {
        let id_shaped_name = local_model(MODEL_B, MODEL_A, "2026-08-20T00:00:02.000Z");
        let direct_model = model(
            MODEL_A,
            ModelSource::Huggingface,
            "revision",
            "/models",
            ModelState::Ready,
            "2026-08-20T00:00:01.000Z",
        );
        let resolver = resolver_with(vec![direct_model, id_shaped_name], Vec::new(), Vec::new());
        let page = resolver
            .candidate_page_query(
                &TargetQuery::universal(MODEL_A),
                ResolveAction::Show,
                None,
                20,
                None,
            )
            .unwrap();
        assert_eq!(page.total_count, 2);
        assert_eq!(
            page.items
                .iter()
                .map(|candidate| candidate.exact_target.as_str())
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([MODEL_A, MODEL_B])
        );

        let task_shaped_name = local_model(MODEL_C, TASK_A, "2026-08-20T00:00:03.000Z");
        let direct_task = task(
            TASK_A,
            None,
            TaskStatus::Completed,
            "2026-08-20T00:00:04.000Z",
        );
        let mixed = resolver_with(vec![task_shaped_name], vec![direct_task], Vec::new())
            .candidate_page_query(
                &TargetQuery::universal(TASK_A),
                ResolveAction::Show,
                None,
                20,
                None,
            )
            .unwrap();
        assert_eq!(mixed.total_count, 2);
        assert_eq!(mixed.items[0].resource_type, CandidateResourceType::Model);
        assert_eq!(mixed.items[1].resource_type, CandidateResourceType::Task);
    }

    #[test]
    fn universal_model_id_query_includes_associated_tasks_for_task_actions() {
        let mut model = model(
            MODEL_A,
            ModelSource::Huggingface,
            "revision",
            "/models",
            ModelState::Pending,
            "2026-08-20T00:00:00.000Z",
        );
        model.latest_task_id = Some(TASK_A.parse().unwrap());
        let active_task = task(
            TASK_A,
            Some(MODEL_A),
            TaskStatus::Downloading,
            "2026-08-20T00:00:01.000Z",
        );
        let input = pull_input(RemoteSource::Huggingface, "revision", "/models");
        let resolver = resolver_with(
            vec![model.clone()],
            vec![active_task],
            vec![(TASK_A, input.clone())],
        );
        for action in [ResolveAction::TaskWatch, ResolveAction::TaskCancel] {
            let page = resolver
                .candidate_page_query(&TargetQuery::universal(MODEL_A), action, None, 20, None)
                .unwrap();
            assert_eq!(page.total_count, 1);
            assert_eq!(page.items[0].exact_target, TASK_A);
        }

        let mut retryable_task = task(
            TASK_A,
            Some(MODEL_A),
            TaskStatus::Failed,
            "2026-08-20T00:00:01.000Z",
        );
        retryable_task.error_retryable = Some(true);
        retryable_task.error_code = Some(ErrorCode::NetworkError.to_string());
        let retry_page = resolver_with(vec![model], vec![retryable_task], vec![(TASK_A, input)])
            .candidate_page_query(
                &TargetQuery::universal(MODEL_A),
                ResolveAction::TaskRetry,
                None,
                20,
                None,
            )
            .unwrap();
        assert_eq!(retry_page.total_count, 1);
        assert_eq!(retry_page.items[0].exact_target, TASK_A);
    }

    #[test]
    fn query_candidate_limit_accepts_4096_and_rejects_4097_after_eligibility() {
        let mut models = (0..=MAX_CANDIDATES)
            .map(|index| {
                let mut record = model(
                    MODEL_A,
                    ModelSource::Huggingface,
                    &format!("revision-{index}"),
                    "/models",
                    ModelState::Ready,
                    "2026-08-20T00:00:00.000Z",
                );
                record.model_id = crate::v1::domain::ModelId::new();
                record
            })
            .collect::<Vec<_>>();
        let name = LocalModelName::from_normalized_parts("Acme/Fixture", "acme/fixture").unwrap();
        let query = TargetQuery::name_filter(&name, Some(ModelSource::Huggingface));

        let over_limit = resolver_with(models.clone(), Vec::new(), Vec::new())
            .candidate_page_query(&query, ResolveAction::Show, None, 20, None)
            .unwrap_err();
        assert_eq!(over_limit.code, ErrorCode::TargetAmbiguous);
        assert_eq!(over_limit.details["candidate_count"], MAX_CANDIDATES + 1);
        assert_eq!(over_limit.details["candidate_limit"], MAX_CANDIDATES);

        models.pop();
        let at_limit = resolver_with(models, Vec::new(), Vec::new())
            .candidate_page_query(&query, ResolveAction::Show, None, 20, None)
            .unwrap();
        assert_eq!(at_limit.total_count, MAX_CANDIDATES);
        assert_eq!(at_limit.items.len(), 20);
        assert!(at_limit.next_cursor.is_some());
    }

    #[test]
    fn remove_group_limit_and_full_pagination_remain_bounded() {
        let query = TargetQuery::universal("Fixture");
        let models = (0..=MAX_CANDIDATES)
            .map(|index| {
                let mut record = local_model(
                    MODEL_A,
                    &format!("Fixture-{index}"),
                    "2026-08-20T00:00:00.000Z",
                );
                record.model_id = crate::v1::domain::ModelId::new();
                record
            })
            .collect();
        let mut resolver = resolver_with(models, Vec::new(), Vec::new());
        let error = resolver
            .remove_group_page(&query, None, MAX_PAGE_SIZE, None)
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::TargetAmbiguous);
        assert_eq!(error.details["candidate_count"], MAX_CANDIDATES + 1);
        assert_eq!(error.details["candidate_limit"], MAX_CANDIDATES);
        resolver.models.pop();
        let mut cursor = None;
        let mut digest = None;
        let mut names = BTreeSet::new();
        for _ in 0..MAX_CANDIDATES / usize::from(MAX_PAGE_SIZE) {
            let page = resolver
                .remove_group_page(&query, cursor.as_deref(), MAX_PAGE_SIZE, digest.as_deref())
                .unwrap();
            assert_eq!(page.total_count, MAX_CANDIDATES);
            assert_eq!(page.items.len(), usize::from(MAX_PAGE_SIZE));
            for group in page.items {
                assert!(names.insert(group.name));
            }
            digest = Some(page.set_digest);
            cursor = page.next_cursor;
        }
        assert_eq!(names.len(), MAX_CANDIDATES);
        assert!(cursor.is_none());
    }

    #[test]
    fn remove_groups_cover_three_sources_without_cross_source_batching() {
        let resolver = resolver_with(
            vec![
                local_model(MODEL_A, "Acme/Fixture", "2026-08-20T00:00:01.000Z"),
                model(
                    MODEL_B,
                    ModelSource::Modelscope,
                    "ms-revision",
                    "/models",
                    ModelState::Ready,
                    "2026-08-20T00:00:02.000Z",
                ),
                model(
                    MODEL_C,
                    ModelSource::Huggingface,
                    "hf-revision",
                    "/models",
                    ModelState::Ready,
                    "2026-08-20T00:00:03.000Z",
                ),
            ],
            Vec::new(),
            Vec::new(),
        );
        let groups = resolver
            .remove_group_page(&TargetQuery::universal("Acme/Fixture"), None, 20, None)
            .unwrap();

        assert_eq!(groups.total_count, 3);
        assert_eq!(
            groups
                .items
                .iter()
                .map(|group| group.source.as_str())
                .collect::<BTreeSet<_>>(),
            BTreeSet::from(["local", "modelscope", "huggingface"])
        );
        assert!(
            groups
                .items
                .iter()
                .all(|group| group.registration_count == 1)
        );
        assert!(
            groups
                .items
                .iter()
                .all(|group| group.query.source_filter == Some(group.source))
        );
    }

    #[test]
    fn direct_retry_parent_with_child_remains_an_exact_candidate() {
        let mut parent = task(
            TASK_A,
            Some(MODEL_A),
            TaskStatus::Canceled,
            "2026-08-20T00:00:01.000Z",
        );
        parent.finished_at = Some("2026-08-20T00:00:01.000Z".to_owned());
        let mut child = task(
            TASK_B,
            Some(MODEL_A),
            TaskStatus::Downloading,
            "2026-08-20T00:00:02.000Z",
        );
        child.parent_task_id = Some(parent.task_id.clone());
        let input = pull_input(RemoteSource::Huggingface, "revision", "/models");
        let page = resolver_with(
            Vec::new(),
            vec![parent, child],
            vec![(TASK_A, input.clone()), (TASK_B, input)],
        )
        .candidate_page_query(
            &TargetQuery::task_id_filter(TASK_A.parse().unwrap()),
            ResolveAction::TaskRetry,
            None,
            20,
            None,
        )
        .unwrap();

        assert_eq!(page.total_count, 1);
        assert_eq!(page.items[0].exact_target, TASK_A);
    }

    #[test]
    fn full_and_short_ids_resolve_zero_one_or_ambiguous_with_candidates() {
        let resolver = resolver_with(
            vec![
                model(
                    MODEL_A,
                    ModelSource::Huggingface,
                    "rev-a",
                    "/models-a",
                    ModelState::Ready,
                    "2026-08-20T00:00:01.000Z",
                ),
                model(
                    MODEL_B,
                    ModelSource::Huggingface,
                    "rev-b",
                    "/models-a",
                    ModelState::Ready,
                    "2026-08-20T00:00:02.000Z",
                ),
            ],
            Vec::new(),
            Vec::new(),
        );
        let exact = TargetSelector::ModelId(MODEL_A.parse().unwrap());
        assert!(matches!(
            resolver.resolve_one(&exact, ResolveAction::Show).unwrap(),
            ResolvedTarget::Model(model) if model.model_id.as_str() == MODEL_A
        ));

        let short = TargetSelector::ModelId("mdl_01ARZ3NDEKTS".parse().unwrap());
        let error = resolver
            .resolve_one(&short, ResolveAction::Show)
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::TargetAmbiguous);
        assert!(error.message.contains("increase the ID length"));
        assert_eq!(error.action.as_deref(), Some("modelship list"));
        assert_eq!(error.details["selector"], "mdl_01ARZ3NDEKTS");
        assert_eq!(error.details["action"], "show");
        assert_eq!(error.details["candidate_count"], 2);
        assert_eq!(error.details["candidates"].as_array().unwrap().len(), 2);
        assert_eq!(
            error.details["alternative_actions"],
            json!([
                format!("modelship show {MODEL_A}"),
                format!("modelship show {MODEL_B}")
            ])
        );

        let absent = TargetSelector::ModelId(MODEL_C.parse().unwrap());
        assert_eq!(
            resolver
                .resolve_one(&absent, ResolveAction::Show)
                .unwrap_err()
                .code,
            ErrorCode::ModelNotFound
        );

        let absent_task = TargetSelector::TaskId(TASK_C.parse().unwrap());
        for action in [
            ResolveAction::Show,
            ResolveAction::TaskWatch,
            ResolveAction::TaskCancel,
            ResolveAction::TaskRetry,
        ] {
            assert_eq!(
                resolver.resolve_one(&absent_task, action).unwrap_err().code,
                ErrorCode::TaskNotFound
            );
        }
    }

    #[test]
    fn source_and_storage_root_ambiguity_are_never_sorted_away() {
        let cross_source = resolver_with(
            vec![
                model(
                    MODEL_A,
                    ModelSource::Huggingface,
                    "same-rev",
                    "/models-a",
                    ModelState::Ready,
                    "2026-08-20T00:00:01.000Z",
                ),
                model(
                    MODEL_B,
                    ModelSource::Modelscope,
                    "same-rev",
                    "/models-a",
                    ModelState::Ready,
                    "2026-08-20T00:00:02.000Z",
                ),
            ],
            Vec::new(),
            Vec::new(),
        );
        let unqualified = TargetSelector::RemoteModel("Acme/Fixture".parse().unwrap());
        assert_eq!(
            cross_source
                .resolve_one(&unqualified, ResolveAction::Show)
                .unwrap_err()
                .code,
            ErrorCode::TargetAmbiguous
        );

        let cross_root = resolver_with(
            vec![
                model(
                    MODEL_A,
                    ModelSource::Huggingface,
                    "same-rev",
                    "/models-a",
                    ModelState::Ready,
                    "2026-08-20T00:00:01.000Z",
                ),
                model(
                    MODEL_B,
                    ModelSource::Huggingface,
                    "same-rev",
                    "/models-b",
                    ModelState::Ready,
                    "2026-08-20T00:00:02.000Z",
                ),
            ],
            Vec::new(),
            Vec::new(),
        );
        let qualified =
            TargetSelector::RemoteModel("huggingface:Acme/Fixture@same-rev".parse().unwrap());
        assert_eq!(
            cross_root
                .resolve_one(&qualified, ResolveAction::Show)
                .unwrap_err()
                .code,
            ErrorCode::TargetAmbiguous
        );
    }

    #[test]
    fn remove_query_hides_removed_registrations_but_exact_filter_keeps_idempotency() {
        let active = model(
            MODEL_A,
            ModelSource::Huggingface,
            "active",
            "/models",
            ModelState::Ready,
            "2026-08-20T00:00:01.000Z",
        );
        let mut removed = model(
            MODEL_B,
            ModelSource::Huggingface,
            "removed",
            "/models",
            ModelState::Ready,
            "2026-08-20T00:00:02.000Z",
        );
        removed.removed_at = Some("2026-08-20T00:00:03.000Z".to_owned());
        let mut superseded = model(
            MODEL_C,
            ModelSource::Huggingface,
            "superseded",
            "/models",
            ModelState::Ready,
            "2026-08-20T00:00:04.000Z",
        );
        superseded.superseded_at = Some("2026-08-20T00:00:05.000Z".to_owned());
        let resolver = resolver_with(
            vec![active, removed.clone(), superseded],
            Vec::new(),
            Vec::new(),
        );

        let universal = resolver
            .candidate_page_query(
                &TargetQuery::universal("Acme/Fixture"),
                ResolveAction::Remove,
                None,
                20,
                None,
            )
            .unwrap();
        assert_eq!(universal.total_count, 1);
        assert_eq!(
            universal.items[0].model_id.as_ref().unwrap().as_str(),
            MODEL_A
        );

        let name = LocalModelName::from_normalized_parts("Acme/Fixture", "acme/fixture").unwrap();
        let name_filter = resolver
            .candidate_page_query(
                &TargetQuery::name_filter(&name, Some(ModelSource::Huggingface)),
                ResolveAction::Remove,
                None,
                20,
                None,
            )
            .unwrap();
        assert_eq!(name_filter.total_count, 1);
        assert_eq!(
            name_filter.items[0].model_id.as_ref().unwrap().as_str(),
            MODEL_A
        );

        let exact_removed = resolver
            .candidate_page_query(
                &TargetQuery::model_id_filter(removed.model_id.as_str().parse().unwrap()),
                ResolveAction::Remove,
                None,
                20,
                None,
            )
            .unwrap();
        assert_eq!(exact_removed.total_count, 1);
        assert_eq!(
            exact_removed.items[0].model_id.as_ref().unwrap().as_str(),
            MODEL_B
        );

        let short_removed = resolver
            .candidate_page_query(
                &TargetQuery::model_id_filter("mdl_01ARZ3NDEKTS".parse().unwrap()),
                ResolveAction::Remove,
                None,
                20,
                None,
            )
            .unwrap();
        assert_eq!(short_removed.total_count, 1);
        assert_eq!(
            short_removed.items[0].model_id.as_ref().unwrap().as_str(),
            MODEL_A
        );

        let universal_removed = resolver.candidate_page_query(
            &TargetQuery::universal(MODEL_B),
            ResolveAction::Remove,
            None,
            20,
            None,
        );
        assert_eq!(
            universal_removed.unwrap_err().code,
            ErrorCode::ModelNotFound
        );
    }

    #[test]
    fn legacy_remove_requires_an_exact_model_id_for_removed_registration() {
        let mut removed = model(
            MODEL_A,
            ModelSource::Huggingface,
            "removed",
            "/models",
            ModelState::Ready,
            "2026-08-20T00:00:01.000Z",
        );
        removed.removed_at = Some("2026-08-20T00:00:02.000Z".to_owned());
        let resolver = resolver_with(vec![removed], Vec::new(), Vec::new());

        let short = TargetSelector::ModelId("mdl_01ARZ3NDEKTSV4RRFFQ69G5FA".parse().unwrap());
        assert_eq!(
            resolver
                .resolve_one(&short, ResolveAction::Remove)
                .unwrap_err()
                .code,
            ErrorCode::ModelNotFound
        );

        let exact = TargetSelector::ModelId(MODEL_A.parse().unwrap());
        assert!(matches!(
            resolver.resolve_one(&exact, ResolveAction::Remove).unwrap(),
            ResolvedTarget::Model(model) if model.model_id.as_str() == MODEL_A
        ));
    }

    #[test]
    fn action_limit_is_applied_after_eligibility_filtering() {
        let mut models = (0..=MAX_CANDIDATES)
            .map(|index| {
                let mut model = model(
                    MODEL_A,
                    ModelSource::Huggingface,
                    &format!("failed-{index}"),
                    "/models",
                    ModelState::Failed,
                    "2026-08-20T00:00:03.000Z",
                );
                model.model_id = crate::v1::domain::ModelId::new();
                model
            })
            .collect::<Vec<_>>();
        models.extend([
            model(
                MODEL_A,
                ModelSource::Huggingface,
                "ready-a",
                "/models",
                ModelState::Ready,
                "2026-08-20T00:00:01.000Z",
            ),
            model(
                MODEL_B,
                ModelSource::Huggingface,
                "ready-b",
                "/models",
                ModelState::Ready,
                "2026-08-20T00:00:02.000Z",
            ),
        ]);
        let resolver = resolver_with(models, Vec::new(), Vec::new());
        let target = TargetSelector::RemoteModel("huggingface:Acme/Fixture".parse().unwrap());

        let error = resolver
            .resolve_one(&target, ResolveAction::Remove)
            .unwrap_err();

        assert_eq!(error.code, ErrorCode::TargetAmbiguous);
        assert_eq!(error.details["candidate_count"], 2);
        assert_eq!(error.details["candidates"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn show_and_watch_never_silently_pick_from_multiple_candidates() {
        let models = vec![
            model(
                MODEL_A,
                ModelSource::Huggingface,
                "ready-old",
                "/models",
                ModelState::Ready,
                "2026-08-20T00:00:01.000Z",
            ),
            model(
                MODEL_B,
                ModelSource::Huggingface,
                "pending-new",
                "/models",
                ModelState::Pending,
                "2026-08-20T00:00:05.000Z",
            ),
        ];
        let tasks = vec![
            task(
                TASK_A,
                Some(MODEL_A),
                TaskStatus::Completed,
                "2026-08-20T00:00:02.000Z",
            ),
            task(
                TASK_B,
                Some(MODEL_B),
                TaskStatus::Downloading,
                "2026-08-20T00:00:03.000Z",
            ),
            task(
                TASK_C,
                Some(MODEL_B),
                TaskStatus::Verifying,
                "2026-08-20T00:00:04.000Z",
            ),
        ];
        let resolver = resolver_with(
            models,
            tasks,
            vec![
                (
                    TASK_A,
                    pull_input(RemoteSource::Huggingface, "ready-old", "/models"),
                ),
                (
                    TASK_B,
                    pull_input(RemoteSource::Huggingface, "pending-new", "/models"),
                ),
                (
                    TASK_C,
                    pull_input(RemoteSource::Huggingface, "pending-new", "/models"),
                ),
            ],
        );
        let target = TargetSelector::RemoteModel("huggingface:Acme/Fixture".parse().unwrap());
        assert_eq!(
            resolver
                .resolve_one(&target, ResolveAction::Show)
                .unwrap_err()
                .code,
            ErrorCode::TargetAmbiguous
        );
        assert_eq!(
            resolver
                .resolve_one(&target, ResolveAction::TaskWatch)
                .unwrap_err()
                .code,
            ErrorCode::TargetAmbiguous
        );
    }

    #[test]
    fn requested_revision_alias_resolves_its_immutable_model() {
        let model = model(
            MODEL_A,
            ModelSource::Huggingface,
            "immutable-sha",
            "/models",
            ModelState::Ready,
            "2026-08-20T00:00:02.000Z",
        );
        let task = task(
            TASK_A,
            Some(MODEL_A),
            TaskStatus::Completed,
            "2026-08-20T00:00:02.000Z",
        );
        let mut input = pull_input(RemoteSource::Huggingface, "main", "/models");
        let TaskInput::Pull {
            resolved_revision, ..
        } = &mut input
        else {
            unreachable!("test input is a pull")
        };
        *resolved_revision = "immutable-sha".to_owned();
        let resolver = resolver_with(vec![model], vec![task], vec![(TASK_A, input)]);
        let target = TargetSelector::RemoteModel("huggingface:Acme/Fixture@main".parse().unwrap());
        for action in [ResolveAction::Show, ResolveAction::Remove] {
            assert!(matches!(
                resolver.resolve_one(&target, action).unwrap(),
                ResolvedTarget::Model(model) if model.model_id.as_str() == MODEL_A
            ));
        }
    }

    #[test]
    fn cancel_and_retry_apply_action_specific_eligibility() {
        let model = model(
            MODEL_A,
            ModelSource::Huggingface,
            "revision",
            "/models",
            ModelState::Pending,
            "2026-08-20T00:00:00.000Z",
        );
        let input = pull_input(RemoteSource::Huggingface, "revision", "/models");
        let multiple = resolver_with(
            vec![model.clone()],
            vec![
                task(
                    TASK_A,
                    Some(MODEL_A),
                    TaskStatus::Downloading,
                    "2026-08-20T00:00:01.000Z",
                ),
                task(
                    TASK_B,
                    Some(MODEL_A),
                    TaskStatus::Verifying,
                    "2026-08-20T00:00:02.000Z",
                ),
            ],
            vec![(TASK_A, input.clone()), (TASK_B, input.clone())],
        );
        let model_target = TargetSelector::ModelId(MODEL_A.parse().unwrap());
        assert_eq!(
            multiple
                .resolve_one(&model_target, ResolveAction::TaskCancel)
                .unwrap_err()
                .code,
            ErrorCode::TargetAmbiguous
        );

        let terminal = resolver_with(
            vec![model],
            vec![
                task(
                    TASK_A,
                    Some(MODEL_A),
                    TaskStatus::Canceled,
                    "2026-08-20T00:00:01.000Z",
                ),
                task(
                    TASK_B,
                    Some(MODEL_A),
                    TaskStatus::Completed,
                    "2026-08-20T00:00:02.000Z",
                ),
            ],
            vec![(TASK_A, input.clone()), (TASK_B, input)],
        );
        let canceled = TargetSelector::TaskId(TASK_A.parse().unwrap());
        assert!(
            terminal
                .resolve_one(&canceled, ResolveAction::TaskCancel)
                .is_ok()
        );
        assert!(
            terminal
                .resolve_one(&canceled, ResolveAction::TaskRetry)
                .is_ok()
        );
        let completed = TargetSelector::TaskId(TASK_B.parse().unwrap());
        assert!(
            terminal
                .resolve_one(&completed, ResolveAction::TaskCancel)
                .is_ok()
        );
        assert_eq!(
            terminal
                .resolve_one(&completed, ResolveAction::TaskRetry)
                .unwrap_err()
                .code,
            ErrorCode::TaskNotRetryable
        );
    }

    #[test]
    fn candidate_continuations_detect_empty_sets_for_all_actions() {
        let query = TargetQuery::universal("Acme/Fixture");
        let target = TargetSelector::RemoteModel("huggingface:Acme/Fixture".parse().unwrap());
        for action in [
            ResolveAction::Show,
            ResolveAction::Remove,
            ResolveAction::TaskWatch,
            ResolveAction::TaskCancel,
            ResolveAction::TaskRetry,
            ResolveAction::TaskDelete,
        ] {
            let mut models = Vec::new();
            let mut tasks = Vec::new();
            let mut inputs = Vec::new();
            for (model_id, task_id, revision) in
                [(MODEL_A, TASK_A, "rev-a"), (MODEL_B, TASK_B, "rev-b")]
            {
                let mut model = model(
                    model_id,
                    ModelSource::Huggingface,
                    revision,
                    "/models",
                    ModelState::Ready,
                    "2026-08-20T00:00:00.000Z",
                );
                model.latest_task_id = Some(task_id.parse().unwrap());
                models.push(model);
                let status = if action == ResolveAction::TaskRetry {
                    TaskStatus::Canceled
                } else {
                    TaskStatus::Downloading
                };
                tasks.push(task(
                    task_id,
                    Some(model_id),
                    status,
                    "2026-08-20T00:00:01.000Z",
                ));
                inputs.push((
                    task_id,
                    pull_input(RemoteSource::Huggingface, revision, "/models"),
                ));
            }
            let resolver = resolver_with(models, tasks, inputs);
            let empty = resolver_with(Vec::new(), Vec::new(), Vec::new());
            for legacy in [false, true] {
                let page = |resolver: &TargetResolver, cursor, digest| {
                    if legacy {
                        resolver.candidate_page(&target, action, cursor, 1, digest)
                    } else {
                        resolver.candidate_page_query(&query, action, cursor, 1, digest)
                    }
                };
                let first = page(&resolver, None, None).unwrap();
                assert_eq!(first.total_count, 2, "{action:?}, legacy={legacy}");
                assert!(first.next_cursor.is_some());
                let error = page(
                    &empty,
                    first.next_cursor.as_deref(),
                    Some(&first.set_digest),
                )
                .unwrap_err();
                assert_eq!(
                    error.code,
                    ErrorCode::StateConflict,
                    "{action:?}, legacy={legacy}"
                );
                assert_eq!(error.code.shell_exit_code(), 1);
                let initial = page(&empty, None, None).unwrap_err();
                assert_eq!(initial.code, ErrorCode::ModelNotFound);
            }
        }
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn candidate_cursor_shape_precedes_set_changes_and_progress_can_continue() {
        let query = TargetQuery::universal("Acme/Fixture");
        let target = TargetSelector::RemoteModel("huggingface:Acme/Fixture".parse().unwrap());
        let original = resolver_with(
            vec![
                local_model(MODEL_A, "Acme/Fixture", "2026-08-20T00:00:01.000Z"),
                model(
                    MODEL_B,
                    ModelSource::Huggingface,
                    "rev-b",
                    "/models",
                    ModelState::Ready,
                    "2026-08-20T00:00:02.000Z",
                ),
                model(
                    MODEL_C,
                    ModelSource::Huggingface,
                    "rev-c",
                    "/models",
                    ModelState::Ready,
                    "2026-08-20T00:00:03.000Z",
                ),
            ],
            Vec::new(),
            Vec::new(),
        );
        for legacy in [false, true] {
            let method = if legacy {
                "targets.resolve.v2"
            } else {
                "targets.resolve.v4"
            };
            let filter = if legacy {
                serde_json::to_string(&(&target, ResolveAction::Show)).unwrap()
            } else {
                serde_json::to_string(&(&query, ResolveAction::Show)).unwrap()
            };
            let page = |resolver: &TargetResolver, cursor: Option<&str>, digest: Option<&str>| {
                if legacy {
                    resolver.candidate_page(&target, ResolveAction::Show, cursor, 1, digest)
                } else {
                    resolver.candidate_page_query(&query, ResolveAction::Show, cursor, 1, digest)
                }
            };
            let first = page(&original, None, None).unwrap();
            let cursor = first.next_cursor.as_deref().unwrap();
            let position = decode_bound_cursor(cursor, method, &filter).unwrap();
            let empty = resolver_with(Vec::new(), Vec::new(), Vec::new());
            for (group, identifier) in [
                ("wrong_group", "1"),
                ("candidate_offset", ""),
                ("candidate_offset", "0"),
                ("candidate_offset", "not-an-offset"),
                ("candidate_offset", "4097"),
            ] {
                let invalid = encode_bound_cursor(
                    method,
                    &filter,
                    &CursorPosition {
                        group: group.to_owned(),
                        identifier: identifier.to_owned(),
                        ..position.clone()
                    },
                )
                .unwrap();
                for resolver in [&original, &empty] {
                    let error =
                        page(resolver, Some(&invalid), Some(&first.set_digest)).unwrap_err();
                    assert_eq!(error.code, ErrorCode::InvalidCursor, "{group}/{identifier}");
                    assert_eq!(error.code.shell_exit_code(), 2);
                }
            }
            let mut progress = original.clone();
            for model in &mut progress.models {
                model.updated_at = "2026-08-20T00:00:09.000Z".to_owned();
                model.state_version += 1;
            }
            let second = page(&progress, Some(cursor), Some(&first.set_digest)).unwrap();
            assert_eq!(first.set_digest, second.set_digest);
            assert_ne!(first.items[0].exact_target, second.items[0].exact_target);
            let mut deleted = original.clone();
            deleted.models.pop();
            let mut added = original.clone();
            let mut extra = original.models[1].clone();
            extra.model_id = MODEL_D.parse().unwrap();
            added.models.push(extra);
            for changed in [&deleted, &added] {
                assert_eq!(
                    page(changed, Some(cursor), Some(&first.set_digest))
                        .unwrap_err()
                        .code,
                    ErrorCode::StateConflict
                );
            }
        }
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn remove_group_continuations_validate_shape_and_detect_changed_or_empty_sets() {
        let query = TargetQuery::universal("Acme/Fixture");
        let original = resolver_with(
            vec![
                local_model(MODEL_A, "Acme/Fixture", "2026-08-20T00:00:01.000Z"),
                model(
                    MODEL_B,
                    ModelSource::Huggingface,
                    "rev-b",
                    "/models",
                    ModelState::Ready,
                    "2026-08-20T00:00:02.000Z",
                ),
            ],
            Vec::new(),
            Vec::new(),
        );
        let first = original.remove_group_page(&query, None, 1, None).unwrap();
        let cursor = first.next_cursor.as_deref().unwrap();
        let filter = serde_json::to_string(&(&query, ResolveAction::RemoveGroup)).unwrap();
        let position = decode_bound_cursor(cursor, "targets.resolve.groups.v4", &filter).unwrap();
        let empty = resolver_with(Vec::new(), Vec::new(), Vec::new());
        let mut deleted = original.clone();
        deleted.models.pop();
        let mut added = original.clone();
        let mut extra = original.models[1].clone();
        extra.model_id = MODEL_C.parse().unwrap();
        extra.source = ModelSource::Modelscope;
        added.models.push(extra);
        for changed in [&empty, &deleted, &added] {
            assert_eq!(
                changed
                    .remove_group_page(&query, Some(cursor), 1, Some(&first.set_digest))
                    .unwrap_err()
                    .code,
                ErrorCode::StateConflict
            );
        }
        assert_eq!(
            empty
                .remove_group_page(&query, None, 1, None)
                .unwrap_err()
                .code,
            ErrorCode::ModelNotFound
        );
        for (group, identifier) in [
            ("candidate_offset", "1"),
            ("remove_group_offset", ""),
            ("remove_group_offset", "0"),
            ("remove_group_offset", "bad"),
        ] {
            let invalid = encode_bound_cursor(
                "targets.resolve.groups.v4",
                &filter,
                &CursorPosition {
                    group: group.to_owned(),
                    identifier: identifier.to_owned(),
                    ..position.clone()
                },
            )
            .unwrap();
            for resolver in [&original, &empty] {
                let error = resolver
                    .remove_group_page(&query, Some(&invalid), 1, Some(&first.set_digest))
                    .unwrap_err();
                assert_eq!(error.code, ErrorCode::InvalidCursor);
                assert_eq!(error.code.shell_exit_code(), 2);
            }
        }
        let changed_filter = TargetQuery::universal("Fixture");
        assert_eq!(
            original
                .remove_group_page(&changed_filter, Some(cursor), 1, Some(&first.set_digest))
                .unwrap_err()
                .code,
            ErrorCode::InvalidCursor
        );
        let mut progress = original.clone();
        for model in &mut progress.models {
            model.updated_at = "2026-08-20T00:00:09.000Z".to_owned();
            model.state_version += 1;
        }
        let second = progress
            .remove_group_page(&query, Some(cursor), 1, Some(&first.set_digest))
            .unwrap();
        assert_eq!(first.set_digest, second.set_digest);
        assert_ne!(first.items[0].source, second.items[0].source);
        assert!(second.next_cursor.is_none());
    }

    #[test]
    fn candidate_pages_are_stable_complete_and_filter_bound() {
        let resolver = resolver_with(
            vec![
                model(
                    MODEL_A,
                    ModelSource::Huggingface,
                    "rev-a",
                    "/models",
                    ModelState::Ready,
                    "2026-08-20T00:00:01.000Z",
                ),
                model(
                    MODEL_B,
                    ModelSource::Huggingface,
                    "rev-b",
                    "/models",
                    ModelState::Ready,
                    "2026-08-20T00:00:02.000Z",
                ),
            ],
            Vec::new(),
            Vec::new(),
        );
        let target = TargetSelector::RemoteModel("huggingface:Acme/Fixture".parse().unwrap());
        let first = resolver
            .candidate_page(&target, ResolveAction::Show, None, 1, None)
            .unwrap();
        assert_eq!(first.items.len(), 1);
        let second = resolver
            .candidate_page(
                &target,
                ResolveAction::Show,
                first.next_cursor.as_deref(),
                1,
                Some(&first.set_digest),
            )
            .unwrap();
        assert_eq!(second.items.len(), 1);
        assert_ne!(first.items[0].exact_target, second.items[0].exact_target);
        assert!(second.next_cursor.is_none());
        assert_eq!(
            resolver
                .candidate_page(
                    &target,
                    ResolveAction::TaskWatch,
                    first.next_cursor.as_deref(),
                    1,
                    Some(&first.set_digest),
                )
                .unwrap_err()
                .code,
            ErrorCode::InvalidCursor
        );
    }

    #[test]
    fn candidate_pagination_rejects_a_changed_set() {
        let target = TargetSelector::RemoteModel("huggingface:Acme/Fixture".parse().unwrap());
        let first_resolver = resolver_with(
            vec![
                model(
                    MODEL_A,
                    ModelSource::Huggingface,
                    "rev-a",
                    "/models",
                    ModelState::Ready,
                    "2026-08-20T00:00:03.000Z",
                ),
                model(
                    MODEL_B,
                    ModelSource::Huggingface,
                    "rev-b",
                    "/models",
                    ModelState::Ready,
                    "2026-08-20T00:00:02.000Z",
                ),
                model(
                    MODEL_C,
                    ModelSource::Huggingface,
                    "rev-c",
                    "/models",
                    ModelState::Ready,
                    "2026-08-20T00:00:01.000Z",
                ),
            ],
            Vec::new(),
            Vec::new(),
        );
        let first = first_resolver
            .candidate_page(&target, ResolveAction::Show, None, 1, None)
            .unwrap();
        assert_eq!(first.items[0].exact_target, MODEL_A);

        let second_resolver = resolver_with(
            vec![
                model(
                    MODEL_D,
                    ModelSource::Huggingface,
                    "rev-d",
                    "/models",
                    ModelState::Ready,
                    "2026-08-20T00:00:04.000Z",
                ),
                model(
                    MODEL_A,
                    ModelSource::Huggingface,
                    "rev-a",
                    "/models",
                    ModelState::Ready,
                    "2026-08-20T00:00:03.000Z",
                ),
                model(
                    MODEL_B,
                    ModelSource::Huggingface,
                    "rev-b",
                    "/models",
                    ModelState::Ready,
                    "2026-08-20T00:00:02.000Z",
                ),
                model(
                    MODEL_C,
                    ModelSource::Huggingface,
                    "rev-c",
                    "/models",
                    ModelState::Ready,
                    "2026-08-20T00:00:01.000Z",
                ),
            ],
            Vec::new(),
            Vec::new(),
        );
        let error = second_resolver
            .candidate_page(
                &target,
                ResolveAction::Show,
                first.next_cursor.as_deref(),
                1,
                Some(&first.set_digest),
            )
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::StateConflict);
    }

    #[test]
    fn active_progress_updates_do_not_change_the_candidate_set_digest() {
        let model = model(
            MODEL_A,
            ModelSource::Huggingface,
            "revision",
            "/models",
            ModelState::Pending,
            "2026-08-20T00:00:00.000Z",
        );
        let mut first_task = task(
            TASK_A,
            Some(MODEL_A),
            TaskStatus::Downloading,
            "2026-08-20T00:00:01.000Z",
        );
        first_task.bytes_total = Some(100);
        first_task.bytes_completed = 10;
        let mut second_task = first_task.clone();
        second_task.state_version += 1;
        second_task.bytes_completed = 60;
        second_task.updated_at = "2026-08-20T00:00:02.000Z".to_owned();
        let input = pull_input(RemoteSource::Huggingface, "revision", "/models");
        let target = TargetSelector::ModelId(MODEL_A.parse().unwrap());

        let first = resolver_with(
            vec![model.clone()],
            vec![first_task],
            vec![(TASK_A, input.clone())],
        )
        .candidate_page(&target, ResolveAction::TaskWatch, None, 20, None)
        .unwrap();
        let second = resolver_with(vec![model], vec![second_task], vec![(TASK_A, input)])
            .candidate_page(&target, ResolveAction::TaskWatch, None, 20, None)
            .unwrap();
        assert_eq!(first.set_digest, second.set_digest);
        assert_eq!(first.items[0].progress, Some(10.0));
        assert_eq!(second.items[0].progress, Some(60.0));
    }

    #[test]
    fn model_retry_selects_only_the_latest_retryable_leaf() {
        let mut model = model(
            MODEL_A,
            ModelSource::Huggingface,
            "revision",
            "/models",
            ModelState::Pending,
            "2026-08-20T00:00:00.000Z",
        );
        model.latest_task_id = Some(TASK_B.parse().unwrap());
        let mut parent = task(
            TASK_A,
            Some(MODEL_A),
            TaskStatus::Canceled,
            "2026-08-20T00:00:01.000Z",
        );
        parent.finished_at = Some("2026-08-20T00:00:01.000Z".to_owned());
        let mut child = task(
            TASK_B,
            Some(MODEL_A),
            TaskStatus::Failed,
            "2026-08-20T00:00:02.000Z",
        );
        child.parent_task_id = Some(parent.task_id.clone());
        child.error_code = Some(ErrorCode::NetworkError.to_string());
        child.error_message = Some("connection reset while downloading weights".to_owned());
        child.error_retryable = Some(true);
        child.finished_at = Some("2026-08-20T00:00:02.000Z".to_owned());
        let input = pull_input(RemoteSource::Huggingface, "revision", "/models");
        let resolver = resolver_with(
            vec![model],
            vec![parent, child],
            vec![(TASK_A, input.clone()), (TASK_B, input)],
        );
        let target = TargetSelector::ModelId(MODEL_A.parse().unwrap());
        let selection = resolver
            .resolve_one(&target, ResolveAction::TaskRetry)
            .unwrap();
        assert_eq!(
            resolver
                .candidate_page(&target, ResolveAction::TaskRetry, None, 20, None)
                .unwrap()
                .items[0]
                .error_message
                .as_deref(),
            Some("connection reset while downloading weights")
        );
        assert!(matches!(
            selection,
            ResolvedTarget::Task(task) if task.task_id.as_str() == TASK_B
        ));
    }
}
