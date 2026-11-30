//! Human progress is a bounded projection; machine snapshots are never filtered.
use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap};
use std::fmt::Write as _;
use std::io::{self, Write};
use std::time::{Duration, Instant};

use console::{Term, measure_text_width};
use modelship_core::v1::contract::{
    FileProgress, FileStatus, Progress, RemoteCommitStatus, TaskDetail, TaskEventData,
};
use modelship_core::v1::domain::{TaskKind, TaskStatus};

use super::{
    DisplayIds, STORING_FRAMES, ansi, bar, enum_name, format_bytes, format_eta, task_identity,
    task_summary_line, verification_summary,
};

const MAX_FILES: usize = 5;
const RESIZE_DELAY: Duration = Duration::from_millis(300);
const LOG_INTERVAL: Duration = Duration::from_secs(10);

#[derive(Clone, Copy)]
enum MetricAge {
    Fresh,
    Stale,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TerminalSize {
    rows: u16,
    columns: u16,
}

impl TerminalSize {
    fn current() -> Option<Self> {
        Term::stderr()
            .size_checked()
            .filter(|(r, c)| *r > 0 && *c > 0)
            .map(|(rows, columns)| Self { rows, columns })
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct Counts {
    completed: usize,
    cached: usize,
    downloading: usize,
    retrying: usize,
    failed: usize,
    pending: usize,
    other: usize,
}

impl Counts {
    fn add(&mut self, status: FileStatus) {
        match status {
            FileStatus::Completed => self.completed += 1,
            FileStatus::Cached => self.cached += 1,
            FileStatus::Downloading => self.downloading += 1,
            FileStatus::Retrying => self.retrying += 1,
            FileStatus::Failed => self.failed += 1,
            FileStatus::Pending => self.pending += 1,
            FileStatus::Copying
            | FileStatus::Uploading
            | FileStatus::Receiving
            | FileStatus::Verifying => self.other += 1,
        }
    }

    fn total(&self) -> usize {
        self.completed
            + self.cached
            + self.downloading
            + self.retrying
            + self.failed
            + self.pending
            + self.other
    }

    fn eligible(&self) -> usize {
        self.downloading + self.retrying + self.failed
    }

    fn summary(&self, width: usize, known: bool) -> Option<String> {
        if !known {
            return Some("Files: ?".into());
        }
        let other = if self.other == 0 {
            String::new()
        } else {
            format!(" · {} other", self.other)
        };
        let full = format!(
            "Files: {} total · {} completed · {} cached · {} downloading · {} retrying · {} failed · {} pending{other}",
            self.total(),
            self.completed,
            self.cached,
            self.downloading,
            self.retrying,
            self.failed,
            self.pending
        );
        if width >= 119 && measure_text_width(&full) <= width {
            return Some(full);
        }
        let ready = self.completed + self.cached;
        let base = format!("Files: {ready}/{} ready", self.total());
        let anomaly = format!(" · {} retry · {} failed{other}", self.retrying, self.failed);
        let active = format!(" · {} active", self.downloading + self.retrying);
        let pending = format!(" · {} pending", self.pending);
        [
            format!("{base}{active}{pending}{anomaly}"),
            format!("{base}{active}{anomaly}"),
            format!("{base}{anomaly}"),
            format!(
                "Files: {ready}/{} · retry {} · failed {}{other}",
                self.total(),
                self.retrying,
                self.failed
            ),
        ]
        .into_iter()
        .find(|line| measure_text_width(line) <= width)
    }
}

fn priority(status: FileStatus) -> u8 {
    match status {
        FileStatus::Failed => 0,
        FileStatus::Retrying => 1,
        FileStatus::Downloading => 2,
        _ => 3,
    }
}

fn compare_files(left: &FileProgress, right: &FileProgress, previous: &[FileProgress]) -> Ordering {
    let previous_index = |file: &FileProgress| {
        previous
            .iter()
            .position(|old| old.relative_path == file.relative_path)
            .unwrap_or(usize::MAX)
    };
    priority(left.status)
        .cmp(&priority(right.status))
        .then_with(|| previous_index(left).cmp(&previous_index(right)))
        .then_with(|| left.relative_path.cmp(&right.relative_path))
}

#[derive(Debug, Clone, PartialEq)]
struct ProgressView {
    status: TaskStatus,
    progress: Progress,
    counts: Counts,
    known: bool,
    files: Vec<FileProgress>,
    storing: bool,
    push: bool,
    waiting: Option<&'static str>,
    current_missing: Option<String>,
    detail_count: usize,
    details_command: Option<String>,
}

impl ProgressView {
    fn project(task: &TaskDetail, previous: Option<&Self>) -> Self {
        let previous = previous.filter(|old| !reset_progress(old, task.status, &task.progress));
        let slots = previous.map_or(&[][..], |old| old.files.as_slice());
        let push = task.kind == TaskKind::Push;
        let uploading = push && task.status == TaskStatus::Uploading;
        let mut current_in_page = false;
        let mut detail_count = 0;
        let mut counts = Counts::default();
        let mut selected: Vec<&FileProgress> = Vec::with_capacity(MAX_FILES + 1);
        for file in &task.files {
            counts.add(file.status);
            let current = task.progress.current_file.as_deref() == Some(&file.relative_path);
            current_in_page |= current;
            let eligible = if uploading {
                priority(file.status) < 2
                    || (current
                        && !matches!(file.status, FileStatus::Completed | FileStatus::Cached))
            } else {
                task.status == TaskStatus::Downloading && priority(file.status) < 3
            };
            if !eligible {
                continue;
            }
            detail_count += 1;
            let at = selected
                .iter()
                .position(|old| compare_files(file, old, slots).is_lt())
                .unwrap_or(selected.len());
            if at < MAX_FILES {
                selected.insert(at, file);
                selected.truncate(MAX_FILES);
            }
        }
        let storing = task.kind == TaskKind::Pull
            && task.status == TaskStatus::Downloading
            && counts.total() > 0
            && counts.completed + counts.cached == counts.total();
        let current_missing = if uploading && !current_in_page {
            task.progress.current_file.clone()
        } else {
            None
        };
        detail_count += usize::from(current_missing.is_some());
        let waiting = if push {
            match task.status {
                TaskStatus::Resolving | TaskStatus::Copying => Some("preparing export"),
                TaskStatus::Committing => Some("committing"),
                TaskStatus::Uploading
                    if task.remote_commit_status == Some(RemoteCommitStatus::Pending) =>
                {
                    Some("committing")
                }
                _ => None,
            }
        } else {
            None
        };
        Self {
            status: task.status,
            progress: task.progress.clone(),
            known: !task.files.is_empty() || task.progress.files_total == Some(0),
            files: selected.into_iter().cloned().collect(),
            counts,
            storing,
            push,
            waiting,
            current_missing,
            detail_count,
            details_command: (uploading
                && (!task.files_page_complete || task.files_next_cursor.is_some()))
            .then(|| {
                format!(
                    "More file details: modelship show --task-id {}",
                    task.task_id
                )
            }),
        }
    }

    fn percent(&self) -> Option<f64> {
        byte_percent(self.progress.bytes_completed, self.progress.bytes_total).or_else(|| {
            if self.status == TaskStatus::Verifying && self.progress.bytes_total == Some(0) {
                byte_percent(self.progress.files_completed, self.progress.files_total)
            } else {
                None
            }
        })
    }

    fn phase(&self) -> String {
        if let Some(waiting) = self.waiting {
            return waiting.into();
        }
        if self.status == TaskStatus::Verifying && self.progress.percent == Some(100.0) {
            "verifying (finalizing)".into()
        } else {
            self.status.to_string()
        }
    }

    fn file_count(&self) -> String {
        format!(
            "{}/{}",
            self.progress.files_completed,
            self.progress
                .files_total
                .map_or_else(|| "?".into(), |v| v.to_string())
        )
    }

    fn aggregate(
        &self,
        width: usize,
        color: bool,
        track: bool,
        include_files: bool,
        age: MetricAge,
    ) -> Option<String> {
        let percent = self.percent();
        let percent_text = percent.map_or_else(String::new, |p| format!(" {p:.1}%"));
        let bytes = format!(
            " {}/{}",
            format_bytes(self.progress.bytes_completed),
            self.progress
                .bytes_total
                .map_or_else(|| "?".into(), format_bytes)
        );
        let metrics_fresh = matches!(age, MetricAge::Fresh) && (!self.push || percent.is_some());
        let speed = format!(
            " {}",
            self.progress
                .speed_bytes_per_second
                .filter(|speed| metrics_fresh && (!self.push || *speed > 0))
                .map_or_else(|| "-".into(), |s| format!("{}/s", format_bytes(s)))
        );
        let eta = if percent.is_some() {
            format!(
                " ETA {}",
                self.progress
                    .eta_seconds
                    .filter(|_| metrics_fresh
                        && (!self.push
                            || self.progress.speed_bytes_per_second.is_some_and(|s| s > 0)))
                    .map_or_else(|| "-".into(), format_eta)
            )
        } else {
            String::new()
        };
        let files = if include_files {
            format!(" {} files", self.file_count())
        } else {
            String::new()
        };
        let phase = self.phase();
        let track = if track && width >= 79 && percent.is_some() {
            format!("  {}", bar(percent, color))
        } else {
            String::new()
        };
        [
            format!("{phase}{track}{percent_text}{bytes}{files}{speed}{eta}"),
            format!("{phase}{track}{percent_text}{bytes}{files}{speed}"),
            format!("{phase}{track}{percent_text}{bytes}{files}"),
            format!("{phase}{percent_text}{bytes}{files}"),
            format!("{phase}{percent_text}{files}"),
        ]
        .into_iter()
        .find(|line| measure_text_width(line) <= width)
    }

    fn plain_lines(&self) -> Vec<String> {
        if self.storing {
            return vec!["storing".into()];
        }
        if let Some(waiting) = self.waiting {
            return vec![if waiting == "committing" {
                "Status: committing; waiting for receiver verification and commit".into()
            } else {
                "Status: preparing export".into()
            }];
        }
        match self.status {
            TaskStatus::Uploading if self.push => {
                let mut lines = vec![
                    self.aggregate(usize::MAX, false, false, false, MetricAge::Fresh)
                        .expect("unbounded summary"),
                    format!("Files: {} confirmed", self.file_count()),
                ];
                if let Some(command) = &self.details_command {
                    lines.push(command.clone());
                }
                lines
            }
            TaskStatus::Downloading => vec![
                self.aggregate(usize::MAX, false, false, false, MetricAge::Fresh)
                    .expect("unbounded summary"),
                self.counts
                    .summary(usize::MAX, self.known)
                    .expect("unbounded counts"),
            ],
            TaskStatus::Copying | TaskStatus::Verifying => vec![
                self.aggregate(usize::MAX, false, false, true, MetricAge::Fresh)
                    .expect("unbounded summary"),
                format!(
                    "Current file: {}",
                    safe_text(self.progress.current_file.as_deref().unwrap_or("-"))
                ),
            ],
            _ => vec![format!("Status: {}", self.status)],
        }
    }

    #[cfg(test)]
    fn layout(&self, size: TerminalSize, color: bool, frame: usize) -> Option<Vec<String>> {
        self.layout_at(size, color, frame, Duration::ZERO, true)
    }

    fn layout_at(
        &self,
        size: TerminalSize,
        color: bool,
        frame: usize,
        elapsed: Duration,
        metrics_fresh: bool,
    ) -> Option<Vec<String>> {
        if size.rows < 6 || size.columns < 40 {
            return None;
        }
        let width = usize::from(size.columns - 1);
        let budget = usize::from((size.rows - 4).min(8));
        if self.storing {
            return Some(vec![format!("{} storing", STORING_FRAMES[frame])]);
        }
        if let Some(waiting) = self.waiting {
            let time = format_eta(elapsed.as_secs());
            let prefix = format!("{} {waiting}", STORING_FRAMES[frame]);
            let full = format!("{prefix}  waiting for receiver verification and commit  {time}");
            return Some(vec![
                if waiting == "committing" && measure_text_width(&full) <= width {
                    full
                } else {
                    format!("{prefix}  {time}")
                },
            ]);
        }
        match self.status {
            TaskStatus::Uploading if self.push => {
                self.upload_layout(width, budget, color, metrics_fresh)
            }
            TaskStatus::Downloading => self.download_layout(width, budget, color),
            TaskStatus::Copying | TaskStatus::Verifying => {
                let separate_count = self.status == TaskStatus::Copying && budget >= 3;
                let mut lines =
                    vec![self.aggregate(width, color, true, !separate_count, MetricAge::Fresh)?];
                if separate_count {
                    let count = format!("Files: {} processed", self.file_count());
                    if measure_text_width(&count) > width {
                        return None;
                    }
                    lines.push(count);
                }
                lines.push(format!(
                    "Current file: {}",
                    shorten(
                        &safe_text(self.progress.current_file.as_deref().unwrap_or("-")),
                        width - 14
                    )
                ));
                Some(lines)
            }
            _ => Some(vec![format!("Status: {}", self.status)]),
        }
    }

    fn download_layout(&self, width: usize, budget: usize, color: bool) -> Option<Vec<String>> {
        let mut lines = vec![
            self.aggregate(width, color, true, false, MetricAge::Fresh)?,
            self.counts.summary(width, self.known)?,
        ];
        let eligible = self.counts.eligible();
        let available = MAX_FILES.min(budget - 2);
        let overflow = eligible > available && budget >= 3;
        let visible = if overflow {
            MAX_FILES.min(budget - 3)
        } else {
            available
        }
        .min(self.files.len());
        let selected = &self.files[..visible];
        lines.extend(file_lines(selected, width, color)?);
        if overflow {
            let mut hidden = self.counts.clone();
            for file in selected {
                match file.status {
                    FileStatus::Failed => hidden.failed -= 1,
                    FileStatus::Retrying => hidden.retrying -= 1,
                    _ => hidden.downloading -= 1,
                }
            }
            let total = eligible - visible;
            let full = format!(
                "… {total} more files ({} downloading, {} retrying, {} failed)",
                hidden.downloading, hidden.retrying, hidden.failed
            );
            let small = format!(
                "… {total} more ({} retry, {} failed)",
                hidden.retrying, hidden.failed
            );
            lines.push(
                [full, small]
                    .into_iter()
                    .find(|s| measure_text_width(s) <= width)?,
            );
        }
        Some(lines)
    }

    fn upload_layout(
        &self,
        width: usize,
        budget: usize,
        color: bool,
        metrics_fresh: bool,
    ) -> Option<Vec<String>> {
        let mut lines = vec![
            self.aggregate(
                width,
                color,
                true,
                false,
                if metrics_fresh {
                    MetricAge::Fresh
                } else {
                    MetricAge::Stale
                },
            )?,
            format!("Files: {} confirmed", self.file_count()),
        ];
        if measure_text_width(&lines[1]) > width {
            return None;
        }
        let hint_fits = self
            .details_command
            .as_ref()
            .is_some_and(|hint| measure_text_width(hint) <= width);
        let footer = hint_fits || self.detail_count > budget.saturating_sub(2).min(MAX_FILES);
        let available = budget
            .saturating_sub(2 + usize::from(footer && budget >= 3))
            .min(MAX_FILES);
        let selected = &self.files[..self.files.len().min(available)];
        lines.extend(file_lines(selected, width, color)?);
        let visible = selected.len();
        if visible < available
            && let Some(path) = &self.current_missing
        {
            lines.push(format!(
                "uploading   {}",
                shorten(&safe_text(path), width.saturating_sub(12))
            ));
        }
        if footer && budget >= 3 {
            // Only page-resident candidates can be counted as hidden on this page.
            let hidden = self
                .detail_count
                .saturating_sub(usize::from(self.current_missing.is_some()))
                .saturating_sub(selected.len());
            let scope = if self.details_command.is_some() {
                " on this page"
            } else {
                ""
            };
            let overflow = (hidden > 0).then(|| format!("… {hidden} more{scope}"));
            let combined = match (&overflow, &self.details_command) {
                (Some(hidden), Some(command)) => Some(format!("{hidden}; {command}")),
                _ => None,
            };
            if let Some(footer) = [combined, overflow, self.details_command.clone()]
                .into_iter()
                .flatten()
                .find(|line| measure_text_width(line) <= width)
            {
                lines.push(footer);
            }
        }
        Some(lines)
    }
}

fn file_lines(selected: &[FileProgress], width: usize, color: bool) -> Option<Vec<String>> {
    let mut lines = Vec::new();
    let path_limit = if width >= 79 {
        (width * 45 / 100).min(60)
    } else {
        width.saturating_sub(21)
    };
    let paths = visible_paths(selected, path_limit);
    // The terminal budget caps long paths; only visible names reserve column space.
    let path_width = paths
        .iter()
        .map(|path| measure_text_width(path))
        .max()
        .unwrap_or(0);
    for (file, path) in selected.iter().zip(paths) {
        let status = ansi(
            &format!("{:<11}", enum_name(file.status)),
            match file.status {
                FileStatus::Failed => "31",
                FileStatus::Retrying => "33",
                _ => "36",
            },
            color,
        );
        let padded = format!(
            "{path}{}",
            " ".repeat(path_width.saturating_sub(measure_text_width(&path)))
        );
        let percent = byte_percent(file.bytes_completed, file.bytes_total)
            .map_or_else(String::new, |p| format!("  {p:5.1}%"));
        let bytes = format!(
            "  {}",
            file.bytes_total.map_or_else(
                || format_bytes(file.bytes_completed),
                |t| format!("{}/{}", format_bytes(file.bytes_completed), format_bytes(t))
            )
        );
        let prefix = format!("{status} {padded}{percent}");
        let line = if measure_text_width(&format!("{prefix}{bytes}")) <= width {
            format!("{prefix}{bytes}")
        } else {
            prefix
        };
        if measure_text_width(&line) > width {
            return None;
        }
        lines.push(line);
    }
    Some(lines)
}

fn visible_paths(files: &[FileProgress], path_limit: usize) -> Vec<String> {
    let paths: Vec<String> = files
        .iter()
        .map(|file| shorten(&safe_text(&file.relative_path), path_limit))
        .collect();
    files
        .iter()
        .enumerate()
        .map(|(i, file)| {
            if paths.iter().filter(|path| **path == paths[i]).count() > 1 {
                format!(
                    "[{}] {}",
                    i + 1,
                    shorten(
                        &safe_text(&file.relative_path),
                        path_limit.saturating_sub(4)
                    )
                )
            } else {
                paths[i].clone()
            }
        })
        .collect()
}

#[allow(clippy::cast_precision_loss)]
fn byte_percent(done: u64, total: Option<u64>) -> Option<f64> {
    total
        .filter(|t| *t > 0 && done <= *t)
        .map(|t| done as f64 / t as f64 * 100.0)
}

fn reset_progress(old: &ProgressView, status: TaskStatus, progress: &Progress) -> bool {
    old.status != status
        || old.progress.bytes_total != progress.bytes_total
        || old.progress.files_total != progress.files_total
        || old.progress.bytes_completed > progress.bytes_completed
        || old.progress.files_completed > progress.files_completed
}

fn safe_text(text: &str) -> String {
    text.chars()
        .flat_map(|c| {
            if c.is_control() {
                c.escape_default().collect::<Vec<_>>()
            } else {
                vec![c]
            }
        })
        .collect()
}

// Keep a small prefix and a long suffix (shard number/extension), at UTF-8 boundaries.
fn shorten(text: &str, width: usize) -> String {
    if measure_text_width(text) <= width {
        return text.into();
    }
    if width == 0 {
        return String::new();
    }
    let prefix_budget = (width - 1) / 3;
    let mut prefix = String::new();
    for c in text.chars() {
        let candidate = format!("{prefix}{c}");
        if measure_text_width(&candidate) > prefix_budget {
            break;
        }
        prefix.push(c);
    }
    let mut suffix = String::new();
    for c in text.chars().rev() {
        let candidate = format!("{c}{suffix}");
        if measure_text_width(&format!("{prefix}…{candidate}")) > width {
            break;
        }
        suffix = candidate;
    }
    format!("{prefix}…{suffix}")
}

fn diagnostic_lines<'a>(files: impl Iterator<Item = &'a FileProgress>) -> Vec<String> {
    let mut selected: Vec<&FileProgress> = Vec::with_capacity(4);
    let mut total = 0;
    for file in files {
        total += 1;
        let at = selected
            .iter()
            .position(|old| compare_files(file, old, &[]).is_lt())
            .unwrap_or(selected.len());
        if at < 3 {
            selected.insert(at, file);
            selected.truncate(3);
        }
    }
    let mut lines: Vec<_> = selected
        .iter()
        .map(|f| {
            format!(
                "{} file: {}",
                if f.status == FileStatus::Failed {
                    "Failed"
                } else {
                    "Retrying"
                },
                safe_text(&f.relative_path)
            )
        })
        .collect();
    if total > 3 {
        lines.push(format!("… {} more affected files", total - 3));
    }
    lines
}

fn terminal_text(task: &TaskDetail, verified: bool, color: bool) -> String {
    let mut text = if verified {
        verification_summary(task, color)
    } else {
        task_summary_line(task, color)
    };
    if task.status == TaskStatus::Failed {
        let lines = diagnostic_lines(task.files.iter().filter(|f| priority(f.status) < 2));
        if !lines.is_empty() {
            text.push('\n');
            text.push_str(&lines.join("\n"));
            write!(text, "\nDetails: modelship show --task-id {}", task.task_id)
                .expect("writing to String cannot fail");
        }
    }
    text
}

#[derive(Default)]
struct ObservationClock {
    phase_started: Option<Instant>,
    last_confirmation: Option<Instant>,
}

impl ObservationClock {
    fn observe(&mut self, previous: Option<&ProgressView>, view: &ProgressView, now: Instant) {
        let reset = previous.is_none_or(|old| {
            reset_progress(old, view.status, &view.progress) || old.waiting != view.waiting
        });
        if reset {
            self.phase_started = Some(now);
        }
        if reset
            || previous
                .is_some_and(|old| old.progress.bytes_completed < view.progress.bytes_completed)
        {
            self.last_confirmation = Some(now);
        }
    }

    fn fresh(&self, now: Instant) -> bool {
        self.last_confirmation
            .is_some_and(|at| now.saturating_duration_since(at) < LOG_INTERVAL)
    }

    fn elapsed(&self, now: Instant) -> Duration {
        self.phase_started
            .map_or(Duration::ZERO, |at| now.saturating_duration_since(at))
    }
}

#[derive(Default)]
struct PlainLog {
    previous: Option<ProgressView>,
    logged: Option<ProgressView>,
    at: Option<Instant>,
    anomalies: HashMap<String, FileStatus>,
}

impl PlainLog {
    fn force(&mut self, view: &ProgressView, now: Instant) -> String {
        self.logged = Some(view.clone());
        self.at = Some(now);
        view.plain_lines().join("\n")
    }

    fn observe(&mut self, task: &TaskDetail, view: &ProgressView, now: Instant) -> String {
        let changed = self.previous.as_ref() != Some(view);
        let transition = self.previous.as_ref().is_none_or(|old| {
            reset_progress(old, view.status, &view.progress)
                || old.storing != view.storing
                || old.phase() != view.phase()
        });
        let advanced = view
            .percent()
            .zip(self.logged.as_ref().and_then(ProgressView::percent))
            .is_some_and(|(current, old)| current - old >= 5.0);
        let elapsed = self
            .at
            .is_none_or(|at| now.saturating_duration_since(at) >= LOG_INTERVAL);
        let should_log = transition || (!view.storing && changed && (advanced || elapsed));
        let mut lines = if should_log {
            vec![self.force(view, now)]
        } else {
            Vec::new()
        };
        let mut current = HashMap::new();
        let new_files: Vec<_> = task
            .files
            .iter()
            .filter(|file| {
                if priority(file.status) >= 2 {
                    return false;
                }
                current.insert(file.relative_path.clone(), file.status);
                self.anomalies.get(&file.relative_path) != Some(&file.status)
            })
            .collect();
        if !new_files.is_empty() {
            let failed = new_files
                .iter()
                .filter(|f| f.status == FileStatus::Failed)
                .count();
            lines.push(format!(
                "Files: {} entered retrying, {failed} entered failed",
                new_files.len() - failed
            ));
            lines.extend(diagnostic_lines(new_files.into_iter()));
        }
        self.anomalies = current;
        self.previous = Some(view.clone());
        lines.join("\n")
    }
}

#[derive(Default)]
pub(super) struct PlainRenderer {
    task_id: Option<String>,
    terminal_tasks: BTreeSet<String>,
    view: Option<ProgressView>,
    log: PlainLog,
    identity_seen: bool,
    verification_seen: bool,
    clock: ObservationClock,
}

impl PlainRenderer {
    pub(super) fn render(
        &mut self,
        event: &TaskEventData,
        ids: &DisplayIds,
        color: bool,
        show_identity: bool,
    ) -> String {
        let task = &event.task;
        if self.terminal_tasks.contains(task.task_id.as_str()) {
            return String::new();
        }
        if self.task_id.as_deref() != Some(task.task_id.as_str()) {
            self.task_id = Some(task.task_id.to_string());
            self.view = None;
            self.log = PlainLog::default();
            self.identity_seen = false;
            self.verification_seen = false;
            self.clock = ObservationClock::default();
        }
        self.verification_seen |= task.status == TaskStatus::Verifying;
        let text = if task.status.is_terminal() {
            self.terminal_tasks.insert(task.task_id.to_string());
            self.view = None;
            self.log = PlainLog::default();
            terminal_text(task, self.verification_seen, color)
        } else {
            let now = Instant::now();
            let mut view = ProgressView::project(task, self.view.as_ref());
            self.clock.observe(self.view.as_ref(), &view, now);
            if view.push && !self.clock.fresh(now) {
                view.progress.speed_bytes_per_second = None;
                view.progress.eta_seconds = None;
            }
            let text = self.log.observe(task, &view, now);
            self.view = Some(view);
            text
        };
        if show_identity && !self.identity_seen {
            self.identity_seen = true;
            format!("{}\n\n{text}", task_identity(task, ids))
        } else {
            text
        }
    }
}

#[derive(Default, PartialEq, Eq)]
enum OutputMode {
    #[default]
    Uninitialized,
    Dynamic,
    Plain,
}

#[derive(Default)]
enum SizeSource {
    #[default]
    System,
    #[cfg(test)]
    Fixed(TerminalSize),
}

#[derive(Default)]
pub(super) struct TtyRenderer {
    rendered_lines: usize,
    frame_size: Option<TerminalSize>,
    observed_size: Option<TerminalSize>,
    resize_at: Option<Instant>,
    mode: OutputMode,
    task_id: Option<String>,
    terminal_tasks: BTreeSet<String>,
    verification_seen: bool,
    view: Option<ProgressView>,
    log: PlainLog,
    last_lines: Vec<String>,
    color: bool,
    storing_frame: usize,
    size_source: SizeSource,
    clock: ObservationClock,
}

impl TtyRenderer {
    fn size(&self) -> Option<TerminalSize> {
        match self.size_source {
            SizeSource::System => TerminalSize::current(),
            #[cfg(test)]
            SizeSource::Fixed(size) => Some(size),
        }
    }

    #[cfg(test)]
    pub(super) fn for_test() -> Self {
        Self {
            size_source: SizeSource::Fixed(TerminalSize {
                rows: 24,
                columns: 120,
            }),
            ..Self::default()
        }
    }

    pub(super) fn render<W: Write>(
        &mut self,
        event: &TaskEventData,
        ids: &DisplayIds,
        color: bool,
        show_identity: bool,
        writer: &mut W,
    ) -> io::Result<()> {
        self.render_at(
            event,
            ids,
            color,
            show_identity,
            self.size(),
            Instant::now(),
            writer,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn render_at<W: Write>(
        &mut self,
        event: &TaskEventData,
        ids: &DisplayIds,
        color: bool,
        show_identity: bool,
        size: Option<TerminalSize>,
        now: Instant,
        writer: &mut W,
    ) -> io::Result<()> {
        let task = &event.task;
        if self.terminal_tasks.contains(task.task_id.as_str()) {
            return Ok(());
        }
        if self.task_id.as_deref() != Some(task.task_id.as_str()) {
            self.clear_at(size, writer)?;
            self.task_id = Some(task.task_id.to_string());
            self.verification_seen = false;
            self.log = PlainLog::default();
            self.mode = OutputMode::Uninitialized;
            if show_identity {
                writeln!(writer, "{}\n", task_identity(task, ids))?;
            }
        }
        self.verification_seen |= task.status == TaskStatus::Verifying;
        if task.status.is_terminal() {
            self.terminal_tasks.insert(task.task_id.to_string());
            self.clear_at(size, writer)?;
            writeln!(
                writer,
                "{}",
                terminal_text(task, self.verification_seen, color)
            )?;
            self.log = PlainLog::default();
            self.task_id = None;
            return writer.flush();
        }
        let view = ProgressView::project(task, self.view.as_ref());
        self.clock.observe(self.view.as_ref(), &view, now);
        if self
            .view
            .as_ref()
            .is_none_or(|old| old.storing != view.storing || old.waiting != view.waiting)
        {
            self.storing_frame = 0;
        }
        let plain = self.log.observe(task, &view, now);
        self.view = Some(view);
        self.color = color;
        self.draw(size, now, &plain, writer).map(|_| ())
    }

    fn size_ready(
        &mut self,
        size: Option<TerminalSize>,
        now: Instant,
        writer: &mut impl Write,
    ) -> io::Result<Option<bool>> {
        if self.mode == OutputMode::Uninitialized {
            self.observed_size = size;
            self.frame_size = size;
            self.mode = OutputMode::Dynamic;
        } else if self.observed_size != size {
            self.observed_size = size;
            self.resize_at = Some(now);
        }
        if let Some(at) = self.resize_at {
            if now.saturating_duration_since(at) < RESIZE_DELAY {
                return Ok(None);
            }
            self.retire(writer)?;
            self.frame_size = size;
            self.resize_at = None;
            return Ok(Some(true));
        }
        Ok(Some(false))
    }

    // Returns whether this call wrote a new frame or entered Plain mode.
    fn draw(
        &mut self,
        size: Option<TerminalSize>,
        now: Instant,
        plain: &str,
        writer: &mut impl Write,
    ) -> io::Result<bool> {
        let Some(resized) = self.size_ready(size, now, writer)? else {
            return Ok(false);
        };
        let Some(view) = &self.view else {
            return Ok(false);
        };
        let lines = size.and_then(|size| {
            view.layout_at(
                size,
                self.color,
                self.storing_frame,
                self.clock.elapsed(now),
                self.clock.fresh(now),
            )
        });
        let Some(lines) = lines else {
            let text = if resized || self.mode != OutputMode::Plain {
                self.log.force(view, now)
            } else {
                plain.into()
            };
            self.clear_rows(writer)?;
            self.mode = OutputMode::Plain;
            if !text.is_empty() {
                writeln!(writer, "{text}")?;
                writer.flush()?;
            }
            return Ok(true);
        };
        let changed = resized || self.mode == OutputMode::Plain || lines != self.last_lines;
        self.mode = OutputMode::Dynamic;
        if !changed {
            return Ok(false);
        }
        self.clear_rows(writer)?;
        writer.write_all(lines.join("\n").as_bytes())?;
        writer.flush()?;
        self.rendered_lines = lines.len();
        self.last_lines = lines;
        self.frame_size = size;
        Ok(true)
    }

    pub(super) fn tick<W: Write>(&mut self, writer: &mut W) -> io::Result<()> {
        self.tick_at(self.size(), Instant::now(), writer)
    }

    fn tick_at(
        &mut self,
        size: Option<TerminalSize>,
        now: Instant,
        writer: &mut impl Write,
    ) -> io::Result<()> {
        if self.view.is_none() {
            return Ok(());
        }
        if self.draw(size, now, "", writer)?
            || self.resize_at.is_some()
            || self.mode == OutputMode::Plain
        {
            return Ok(());
        }
        if !self
            .view
            .as_ref()
            .is_some_and(|view| view.storing || view.waiting.is_some())
            || self.rendered_lines == 0
        {
            return Ok(());
        }
        self.storing_frame = (self.storing_frame + 1) % STORING_FRAMES.len();
        let view = self.view.as_ref().expect("active ticker has a view");
        let text = if view.storing {
            format!("{} storing", STORING_FRAMES[self.storing_frame])
        } else {
            view.layout_at(
                size.expect("dynamic mode has a size"),
                self.color,
                self.storing_frame,
                self.clock.elapsed(now),
                self.clock.fresh(now),
            )
            .expect("waiting layout fits dynamic mode")
            .remove(0)
        };
        write!(writer, "\r\x1b[2K{text}")?;
        self.last_lines = vec![text];
        writer.flush()
    }

    fn retire(&mut self, writer: &mut impl Write) -> io::Result<()> {
        if self.rendered_lines > 0 {
            writeln!(writer)?;
            writer.flush()?;
        }
        self.rendered_lines = 0;
        self.last_lines.clear();
        Ok(())
    }

    fn clear_rows(&mut self, writer: &mut impl Write) -> io::Result<()> {
        if self.rendered_lines == 0 {
            return Ok(());
        }
        writer.write_all(b"\r\x1b[2K")?;
        for _ in 1..self.rendered_lines {
            writer.write_all(b"\x1b[1A\r\x1b[2K")?;
        }
        self.rendered_lines = 0;
        self.last_lines.clear();
        writer.flush()
    }

    fn clear_at(&mut self, size: Option<TerminalSize>, writer: &mut impl Write) -> io::Result<()> {
        if self.frame_size != size || self.resize_at.is_some() {
            self.retire(writer)?;
        } else {
            self.clear_rows(writer)?;
        }
        self.view = None;
        self.resize_at = None;
        self.storing_frame = 0;
        Ok(())
    }

    pub(super) fn clear<W: Write>(&mut self, writer: &mut W) -> io::Result<()> {
        self.clear_at(self.size(), writer)
    }
}

#[cfg(test)]
#[path = "progress_tests.rs"]
mod tests;
