use super::*;
use crate::v1::runner::tests::{TASK_A, downloading_pull_event};

fn size(rows: u16, columns: u16) -> TerminalSize {
    TerminalSize { rows, columns }
}

#[test]
fn large_manifests_have_bounded_rows_and_stable_priority_slots() {
    let mut event = downloading_pull_event(TASK_A, &vec![FileStatus::Pending; 1000]);
    for file in &mut event.task.files[..10] {
        file.status = FileStatus::Downloading;
    }
    let first = ProgressView::project(&event.task, None);
    assert_eq!(first.files.len(), 5);
    let paths: Vec<_> = first.files.iter().map(|f| &f.relative_path).collect();
    event.task.files.reverse();
    event.task.progress.bytes_completed = 2;
    let second = ProgressView::project(&event.task, Some(&first));
    assert_eq!(
        paths,
        second
            .files
            .iter()
            .map(|f| &f.relative_path)
            .collect::<Vec<_>>()
    );
    event.task.files[999].status = FileStatus::Completed;
    event.task.files[980].status = FileStatus::Failed;
    event.task.files[979].status = FileStatus::Retrying;
    let third = ProgressView::project(&event.task, Some(&second));
    assert_eq!(third.files[0].status, FileStatus::Failed);
    assert_eq!(third.files[1].status, FileStatus::Retrying);
    assert!(
        third
            .files
            .iter()
            .all(|f| f.relative_path != "weights-0.bin")
    );
    for (rows, columns) in [(40, 160), (24, 120), (24, 80), (12, 60), (8, 40), (6, 40)] {
        let lines = third.layout(size(rows, columns), false, 0).unwrap();
        assert!(lines.len() <= usize::from((rows - 4).min(8)));
        assert!(
            lines
                .iter()
                .all(|line| measure_text_width(line) < usize::from(columns))
        );
    }
    let lines = first.layout(size(24, 120), false, 0).unwrap();
    assert_eq!(lines.len(), 8);
    assert!(lines[1].contains("1000 total"));
    assert!(lines.last().unwrap().contains("5 more files"));
}

#[test]
fn copying_uses_aggregate_metrics_not_pending_manifest() {
    let mut event = downloading_pull_event(TASK_A, &[FileStatus::Pending; 80]);
    event.task.kind = TaskKind::Import;
    event.task.status = TaskStatus::Copying;
    event.task.progress.bytes_completed = 280;
    event.task.progress.files_completed = 40;
    event.task.progress.current_file = Some("weights-40.bin".into());
    let view = ProgressView::project(&event.task, None);
    assert!(view.files.is_empty());
    let lines = view.layout(size(24, 120), false, 0).unwrap();
    assert_eq!(lines.len(), 3);
    assert!(lines[0].contains("50.0%"));
    assert_eq!(lines[1], "Files: 40/80 processed");
    assert_eq!(lines[2], "Current file: weights-40.bin");
    event.task.status = TaskStatus::Resolving;
    assert_eq!(
        ProgressView::project(&event.task, None).plain_lines(),
        vec!["Status: resolving"]
    );
}

#[test]
fn unknown_zero_and_inconsistent_totals_do_not_invent_percent_or_eta() {
    let mut event = downloading_pull_event(TASK_A, &[FileStatus::Downloading]);
    event.task.progress.percent = Some(100.0);
    event.task.progress.eta_seconds = Some(3);
    event.task.progress.bytes_completed = 9;
    for total in [None, Some(0), Some(7)] {
        event.task.progress.bytes_total = total;
        let text = ProgressView::project(&event.task, None)
            .plain_lines()
            .join("\n");
        assert!(!text.contains('%'), "{text}");
        assert!(!text.contains("00:00:03"), "{text}");
        assert!(text.contains("9 B"));
    }
}

#[test]
fn paths_are_bounded_safe_and_distinguishable() {
    let mut event = downloading_pull_event(TASK_A, &[FileStatus::Downloading; 5]);
    for (i, file) in event.task.files.iter_mut().enumerate() {
        file.relative_path = format!(
            "模型/{}-{i}-same-终点👩‍💻e\u{301}.bin\n\x1b[2J",
            "long/".repeat(80)
        );
    }
    let view = ProgressView::project(&event.task, None);
    for columns in [40, 60, 80, 120, 160] {
        let lines = view.layout(size(24, columns), false, 0).unwrap();
        assert!(
            lines
                .iter()
                .all(|line| measure_text_width(line) < usize::from(columns))
        );
        assert!(
            lines
                .iter()
                .all(|line| !line.contains(['\n', '\r', '\x1b']))
        );
        let files = &lines[2..];
        assert_eq!(
            files.iter().collect::<std::collections::HashSet<_>>().len(),
            files.len()
        );
    }
}

#[test]
fn plain_logs_throttle_normal_changes_and_report_new_anomalies() {
    let start = Instant::now();
    let mut event = downloading_pull_event(TASK_A, &[FileStatus::Downloading; 10]);
    event.task.progress.bytes_total = Some(1000);
    let mut log = PlainLog::default();
    let view = ProgressView::project(&event.task, None);
    assert!(!log.observe(&event.task, &view, start).is_empty());
    event.task.progress.bytes_completed = 49;
    let view = ProgressView::project(&event.task, None);
    assert!(
        log.observe(&event.task, &view, start + Duration::from_secs(1))
            .is_empty()
    );
    event.task.progress.bytes_completed = 50;
    let view = ProgressView::project(&event.task, None);
    assert!(
        !log.observe(&event.task, &view, start + Duration::from_secs(2))
            .is_empty()
    );
    assert!(
        log.observe(&event.task, &view, start + Duration::from_secs(20))
            .is_empty()
    );
    event.task.progress.current_file = Some("changed.bin".into());
    let view = ProgressView::project(&event.task, None);
    assert!(
        !log.observe(&event.task, &view, start + Duration::from_secs(20))
            .is_empty()
    );
    for file in &mut event.task.files {
        file.status = FileStatus::Retrying;
    }
    let view = ProgressView::project(&event.task, None);
    let output = log.observe(&event.task, &view, start + Duration::from_secs(21));
    assert_eq!(output.matches("Retrying file:").count(), 3);
    assert!(output.contains("7 more affected files"));
    assert!(
        log.observe(&event.task, &view, start + Duration::from_secs(22))
            .is_empty()
    );
    event.task.progress.bytes_completed = 0;
    let view = ProgressView::project(&event.task, None);
    assert!(
        !log.observe(&event.task, &view, start + Duration::from_secs(23))
            .is_empty()
    );
}

#[test]
fn resize_retires_once_without_erasing_history_and_ticks_are_quiet() {
    let start = Instant::now();
    let mut renderer = TtyRenderer::default();
    let event = downloading_pull_event(TASK_A, &[FileStatus::Downloading; 80]);
    let mut bytes = b"sentinel\n".to_vec();
    renderer
        .render_at(
            &event,
            &DisplayIds::default(),
            false,
            true,
            Some(size(24, 120)),
            start,
            &mut bytes,
        )
        .unwrap();
    let initial = bytes.len();
    for i in 1..1001 {
        renderer
            .tick_at(
                Some(size(24, 120)),
                start + Duration::from_millis(i * 100),
                &mut bytes,
            )
            .unwrap();
    }
    assert_eq!(initial, bytes.len());
    renderer
        .tick_at(
            Some(size(8, 40)),
            start + Duration::from_secs(101),
            &mut bytes,
        )
        .unwrap();
    renderer
        .tick_at(
            Some(size(12, 60)),
            start + Duration::from_millis(101_100),
            &mut bytes,
        )
        .unwrap();
    assert_eq!(initial, bytes.len());
    renderer
        .tick_at(
            Some(size(12, 60)),
            start + Duration::from_millis(101_400),
            &mut bytes,
        )
        .unwrap();
    let changed = String::from_utf8_lossy(&bytes[initial..]);
    assert!(changed.starts_with('\n'));
    assert!(!changed.contains("\x1b[1A"));
    assert!(changed.lines().count() <= 9);
    let after = bytes.len();
    renderer
        .tick_at(
            Some(size(12, 60)),
            start + Duration::from_secs(102),
            &mut bytes,
        )
        .unwrap();
    assert_eq!(after, bytes.len());
}

#[test]
fn terminal_failure_diagnostics_are_bounded_and_complete() {
    let mut event = downloading_pull_event(TASK_A, &[FileStatus::Failed; 10]);
    event.task.status = TaskStatus::Failed;
    let text = terminal_text(&event.task, false, false);
    assert!(text.starts_with("✗ Failed: Task failed:"));
    assert_eq!(text.matches("Failed file:").count(), 3);
    assert!(text.contains("7 more affected files"));
    assert!(text.contains(&format!("Details: modelship show --task-id {TASK_A}")));
}

#[test]
fn manifest_boundaries_pending_cached_and_other_are_honest() {
    for count in [0, 1, 5, 6, 80, 1000] {
        let event = downloading_pull_event(TASK_A, &vec![FileStatus::Pending; count]);
        let view = ProgressView::project(&event.task, None);
        assert!(view.files.is_empty());
        assert_eq!(view.counts.pending, count);
        assert_eq!(view.layout(size(24, 120), false, 0).unwrap().len(), 2);
    }
    let mut event = downloading_pull_event(TASK_A, &[FileStatus::Cached; 6]);
    assert!(ProgressView::project(&event.task, None).storing);
    event.task.files[0].status = FileStatus::Copying;
    event.task.files[1].status = FileStatus::Verifying;
    let view = ProgressView::project(&event.task, None);
    assert!(!view.storing);
    assert_eq!(view.counts.total(), 6);
    assert!(view.plain_lines().join("\n").contains("2 other"));
    event.task.files.clear();
    event.task.progress.files_total = None;
    let view = ProgressView::project(&event.task, None);
    assert_eq!(view.plain_lines()[1], "Files: ?");
}

#[test]
fn verification_zero_bytes_finalizing_and_task_lifecycle() {
    let start = Instant::now();
    let mut event = downloading_pull_event(TASK_A, &[FileStatus::Pending; 5]);
    event.task.status = TaskStatus::Verifying;
    event.task.progress.bytes_completed = 0;
    event.task.progress.bytes_total = Some(0);
    event.task.progress.files_completed = 2;
    event.task.progress.percent = Some(40.0);
    let view = ProgressView::project(&event.task, None);
    assert_eq!(view.percent(), Some(40.0));
    assert!(view.plain_lines()[0].contains("40.0%"));
    let mut log = PlainLog::default();
    log.observe(&event.task, &view, start);
    event.task.progress.percent = Some(100.0);
    let view = ProgressView::project(&event.task, None);
    assert!(
        log.observe(&event.task, &view, start)
            .contains("finalizing")
    );
    let mut tty = TtyRenderer::for_test();
    let mut plain = PlainRenderer::default();
    let mut bytes = Vec::new();
    let ids = DisplayIds::default();
    tty.render(&event, &ids, false, true, &mut bytes).unwrap();
    plain.render(&event, &ids, false, true);
    event.task.status = TaskStatus::Completed;
    tty.render(&event, &ids, false, true, &mut bytes).unwrap();
    assert!(plain.render(&event, &ids, false, true).contains("verified"));
    let before = bytes.len();
    tty.render(&event, &ids, false, true, &mut bytes).unwrap();
    tty.tick(&mut bytes).unwrap();
    assert_eq!(before, bytes.len());
    assert!(tty.view.is_none());
    assert!(plain.render(&event, &ids, false, true).is_empty());
    // A different task must not inherit verification or its predecessor's slots.
    event.task.task_id = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAY".parse().unwrap();
    event.task.status = TaskStatus::Downloading;
    tty.render(&event, &ids, false, true, &mut bytes).unwrap();
    assert!(!tty.verification_seen);
    assert!(String::from_utf8_lossy(&bytes[before..]).contains("Task:"));
}

#[test]
fn fallback_recovers_and_resize_cleanup_never_moves_over_history() {
    let start = Instant::now();
    let event = downloading_pull_event(TASK_A, &[FileStatus::Downloading; 80]);
    for fallback in [None, Some(size(5, 20)), Some(size(24, 39))] {
        let mut tty = TtyRenderer::default();
        let mut bytes = Vec::new();
        tty.render_at(
            &event,
            &DisplayIds::default(),
            false,
            true,
            fallback,
            start,
            &mut bytes,
        )
        .unwrap();
        assert!(!bytes.contains(&0x1b));
        tty.tick_at(Some(size(24, 120)), start, &mut bytes).unwrap();
        tty.tick_at(Some(size(24, 120)), start + RESIZE_DELAY, &mut bytes)
            .unwrap();
        assert!(tty.rendered_lines <= 8 && tty.rendered_lines > 0);
        let before = bytes.len();
        // Ctrl+C/error cleanup immediately after a resize is safe before debounce too.
        tty.clear_at(Some(size(6, 40)), &mut bytes).unwrap();
        assert_eq!(&bytes[before..], b"\n");
        let after = bytes.len();
        tty.tick_at(
            Some(size(6, 40)),
            start + Duration::from_secs(1),
            &mut bytes,
        )
        .unwrap();
        assert_eq!(after, bytes.len());
    }
}

#[test]
fn recurring_anomalies_unknown_progress_and_totals_reset_log_immediately() {
    let start = Instant::now();
    let mut event = downloading_pull_event(TASK_A, &[FileStatus::Retrying; 6]);
    event.task.progress.bytes_total = None;
    let mut log = PlainLog::default();
    let view = ProgressView::project(&event.task, None);
    assert!(
        log.observe(&event.task, &view, start)
            .contains("6 entered retrying")
    );
    event.task.files[0].status = FileStatus::Downloading;
    let view = ProgressView::project(&event.task, None);
    assert!(log.observe(&event.task, &view, start).is_empty());
    event.task.files[0].status = FileStatus::Retrying;
    let view = ProgressView::project(&event.task, None);
    assert!(
        log.observe(&event.task, &view, start)
            .contains("1 entered retrying")
    );
    event.task.progress.bytes_completed += 1;
    let view = ProgressView::project(&event.task, None);
    assert!(
        log.observe(&event.task, &view, start + Duration::from_secs(9))
            .is_empty()
    );
    event.task.progress.bytes_completed += 1;
    let view = ProgressView::project(&event.task, None);
    assert!(
        !log.observe(&event.task, &view, start + LOG_INTERVAL)
            .is_empty()
    );
    event.task.progress.bytes_total = Some(100);
    let view = ProgressView::project(&event.task, None);
    assert!(
        !log.observe(&event.task, &view, start + LOG_INTERVAL)
            .is_empty()
    );
}

#[test]
fn spinner_resize_and_immediate_failure_preserve_history_and_stop_ticks() {
    let now = Instant::now();
    let mut event = downloading_pull_event(TASK_A, &[FileStatus::Cached; 6]);
    let mut tty = TtyRenderer::default();
    let ids = DisplayIds::default();
    let mut bytes = Vec::new();
    tty.render_at(
        &event,
        &ids,
        false,
        true,
        Some(size(24, 120)),
        now,
        &mut bytes,
    )
    .unwrap();
    let before = bytes.len();
    tty.render_at(
        &event,
        &ids,
        false,
        true,
        Some(size(24, 120)),
        now,
        &mut bytes,
    )
    .unwrap();
    assert_eq!(bytes.len(), before);
    tty.tick_at(Some(size(6, 40)), now, &mut bytes).unwrap();
    tty.tick_at(Some(size(6, 40)), now + RESIZE_DELAY, &mut bytes)
        .unwrap();
    let resized = String::from_utf8_lossy(&bytes[before..]);
    assert!(resized.starts_with("\n⠋ storing"));
    assert!(!resized.contains("\x1b[1A"));
    tty.tick_at(Some(size(6, 40)), now + Duration::from_secs(1), &mut bytes)
        .unwrap();
    assert!(String::from_utf8_lossy(&bytes).ends_with("⠙ storing"));
    let before = bytes.len();
    event.task.status = TaskStatus::Failed;
    tty.render_at(
        &event,
        &ids,
        false,
        true,
        Some(size(24, 80)),
        now,
        &mut bytes,
    )
    .unwrap();
    assert!(!String::from_utf8_lossy(&bytes[before..]).contains("\x1b[1A"));
    let before = bytes.len();
    tty.tick_at(Some(size(24, 80)), now + Duration::from_secs(2), &mut bytes)
        .unwrap();
    assert_eq!(bytes.len(), before);
}

#[test]
fn short_safetensor_names_use_compact_columns_independent_of_terminal_width() {
    let mut event = downloading_pull_event(TASK_A, &[FileStatus::Downloading; 2]);
    for (file, (path, bytes)) in event.task.files.iter_mut().zip([
        ("layers-18.safetensors", 994),
        ("layers-19.safetensors", 552),
    ]) {
        file.relative_path = path.into();
        file.bytes_total = Some(1000);
        file.bytes_completed = bytes;
    }
    let view = ProgressView::project(&event.task, None);
    for columns in [80, 120, 160] {
        let lines = view.layout(size(24, columns), false, 0).unwrap();
        assert_eq!(
            lines[2],
            "downloading layers-18.safetensors   99.4%  994 B/1000 B"
        );
        assert_eq!(
            lines[3],
            "downloading layers-19.safetensors   55.2%  552 B/1000 B"
        );
    }
}

#[test]
fn only_visible_paths_determine_width_and_numeric_updates_keep_columns_stable() {
    let mut event = downloading_pull_event(TASK_A, &[FileStatus::Downloading; 6]);
    for (index, file) in event.task.files.iter_mut().enumerate() {
        file.relative_path = format!("{index}.bin");
        file.bytes_total = Some(1000);
        file.bytes_completed = 99;
    }
    event.task.files[5].relative_path = format!("z/{}.safetensors", "long".repeat(40));
    let first = ProgressView::project(&event.task, None);
    let lines = first.layout(size(24, 120), false, 0).unwrap();
    assert_eq!(lines[2], "downloading 0.bin    9.9%  99 B/1000 B");
    let percent_column = lines[2].find('%').unwrap();
    event.task.files[0].bytes_completed = 1000;
    event.task.progress.speed_bytes_per_second = Some(1234);
    let next = ProgressView::project(&event.task, Some(&first));
    let updated = next.layout(size(24, 120), false, 0).unwrap();
    assert_eq!(updated[2].find('%'), Some(percent_column));
    assert!(updated[2].contains("0.bin  100.0%"));

    // The hidden long file may change columns only after it gets a visible slot.
    event.task.files[4].status = FileStatus::Completed;
    let expanded = ProgressView::project(&event.task, Some(&next));
    let wide = expanded.layout(size(24, 120), false, 0).unwrap();
    assert!(wide[2].find('%').unwrap() > percent_column);
    event.task.files[5].status = FileStatus::Completed;
    let compact = ProgressView::project(&event.task, Some(&expanded));
    assert_eq!(
        compact.layout(size(24, 120), false, 0).unwrap()[2].find('%'),
        Some(percent_column)
    );
}

#[test]
fn compact_columns_align_unicode_and_keep_narrow_or_unknown_metrics_bounded() {
    let mut event = downloading_pull_event(TASK_A, &[FileStatus::Downloading; 2]);
    event.task.files[0].relative_path = "a-模型.bin".into();
    event.task.files[1].relative_path = "b.bin".into();
    let view = ProgressView::project(&event.task, None);
    let lines = view.layout(size(24, 120), false, 0).unwrap();
    let columns: Vec<_> = lines[2..]
        .iter()
        .map(|line| measure_text_width(&line[..line.find('%').unwrap()]))
        .collect();
    assert_eq!(columns[0], columns[1]);
    for terminal in [size(24, 160), size(8, 40), size(12, 60), size(24, 120)] {
        let lines = view.layout(terminal, false, 0).unwrap();
        assert!(lines.len() <= usize::from((terminal.rows - 4).min(8)));
        assert!(
            lines
                .iter()
                .all(|line| measure_text_width(line) < usize::from(terminal.columns))
        );
    }
    event.task.files[0].bytes_total = None;
    let view = ProgressView::project(&event.task, None);
    let lines = view.layout(size(24, 120), false, 0).unwrap();
    assert!(lines[2].starts_with("downloading a-模型.bin  "));
    assert!(!lines[2].contains('%'));
}

fn uploading_push_event() -> TaskEventData {
    let mut event = downloading_pull_event(TASK_A, &[FileStatus::Uploading; 80]);
    event.task.kind = TaskKind::Push;
    event.task.status = TaskStatus::Uploading;
    event.task.progress.current_file = Some(event.task.files[12].relative_path.clone());
    event.task.progress.files_completed = 9;
    event.task.progress.files_total = Some(400);
    event.task.files_page_complete = false;
    event.task.files_next_cursor = Some("next-page".into());
    event
}

#[test]
fn push_uses_global_ack_counts_and_only_the_current_upload() {
    let mut event = uploading_push_event();
    let current = event.task.progress.current_file.clone().unwrap();
    let view = ProgressView::project(&event.task, None);
    assert_eq!(view.files.len(), 1);
    assert_eq!(view.files[0].relative_path, current);
    let lines = view.layout(size(24, 160), false, 0).unwrap();
    assert!(lines[0].starts_with("uploading"));
    assert_eq!(lines[1], "Files: 9/400 confirmed");
    assert!(lines[2].contains(&current));
    assert!(lines.last().unwrap().contains("modelship show --task-id"));
    assert!(!lines.join("\n").contains("80 total"));

    event.task.progress.current_file = Some("outside/当前文件.bin\n\x1b[2J".into());
    let view = ProgressView::project(&event.task, Some(&view));
    let lines = view.layout(size(24, 120), false, 0).unwrap();
    assert!(lines[2].starts_with("uploading"));
    assert!(lines[2].contains("当前文件.bin\\n\\u{1b}"));
    assert!(!lines[2].contains('%'));
    assert!(!lines[2].contains(" B"));
    assert_eq!(view.files.len(), 0);
}

#[test]
fn push_anomalies_pagination_and_terminal_sizes_stay_bounded() {
    let mut event = uploading_push_event();
    for file in &mut event.task.files[..9] {
        file.status = FileStatus::Retrying;
    }
    event.task.files[8].status = FileStatus::Failed;
    let first = ProgressView::project(&event.task, None);
    assert_eq!(first.files[0].status, FileStatus::Failed);
    assert_eq!(first.files.len(), 5);
    event.task.files.reverse();
    let next = ProgressView::project(&event.task, Some(&first));
    assert_eq!(first.files, next.files);
    for (rows, columns) in [(40, 160), (24, 120), (24, 80), (12, 60), (8, 40), (6, 40)] {
        let lines = next.layout(size(rows, columns), false, 0).unwrap();
        assert!(lines.len() <= usize::from((rows - 4).min(8)));
        assert!(
            lines
                .iter()
                .all(|line| measure_text_width(line) < usize::from(columns))
        );
        assert_eq!(lines[1], "Files: 9/400 confirmed");
    }
    let text = next.layout(size(24, 160), false, 0).unwrap().join("\n");
    assert!(text.contains("this page"));
    assert!(!text.contains("80 active"));
}

#[test]
fn push_waiting_is_not_upload_percent_and_animates_without_events() {
    use modelship_core::v1::contract::RemoteCommitStatus;
    let start = Instant::now();
    let mut event = uploading_push_event();
    let mut renderer = TtyRenderer::default();
    let mut output = Vec::new();
    for status in [TaskStatus::Resolving, TaskStatus::Committing] {
        event.task.status = status;
        renderer
            .render_at(
                &event,
                &DisplayIds::default(),
                false,
                false,
                Some(size(24, 120)),
                start,
                &mut output,
            )
            .unwrap();
        let text = String::from_utf8(output.clone()).unwrap();
        assert!(text.contains(if status == TaskStatus::Resolving {
            "preparing export"
        } else {
            "waiting for receiver verification and commit"
        }));
        output.clear();
        for i in 1..=12 {
            renderer
                .tick_at(
                    Some(size(24, 120)),
                    start + Duration::from_millis(i * 100),
                    &mut output,
                )
                .unwrap();
        }
        let text = String::from_utf8(output.clone()).unwrap();
        assert!(text.contains("00:00:01"));
        assert!(text.contains('⠙') && text.contains('⠹'));
        assert!(!text.contains('%') && !text.contains("ETA") && !text.contains("/s"));
        renderer.clear_at(Some(size(24, 120)), &mut output).unwrap();
        output.clear();
    }
    event.task.status = TaskStatus::Uploading;
    event.task.remote_commit_status = Some(RemoteCommitStatus::Pending);
    let lines = ProgressView::project(&event.task, None).plain_lines();
    assert_eq!(
        lines,
        ["Status: committing; waiting for receiver verification and commit"]
    );
}

#[test]
fn push_stale_metrics_expire_and_reset_without_mutating_machine_data() {
    let start = Instant::now();
    let mut event = uploading_push_event();
    event.task.progress.bytes_total = Some(1000);
    event.task.progress.bytes_completed = 100;
    event.task.progress.speed_bytes_per_second = Some(100);
    event.task.progress.eta_seconds = Some(9);
    let mut renderer = TtyRenderer::default();
    let mut output = Vec::new();
    renderer
        .render_at(
            &event,
            &DisplayIds::default(),
            false,
            false,
            Some(size(24, 160)),
            start,
            &mut output,
        )
        .unwrap();
    assert!(String::from_utf8_lossy(&output).contains("100 B/s"));
    output.clear();
    renderer
        .tick_at(
            Some(size(24, 160)),
            start + Duration::from_secs(10),
            &mut output,
        )
        .unwrap();
    let text = String::from_utf8_lossy(&output);
    assert!(!text.contains("100 B/s") && !text.contains("00:00:09"));
    assert_eq!(event.task.progress.speed_bytes_per_second, Some(100));
    output.clear();
    event.task.progress.bytes_completed = 200;
    renderer
        .render_at(
            &event,
            &DisplayIds::default(),
            false,
            false,
            Some(size(24, 160)),
            start + Duration::from_secs(11),
            &mut output,
        )
        .unwrap();
    assert!(String::from_utf8_lossy(&output).contains("100 B/s"));
    for total in [None, Some(0), Some(7)] {
        event.task.progress.bytes_total = total;
        let text = ProgressView::project(&event.task, None)
            .plain_lines()
            .join("\n");
        assert!(!text.contains('%') && !text.contains("00:00:09"));
    }
}

#[test]
fn push_plain_throttles_and_has_no_wait_heartbeat() {
    let start = Instant::now();
    let mut event = uploading_push_event();
    event.task.progress.bytes_total = Some(1000);
    event.task.progress.bytes_completed = 0;
    let mut log = PlainLog::default();
    for (seconds, bytes, expected) in [
        (0, 0, true),
        (1, 49, false),
        (2, 50, true),
        (12, 50, false),
        (13, 51, true),
    ] {
        event.task.progress.bytes_completed = bytes;
        let view = ProgressView::project(&event.task, None);
        let text = log.observe(&event.task, &view, start + Duration::from_secs(seconds));
        assert_eq!(!text.is_empty(), expected);
        if expected {
            assert!(text.contains("Files: 9/400 confirmed"));
        }
    }
    event.task.status = TaskStatus::Committing;
    let view = ProgressView::project(&event.task, None);
    assert!(
        log.observe(&event.task, &view, start + Duration::from_secs(14))
            .contains("waiting for receiver")
    );
    assert!(
        log.observe(&event.task, &view, start + Duration::from_secs(40))
            .is_empty()
    );
}

#[test]
fn pending_commit_response_logs_immediately_and_wait_resize_cleans_safely() {
    use modelship_core::v1::contract::RemoteCommitStatus;
    let now = Instant::now();
    let mut event = uploading_push_event();
    let mut log = PlainLog::default();
    let view = ProgressView::project(&event.task, None);
    log.observe(&event.task, &view, now);
    event.task.remote_commit_status = Some(RemoteCommitStatus::Pending);
    let view = ProgressView::project(&event.task, Some(&view));
    assert!(
        log.observe(&event.task, &view, now)
            .contains("waiting for receiver")
    );
    let mut tty = TtyRenderer::default();
    let mut bytes = Vec::new();
    let ids = DisplayIds::default();
    tty.render_at(
        &event,
        &ids,
        false,
        true,
        Some(size(24, 120)),
        now,
        &mut bytes,
    )
    .unwrap();
    let before = bytes.len();
    tty.tick_at(Some(size(8, 40)), now, &mut bytes).unwrap();
    tty.tick_at(Some(size(8, 40)), now + RESIZE_DELAY, &mut bytes)
        .unwrap();
    let resized = String::from_utf8_lossy(&bytes[before..]);
    assert!(resized.starts_with('\n'));
    assert!(!resized.contains("\x1b[1A"));
    // Detached/canceled/failed observations must all stop the local wait ticker.
    tty.clear_at(Some(size(8, 40)), &mut bytes).unwrap();
    let cleared = bytes.len();
    tty.tick_at(Some(size(8, 40)), now + Duration::from_secs(20), &mut bytes)
        .unwrap();
    assert_eq!(cleared, bytes.len());
    for status in [
        TaskStatus::Failed,
        TaskStatus::Canceled,
        TaskStatus::Completed,
    ] {
        let mut tty = TtyRenderer::default();
        event.task.status = TaskStatus::Committing;
        tty.render_at(
            &event,
            &ids,
            false,
            false,
            Some(size(24, 120)),
            now,
            &mut bytes,
        )
        .unwrap();
        event.task.status = status;
        tty.render_at(
            &event,
            &ids,
            false,
            false,
            Some(size(24, 120)),
            now,
            &mut bytes,
        )
        .unwrap();
        let ended = bytes.len();
        tty.tick_at(
            Some(size(24, 120)),
            now + Duration::from_secs(20),
            &mut bytes,
        )
        .unwrap();
        assert_eq!(ended, bytes.len());
    }
}

#[test]
fn push_paged_hidden_count_excludes_an_out_of_page_current_path() {
    let mut event = uploading_push_event();
    event.task.progress.current_file = Some("outside-current.bin".into());
    for file in &mut event.task.files[..9] {
        file.status = FileStatus::Retrying;
    }
    let view = ProgressView::project(&event.task, None);
    let lines = view.layout(size(24, 160), false, 0).unwrap();
    assert!(lines.last().unwrap().contains("4 more on this page"));
    event.task.files.clear();
    let view = ProgressView::project(&event.task, None);
    let lines = view.layout(size(7, 40), false, 0).unwrap();
    assert_eq!(lines.len(), 3);
    assert!(lines[2].contains("outside-current.bin"));
}
