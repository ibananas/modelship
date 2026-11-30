from pathlib import Path

from modelship_worker.adapters.huggingface import track_huggingface_downloads
from modelship_worker.progress import ProgressTracker
from modelship_worker.protocol import ManifestFile


def manifest_file(path: str, size: int) -> ManifestFile:
    return ManifestFile(
        relative_path=path,
        size_bytes=size,
        checksum_kind="none",
        checksum_value=None,
    )


def test_tracker_distinguishes_cached_and_downloaded_files(tmp_path: Path) -> None:
    (tmp_path / "cached.json").write_bytes(b"{}")
    files = [manifest_file("cached.json", 2), manifest_file("weights.bin", 7)]
    tracker = ProgressTracker(tmp_path, files)

    tracker.start("weights.bin", total=7)
    tracker.advance("weights.bin", 7)
    (tmp_path / "weights.bin").write_bytes(b"payload")
    tracker.complete("weights.bin")
    tracker.finalize_success()

    snapshots = {item.relative_path: item for item in tracker.scan().files}
    assert snapshots["cached.json"].status == "cached"
    assert snapshots["weights.bin"].status == "completed"


def test_sdk_zero_initial_does_not_regress_resumed_partial_progress(tmp_path: Path) -> None:
    (tmp_path / "weights.bin").write_bytes(b"abc")
    tracker = ProgressTracker(tmp_path, [manifest_file("weights.bin", 7)])

    tracker.start("weights.bin", total=7, initial=0)

    snapshot = tracker.scan().files[0]
    assert snapshot.bytes_downloaded == 3
    assert snapshot.status == "downloading"


def test_huggingface_private_progress_is_restored_and_tracked(monkeypatch, tmp_path: Path) -> None:
    import huggingface_hub.file_download as file_download

    destination = tmp_path / "model.bin"
    incomplete = tmp_path / "model.bin.incomplete"
    tracker = ProgressTracker(tmp_path, [manifest_file("model.bin", 7)])
    original_progress_bar = file_download._get_progress_bar_context

    def fake_download(**kwargs):
        with file_download._get_progress_bar_context(
            desc="model.bin",
            log_level=20,
            total=7,
            initial=0,
        ) as progress:
            progress.update(3)
            progress.update(4)
        Path(kwargs["destination_path"]).write_bytes(b"payload")

    monkeypatch.setattr(file_download, "_download_to_tmp_and_move", fake_download)
    with track_huggingface_downloads(tracker):
        file_download._download_to_tmp_and_move(
            incomplete_path=incomplete,
            destination_path=destination,
            url_to_download="https://example.invalid/model.bin",
            proxies=None,
            headers={},
            expected_size=7,
            filename="model.bin",
            force_download=False,
            etag="etag",
            xet_file_data=None,
        )

    snapshot = tracker.scan().files[0]
    assert snapshot.status == "completed"
    assert snapshot.bytes_downloaded == 7
    assert file_download._download_to_tmp_and_move is fake_download
    assert file_download._get_progress_bar_context is original_progress_bar


def test_terminal_files_are_not_repeatedly_statted(monkeypatch, tmp_path: Path) -> None:
    payload = tmp_path / "cached.bin"
    payload.write_bytes(b"cached")
    tracker = ProgressTracker(tmp_path, [manifest_file("cached.bin", 6)])
    calls = 0
    regular_file_size = tracker._regular_file_size

    def counted(path: Path) -> int | None:
        nonlocal calls
        calls += 1
        return regular_file_size(path)

    monkeypatch.setattr(tracker, "_regular_file_size", counted)
    tracker.last_filesystem_scan = 0

    assert tracker.scan().files[0].status == "cached"
    assert calls == 0


def test_regular_file_size_uses_one_metadata_lookup(monkeypatch, tmp_path: Path) -> None:
    payload = tmp_path / "weights.bin"
    payload.write_bytes(b"payload")
    original_stat = Path.stat
    calls = 0

    def counted(path: Path, *args, **kwargs):
        nonlocal calls
        calls += 1
        return original_stat(path, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", counted)

    assert ProgressTracker._regular_file_size(payload) == 7
    assert calls == 1


def test_sdk_reported_active_file_skips_filesystem_fallback(monkeypatch, tmp_path: Path) -> None:
    tracker = ProgressTracker(tmp_path, [manifest_file("weights.bin", 7)])
    tracker.start("weights.bin", total=7)
    (tmp_path / "weights.bin").write_bytes(b"payload")
    calls = 0

    def counted(_path: Path) -> int | None:
        nonlocal calls
        calls += 1
        return 7

    monkeypatch.setattr(tracker, "_regular_file_size", counted)
    tracker.last_filesystem_scan = 0

    assert tracker.scan().files[0].status == "downloading"
    assert calls == 0


def test_unreported_file_is_reconciled_by_low_frequency_fallback(tmp_path: Path) -> None:
    tracker = ProgressTracker(tmp_path, [manifest_file("weights.bin", 7)])
    (tmp_path / "weights.bin").write_bytes(b"payload")
    tracker.last_filesystem_scan = 0

    snapshot = tracker.scan().files[0]

    assert snapshot.status == "completed"
    assert snapshot.bytes_downloaded == 7
