from pathlib import Path
from types import SimpleNamespace

import pytest

import modelship_worker.adapters.base as adapter_base
from modelship_worker.adapters.base import validate_manifest
from modelship_worker.adapters.huggingface import HuggingFaceAdapter
from modelship_worker.adapters.modelscope import ModelScopeAdapter
from modelship_worker.errors import AdapterError
from modelship_worker.progress import ProgressTracker
from modelship_worker.protocol import ManifestFile

PAYLOAD_SHA256 = "239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5"


def test_duplicate_manifest_path_is_rejected() -> None:
    item = ManifestFile(
        relative_path="config.json",
        size_bytes=2,
        checksum_kind="none",
        checksum_value=None,
    )
    with pytest.raises(AdapterError, match="duplicate"):
        validate_manifest([item, item])


def test_huggingface_resolve_and_download_use_immutable_revision(
    monkeypatch, tmp_path: Path
) -> None:
    class FakeApi:
        def model_info(self, repository, *, revision, files_metadata):
            assert repository == "owner/repo"
            assert revision == "main"
            assert files_metadata
            return SimpleNamespace(
                sha="immutable-hf",
                siblings=[
                    SimpleNamespace(
                        rfilename="model.bin",
                        size=7,
                        lfs={"sha256": PAYLOAD_SHA256},
                        blob_id="etag",
                    )
                ],
            )

    def fake_snapshot_download(**kwargs):
        assert kwargs["revision"] == "immutable-hf"
        destination = Path(kwargs["local_dir"])
        destination.mkdir(parents=True, exist_ok=True)
        (destination / "model.bin").write_bytes(b"payload")
        return str(destination)

    monkeypatch.setattr("huggingface_hub.HfApi", FakeApi)
    monkeypatch.setattr("huggingface_hub.snapshot_download", fake_snapshot_download)
    monkeypatch.setattr(
        adapter_base,
        "digest",
        lambda *_args, **_kwargs: pytest.fail("fresh download performed a hidden checksum pass"),
    )
    adapter = HuggingFaceAdapter()
    resolution = adapter.resolve("owner/repo", None)
    assert resolution.revision == "immutable-hf"
    assert resolution.total_bytes == 7
    assert (
        adapter.download("owner/repo", resolution.revision, tmp_path, resolution.files, resume=True)
        == tmp_path
    )


def test_modelscope_resolve_and_download_use_commit(monkeypatch, tmp_path: Path) -> None:
    class FakeResponse:
        status_code = 200
        headers = {}

        def raise_for_status(self):
            return None

        def json(self):
            return {"Code": 200, "Data": {"Commit": [{"Id": "immutable-ms"}]}}

    class FakeApi:
        def list_repo_files(self, repository, kind, *, revision, recursive):
            assert (repository, kind, revision, recursive) == (
                "owner/repo",
                "model",
                "immutable-ms",
                True,
            )
            return [
                SimpleNamespace(
                    path="config.json",
                    size=2,
                    sha256="44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
                    blob_id=None,
                    type="file",
                )
            ]

        def download_repo(
            self,
            repository,
            kind,
            *,
            revision,
            local_dir,
            progress_callbacks,
        ):
            assert (repository, kind, revision) == ("owner/repo", "model", "immutable-ms")
            destination = Path(local_dir)
            destination.mkdir(parents=True, exist_ok=True)
            callback = progress_callbacks[0]("config.json", 2)
            (destination / "config.json").write_text("{}")
            callback.update(2)
            callback.end()
            return destination

    monkeypatch.setattr("requests.get", lambda *args, **kwargs: FakeResponse())
    monkeypatch.setattr("modelscope_hub.HubApi", FakeApi)
    monkeypatch.setattr(
        adapter_base,
        "digest",
        lambda *_args, **_kwargs: pytest.fail("fresh download performed a hidden checksum pass"),
    )
    adapter = ModelScopeAdapter()
    resolution = adapter.resolve("owner/repo", "master")
    progress = ProgressTracker(tmp_path, resolution.files)
    assert resolution.revision == "immutable-ms"
    assert (
        adapter.download(
            "owner/repo",
            resolution.revision,
            tmp_path,
            resolution.files,
            resume=True,
            progress=progress,
        )
        == tmp_path
    )
    file_progress = progress.scan().files[0]
    assert file_progress.status == "completed"
    assert file_progress.bytes_downloaded == 2


def test_huggingface_repairs_corrupt_completed_resume_before_snapshot(
    monkeypatch, tmp_path: Path
) -> None:
    item = ManifestFile(
        relative_path="model.bin",
        size_bytes=7,
        checksum_kind="sha256",
        checksum_value=PAYLOAD_SHA256,
    )
    (tmp_path / "model.bin").write_bytes(b"corrupt")
    checksum_reads = 0
    original_digest = adapter_base.digest

    def counted_digest(*args, **kwargs):
        nonlocal checksum_reads
        checksum_reads += 1
        return original_digest(*args, **kwargs)

    repair_calls = []

    def fake_hf_hub_download(**kwargs):
        repair_calls.append(kwargs)
        (tmp_path / kwargs["filename"]).write_bytes(b"payload")
        return str(tmp_path / kwargs["filename"])

    def fake_snapshot_download(**kwargs):
        assert (tmp_path / "model.bin").read_bytes() == b"payload"
        return str(kwargs["local_dir"])

    monkeypatch.setattr(adapter_base, "digest", counted_digest)
    monkeypatch.setattr("huggingface_hub.hf_hub_download", fake_hf_hub_download)
    monkeypatch.setattr("huggingface_hub.snapshot_download", fake_snapshot_download)

    result = HuggingFaceAdapter().download(
        "owner/repo",
        "immutable-hf",
        tmp_path,
        [item],
        resume=True,
    )

    assert result == tmp_path
    assert checksum_reads == 1
    assert repair_calls == [
        {
            "repo_id": "owner/repo",
            "filename": "model.bin",
            "revision": "immutable-hf",
            "local_dir": tmp_path,
            "force_download": True,
        }
    ]


def test_modelscope_discards_corrupt_completed_resume_before_download(
    monkeypatch, tmp_path: Path
) -> None:
    item = ManifestFile(
        relative_path="config.json",
        size_bytes=2,
        checksum_kind="sha256",
        checksum_value="44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
    )
    target = tmp_path / "config.json"
    target.write_text("[]")
    checksum_reads = 0
    original_digest = adapter_base.digest

    def counted_digest(*args, **kwargs):
        nonlocal checksum_reads
        checksum_reads += 1
        return original_digest(*args, **kwargs)

    class FakeApi:
        def download_repo(
            self,
            repository,
            kind,
            *,
            revision,
            local_dir,
            progress_callbacks,
        ):
            assert (repository, kind, revision) == ("owner/repo", "model", "immutable-ms")
            assert not target.exists()
            target.write_text("{}")
            return local_dir

    monkeypatch.setattr(adapter_base, "digest", counted_digest)
    monkeypatch.setattr("modelscope_hub.HubApi", FakeApi)

    result = ModelScopeAdapter().download(
        "owner/repo",
        "immutable-ms",
        tmp_path,
        [item],
        resume=True,
    )

    assert result == tmp_path
    assert checksum_reads == 1
    assert target.read_text() == "{}"


def test_modelscope_repairs_swallowed_incomplete_download(monkeypatch, tmp_path: Path) -> None:
    item = ManifestFile(
        relative_path="vocab.json",
        size_bytes=7,
        checksum_kind="sha256",
        checksum_value=PAYLOAD_SHA256,
    )
    incomplete = tmp_path / "vocab.json.incomplete"
    incomplete.write_bytes(b"pay")
    repair_calls = []

    class FakeDownloader:
        def download_file(self, **kwargs):
            repair_calls.append(kwargs)
            callback = kwargs["progress_callbacks"][0]("vocab.json", 7)
            callback.update(incomplete.stat().st_size)
            with incomplete.open("ab") as stream:
                stream.write(b"load")
            callback.update(4)
            incomplete.replace(tmp_path / "vocab.json")
            callback.end()

    class FakeApi:
        def __init__(self):
            self.downloader = FakeDownloader()

        def download_repo(self, repository, kind, **kwargs):
            assert (repository, kind, kwargs["revision"]) == (
                "owner/repo",
                "model",
                "immutable-ms",
            )
            return kwargs["local_dir"]

    monkeypatch.setattr("modelscope_hub.HubApi", FakeApi)
    progress = ProgressTracker(tmp_path, [item])

    result = ModelScopeAdapter().download(
        "owner/repo",
        "immutable-ms",
        tmp_path,
        [item],
        resume=True,
        progress=progress,
    )

    assert result == tmp_path
    assert (tmp_path / "vocab.json").read_bytes() == b"payload"
    assert not incomplete.exists()
    assert len(repair_calls) == 1
    assert repair_calls[0]["file_path"] == "vocab.json"
    assert repair_calls[0]["file_size"] == 7
    assert repair_calls[0]["expected_sha256"] == PAYLOAD_SHA256
    file_progress = progress.scan().files[0]
    assert file_progress.status == "completed"
    assert file_progress.bytes_downloaded == 7


def test_modelscope_repairs_incomplete_created_during_fresh_download(
    monkeypatch, tmp_path: Path
) -> None:
    item = ManifestFile(
        relative_path="vocab.json",
        size_bytes=7,
        checksum_kind="sha256",
        checksum_value=PAYLOAD_SHA256,
    )
    incomplete = tmp_path / "vocab.json.incomplete"

    class FakeDownloader:
        def download_file(self, **kwargs):
            assert kwargs["file_path"] == "vocab.json"
            assert incomplete.read_bytes() == b"pay"
            with incomplete.open("ab") as stream:
                stream.write(b"load")
            incomplete.replace(tmp_path / "vocab.json")

    class FakeApi:
        def __init__(self):
            self.downloader = FakeDownloader()

        def download_repo(self, _repository, _kind, **kwargs):
            assert not incomplete.exists()
            assert not (tmp_path / "vocab.json").exists()
            incomplete.write_bytes(b"pay")
            return kwargs["local_dir"]

    monkeypatch.setattr("modelscope_hub.HubApi", FakeApi)

    result = ModelScopeAdapter().download(
        "owner/repo",
        "immutable-ms",
        tmp_path,
        [item],
        resume=False,
    )

    assert result == tmp_path
    assert (tmp_path / "vocab.json").read_bytes() == b"payload"
    assert not incomplete.exists()


def test_modelscope_propagates_incomplete_repair_failure(monkeypatch, tmp_path: Path) -> None:
    from urllib3.exceptions import MaxRetryError, ProtocolError

    item = ManifestFile(
        relative_path="vocab.json",
        size_bytes=7,
        checksum_kind="sha256",
        checksum_value=PAYLOAD_SHA256,
    )
    incomplete = tmp_path / "vocab.json.incomplete"
    incomplete.write_bytes(b"pay")

    class FakeDownloader:
        def download_file(self, **_kwargs):
            raise MaxRetryError(None, "/vocab.json", ProtocolError("connection interrupted"))

    class FakeApi:
        def __init__(self):
            self.downloader = FakeDownloader()

        def download_repo(self, _repository, _kind, **kwargs):
            return kwargs["local_dir"]

    monkeypatch.setattr("modelscope_hub.HubApi", FakeApi)

    with pytest.raises(AdapterError) as raised:
        ModelScopeAdapter().download(
            "owner/repo",
            "immutable-ms",
            tmp_path,
            [item],
            resume=True,
        )

    assert raised.value.code == "NETWORK_ERROR"
    assert raised.value.retryable
    assert incomplete.read_bytes() == b"pay"
    assert not (tmp_path / "vocab.json").exists()


def test_modelscope_only_discards_manifest_temporary_companions(
    monkeypatch, tmp_path: Path
) -> None:
    item = ManifestFile(
        relative_path="vocab.json",
        size_bytes=7,
        checksum_kind="sha256",
        checksum_value=PAYLOAD_SHA256,
    )
    (tmp_path / "vocab.json").write_bytes(b"payload")
    stale = tmp_path / "vocab.json.incomplete"
    stale.write_bytes(b"stale")
    unexpected = tmp_path / "unrelated.incomplete"
    unexpected.write_bytes(b"preserve")

    class FakeApi:
        def download_repo(self, _repository, _kind, **kwargs):
            return kwargs["local_dir"]

    monkeypatch.setattr("modelscope_hub.HubApi", FakeApi)

    result = ModelScopeAdapter().download(
        "owner/repo",
        "immutable-ms",
        tmp_path,
        [item],
        resume=True,
    )

    assert result == tmp_path
    assert not stale.exists()
    assert unexpected.read_bytes() == b"preserve"
