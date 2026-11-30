import hashlib

from tools.phase0.sdk_probe import (
    FileMetadata,
    Resolution,
    huggingface_repair,
    invalid_files,
)


def test_invalid_files_reports_size_and_checksum_failures(tmp_path) -> None:
    good = tmp_path / "good.bin"
    good.write_bytes(b"good")
    damaged = tmp_path / "damaged.bin"
    damaged.write_bytes(b"bad")
    missing_sha = hashlib.sha256(b"expected").hexdigest()
    resolution = Resolution(
        revision="commit",
        files=[
            FileMetadata("good.bin", 4, hashlib.sha256(b"good").hexdigest()),
            FileMetadata("damaged.bin", 8, missing_sha),
            FileMetadata("missing.bin", 1, None),
        ],
    )

    assert [item.path for item in invalid_files(tmp_path, resolution)] == [
        "damaged.bin",
        "missing.bin",
    ]


def test_huggingface_repair_forces_only_invalid_files(monkeypatch, tmp_path) -> None:
    calls = []

    def fake_hf_hub_download(**kwargs) -> str:
        calls.append(kwargs)
        return str(tmp_path / kwargs["filename"])

    monkeypatch.setattr("huggingface_hub.hf_hub_download", fake_hf_hub_download)
    files = [FileMetadata("weights/model.bin", 10, "sha")]

    huggingface_repair("owner/repo", "commit", tmp_path, files)

    assert calls == [
        {
            "repo_id": "owner/repo",
            "filename": "weights/model.bin",
            "revision": "commit",
            "local_dir": tmp_path,
            "force_download": True,
        }
    ]
