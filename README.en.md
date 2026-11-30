# ModelShip

ModelShip is a lightweight model download and local management tool for Linux AI infrastructure.
V0.4.7 downloads models from ModelScope and Hugging Face, imports existing local model directories,
unregisters models, cleans staging for failed or canceled tasks, and can run an HTTPS service for
multi-node login, logout, peer/endpoint management, remote catalog queries, verified remote pulls,
and push/receive with durable commit receipts. A SQLite registry records model state, persistent
node identity, and isolated sessions.

[简体中文](README.md)

## Installation

Download the package for your architecture and its matching `SHA256SUMS` from this
repository's [Releases](https://github.com/ibananas/modelship/releases) page, then verify and install it as shown below. GitHub's
automatically generated Source code archives do not contain prebuilt programs.

V0.4.7 release packages support 64-bit glibc-based Linux on x86_64 and aarch64. Each architecture-specific package embeds a checksum-verified Python 3.10 runtime and every locked wheel. Installation requires no host Python and never contacts PyPI. The installer verifies the package manifest, architecture, and minimum glibc version before writing to its private installation directory.

```bash
sha256sum -c SHA256SUMS
PACKAGE=modelship-0.4.7-linux-$(uname -m)
tar -xzf "$PACKAGE.tar.gz"
cd "$PACKAGE"
./install.sh
```

The default prefix is `~/.local`. To choose another prefix:

```bash
./install.sh --prefix /opt/modelship
```

If the installation bin directory is not already in `PATH`, the installer detects the login shell and updates its user profile so new terminals can run `modelship` directly. Pass `--no-path-update` to disable this behavior.

See [Installation](docs/installation.md) for prerequisites, reinstallation, and uninstall behavior.

The current version uses a first-use baseline: an empty home creates the current Registry directly. Only the
current configuration and IPC v8 are accepted; previous development data and configurations
are not migrated. Current models, tasks, resume state, receipts, identity and sessions survive
restart, same-version reinstallation and backup/restore. Mismatched databases are rejected
without modification. Machine output uses output v2 and `model_list` schema v3.

## Quick start

```bash
modelship config --storage /models
modelship config --sources modelscope,huggingface
modelship config --pull-concurrency 5
modelship pull Qwen/Qwen3.6-27B
modelship list
```

Successful peer login appends it to the default `sources` list. Repeated login deduplicates; logout removes it.
Use `modelship config --sources gpu-19,modelscope,huggingface` to change pull priority.
Sources bind to node IDs and survive alias changes. Only missing models or revisions allow the next source;
an explicit `--remote` selects one service. `config --reset sources` restores the two Hubs. Push requires a destination.
Configuration JSON uses schema v3 with full peer node IDs; see [configuration JSON](docs/commands.md#json-配置输出).

`pull` always creates a daemon-owned background task. By default, the CLI stays attached and displays progress. `Ctrl+C` only detaches the display; the download continues. Cancellation is explicit:

One daemon runs up to five pull tasks concurrently by default. Adjust this with
`modelship config --pull-concurrency <COUNT>`. ModelShip does not add per-task bandwidth limits or
override file concurrency inside the source SDK. Import tasks have no daemon-level concurrency
limit and are not queued merely because all pull slots are occupied.

```bash
modelship task <QUERY> --cancel
```

Return immediately after task creation and reconnect later:

```bash
modelship pull Qwen/Qwen3.6-27B --background
modelship task <QUERY> --watch
```

Downloads show aggregate bytes, speed, and ETA with at most five active or affected files in an eight-line dynamic area. Pending, completed, and cached files are counted in the summary. File names use compact columns based on visible paths, with stable widths during numeric updates. Smaller terminals show fewer details and shorten long paths. The same display serves `task --watch`, `task --retry`, and `import --copy`; copying reports aggregate progress and the current file. A single animated `⠋ storing` line precedes verification, followed by one final summary. Plain logs report new progress after at least five percentage points or ten seconds, with immediate anomaly reports.

Choose a source, storage root, or revision for one pull:

```bash
modelship pull Qwen/Qwen3.6-27B --remote modelscope
modelship pull Qwen/Qwen3.6-27B --remote huggingface
modelship pull Qwen/Qwen3.6-27B --to ./my-models
modelship pull Qwen/Qwen3.6-27B@main
```

`--remote` identifies the service for this operation: pull downloads from it and push sends to it.
For pull, the exact lowercase names `modelscope` and `huggingface` select the corresponding Hub,
using existing SDK/token credentials without ModelShip login. An explicit source never falls back.
Existing source prefixes such as `huggingface:Qwen/Qwen3.6-27B` remain supported, but cannot be
combined with an explicit Hub `--remote`, even for the same source. Without a source selection,
ModelShip follows the configured source order; authentication, license, integrity, and local disk
failures do not silently switch sources.

## Import Existing Models

Register an already downloaded model in place, or discover model roots recursively:

```bash
modelship import /model_path/Qwen/Qwen3.6-27B
modelship import /model_path/Qwen --recursive
modelship import /model_path/Qwen/Qwen3.6-27B --background
```

The model name defaults to the directory name and the source is `local`. `--name` accepts visible UTF-8 without whitespace, control characters, or default-ignorable characters, including `/`, `@`, `:`, Chinese text, and visible emoji. Import first creates a durable background task; the CLI follows it by default, while `--background` returns as soon as the task is persisted. During verification the revision is `calculating`. The completed `REVISION` is a 40-character commit ID derived from the full content SHA-256; `modelship show` and JSON retain the complete 64-character digest. Daemon restarts resume unfinished imports. Copy imports publish to `<storage-root>/local/<64-character-content-digest>/`; names never enter the path, and different names can share identical content in one storage root. Updating changed in-place content requires `--replace`. Symbolic links, special files, and files changed during scanning are rejected.

Pull and import tasks use the same aggregate `verifying` display with verified bytes, file counts, and the current file. The percentage is byte-based; `verifying (finalizing)` indicates that file reads have finished and the Registry commit is in progress.

## Query and recovery

```bash
modelship list [MODEL-or-MODEL-ID]
modelship list --name Qwen/Qwen3.6-27B --source local
modelship list --state pending
modelship list --state missing
modelship list --state all
modelship show <MODEL-or-MODEL-ID-or-TASK-ID>
modelship show --name Qwen/Qwen3.6-27B --source huggingface
modelship show --model-id <MODEL-ID-OR-SHORT-ID>
modelship show --task-id <TASK-ID-OR-SHORT-ID>
modelship remove <MODEL-or-MODEL-ID> --yes
modelship task
modelship task <QUERY> --retry
modelship task <QUERY> --retry --fresh
modelship task --task-id <TASK-ID-OR-SHORT-ID> --retry
modelship task --task-id <TASK-ID-OR-SHORT-ID> --delete --dry-run --yes
modelship task --task-id <TASK-ID-OR-SHORT-ID> --delete --yes
```

A normal ModelScope retry resumes SDK `.incomplete` files, while `--fresh` first discards the old
staging directory and downloads again. Both paths enter verification only after every manifest
target has been materialized completely.

`modelship list` uses `STATE` only for model availability: `ready` means a usable snapshot exists,
`pending` means no usable snapshot exists while an acquisition task is still running, and
`missing` means the latest acquisition failed or was canceled. Use `modelship task`,
`modelship task <QUERY> --watch`, or
`modelship show --task-id <FULL-TASK-ID>` for the exact task state.

A remote `MODEL` means `[modelscope:|huggingface:]namespace/repository[@revision]`. A positional QUERY or TARGET simultaneously runs Unicode NFKC-casefolded name containment, remote-reference, model-ID, and task-ID interpreters; every local, ModelScope, and Hugging Face match is merged without giving exact names or ID-shaped text priority. Use `--name [--source]`, `--model-id`, or `--task-id` to narrow interpretation by name or resource type. Explicit ID options and positional targets both accept a full ID or a valid short selector. `MODEL-ID` uses the `mdl_` prefix, while every task uses `tsk_`. A full ID has 26 ULID characters; a short ID retains the first 12 to 25. Human-readable text uses the shortest currently unique ID and extends it when prefixes collide. JSON and JSONL keep full IDs, which automation should persist. Full human-readable timestamps use the client local timezone and `YYYY-MM-DD HH:mm:ss.SSS`; JSON and JSONL timestamps remain UTC RFC 3339.

For `show`, `remove`, and single-target task operations, one eligible candidate runs directly. Multiple candidates produce a numbered menu only outside JSON mode when both stdin and stderr are TTYs; the selected action then uses the full ID. Non-TTY, JSON, and CI modes return `TARGET_AMBIGUOUS` with exact candidates and executable alternatives, and never choose silently. Short IDs are one-command selectors; automation and historical task references should retain the full IDs returned by JSON or JSONL.

Pulling an already verified snapshot reuses it without creating a task. `--replace` only replaces an old snapshot after the new one has been verified and atomically committed.

`modelship remove` unregisters a model but never deletes its `final_path`, weights, or task history. It resolves or selects the registration, displays the plan, and only then asks for confirmation; `--yes` skips only that final confirmation and never selects among candidates. `--all-revisions` selects one local, ModelScope, or Hugging Face source group and never crosses groups implicitly; use `--name ... --source ...` to make the group explicit. Active tasks must finish or be canceled first; non-interactive removal requires `--yes`.

`task --delete` accepts only childless `failed` or `canceled` tasks. It previews the plan before
deleting task history and `.modelship-staging-v1/<staging_key>` that is provably exclusive to that
task. It never deletes ready snapshots, external import sources, or `local/<digest>` managed objects.
A TTY accepts only the exact lowercase `yes`. TTY, non-TTY, JSON, and CI modes all accept a unique
short task ID; non-interactive modes still require `--yes`, including for `--dry-run`. Planning,
commit, and output use only the resolved full task ID. The daemon also scans every six hours and reclaims staging older
than seven days when all references are non-retryable and the same safety checks pass, while retaining
task history.

## HTTPS service and remote transfer

```bash
modelship server start
modelship server status --json
modelship server stop
modelship server key rotate
modelship login models.example.com:42137 --alias gpu-b --key-file ./server-key --fingerprint <SPKI_SHA256>
modelship remote list
modelship remote show gpu-b
modelship list --remote gpu-b
modelship show --remote gpu-b --model-id <REMOTE_MODEL_ID_OR_SHORT_ID>
modelship pull Qwen/Qwen3.6-27B --remote gpu-b
modelship pull gpu-b:Qwen/Qwen3.6-27B
modelship push Qwen/Qwen3.6-27B --remote gpu-b
modelship push --model-id <LOCAL_MODEL_ID_OR_SHORT_ID> --remote gpu-b
modelship push --model-id <LOCAL_MODEL_ID_OR_SHORT_ID> gpu-b
modelship logout gpu-b
```

Push accepts `MODEL_TARGET --remote REMOTE` and `--model-id ID --remote REMOTE`.
The positional REMOTE forms remain available; combining positional REMOTE with `--remote` is rejected.
The receiver must be a ModelShip peer. `modelscope` and `huggingface` currently reject push before submission.

The first omitted port is allocated by the OS and then reused; explicit `--port 0` chooses a new
port while stopped. The default bind host is `0.0.0.0`. A normal start leaves the listener running
inside the daemon. `--foreground` holds one lease for a container or supervisor, and closing the
lease or sending SIGINT/SIGTERM stops that listener. A running server accepts only an identical,
idempotent start; stop it before changing its port, key, TLS material, or foreground mode.

The first start persists an Ed25519 node identity, bootstrap key, and self-signed TLS certificate;
`--tls-cert` and `--tls-key` can provide a certificate pair instead. `server key show` requires a
fully attached local TTY and does not support `--json`. V0.4.7 exposes node-signed info, auth, a
read-only catalog, export, download, and upload. A first login to a self-signed endpoint requires a verified `--fingerprint`
(interactive terminals may confirm the prompt); use `--ca-file` for a private CA, while normal public
PKI needs no override. Non-interactive login requires `--key-file` or `--key-stdin`. Sessions are
isolated by client node, expire after 30 days, and become invalid after `server key rotate`.

`remote alias` and `remote set-url` manage local aliases and verified HTTPS endpoints.
`list --remote` queries a remote catalog, while `list --from` filters local ModelShip provenance;
SOURCE continues to use the saved alias while offline or logged out. A peer pull accepts either
an explicit `--remote` or the `REMOTE:MODEL_TARGET` shorthand, for example
`modelship pull gpu-19:Fun-ASR-Nano-2512`. REMOTE is a logged-in alias or full node ID. MODEL_TARGET
accepts a single name, a two-part model name, a full model ID, or `NAME@<64-character-content-digest>`;
both peer forms use the same resolver. The former slash shorthand is rejected; DNS names and `host:port` endpoints use
`--remote`. It first creates a durable task while the server prepares a bounded paginated
manifest. Files use a separate streaming transport with strong SHA-256 ETags and Range resume, and
every reconnect revalidates TLS/SPKI and the session. The client verifies every file SHA-256 and the
whole-model digest before atomically publishing under
`<storage-root>/local/<64-character-content-digest>/`. Identical content in one storage root reuses
the physical object; SOURCE and `remote_origin` retain direct-peer and original-source provenance.
With an explicit peer, prefixes such as `modelscope:` remain part of the remote model name.
Endpoints such as `https://modelscope` also remain peer selectors. `list --from` still filters local
provenance; pull does not add `--from`.

Push requires only the receiving listener; the sender does not need one. The sender persists a push
task and uploads a paginated manifest followed by ordered chunks of at most 8 MiB. The receiver
acknowledges only a durable offset already synced to disk and committed to the Registry, then verifies
every file and the whole-model digest before completing its receive task and ready registration.
Success emits one immutable `transfer_receipt`; push does not change the source model's provenance or
latest acquisition and cannot select an arbitrary path on the receiver.


Push displays receiver-confirmed bytes, effective speed, upload ETA, and confirmed file counts.
Export preparation and receiver commit waits have animated stage indicators; 100% uploaded still waits
for a commit receipt. Restored bytes count toward progress, but not current throughput. Upload details
use at most five rows; a current file outside the snapshot page shows its path without guessed metrics.
Speed and ETA disappear after ten seconds without newly confirmed bytes.

Remote pulls and pushes use the existing `task --watch/--cancel/--retry` workflow. A normal push retry
queries the original operation's commit receipt before reusing durable offsets; `--fresh` may reset
receive staging only before a commit decision. A lost commit response returns
`REMOTE_COMMIT_UNKNOWN` instead of publishing twice. Logout, key rotation, server stop, cancellation,
and commit decisions converge at a durable boundary, so unverified content cannot become ready.
Offline logout immediately removes local access and retains only a revoke token, reporting pending
until background revocation succeeds. V0.4.7 does not support TLS-terminating proxies, automatic
endpoint failover, `node`, or remote deletion.

## Operations

Before production use, follow the quiescent backup and clean-restore procedure in
[Failure recovery](docs/recovery.md). A backup must include ModelShip home, the SQLite
`registry-v2.db`, and the configured storage root. After restoration, verify node identity, TLS
SPKI, key generation, models, peers, commit receipts, and private permissions rather than checking
only the database file.

[Credentials and security](docs/credentials-and-security.md) covers independent bootstrap-key and
TLS-certificate rotation, including post-rotation checks and pending offline logout. A DNS name can
be used directly as REMOTE. A layer-4 proxy must provide TCP/TLS passthrough and preserve the
end-to-end certificate and SPKI; TLS termination and re-signing are unsupported. The fixed-port,
home/storage-mounted Docker/Compose example is in [Installation](docs/installation.md). The project
does not publish an official image, so the example requires an image containing this release.

Remote staging quotas and the supported inspection and cleanup boundaries are documented in
[Failure recovery](docs/recovery.md) and [Known limitations](docs/known-limitations.md). Automation
should select a schema by `type` and use the jq/JSONL migration examples in the
[Command reference](docs/commands.md), never human-readable output.

## Documentation

- [Command reference](docs/commands.md)
- [Credentials and security](docs/credentials-and-security.md)
- [Failure recovery](docs/recovery.md)
- [Known limitations](docs/known-limitations.md)
- [V0.4.7 release notes](docs/release-notes-v0.4.7.md)

V0.4.7 includes single-component peer model names and push upload progress, alongside unified
`--remote` selection, peer login updates to default sources, colon peer shorthand, and the receive
durable offset fix. Configuration JSON uses schema v3 and local IPC uses v8;
update the CLI and daemon together and restart the daemon. The first-use and current-data recovery
baseline continues to include multi-node failure/resource/security checks and backup, passthrough,
and container guidance. It does not include `node`, remote deletion, cleanup of ready model files or managed
objects, deployment, or a Web UI.

## Development checks

See [Contributing](CONTRIBUTING.md) for the development environment and contribution
workflow, and [Security](SECURITY.md) for vulnerability reports. Run the commands
below on a Linux validation host or CI. Native package construction and installation
checks are documented in [Packaging](packaging/README.md).

```bash
make python-install
make check
make release
make install-e2e
```

`make release` detects the native Rust target on Linux. It can also be made explicit:

```bash
make release TARGET=aarch64-unknown-linux-gnu
```

Release packaging is native-only so the binaries can be executed and validated. Build general ARM64 artifacts on the oldest supported glibc baseline.

`make release` downloads a pinned, SHA-256-verified relocatable Python runtime and uses it to construct a wheelhouse for the native architecture. A pre-downloaded official runtime can also be supplied:

```bash
make release PYTHON_RUNTIME_ARCHIVE=/path/to/cpython-3.10.20-runtime.tar.gz
```

Release construction must obtain these inputs, but the resulting `install.sh` is fully offline. Pulling a model after installation still requires access to the selected model source.

The Rust coverage gate in `make check` requires `llvm-tools-preview` and `cargo-llvm-cov`:

```bash
rustup component add llvm-tools-preview
cargo install cargo-llvm-cov --version 0.8.7 --locked
```

ModelShip is licensed under Apache-2.0.
