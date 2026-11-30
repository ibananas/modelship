# Contributing to ModelShip

ModelShip supports glibc-based Linux on x86_64 and aarch64. Use a Linux build
host or CI for builds and tests. macOS and Windows can be used for source editing.

## Development environment

Use the Rust toolchain in `rust-toolchain.toml` and Python 3.10 or 3.11. A C compiler,
linker and standard Linux development tools are required for native dependencies.
Install the locked worker and development dependencies on the Linux validation host:

```bash
make python-install PYTHON=python3
rustup component add llvm-tools-preview
cargo install cargo-llvm-cov --version 0.8.7 --locked
```

The dependency lock files, toolchain versions, builder images and QA asset hashes
are reviewed inputs. Keep them unchanged unless the change explicitly requires
a dependency or environment update.

## Making changes

Open an issue for a new feature or a change to a public command or protocol.
Describe the intended behavior and compatibility impact before implementing it.
For a bug fix, include a reproducible example and a regression test when it adds
useful coverage. Keep pull requests focused and document user-visible changes.

Current CLI, JSON, IPC, Registry and remote API contracts are in
[`docs/contracts/`](docs/contracts/). The delivery-document manifest is
[`packaging/document-inputs.txt`](packaging/document-inputs.txt). Replace obsolete
contract inputs after migrating their coverage; do not silently weaken a schema,
output assertion, error code, performance threshold or recovery guarantee.

## Validation

Run the relevant targeted checks on the Linux validation host, then the full gate:

```bash
make source-inputs
make lint PYTHON=python3
make check PYTHON=python3
```

`make check` includes contracts, Rust/Python tests, coverage, acceptance and recovery
scenarios, resource limits, security/license checks and acceptance traceability.
Resource tests require sufficient CPU and memory on the validation host. GitHub CI
provides validation for contributions and builds native installation candidates.
See [`packaging/README.md`](packaging/README.md) for public build and install checks.
Maintainer release QA and private infrastructure are managed separately; CI
artifacts alone are not release approval.

## Source and release inputs

Commit source, tests, current user guides, schemas, dependency locks and generic
build scripts. Keep model weights, runtime databases, real credentials, local host
configuration, caches and QA logs out of Git. Use synthetic test credentials and
clearly reserved example names or addresses.

Release archives and checksums belong in the repository's [Releases](https://github.com/ibananas/modelship/releases) page.
Maintainer phase plans, historical acceptance reports, freeze receipts, checkpoints
and remote release tools are retained separately. Contributors can run the public
build and validation targets from a clean clone.

## Security and license

Follow [`SECURITY.md`](SECURITY.md) for vulnerability reports. By submitting a
contribution, you agree that it is provided under the project's
[`Apache-2.0 license`](LICENSE).
