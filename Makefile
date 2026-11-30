PYTHON ?= python3
TARGET ?= $(shell rustc -vV 2>/dev/null | sed -n 's/^host: //p')
RELEASE_VERSION := $(shell sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml)
WORKER_DIR := python/modelship-worker
TOOLS_TEST_DIR := tools/phase5/tests
PYTHON_PATHS := $(WORKER_DIR) tools/contracts tools/phase0 tools/phase2 tools/phase3 tools/phase4 tools/phase5 tools/phase7 tools/phase28 tools/phase29
RELEASE_ARCH := $(if $(filter x86_64-unknown-linux-gnu,$(TARGET)),x86_64,$(if $(filter aarch64-unknown-linux-gnu,$(TARGET)),aarch64,))
RELEASE_BIN_DIR := target/$(TARGET)/release
RELEASE_ARCHIVE := dist/modelship-$(RELEASE_VERSION)-linux-$(RELEASE_ARCH).tar.gz
RUNTIME_CACHE_DIR ?= build/python-runtime-cache
PYTHON_RUNTIME_ARCHIVE ?=
PYTHON_INDEX_URL ?= https://pypi.org/simple
PYTHON_RUNTIME_ARG := $(if $(PYTHON_RUNTIME_ARCHIVE),--python-runtime-archive $(PYTHON_RUNTIME_ARCHIVE),)

.PHONY: acceptance audit check cli-contract contract coverage coverage-python coverage-rust e2e format install-e2e lint nonfunctional p29-first-use-e2e p28-operations-e2e acceptance-traceability p7-e2e python-install release resource resource-rust source-inputs test test-python test-rust

source-inputs:
	$(PYTHON) tools/phase5/source_inputs.py check

python-install:
	$(PYTHON) -m pip install -r $(WORKER_DIR)/requirements.lock
	$(PYTHON) -m pip install --no-build-isolation --no-deps -e $(WORKER_DIR)

format:
	cargo fmt --all
	$(PYTHON) -m ruff format $(PYTHON_PATHS)

lint:
	cargo fmt --all --check
	cargo clippy --workspace --all-targets -- -D warnings
	$(PYTHON) -m ruff format --check $(PYTHON_PATHS)
	$(PYTHON) -m ruff check $(PYTHON_PATHS)

test-rust:
	MODELSHIP_WORKER_PYTHON=$(PYTHON) cargo test --workspace

test-python:
	$(PYTHON) -m pytest $(WORKER_DIR)/tests $(TOOLS_TEST_DIR)

resource-rust:
	MODELSHIP_WORKER_PYTHON=$(PYTHON) cargo llvm-cov -p modelship-core --lib --no-report \
		-- p26_100000_file_export_and_manifest_traversal_stay_bounded --ignored --nocapture
	MODELSHIP_WORKER_PYTHON=$(PYTHON) cargo llvm-cov -p modelship-core --lib --no-clean \
		-- p27_100000_file_transfer_and_receive_indexes_stay_bounded --ignored --nocapture

resource: resource-rust

cli-contract:
	$(PYTHON) tools/contracts/check_cli_contract.py

coverage-rust: resource-rust
	MODELSHIP_WORKER_PYTHON=$(PYTHON) cargo llvm-cov -p modelship-core --all-targets --no-clean --fail-under-lines 80.65

coverage-python:
	$(PYTHON) -m coverage erase
	$(PYTHON) -m coverage run --source=modelship_worker.adapters -m pytest $(WORKER_DIR)/tests
	$(PYTHON) -m coverage report --fail-under=80

coverage: coverage-rust coverage-python

contract: cli-contract test-rust test-python

test: contract

acceptance:
	cargo build --workspace
	$(PYTHON) tools/phase5/acceptance.py --bin-dir target/debug --worker-python $(PYTHON)

e2e: acceptance

p7-e2e:
	cargo build --workspace
	$(PYTHON) tools/phase7/e2e.py --bin-dir target/debug --worker-python $(PYTHON)

p29-first-use-e2e:
	cargo build --workspace
	$(PYTHON) tools/phase29/first_use_e2e.py \
		--bin-dir target/debug \
		--current-version $(RELEASE_VERSION)

p28-operations-e2e:
	cargo build --workspace
	$(PYTHON) tools/phase28/operations_e2e.py \
		--bin-dir target/debug \
		--worker-python $(PYTHON)

acceptance-traceability:
	$(PYTHON) tools/phase28/check_traceability.py

audit:
	$(PYTHON) tools/phase5/audit.py --bin-dir target/debug --worker-python $(PYTHON) --target $(TARGET)

nonfunctional:
	$(PYTHON) tools/phase5/nonfunctional.py --bin-dir target/debug

release:
	@test -n "$(RELEASE_ARCH)" || { printf 'Unsupported native release target: %s\n' "$(TARGET)" >&2; exit 2; }
	cargo build --workspace --release --locked --target $(TARGET)
	$(PYTHON) tools/phase5/build_release.py --target $(TARGET) --bin-dir $(RELEASE_BIN_DIR) --runtime-cache-dir $(RUNTIME_CACHE_DIR) --python-index-url $(PYTHON_INDEX_URL) $(PYTHON_RUNTIME_ARG)

install-e2e: release
	$(PYTHON) tools/phase5/install_e2e.py --archive $(RELEASE_ARCHIVE)

check: source-inputs lint test coverage acceptance p7-e2e p29-first-use-e2e nonfunctional p28-operations-e2e audit acceptance-traceability
