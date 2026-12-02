SHELL := /usr/bin/env bash
export PATH := $(HOME)/.cargo/bin:$(HOME)/.local/bin:$(PATH)

.PHONY: check fmt fmt-fix lint test proptest audit doc-audit bench-m0 all

all: fmt check lint test audit doc-audit

check:
	cargo check --workspace --all-targets

fmt:
	cargo fmt --all -- --check

fmt-fix:
	cargo fmt --all

lint:
	cargo clippy --workspace --all-targets -- -D warnings

test:
	cargo test --workspace

proptest:
	cargo test -p tinycorgi-core --test proptest_scheduler -- --nocapture

audit:
	cargo deny check

doc-audit:
	python3 scripts/audit_docs.py

bench-m0:
	cargo run --release -p tinycorgi-bench -- --suite all
