.PHONY: build run run-release test fmt fmt-check lint check clean

build:
	cargo build

run:
	cargo run

run-release:
	cargo run --release

test:
	cargo test

fmt:
	cargo fmt

fmt-check:
	cargo fmt --all -- --check

lint:
	cargo clippy --all-targets --all-features -- -D warnings

check: fmt-check lint test

clean:
	cargo clean
