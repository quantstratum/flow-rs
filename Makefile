.PHONY: fmt fmt-check lint doc build test pre-push

fmt:
	cargo fmt --all

fmt-check:
	cargo fmt --all -- --check

lint:
	cargo clippy --locked --all-targets --all-features -- -D warnings

doc:
	RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps --all-features

build:
	RUSTFLAGS="-D warnings" cargo build --locked --release --all-features

test:
	RUSTFLAGS="-D warnings" cargo test --locked --all-features

pre-push: fmt-check lint doc build test
