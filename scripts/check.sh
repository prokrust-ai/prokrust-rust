#!/bin/sh
set -eu
cd "$(dirname "$0")/.."

python3 -B scripts/test_release.py
python3 scripts/generate_models.py --check
python3 scripts/generate.py --check
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps
cargo package --locked --allow-dirty
version=$(python3 -c 'import tomllib; print(tomllib.load(open("Cargo.toml", "rb"))["package"]["version"])')
bash scripts/consumer.sh "$version" local
