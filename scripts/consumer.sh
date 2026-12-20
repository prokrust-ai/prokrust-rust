#!/usr/bin/env bash
set -euo pipefail
version=${1:?crate version}
dir=$(mktemp -d)
case "${2:?package source}" in
  local) dependency="{ path = \"$PWD/target/package/prokrust-$version\" }" ;;
  registry) dependency="\"=$version\"" ;;
  *) exit 2 ;;
esac
cat > "$dir/Cargo.toml" <<EOF
[package]
name = "prokrust-consumer"
version = "0.0.0"
edition = "2024"
[dependencies]
prokrust = $dependency
serde_json = "1"
tokio = { version = "1", features = ["macros", "rt"] }
EOF
mkdir "$dir/src"
cp examples/synthetic.rs "$dir/src/main.rs"
cargo check --manifest-path "$dir/Cargo.toml" --target-dir target
