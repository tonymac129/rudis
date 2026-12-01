#!/bin/sh

set -e 

(
  cd "$(dirname "$0")" 
  cargo build --release --target-dir=/tmp/rudis --manifest-path Cargo.toml
)

exec /tmp/rudis/release/rudis "$@"
