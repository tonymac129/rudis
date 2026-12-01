#!/bin/sh

set -e

cargo build --release --target-dir=/tmp/rudis --manifest-path Cargo.toml
