#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --locked --bins
BIN_DIR="${SCRIBE_BIN_DIR:-${CARGO_TARGET_DIR:-target}/debug}"
python3 scripts/smoke.py "$BIN_DIR"
