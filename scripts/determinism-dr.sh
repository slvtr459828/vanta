#!/usr/bin/env bash
# Determinism debug vs release (phase 06): build `vsim` hai profile (--cfg vanta_sim, target dir sim), chạy dải seed
# ở release rồi ở debug (process mới, env sạch, -j khác) và so digest từng seed.
# Dùng: determinism-dr.sh [workload] [A..B] [cờ thêm cho vsim, vd --liveness-k 3]   (mặc định: smoke 0..50)
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd); cd "$ROOT"
export CARGO_TARGET_DIR="$ROOT/target/sim"
export RUSTFLAGS="--cfg vanta_sim"
W=${1:-smoke}; SEEDS=${2:-0..50}; EXTRA=("${@:3}")
cargo build -q -p vanta-sim-run --bin vsim
cargo build -q --release -p vanta-sim-run --bin vsim
"$CARGO_TARGET_DIR/release/vsim" determinism --workload "$W" --seeds "$SEEDS" --other-binary "$CARGO_TARGET_DIR/debug/vsim" "${EXTRA[@]}"
