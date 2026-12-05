#!/usr/bin/env bash
# ASAN cho backend thật: chạy bộ semantics chung (nhất là các test cancel/drop) dưới AddressSanitizer.
# Cần toolchain nightly (`-Zsanitizer`). Target dir riêng (target/asan) để không phá cache build thường.
# Chưa nằm trong ci.sh: nightly + build lại std-less sanitizer chậm, và ci.sh chạy trên toolchain ghim 1.97.1.
# Giới hạn nói thật: ASAN chỉ thấy truy cập từ user space. Kernel ghi vào buffer đã thả sẽ KHÔNG bị bắt; thứ bảo vệ
# điều đó là giao thức cancel (reactor.rs) + khẳng định `ops_live() == 0` trong test. ASAN bắt lỗi phía Rust (double
# free, UAF khi slot/IoBuf thả sai chỗ, tràn).
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd); cd "$ROOT"
export CARGO_TARGET_DIR="${ASAN_TARGET_DIR:-$ROOT/target/asan}"
export RUSTFLAGS="-Zsanitizer=address"
export ASAN_OPTIONS="detect_leaks=1"
cargo +nightly test -p vanta-rt -p vanta-rt-real --target x86_64-unknown-linux-gnu --test semantics --lib -q -- --test-threads=1 "$@"
echo "ASAN OK"
