#!/usr/bin/env bash
# `vanta-sim-run` (miễn trừ rào chắn) KHÔNG được sinh dữ liệu đưa vào sim. Máy kiểm thô bằng grep (lưới, không phải
# chứng minh): trong src/ và tests/ của crate đó,
#  - không rand/getrandom/RandomState/thread_rng/SystemTime ở bất kỳ đâu;
#  - `Instant` (đồng hồ, dùng cho watchdog + đo ms/seed) chỉ ở runner.rs, determinism.rs (đo thời gian hiển thị);
#  - không `env::var` (đọc env): sim nhận số từ dòng lệnh, không từ môi trường.
# Tự kiểm: một tệp vi phạm tạm phải bị bắt.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
check() { # <thư-mục-crate>; in vi phạm, return 1 nếu có
  local d=$1 bad=0 h
  h=$(grep -rnE --include='*.rs' '\b(rand::|getrandom|RandomState|thread_rng|SystemTime)\b' "$d" | grep -vE '^[^:]+:[0-9]+:\s*//' || true)
  [ -n "$h" ] && { echo "$h"; bad=1; }
  h=$(grep -rnE --include='*.rs' 'env::var' "$d" | grep -vE '^[^:]+:[0-9]+:\s*//' || true)
  [ -n "$h" ] && { echo "$h"; bad=1; }
  h=$(grep -rnE --include='*.rs' '\bInstant\b' "$d" | grep -vE '/(runner|determinism)\.rs:|^[^:]+:[0-9]+:\s*//' || true)
  [ -n "$h" ] && { echo "$h"; bad=1; }
  return $bad
}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vanta-simrun.XXXXXX"); trap 'rm -rf "$WORK"' EXIT
mkdir -p "$WORK/src"
printf 'fn f() { let _ = std::time::Instant::now(); let _ = std::env::var("X"); }\n' > "$WORK/src/evil.rs"
if check "$WORK" >/dev/null; then echo "tự kiểm hỏng: tệp vi phạm không bị bắt"; exit 1; fi
if ! out=$(check "$ROOT/crates/vanta-sim-run"); then echo "$out"; echo "FAIL: vanta-sim-run dùng rand/time/env ngoài chỗ được phép"; exit 1; fi
echo "sim-run input check ok"
