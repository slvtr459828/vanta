#!/usr/bin/env bash
# kill -9 ngẫu nhiên trên backend thật. HONEST SCOPE: chỉ kiểm ĐƯỜNG CRASH Ở MỨC PROCESS và phục hồi.
# Dữ liệu `write` rồi sống qua SIGKILL vì nằm trong page cache của kernel: bài này KHÔNG kiểm độ bền khi mất điện
# (dm-log-writes / cắt điện VM, sang M3). Không phải gate 1000 vòng; mặc định 50 vòng.
#
# Mỗi vòng: chạy `kill9-log run` ở nền, SIGKILL sau 20-250ms ngẫu nhiên, rồi
#   1. `verify` (chỉ đọc): số bản ghi hợp lệ phải > seq lớn nhất đã ack (không mất bản ghi đã ack);
#   2. lần chạy kế tiếp phải báo `recovered N truncated G` với N, G đúng bằng `verify` (phục hồi cắt đúng đuôi xé).
# Dùng: scripts/kill9.sh [số-vòng]   (đặt KILL9_SEED để tái lập dãy thời gian chờ)
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd); cd "$ROOT"
ITERS=${1:-50}
export CARGO_TARGET_DIR="${KILL9_TARGET_DIR:-$ROOT/target}"
env -u RUSTFLAGS cargo build -q -p vanta-sim-run --bin kill9-log
BIN="$CARGO_TARGET_DIR/debug/kill9-log"
# Thư mục tạm dưới target/ (đĩa thật, không phải tmpfs: ADR-0012 §5), để fdatasync có nghĩa.
mkdir -p "$ROOT/target/tmp"
WORK=$(mktemp -d "$ROOT/target/tmp/vanta-kill9.XXXXXX")
trap 'rm -rf "$WORK"' EXIT
RANDOM=${KILL9_SEED:-$$}
DATA="$WORK/data"; mkdir "$DATA"
max_acked=-1; torn=0; v_n=0; v_g=0
for i in $(seq 1 "$ITERS"); do
  out="$WORK/out.$i"
  "$BIN" run "$DATA" >"$out" 2>"$WORK/err.$i" &
  pid=$!
  # đợi dòng `recovered` rồi mới đếm giờ, để vòng nào cũng thật sự ghi
  for _ in $(seq 1 300); do grep -q '^recovered' "$out" 2>/dev/null && break; sleep 0.01; done
  grep -q '^recovered' "$out" || { echo "FAIL vòng $i: không phục hồi được"; cat "$WORK/err.$i"; exit 1; }
  rec=$(grep '^recovered' "$out")
  # phục hồi của vòng này phải khớp `verify` chạy ngay sau lần kill trước
  if [ "$i" -gt 1 ] && [ "$rec" != "recovered $v_n truncated $v_g" ]; then
    echo "FAIL vòng $i: phục hồi '$rec' khác verify (valid $v_n garbage $v_g)"; exit 1
  fi
  sleep "0.$(printf '%03d' $((20 + RANDOM % 230)))"
  kill -9 "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  last=$(grep -E '^acked [0-9]+$' "$out" | tail -1 | cut -d' ' -f2 || true)
  [ -n "$last" ] && max_acked=$last
  read -r _ v_n _ v_g < <("$BIN" verify "$DATA")
  if [ "$v_n" -le "$max_acked" ]; then
    echo "FAIL vòng $i: đã ack tới seq $max_acked nhưng chỉ còn $v_n bản ghi hợp lệ"; exit 1
  fi
  if [ "$v_g" -gt 0 ]; then torn=$((torn + 1)); fi
done
echo "kill9 OK: $ITERS vòng, ack tối đa seq $max_acked, $torn lần đuôi bị xé được cắt đúng (mức process, KHÔNG phải mất điện)"
