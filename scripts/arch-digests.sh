#!/usr/bin/env bash
# Digest chéo kiến trúc (ADR-0013 A6): ghi digest của 1000 seed cho mỗi workload golden vào <out-file>.
# Dùng: VSIM="[tiền tố qemu] /đường/dẫn/vsim" arch-digests.sh <out-file>
# VSIM tách theo khoảng trắng thành mảng lệnh (đường dẫn không được chứa khoảng trắng). Chạy hai nơi (ci.sh qemu,
# cross-arch.yml native) rồi `cmp` hai out-file. KHÔNG dùng `diff <(..) <(..)`: process substitution nuốt mã thoát,
# hai phía cùng lỗi thì output rỗng bằng nhau và bước xanh giả. Ở đây mỗi lệnh gán vào biến dưới `set -e`.
set -euo pipefail
OUT=${1:?dùng: arch-digests.sh <out-file>}
: "${VSIM:?cần biến VSIM}"
read -r -a V <<<"$VSIM"
SEEDS=1000

"${V[@]}" golden
WORKLOADS=$("${V[@]}" workloads | awk 'NF==1')
n=$(printf '%s\n' "$WORKLOADS" | grep -c . || true)
[ "$n" -ge 3 ] || { echo "FAIL: chỉ có $n workload golden (cần >= 3)"; exit 1; }

: >"$OUT"
for w in $WORKLOADS; do
  d=$("${V[@]}" digests --workload "$w" --seeds "0..$SEEDS")
  lines=$(printf '%s\n' "$d" | grep -c '^D ' || true)
  [ "$lines" -eq "$SEEDS" ] || { echo "FAIL: $w có $lines dòng digest (cần $SEEDS)"; exit 1; }
  printf '%s\n' "$d" | grep '^D ' | sed "s/^/$w /" >>"$OUT"
done
echo "arch-digests: $n workload x $SEEDS seed -> $OUT"
