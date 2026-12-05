#!/usr/bin/env bash
# Kiểm kê site unsafe/atomic (ADR-0013 A5): thêm một site mới phải là việc có chủ ý, hiện ra trong diff.
# Site = dòng code (không phải comment) khớp SITE. Quét crates/*/src và crates/*/tests của MỌI crate, kể cả miễn trừ.
# Đếm theo tệp: sửa code xung quanh không làm đỏ; thêm/bớt site thì đỏ. Trong cùng một tệp, thêm một site và bớt một
# site thì vẫn xanh (trade-off đã chấp nhận: tệp vẫn nằm trong checklist audit ARM).
# Dùng: check-inventory.sh [--update]. Danh sách: docs/unsafe-inventory.txt (do script sinh, KHÔNG sửa tay).
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
SITE='unsafe\s*\{|unsafe\s+(fn|impl|trait|extern)|unsafe\(|Atomic[A-Z][A-Za-z0-9]*|Ordering::(Relaxed|Acquire|Release|AcqRel|SeqCst)|static mut'
HEADER='# <tệp> <số site>   — sinh bằng scripts/check-inventory.sh --update; KHÔNG sửa tay.'

# table <root>: "<tệp> <số site>" cho mỗi tệp có site, sắp theo byte.
table() {
  cd "$1"
  local f n
  for f in $(find crates/*/src crates/*/tests -name '*.rs' 2>/dev/null | LC_ALL=C sort); do
    n=$(grep -vE '^\s*//' "$f" | grep -cE "$SITE" || true)
    if [ "$n" -gt 0 ]; then echo "$f $n"; fi
  done
}

# compare <root> <tệp kê>: in FAIL[INVENTORY] cho mỗi tệp lệch, return 1 nếu có.
compare() {
  local listed=$2 rc=0 tab
  tab=$(table "$1")
  awk -v L="$listed" '
    BEGIN { while ((getline l < L) > 0) if (l !~ /^#/ && l != "") { split(l, a, " "); listed_n[a[1]] = a[2] } }
    NF { found_n[$1] = $2 + 0 }
    END {
      bad = 0
      for (f in found_n) { m = (f in listed_n) ? listed_n[f] : 0; if (found_n[f] != m) { printf "FAIL[INVENTORY] %s có %d, kê %d\n", f, found_n[f], m; bad = 1 } }
      for (f in listed_n) if (!(f in found_n)) { printf "FAIL[INVENTORY] %s có 0, kê %d\n", f, listed_n[f]; bad = 1 }
      exit bad
    }' <<<"$tab" || rc=$?
  return "$rc"
}

LIST="$ROOT/docs/unsafe-inventory.txt"
if [ "${1:-}" = "--update" ]; then
  { echo "$HEADER"; table "$ROOT"; } > "$LIST"
  echo "ghi $LIST ($(grep -vc '^#' "$LIST") tệp)"
  exit 0
fi

# Tự kiểm: cây tạm có một tệp chứa `unsafe {`, danh sách kê rỗng => phải ra FAIL[INVENTORY].
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vanta-inventory.XXXXXX")
trap 'rm -rf "$WORK"' EXIT
mkdir -p "$WORK/crates/x/src"
printf 'fn f() { unsafe { } }\n// unsafe { }\n' > "$WORK/crates/x/src/lib.rs"
echo "$HEADER" > "$WORK/list.txt"
rc=0; out=$(compare "$WORK" "$WORK/list.txt") || rc=$?
if [ "$rc" -eq 0 ] || ! grep -q '^FAIL\[INVENTORY\] crates/x/src/lib.rs có 1, kê 0$' <<<"$out"; then
  echo "tự kiểm hỏng: site chưa kê không bị bắt (rc=$rc): $out"; exit 1
fi
echo "tự kiểm ok (site chưa kê bị bắt)"

if ! out=$(compare "$ROOT" "$LIST"); then
  echo "$out"; echo "Cập nhật có chủ ý: scripts/check-inventory.sh --update rồi review diff docs/unsafe-inventory.txt"; exit 1
fi
echo "kiểm kê ok ($(grep -vc '^#' "$LIST") tệp)"
