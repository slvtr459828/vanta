#!/usr/bin/env bash
# So `cargo tree -e features` với bản đã duyệt. Đổi cây phụ thuộc/feature => phải sửa approved-features.txt trong cùng PR.
# `--update` để ghi lại bản mới (rồi review diff bằng mắt).
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd); cd "$ROOT"
SNAP=scripts/approved-features.txt
cur=$(cargo tree --offline --workspace --target all -e features,normal,build,dev --prefix depth -f '{lib} {f}')
if [ "${1:-}" = --update ]; then printf '%s\n' "$cur" > "$SNAP"; exit 0; fi
if ! diff -u "$SNAP" <(printf '%s\n' "$cur"); then echo "FAIL: cây feature khác bản đã duyệt ($SNAP)"; exit 1; fi
echo "features ok"
