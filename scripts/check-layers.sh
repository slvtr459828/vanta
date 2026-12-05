#!/usr/bin/env bash
# DAG crate theo lớp (ADR-0013 K1). Dùng: check-layers.sh [<Cargo.toml>]   (mặc định: workspace gốc)
# Luật nằm ở <thư-mục-manifest>/docs/layers.txt (xem phần đầu file đó). Phụ thuộc `normal` và `build` chịu cả ba TAG;
# phụ thuộc `dev` được miễn LAYER-UP nhưng vẫn chịu LAYER-ONLY (test tích hợp dựng harness được, nhưng test của domain
# gọi thẳng backend thật thì vẫn sai).
# Mỗi vi phạm in một dòng `FAIL[TAG] ...`; thoát 1 nếu có vi phạm.
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
mf=${1:-$ROOT/Cargo.toml}
lf="$(dirname "$mf")/docs/layers.txt"
bad=0
fail() { echo "FAIL[$1] $2"; bad=1; }

[ -f "$lf" ] || { fail LAYER-UNDECLARED "không có $lf"; exit 1; }
meta=$(cargo metadata --offline --no-deps --format-version 1 --manifest-path "$mf" 2>/dev/null) || { fail METADATA "cargo metadata lỗi: $mf"; exit 1; }

declare -A layer idx only
n=0
while read -r name l rest; do
  [[ $l =~ ^[0-9]+$ ]] || { echo "FAIL[LAYER-FILE] $lf: lớp của $name phải là số, có \"$l\""; exit 1; }
  layer[$name]=$l; idx[$name]=$n; n=$((n + 1))
  case ${rest:-} in only:*) only[$name]=",${rest#only:}," ;; esac
done < <(sed 's/#.*//' "$lf" | awk 'NF')

members=$(jq -r '.packages[].name' <<<"$meta")
for m in $members; do [ -n "${layer[$m]+x}" ] || fail LAYER-UNDECLARED "$m có trong workspace nhưng không có trong layers.txt"; done
for d in "${!layer[@]}"; do grep -qxF "$d" <<<"$members" || fail LAYER-UNDECLARED "$d có trong layers.txt nhưng không có trong workspace"; done

# pkg dep kind(normal|build|dev), chỉ cạnh giữa các thành viên workspace
while read -r p d k; do
  [ -n "${layer[$p]+x}" ] && [ -n "${layer[$d]+x}" ] || continue
  if [ "$k" != dev ]; then
    if [ "${layer[$d]}" -gt "${layer[$p]}" ] || { [ "${layer[$d]}" -eq "${layer[$p]}" ] && [ "${idx[$d]}" -gt "${idx[$p]}" ]; }; then
      fail LAYER-UP "$p (lớp ${layer[$p]}) phụ thuộc $d (lớp ${layer[$d]}, $k)"
    fi
  fi
  if [ -n "${only[$d]+x}" ] && [[ "${only[$d]}" != *",$p,"* ]]; then
    fail LAYER-ONLY "$p phụ thuộc $d ($k) nhưng $d chỉ cho phép: ${only[$d]//,/ }"
  fi
done < <(jq -r '[.packages[].name] as $m | .packages[] | .name as $p | .dependencies[] | select(.name as $n | $m | index($n)) | "\($p) \(.name) \(.kind // "normal")"' <<<"$meta")
exit $bad
