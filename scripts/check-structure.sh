#!/usr/bin/env bash
# Kiểm cấu trúc mà clippy không bắt được. Dùng: check-structure.sh <thư-mục-crate>...
# Phân loại theo tên thư mục:
#   vanta-rt, vanta-rt-real      : được có cfg(vanta_sim)
#   vanta-rt-real, vanta-sim-run : miễn trừ (không phải crate lõi)
#   còn lại                       : crate lõi
# Mỗi vi phạm in một dòng `FAIL[TAG] ...`; thoát 1 nếu có vi phạm. ci.sh dựa vào TAG để chắc fixture đỏ đúng lý do.
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
bad=0
fail() { echo "FAIL[$1] $2"; bad=1; }
# grep bỏ dòng comment; in `file:dòng:nội dung`
code_grep() { grep -rnE --include='*.rs' --include=Cargo.toml --exclude-dir=target "$1" "$2" 2>/dev/null | grep -vE '^[^:]+:[0-9]+:\s*//' || true; }

for d in "$@"; do
  d=${d%/}; name=$(basename "$d")
  case $name in vanta-rt | vanta-rt-real) ;; *)
    hits=$(code_grep 'cfg(_attr|!)?\([^)]*vanta_sim' "$d" | grep -v 'check-cfg' || true)
    [ -n "$hits" ] && fail CFG "cfg(vanta_sim) ngoài vanta-rt/vanta-rt-real: $hits"
  ;; esac
  # ARCH áp cho MỌI crate, kể cả miễn trừ (ADR-0013 A3/A4): phải đứng trước `continue` bên dưới.
  hits=$(code_grep 'cfg(_attr|!)?\(.*\b(target_arch|target_endian|target_pointer_width|target_feature)\b|#\[target_feature|\b(core|std)::arch\b|is_[a-z0-9_]+_feature_detected' "$d")
  [ -n "$hits" ] && fail ARCH "rẽ nhánh theo kiến trúc/intrinsic (ADR-0013 A3/A4): $hits"

  # Ngưỡng kích thước (ADR-0013 K1), mọi crate kể cả miễn trừ nên đặt TRƯỚC `continue`. Đếm `wc -l`. Không phải ratchet:
  # chạm ngưỡng thì quyết định tách (có lý do) hoặc nâng ngưỡng bằng một commit có lý do.
  max_file=1500; max_crate=8000; total=0
  # vanta-workload: mỗi workload là một kịch bản + oracle riêng (~800 dòng), số workload tăng theo số bug của catalog, và
  # ADR-0013 K1 cấm tách crate theo số dòng. Nâng trần riêng cho crate này (M2a phase 04: coord-register đưa nó qua 8000; M3a phase 02: btree-engine cùng oracle theo sector đưa nó qua 12000).
  [ "$name" = vanta-workload ] && max_crate=16000
  # vanta-kv: M2a là hệ KV nhiều vai trò (log, master recovery, coordinator, worker, failure detector, message); phase 06a thêm `fd.rs`
  # và `CtlReq`/`CtlResp` đưa nó qua 8000 (8517). ADR-0013 K1 cấm tách crate theo số dòng; trần cứ tệp 1500 dòng vẫn áp.
  # M3b (plan 261223): team 3 replica, bù đuôi log, dải lại AZ, cắt log và đọc lại coordinator đưa nó qua 10000.
  [ "$name" = vanta-kv ] && max_crate=11500
  while IFS= read -r f; do
    lines=$(wc -l <"$f"); total=$((total + lines))
    [ "$lines" -gt "$max_file" ] && fail SIZE "$f: $lines dòng > $max_file"
  done < <(find "$d/src" -name '*.rs' 2>/dev/null)
  [ "$total" -gt "$max_crate" ] && fail SIZE "$name: src/ $total dòng > $max_crate"
  case $name in vanta-rt-real | vanta-sim-run) continue ;; esac

  # --- crate lõi ---
  # ADR-0013 A1: layout bộ nhớ không phải format. repr(uN) của enum vẫn được phép.
  hits=$(code_grep 'repr\([^)]*\b(C|packed|transparent|align)\b' "$d")
  [ -n "$hits" ] && fail REPR "repr(C/packed/transparent/align) ở crate lõi (ADR-0013 A1): $hits"

  if [ -e "$d/build.rs" ] || grep -qE '^\s*build\s*=' "$d/Cargo.toml"; then fail BUILDRS "$name có build.rs"; fi

  # Hai ngoại lệ kiểm toán được, mỗi loại ĐÚNG MỘT dòng, đúng một tệp, chỉ trong vanta-rt (docs/guardrails.md):
  #   unsafe_code               : crates/vanta-rt/src/exec/mod.rs  (`#[allow(unsafe_code, ..)] mod raw;`)
  #   clippy::disallowed_macros : crates/vanta-rt/src/lib.rs       (`#![allow(clippy::disallowed_macros, ..)]`, cho thread_local!)
  # Lý do ngoại lệ thứ hai ở gốc crate: clippy bỏ qua allow đặt trên module/item chứa lời gọi macro dạng item.
  # Vì nó tắt cả lint macro của crate, ta bù: clippy.toml chỉ được cấm đúng `std::thread_local`, và `thread_local!`
  # chỉ được xuất hiện một lần, trong exec/raw.rs (rule THREAD-LOCAL bên dưới).
  hits=$(code_grep '(allow|expect)\s*\([^]]*(clippy::(disallowed|all|restriction)|warnings)' "$d")
  ok=$(grep '/vanta-rt/src/lib\.rs:' <<<"$hits" | grep 'clippy::disallowed_macros' | grep -vE 'disallowed_(methods|types)|clippy::(all|restriction)|warnings' || true)
  rest=$(grep -vxF "$ok" <<<"$hits" || true)
  [ -n "$rest" ] && fail ALLOW-DISALLOWED "$rest"
  [ -n "$ok" ] && [ "$(grep -c . <<<"$ok")" -gt 1 ] && fail ALLOW-DUP "hơn một allow(clippy::disallowed_macros) trong vanta-rt/src/lib.rs: $ok"

  hits=$(code_grep '(allow|expect)\s*\([^]]*unsafe_code' "$d")
  ok=$(grep '/vanta-rt/src/exec/mod\.rs:' <<<"$hits" || true)
  rest=$(grep -vxF "$ok" <<<"$hits" || true)
  [ -n "$rest" ] && fail ALLOW-UNSAFE "allow(unsafe_code) ngoài vanta-rt/src/exec/mod.rs: $rest"
  [ -n "$ok" ] && [ "$(grep -c . <<<"$ok")" -gt 1 ] && fail ALLOW-DUP "hơn một allow(unsafe_code) trong vanta-rt/src/exec/mod.rs: $ok"

  if [ "$name" = vanta-rt ]; then
    tl=$(code_grep 'thread_local!' "$d")
    rest=$(grep -v '/vanta-rt/src/exec/raw\.rs:' <<<"$tl" || true)
    [ -n "$rest" ] && fail THREAD-LOCAL "thread_local! ngoài vanta-rt/src/exec/raw.rs: $rest"
    in_raw=$(grep '/vanta-rt/src/exec/raw\.rs:' <<<"$tl" || true)
    [ -n "$in_raw" ] && [ "$(grep -c . <<<"$in_raw")" -gt 1 ] && fail THREAD-LOCAL "hơn một thread_local! trong exec/raw.rs: $in_raw"
    macros=$(sed -n '/^disallowed-macros/,/^]/p' "$ROOT/clippy.toml" | sed 's/#.*//' | grep -oE '"[^"]+"' | tr -d '"' | tr '\n' ' ')
    [ "$macros" = "std::thread_local " ] || fail THREAD-LOCAL "clippy.toml disallowed-macros phải đúng [std::thread_local] (allow ở gốc vanta-rt tắt cả lint này), thấy: $macros"
  fi

  if [ "$name" != vanta-rt ]; then
    grep -rqE '^#!\[forbid\(unsafe_code\)\]' "$d/src" || fail FORBID-MISSING "$name thiếu #![forbid(unsafe_code)]"
  fi

  # Cây phụ thuộc: không proc-macro (mọi cấu hình), và dưới --cfg vanta_sim không có crate từ registry/git.
  mf="$d/Cargo.toml"
  meta=$(cargo metadata --offline --format-version 1 --manifest-path "$mf" 2>/dev/null) || { fail METADATA "$name: cargo metadata lỗi"; continue; }
  pm=$(jq -r '.packages[] | select(any(.targets[]; .kind | index("proc-macro"))) | .name' <<<"$meta")
  ext=$(jq -r '.packages[] | select(.source != null) | .name' <<<"$meta")
  tree=$(cargo tree --offline --manifest-path "$mf" -p "$name" --target all -e normal,build,dev --prefix none -f '{p}' 2>/dev/null | awk '{print $1}' | sort -u)
  for p in $tree; do
    grep -qxF "$p" <<<"$pm" && fail PROCMACRO "$name phụ thuộc proc-macro $p"
  done
  simtree=$(RUSTFLAGS="--cfg vanta_sim" CARGO_TARGET_DIR=/dev/null cargo tree --offline --manifest-path "$mf" -p "$name" -e normal,build --prefix none -f '{p}' 2>/dev/null | awk '{print $1}' | sort -u)
  for p in $simtree; do
    grep -qxF "$p" <<<"$ext" && fail EXTDEP "$name (sim) phụ thuộc crate ngoài $p"
  done
done
exit $bad
