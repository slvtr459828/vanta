#!/usr/bin/env bash
# CI phase 01: rào chắn tất định. Chạy từ bất kỳ đâu. Thoát khác 0 ở lỗi đầu tiên.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd); cd "$ROOT"
step() { printf '\n== %s\n' "$*"; }
SIM_DIR="$ROOT/target/sim"          # target dir riêng cho build --cfg vanta_sim
FX_DIR="$ROOT/target/fixtures"      # target dir riêng cho guardrail-fixtures
ENV_CARGO=(env -u RUSTFLAGS)

step "fmt"
cargo fmt --all --check
(cd guardrail-fixtures && cargo fmt --all --check)

step "build (thường)"
"${ENV_CARGO[@]}" cargo build --workspace --all-targets -q
step "build (--cfg vanta_sim, target dir riêng)"
RUSTFLAGS="--cfg vanta_sim" CARGO_TARGET_DIR="$SIM_DIR" cargo build --workspace --all-targets -q

step "test vanta-rt (--cfg vanta_sim, target dir riêng)"
RUSTFLAGS="--cfg vanta_sim" CARGO_TARGET_DIR="$SIM_DIR" cargo test -p vanta-rt --lib --tests -q
step "harness: test vanta-kv, vanta-sim, vanta-workload, vanta-sim-run (--cfg vanta_sim, target dir riêng)"
RUSTFLAGS="--cfg vanta_sim" CARGO_TARGET_DIR="$SIM_DIR" cargo test -p vanta-kv -p vanta-sim -p vanta-workload -p vanta-sim-run -q
step "harness: build vsim release (--cfg vanta_sim)"
RUSTFLAGS="--cfg vanta_sim" CARGO_TARGET_DIR="$SIM_DIR" cargo build --release -q -p vanta-sim-run --bin vsim
VSIM="$SIM_DIR/release/vsim"
# 10^3 seed khói mỗi lần CI (nhanh). 10^4 seed/PR và 10^5/gate là của workload thật (phase 07), plan.md "Số đo spike".
# Ngưỡng coverage tỉ lệ theo số seed: N=100 ở 10^4, N=1000 ở 10^5 => N=10 ở 10^3. Điểm await có crash: workload khói
# chỉ có ~9 điểm nên đặt 8 (ngưỡng 10 của plan áp cho workload thật).
step "smoke: 10^3 seed, fault on, coverage gate"
"$VSIM" run --workload smoke --seeds 0..1000 --min-fault-hits 10 --min-crash-sites 8
step "smoke: 10^3 seed, fault off (lần chạy sạch, hiệu chỉnh heal)"
"$VSIM" run --workload smoke --seeds 0..1000 --faults off >/dev/null
# PrimaryBackupRegister (phase 07B): 10^4 seed bản đúng phải sạch. Workload không dùng đĩa nên --min-fault-hits (áp cho cả
# 16 loại) không dùng được: tự kiểm >= 100 lần chạm ở 10^4 cho đúng các loại mà nó chạm. Điểm await có crash đo được 10 (APPLY/READ là sleep có nhãn).
step "register: 10^4 seed bản đúng, fault on, coverage gate"
REG_OUT=$("$VSIM" run --workload register --seeds 0..10000 --min-crash-sites 10)
echo "$REG_OUT" | sed -n '1,3p'
for k in machine_crash process_crash latency_tail conn_drop partition_sym partition_asym heal partition_blocked silent_peer_death rechunk; do
  echo "$REG_OUT" | awk -v k="$k" '$1==k && $2>=100 {ok=1} END {exit !ok}' || { echo "FAIL: register chạm $k < 100 lần"; exit 1; }
done
step "durablelog: 10^4 seed sạch, fault on, coverage gate (N=100 mọi fault kind, >=10 điểm crash)"
"$VSIM" run --workload durablelog --seeds 0..10000 --min-fault-hits 100 --min-crash-sites 10
# coord-register (M2a phase 04, gate A2): quorum register của ba coordinator + 2..4 ứng viên đua + peeker; crash process/máy,
# xé, bit flip, zombie write, sync lỗi, partition. Cùng cách với `register`: >= 100 hit ở 10^4 cho mọi loại fault mà workload chạm
# (không có `meta_lost`: file tạo một lần và `sync_dir` ngay). `--liveness-k` mặc định: HEAL_BASE đã phủ lần khởi động lại chờ
# zombie 60 ms. D1/D2/D3 được `crates/vanta-workload/tests/coord_register.rs` kiểm (seed fail đầu tiên đã đo, repro khớp digest).
step "coord-register: 10^4 seed bản đúng, fault on, coverage gate (oracle trạng thái bền a-d + liveness solo)"
CR_OUT=$("$VSIM" run --workload coord-register --seeds 0..10000 --min-crash-sites 10) || { echo "$CR_OUT"; exit 1; }
echo "$CR_OUT" | sed -n '1,3p'
for k in machine_crash process_crash subset_loss torn_write sync_error bit_flip zombie_write latency_tail conn_drop partition_sym partition_asym heal partition_blocked silent_peer_death rechunk; do
  echo "$CR_OUT" | awk -v k="$k" '$1==k && $2>=100 {ok=1} END {exit !ok}' || { echo "FAIL: coord-register chạm $k < 100 lần"; exit 1; }
done
echo "$CR_OUT" | awk '$1=="boots_corrupt" && $2>=100 {ok=1} END {exit !ok}' || { echo "FAIL: coord-register có < 100 lần Corrupt boot (inject không chạm)"; exit 1; }
step "coord-register: 10^3 seed fault off (lần chạy sạch, hiệu chỉnh heal)"
"$VSIM" run --workload coord-register --seeds 0..1000 --faults off >/dev/null
# log-server (M2a phase 02, cổng A0): log bền chạy một mình. Scenario chạy ở ROOT (không bị partition/crash) nên
# `partition_blocked` luôn 0 và `--min-fault-hits` (áp cho cả 16 loại) không dùng được: tự kiểm >= 100 lần chạm cho các
# loại nó chạm được (`partition_*`, `heal` không có người nghe). Điểm await có crash >= 10.
step "log-server: 10^4 seed sạch, fault on (coverage gate)"
LS_OUT=$("$VSIM" run --workload log-server --seeds 0..10000 --min-crash-sites 10) || { echo "$LS_OUT"; exit 1; }
echo "$LS_OUT" | sed -n '1,3p'
for k in machine_crash subset_loss torn_write meta_lost sync_error bit_flip zombie_write process_crash latency_tail conn_drop silent_peer_death rechunk; do
  echo "$LS_OUT" | awk -v k="$k" '$1==k && $2>=100 {ok=1} END {exit !ok}' || { echo "FAIL: log-server chạm $k < 100 lần"; exit 1; }
done
step "log-server: 10^3 seed, fault off (lần chạy sạch, hiệu chỉnh heal)"
"$VSIM" run --workload log-server --seeds 0..1000 --faults off >/dev/null
# Mỗi bug phải bị bắt: p thấp nhất đo được là LB11 ~1.2% (docs/bug-catalog.md), nên 2000 seed gần như chắc chắn có fail.
for B in lb4 lb5 lb11 k8 d4 d17 d18; do
  step "log-server-$B: phải đỏ trong 2000 seed"
  if "$VSIM" run --workload "log-server-$B" --seeds 0..2000 >/dev/null 2>&1; then echo "FAIL: log-server-$B không bị bắt"; exit 1; fi
done
# btree-engine (M3a phase 02, ADR-0018): engine B+tree COW chạy một mình với fault đĩa (LSE, write chuyển hướng, đĩa đầy).
# 10^3 seed ở đây; cổng 10^5 (bản đúng) và 10^4 (mỗi mutant) chạy ở soak.yml. Mutant có p thấp nhất ~2% (E14), nên 1000 seed đủ.
step "btree-engine: 10^3 seed sạch, fault on"
"$VSIM" run --workload btree-engine --seeds 0..1000 >/dev/null
step "btree-engine: 300 seed, fault off (lần chạy sạch, hiệu chỉnh heal)"
"$VSIM" run --workload btree-engine --seeds 0..300 --faults off >/dev/null
for B in e1 e2 e3 e4 e5 e6 e7 e8 e9 e10 e11 e12 e13 e14; do
  step "btree-engine-$B: phải đỏ trong 1000 seed"
  if "$VSIM" run --workload "btree-engine-$B" --seeds 0..1000 >/dev/null 2>&1; then echo "FAIL: btree-engine-$B không bị bắt"; exit 1; fi
done
step "codec-fuzz: 10^4 seed (ADR-0013 D2: decode là hàm toàn phần, panic hoặc treo = đỏ)"
"$VSIM" run --workload codec-fuzz --seeds 0..10000
step "codec-fuzz-kv: 10^4 seed (mọi message của đường transaction M1: decode toàn phần, roundtrip, cắt cụt, byte thừa)"
"$VSIM" run --workload codec-fuzz-kv --seeds 0..10000
# kv-random (M1 phase 05): crash storage/client, partition tường minh giữa vai trò, liveness trong heal. Như `register`: workload
# không dùng đĩa nên `--min-fault-hits` (áp cho cả 16 loại) không dùng được; tự kiểm >= 100 lần chạm ở 10^4 cho đúng các loại
# nó chạm (`sync_error` bật từ phase 05a của M2a: coordinator và log tự crash khi `sync` lỗi; crash máy, chết im lặng, mất AZ và
# partition AZ bật từ phase 06b). `process_crash` chỉ đếm crash do lịch fault (kill client lúc heal không đếm).
# Điểm crash CÓ NHÃN (`crash_point()` trong vanta-kv): xem cổng bên dưới. `--liveness-k 3`: k=2 qua 1500 seed, k=1 đỏ 1/300
# (review phase 05) nên 3 là mức đã đo xanh ở 10^4.
step "kv-random: 10^4 seed, fault on (đường commit M1 + crash storage/client + liveness heal; coverage gate)"
KV_OUT=$("$VSIM" run --workload kv-random --seeds 0..10000 --liveness-k 3) || { echo "$KV_OUT"; exit 1; }
echo "$KV_OUT" | sed -n '1,3p'
for k in process_crash machine_crash silent_peer_death az_loss az_partition sync_error latency_tail conn_drop partition_sym partition_asym heal partition_blocked rechunk; do
  echo "$KV_OUT" | awk -v k="$k" '$1==k && $2>=100 {ok=1} END {exit !ok}' || { echo "FAIL: kv-random chạm $k < 100 lần"; exit 1; }
done
echo "$KV_OUT" | grep '^crash await points'
# Nhãn recovery (phase 05a, `Workload::stats`): master chết đúng khi vào bước k của recovery R3 và zombie master (còn chạy sau khi
# gen cao hơn đã `read`). Mỗi nhãn >= 100 hit ở 10^4 seed (N tỉ lệ như trên; số đo ở 10^3 seed: thấp nhất 579).
for k in crash_step_1 crash_step_2 crash_step_3 crash_step_4 crash_step_5 crash_step_6 crash_step_7 crash_step_8 zombie_master; do
  echo "$KV_OUT" | awk -v k="$k" '$1==k && $2>=100 {ok=1} END {exit !ok}' || { echo "FAIL: kv-random chạm nhãn recovery $k < 100 lần"; exit 1; }
done
# Cổng chỉ đếm các dòng gọi `crash_point()` lấy từ source (thêm/bớt điểm không phải sửa ci tay): `--min-crash-sites` đếm cả
# await không nhãn (rpc.rs, sleep thường trong storage.rs) nên không dùng được cho việc này. Mỗi điểm phải >= KV_SITE_MIN hit
# ở 10^4 seed (số đo sau STEP = 200 us: thấp nhất 33; ngưỡng 10 chừa dư để đổi digest không làm điểm rơi về 0 mà không ai biết),
# và phải có >= KV_SITES_FLOOR điểm (xoá một điểm thì đỏ; tăng khi thêm điểm có ý nghĩa). Phase 03 xoá điểm đầu vòng kéo của storage
# (0 hit ở 10^4 seed sau khi `pull` thành long-poll trên 3 log) nên 9 -> 8.
KV_SITE_MIN=10
KV_SITES_FLOOR=8
KV_SITES=$(grep -rn --include='*.rs' 'crash_point()\.await' crates/vanta-kv/src | awk -F: '{print $1 ":" $2}')
KV_N=$(echo "$KV_SITES" | grep -c .)
[ "$KV_N" -ge "$KV_SITES_FLOOR" ] || { echo "FAIL: source chỉ có $KV_N điểm crash_point() (< $KV_SITES_FLOOR)"; exit 1; }
KV_LOW=$(awk -v min="$KV_SITE_MIN" 'NR==FNR {want[$1]=0; next} {split($1, a, ":"); k=a[1] ":" a[2]; if (k in want) want[k]+=$2}
  END {for (k in want) if (want[k] < min) print k, want[k]}' <(echo "$KV_SITES") <(echo "$KV_OUT") | sort)
[ -z "$KV_LOW" ] || { echo "FAIL: điểm crash_point() có < $KV_SITE_MIN hit ở 10^4 seed:"; echo "$KV_LOW"; exit 1; }
echo "ok  $KV_N điểm crash có nhãn, mỗi điểm >= $KV_SITE_MIN hit"
# Ba workload gate của M1 phase 06 (bank, write-skew, register): cùng topology/fault với kv-random nên không cần cổng crash riêng
# (điểm crash lấy từ source đã được kv-random phủ). Mỗi cái 10^3 seed (plan M2a: recovery nâng chi phí seed lên ~230 ms) fault bật +
# cùng cờ coverage (N = 10 ở 10^3), nhãn recovery và `--liveness-k 3`.
for W in kv-bank kv-write-skew kv-register; do
  step "$W: 10^3 seed, fault on (witness + bất biến riêng + recovery; coverage gate)"
  W_OUT=$("$VSIM" run --workload "$W" --seeds 0..1000 --liveness-k 3) || { echo "$W_OUT"; exit 1; }
  echo "$W_OUT" | sed -n '1,3p'
  for k in process_crash machine_crash silent_peer_death az_loss az_partition sync_error latency_tail conn_drop partition_sym partition_asym heal partition_blocked rechunk \
    crash_step_1 crash_step_2 crash_step_3 crash_step_4 crash_step_5 crash_step_6 crash_step_7 crash_step_8 zombie_master; do
    echo "$W_OUT" | awk -v k="$k" '$1==k && $2>=10 {ok=1} END {exit !ok}' || { echo "FAIL: $W chạm $k < 10 lần"; exit 1; }
  done
done
# `--preload-bytes` (phase 05a): lịch sử ~64 MiB trước client, chỉ cần chạy xanh (số đo thời gian là việc của 06b).
step "kv-random --preload-bytes 64 MiB: 3 seed, fault on"
"$VSIM" run --workload kv-random --seeds 0..3 --liveness-k 3 --preload-bytes 67108864 --watchdog 300 >/dev/null
step "determinism: 200 seed, lần chạy thứ hai ở process mới (env sạch, -j khác)"
"$VSIM" determinism --workload smoke --seeds 0..200
step "determinism: debug vs release, 50 seed"
scripts/determinism-dr.sh smoke 0..50
step "golden digest (20 seed): đỏ nếu digest đổi mà SEED_EPOCH không tăng"
"$VSIM" golden
step "baseline alloc (20 seed/workload golden): đỏ nếu số alloc/byte lệch golden/allocs.txt"
"$VSIM" allocs
step "vanta-sim-run không sinh dữ liệu cho sim (grep)"
scripts/check-sim-run.sh
step "test vanta-io (IoBuf)"
"${ENV_CARGO[@]}" cargo test -p vanta-io -q
step "facade I/O type-check không-sim (cùng chữ ký với sim)"
"${ENV_CARGO[@]}" cargo test -p vanta-rt --test facade_api -q
step "buggify!() là hằng false ở bản không-sim"
"${ENV_CARGO[@]}" cargo test -p vanta-rt --test buggify_off -q
step "semantics chung trên backend thật (cùng file chạy ở sim trong bước trên). ASAN/kill9: scripts/asan.sh, scripts/kill9.sh (ngoài CI)"
"${ENV_CARGO[@]}" cargo test -p vanta-rt --test semantics -q
step "RPC framing trên backend thật (cùng file tests/rpc.rs chạy đủ ở sim trong bước harness; ở đây các test cần sim tự bỏ qua)"
"${ENV_CARGO[@]}" cargo test -p vanta-kv --test rpc -q

step "clippy (thường, -D warnings)"
"${ENV_CARGO[@]}" cargo clippy --workspace --all-targets -q -- -D warnings
step "clippy (--cfg vanta_sim, -D warnings)"
RUSTFLAGS="--cfg vanta_sim" CARGO_TARGET_DIR="$SIM_DIR" cargo clippy --workspace --all-targets -q -- -D warnings

step "bảng lints của fixture khớp workspace"
diff <(sed -n '/^\[workspace.lints.rust\]/,$p' Cargo.toml) <(sed -n '/^\[workspace.lints.rust\]/,$p' guardrail-fixtures/Cargo.toml)
test "$(readlink guardrail-fixtures/clippy.toml)" = ../clippy.toml

step "cấu trúc: cfg(vanta_sim), allow, forbid(unsafe), build.rs, proc-macro, crate ngoài"
scripts/check-structure.sh crates/*

step "kiểm kê unsafe/atomic (docs/unsafe-inventory.txt)"
scripts/check-inventory.sh

step "DAG crate theo lớp (docs/layers.txt)"
scripts/check-layers.sh

step "cargo deny (bans, licenses, sources)"
cargo deny --log-level error check bans licenses sources

step "gate feature"
scripts/check-features.sh

step "symbol"
scripts/check-symbols.sh

step "aarch64 (qemu, tuỳ chọn): digest sim khớp x86_64 (ADR-0013 A6)"
# VANTA_SKIP_QEMU=1: bỏ bước này khi chạy local (workload kv chạy dưới qemu quá chậm, watchdog 30 s); `cross-arch` của GitHub kiểm.
if [ "${VANTA_SKIP_QEMU:-0}" = 1 ]; then
  echo "SKIP aarch64: VANTA_SKIP_QEMU=1; GitHub CI (cross-arch.yml) là nơi kiểm có thẩm quyền"
elif command -v qemu-aarch64-static >/dev/null && rustup target list --installed 2>/dev/null | grep -qx aarch64-unknown-linux-musl; then
  A64_DIR="$ROOT/target/sim-aarch64"
  RUSTFLAGS="--cfg vanta_sim -C linker=rust-lld" CARGO_TARGET_DIR="$A64_DIR" \
    cargo build --release -q -p vanta-sim-run --bin vsim --target aarch64-unknown-linux-musl
  A64_OUT="$A64_DIR/digests"; mkdir -p "$A64_OUT"
  VSIM="qemu-aarch64-static $A64_DIR/aarch64-unknown-linux-musl/release/vsim" scripts/arch-digests.sh "$A64_OUT/aarch64.txt"
  VSIM="$VSIM" scripts/arch-digests.sh "$A64_OUT/x86_64.txt"
  if ! cmp "$A64_OUT/x86_64.txt" "$A64_OUT/aarch64.txt"; then
    diff "$A64_OUT/x86_64.txt" "$A64_OUT/aarch64.txt" | head || true
    echo "FAIL: digest x86_64 và aarch64 lệch nhau"; exit 1
  fi
  echo "ok  digest x86_64 == aarch64 (qemu)"
else
  echo "SKIP aarch64: không có qemu/target; GitHub CI (cross-arch.yml) là nơi kiểm có thẩm quyền"
fi

step "fixtures clippy: mỗi fixture phải đỏ ĐÚNG lint mong đợi"
cd guardrail-fixtures
export CARGO_TARGET_DIR="$FX_DIR"
while IFS=$'\t' read -r name lint; do
  pkg="fx-${name//_/-}"
  rc=0; out=$("${ENV_CARGO[@]}" cargo clippy -q -p "$pkg" --message-format=json 2>/dev/null) || rc=$?
  codes=$(jq -r 'select(.reason=="compiler-message") | .message.code.code // empty' <<<"$out" | sort -u)
  if [ "$rc" -eq 0 ]; then echo "FAIL: $name xanh (phải đỏ)"; exit 1; fi
  if ! grep -qx "$lint" <<<"$codes"; then echo "FAIL: $name đỏ nhưng không có $lint (có: $(echo $codes))"; exit 1; fi
  echo "ok  $name -> $lint"
done < expected.tsv

step "fixture phủ: mọi mục trong clippy.toml phải nổ"
want=$(sed 's/#.*//' ../clippy.toml | grep -oE '^\s*"[^"]+"' | tr -d ' "' | grep -vx 'rand::thread_rng' | sort -u)
out=$("${ENV_CARGO[@]}" cargo clippy -q -p fx-coverage --message-format=json 2>/dev/null) || true
got=$(jq -r 'select(.reason=="compiler-message") | .message.message' <<<"$out" | sed -nE 's/^use of a disallowed (method|type|macro) `(.*)`$/\2/p' | sort -u)
if ! diff <(echo "$want") <(echo "$got"); then echo "FAIL: clippy.toml và fixture phủ lệch nhau (< chưa nổ, > thừa)"; exit 1; fi
echo "ok  $(echo "$want" | wc -l) mục đều nổ"

step "fixtures cấu trúc: mỗi fixture phải đỏ đúng TAG"
for pair in cfg_outside_rt:CFG build_rs:BUILDRS proc_macro_dep:PROCMACRO allow_disallowed:ALLOW-DISALLOWED allow_unsafe_elsewhere:ALLOW-UNSAFE \
  dup_allow_unsafe/vanta-rt:ALLOW-DUP dup_allow_macros/vanta-rt:ALLOW-DUP tl_outside_raw/vanta-rt:THREAD-LOCAL allow_macros_elsewhere/vanta-rt:ALLOW-DISALLOWED \
  repr_c:REPR repr_align:REPR repr_c_late:REPR arch_intrinsic:ARCH arch_cfg_macro:ARCH arch_in_exempt/vanta-rt-real:ARCH arch_cfg_nested:ARCH; do
  n=${pair%%:*}; tag=${pair##*:}
  rc=0; out=$(../scripts/check-structure.sh "structure/$n") || rc=$?
  if [ "$rc" -eq 0 ]; then echo "FAIL: $n xanh (phải đỏ)"; exit 1; fi
  grep -q "^FAIL\[$tag\]" <<<"$out" || { echo "FAIL: $n không có FAIL[$tag]: $out"; exit 1; }
  echo "ok  $n -> $tag"
done

step "fixtures lớp crate: mỗi fixture phải đỏ đúng TAG"
for pair in up:LAYER-UP undeclared:LAYER-UNDECLARED only:LAYER-ONLY; do
  n=${pair%%:*}; tag=${pair##*:}
  rc=0; out=$(../scripts/check-layers.sh "layers/$n/Cargo.toml") || rc=$?
  if [ "$rc" -eq 0 ]; then echo "FAIL: layers/$n xanh (phải đỏ)"; exit 1; fi
  grep -q "^FAIL\[$tag\]" <<<"$out" || { echo "FAIL: layers/$n không có FAIL[$tag]: $out"; exit 1; }
  echo "ok  layers/$n -> $tag"
done

step "tự kiểm SIZE: tệp 1501 dòng, và crate > 8000 dòng, phải đỏ (cả crate miễn trừ)"
SZ="$ROOT/target/size-selftest"
rm -rf "$SZ"
mkdir -p "$SZ/core/big/src" "$SZ/exempt/vanta-sim-run/src" "$SZ/total/many/src"
seq 1501 | sed 's@.*@//@' > "$SZ/core/big/src/lib.rs"
seq 1501 | sed 's@.*@//@' > "$SZ/exempt/vanta-sim-run/src/lib.rs"
for i in 1 2 3 4 5 6; do seq 1400 | sed 's@.*@//@' > "$SZ/total/many/src/m$i.rs"; done
for d in core/big exempt/vanta-sim-run total/many; do
  # Cargo.toml không có: các FAIL khác (METADATA...) được chấp nhận, chỉ cần có FAIL[SIZE].
  out=$(../scripts/check-structure.sh "$SZ/$d" 2>/dev/null) || true
  grep -q '^FAIL\[SIZE\]' <<<"$out" || { echo "FAIL: $d không có FAIL[SIZE]: $out"; exit 1; }
  echo "ok  $d -> SIZE"
done
rm -rf "$SZ"

printf '\nCI OK\n'
