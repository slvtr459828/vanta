#!/usr/bin/env bash
# Kiểm ở mức symbol: binary sim không được import libc symbol gây bất tất định / I/O thật.
#
# Cách làm (và giới hạn, nói thật):
#  - Một binary Rust rỗng ĐÃ import sẵn nhiều symbol do std (open64, pthread_self, getenv, poll, syscall...),
#    nên danh sách cấm tuyệt đối kiểu "không có `open`" vô nghĩa. Ta dùng hai lớp:
#      1. Danh sách cấm tuyệt đối cho những symbol mà binary rỗng KHÔNG import (clock_gettime, getrandom,
#         pthread_create, socket, connect, bind, ...). Thấy là đỏ.
#      2. So với baseline: tập import của binary sim phải là tập con của tập import của `fn main(){}`.
#         Bất kỳ symbol libc mới nào do vanta-rt/sim/workload/kv kéo vào đều đỏ, kể cả cái không có trong danh sách cấm.
#  - Tự kiểm: build một binary cố ý vi phạm (Instant::now, thread::spawn, TcpStream::connect, HashMap) và
#    khẳng định chính hàm kiểm này làm nó đỏ. Nếu rustc/std đổi cách import, tự kiểm sẽ đỏ trước.
#  - KHÔNG bắt được: `open64` (std rỗng đã import nên không phân biệt được std::fs với runtime của std; chỉ clippy
#    chặn); `syscall()` (có trong baseline; io_uring_setup/getrandom gọi qua `libc::syscall` không để lại tên symbol);
#    inline asm; vDSO; code chết còn sót nhưng bị gc-sections giữ lại. Đây là lưới thô, không phải chứng minh.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vanta-symbols.XXXXXX")
trap 'rm -rf "$WORK"' EXIT

FORBIDDEN="clock_gettime clock_nanosleep nanosleep gettimeofday time getrandom getentropy pthread_create
 pthread_join socket connect bind listen accept accept4 sendto recvfrom sendmsg recvmsg epoll_create1 epoll_wait
 io_uring_setup io_uring_enter fork vfork execve posix_spawn getaddrinfo open openat fopen"

imports() { nm -D --undefined-only "$1" | awk '{print $2}' | sed 's/@.*//' | sort -u; }

# check <binary> <baseline-imports-file> ; in vi phạm ra stdout, return 1 nếu có
check() {
  local bin=$1 base=$2 bad=0 got
  got=$(imports "$bin")
  for s in $FORBIDDEN; do
    if grep -qx "$s" <<<"$got"; then echo "  cấm: $s"; bad=1; fi
  done
  local extra
  # memcmp/bcmp: hàm thuần so byte (khoá `&str` của BTreeMap, `==` trên chuỗi); binary rỗng không import chỉ vì không chạy
  # executor. Không phải nguồn bất tất định/I/O nên không tính là "ngoài baseline".
  extra=$(comm -23 <(echo "$got") "$base" | grep -vxE 'memcmp|bcmp' || true)
  if [ -n "$extra" ]; then echo "  ngoài baseline: $(echo "$extra" | tr '\n' ' ')"; bad=1; fi
  return $bad
}

echo 'fn main() {}' > "$WORK/empty.rs"
rustc -O -o "$WORK/empty" "$WORK/empty.rs"
imports "$WORK/empty" > "$WORK/baseline.txt"
# Baseline không được chứa symbol cấm (trừ khi std đổi; khi đó danh sách cấm phải xem lại).
for s in $FORBIDDEN; do
  if grep -qx "$s" "$WORK/baseline.txt"; then echo "baseline rỗng đã import '$s': sửa FORBIDDEN"; exit 1; fi
done

# Tự kiểm: binary vi phạm phải bị bắt.
cat > "$WORK/bad.rs" <<'EOF'
use std::collections::HashMap;
fn main() {
    let t = std::time::Instant::now();
    let h = std::thread::spawn(|| 1);
    let _ = std::net::TcpStream::connect("127.0.0.1:1");
    let m: HashMap<u8, u8> = HashMap::new();
    println!("{:?} {:?} {}", t.elapsed(), h.join(), m.len());
}
EOF
rustc -O -o "$WORK/bad" "$WORK/bad.rs"
if check "$WORK/bad" "$WORK/baseline.txt" >"$WORK/bad.out"; then
  echo "tự kiểm hỏng: binary vi phạm không bị bắt"; exit 1
fi
echo "tự kiểm ok (binary vi phạm bị bắt: $(grep -c '' "$WORK/bad.out") dòng)"

# Binary sim thật: example của vanta-workload kéo vanta-rt + vanta-sim, build với --cfg vanta_sim, target dir riêng.
export CARGO_TARGET_DIR="$ROOT/target/sim"
(cd "$ROOT" && RUSTFLAGS="--cfg vanta_sim" cargo build --release -q -p vanta-workload --example sim_probe)
BIN="$CARGO_TARGET_DIR/release/examples/sim_probe"
echo "sim_probe imports: $(imports "$BIN" | wc -l) symbol (baseline $(wc -l <"$WORK/baseline.txt"))"
if ! check "$BIN" "$WORK/baseline.txt"; then
  echo "FAIL: binary sim import symbol bị cấm hoặc ngoài baseline"; exit 1
fi
echo "symbol check ok"
