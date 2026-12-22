# Rào chắn tất định (phase 01)

Chạy tất cả: `scripts/ci.sh`. Lý do tồn tại: ADR-0001/0002 và red-team F5/F6 của plan M0.

## Crate nào chịu luật nào
| Crate | Vai trò | Luật |
|---|---|---|
| `vanta-rt`, `vanta-io`, `vanta-btree`, `vanta-kv`, `vanta-sim`, `vanta-workload` | lõi | `[lints] workspace = true` + `clippy.toml` gốc (ban list) |
| `vanta-rt-real`, `vanta-sim-run` | miễn trừ | `[lints]` riêng (chỉ check-cfg + `allow_attributes_without_reason`), `clippy.toml` rỗng |

Cơ chế miễn trừ: clippy lấy `clippy.toml` gần nhất đi lên từ thư mục crate và không merge, nên file rỗng trong crate miễn trừ tắt ban list mà không cần `allow(clippy::disallowed...)` ở bất kỳ đâu. CI grep `allow(clippy::disallowed` ở crate lõi phải ra 0, ngoại trừ dòng kiểm toán nêu dưới.

## Kiểu dùng chung của bề mặt I/O: `vanta-io` (phase 03)
`IoBuf`, `IoError`, `Addr`, `MachineId` xuất hiện trong chữ ký của cả hai backend. `vanta-rt` dưới sim không được
link `vanta-rt-real`, và `vanta-rt-real` không được phụ thuộc `vanta-rt`, nên các kiểu này nằm trong crate lõi
`vanta-io`: không `cfg(vanta_sim)`, không `std::fs`/`std::net`, `#![forbid(unsafe_code)]` (`IoBuf` căn 512B bằng
`Vec<u8>` cấp dư + độ lệch, không `unsafe`), không phụ thuộc ngoài. Cả `vanta-rt` và `vanta-rt-real` phụ thuộc vào đây.
Bề mặt `vanta_rt::{File, Conn, Listener, disk, net}` là facade: `cfg(vanta_sim)` chọn `vanta_rt::sim`, ngược lại
`vanta_rt_real`; `vanta-rt/tests/facade_api.rs` biên dịch ở cả hai cfg để bắt lệch chữ ký.

## Mỗi luật do cái gì thực thi
| Luật | Thực thi | Fixture |
|---|---|---|
| Đồng hồ, thread, env, process, fs, net, `RandomState::new` | `clippy::disallowed_methods` (`clippy.toml`, path đầy đủ) | `guardrail-fixtures/clippy/*` |
| `HashMap`/`HashSet`/`RandomState`/`Instant`/`SystemTime` | `clippy::disallowed_types` | `hashmap`, `hashset`, ... |
| `thread_local!` | `clippy::disallowed_macros` (mọi crate lõi trừ `vanta-rt`); ở `vanta-rt` xem "Hai ngoại lệ kiểm toán" | `thread_local`, `structure/tl_outside_raw` |
| `f32`/`f64` | `disallowed_types` (chấp nhận kiểu nguyên thủy) + `float_arithmetic` + `float_cmp` | `float_type`, `float_arith`, `float_cmp` |
| `unsafe` | `unsafe_code = deny` (workspace), `#![forbid(unsafe_code)]` ở `vanta-sim`/`vanta-workload`; `vanta-rt` chỉ `allow` ở `exec/mod.rs` (`mod raw`) | `unsafe_outside_raw`, `allow_unsafe_elsewhere`, `structure/dup_allow_unsafe` |
| `allow` không lý do | `clippy::allow_attributes_without_reason = deny` | `allow_without_reason` |
| `cfg(vanta_sim)` gõ sai | `unexpected_cfgs = deny` + `check-cfg` | (CI build đỏ) |
| `cfg(vanta_sim)` ngoài `vanta-rt`/`vanta-rt-real` | `scripts/check-structure.sh` (grep) | `structure/cfg_outside_rt` |
| `build.rs`, proc-macro, crate ngoài dưới sim | `scripts/check-structure.sh` | `structure/build_rs`, `proc_macro_dep` |
| `to_ne_bytes`/`from_ne_bytes` (mọi `uN`/`iN` từ 16 bit), `usize`/`isize` `{to,from}_{le,be,ne}_bytes` (ADR-0013 A1) | `clippy::disallowed_methods` | `coverage` (phủ cả 28 mục) |
| `repr(C/packed/transparent/align)` ở crate lõi (ADR-0013 A1) | `scripts/check-structure.sh` (tag `REPR`) | `structure/repr_c`, `repr_align`, `repr_c_late` |
| `cfg(target_arch/endian/pointer_width/feature)`, `core::arch`, `*_feature_detected` ở mọi crate, kể cả miễn trừ (ADR-0013 A3/A4) | `scripts/check-structure.sh` (tag `ARCH`) | `structure/arch_intrinsic`, `arch_cfg_macro`, `arch_in_exempt` |
| Format dây/đĩa khoá từng byte, đổi format phải tăng `FORMAT_EPOCH` (ADR-0013 D2) | golden byte fixture: bảng hex `GOLDEN` + `golden_fixture_pins_every_byte` trong `crates/vanta-io/src/frame.rs` (test đỏ in hex mới, không có công cụ `--update`); mỗi format sau thêm bảng của nó | thử tay: đổi một byte trong `encode_frame` mà không sửa bảng thì test đỏ |
| Decode là hàm toàn phần: byte bất kỳ cho `Err`, không panic, không treo (ADR-0013 D2) | workload `codec-fuzz` (`crates/vanta-workload/src/codec_fuzz.rs`): byte từ `Rng` của sim, gọi `Reader`, `decode_frame`, `FrameReader`, `decode_message`; 10^4 seed ở `scripts/ci.sh`; message của đường transaction M1 (`vanta-kv::msg`, phase 03a) do workload `codec-fuzz-kv` (cùng file) gọi, golden của chúng ở `crates/vanta-kv/src/msg.rs` (`golden_fixture_pins_every_byte`); `codec-fuzz` giữ nguyên để digest của nó không đổi | thử tay: đổi `Reader::take` sang `split_at` thì seed panic |
| Allowlist crate + feature | `deny.toml` + `scripts/check-features.sh` (snapshot `approved-features.txt`) | |
| Symbol libc trong binary sim | `scripts/check-symbols.sh` | tự kiểm trong script |

## Hai ngoại lệ kiểm toán trong `vanta-rt` (phase 02)
Executor cần con trỏ `CURRENT` thread-local và vtable `RawWaker`, nên `vanta-rt` có đúng hai ngoại lệ, mỗi loại đúng một dòng, đúng một tệp:

| Ngoại lệ | Dòng duy nhất | Vì sao ở đó |
|---|---|---|
| `unsafe_code` | `#[allow(unsafe_code, ..)] mod raw;` trong `crates/vanta-rt/src/exec/mod.rs` | module `exec::raw`: waker vtable, deref `CURRENT` |
| `clippy::disallowed_macros` | `#![allow(clippy::disallowed_macros, ..)]` trong `crates/vanta-rt/src/lib.rs` | cho `thread_local!` của `exec::raw` |

Clippy bỏ qua `allow(clippy::disallowed_macros)` đặt trên module, item, hay chính lời gọi macro dạng item (đã thử cả ba): chỉ allow ở gốc crate mới có tác dụng. Ngoại lệ này tắt lint macro của cả `vanta-rt`, nên `scripts/check-structure.sh` bù để guardrail vẫn có nghĩa:
- `clippy.toml` chỉ được cấm đúng một macro, `std::thread_local` (thêm macro vào danh sách cấm mà không xem lại ngoại lệ thì CI đỏ, tag `THREAD-LOCAL`);
- `thread_local!` chỉ được xuất hiện đúng một lần trong `vanta-rt`, trong `exec/raw.rs` (tag `THREAD-LOCAL`);
- mỗi dòng allow ở trên không được nhân đôi (tag `ALLOW-DUP`) và không được xuất hiện ở tệp khác (tag `ALLOW-UNSAFE` / `ALLOW-DISALLOWED`).
Bất kỳ `allow(clippy::disallowed...)` nào khác trong crate lõi vẫn là `ALLOW-DISALLOWED`. Crate lõi khác (`vanta-sim`, `vanta-workload`) không có ngoại lệ nào, clippy vẫn tự chặn `thread_local!` ở đó (fixture `thread_local`).

Mỗi mục trong `clippy.toml` có mặt trong `guardrail-fixtures/coverage`; CI khẳng định tập lint nổ == tập mục trong file. Mỗi fixture bị khẳng định đỏ **đúng lint mong đợi** (đọc `code` từ JSON của clippy).

Thêm/sửa một mục `clippy.toml`: sửa luôn `guardrail-fixtures/coverage/src/lib.rs`. Đổi cây dependency: `scripts/check-features.sh --update` rồi review diff.

## Kiểm kê unsafe/atomic (ADR-0013 A5)
`docs/unsafe-inventory.txt` liệt kê số site `unsafe`/`Atomic*`/`Ordering::*`/`static mut` theo từng tệp (mọi crate, kể cả miễn trừ; `crates/*/src` và `crates/*/tests`; bỏ dòng comment). `scripts/check-inventory.sh` (ci.sh, có tự kiểm) đỏ với `FAIL[INVENTORY]` khi số site của một tệp lệch danh sách. Thêm hay bớt site có chủ ý: chạy `scripts/check-inventory.sh --update`, review diff của file. Không sửa file tay.

Khi port ARM (mô hình bộ nhớ lỏng hơn TSO), audit từng tệp trong danh sách: `Ordering` đã đủ mạnh chưa, có ngầm giả định TSO không. Đếm theo tệp, nên thêm một site và bớt một site trong cùng tệp thì vẫn xanh (tệp vẫn nằm trong checklist). Script không phân tích ngữ nghĩa.

## Lớp crate (ADR-0013 K1)

`docs/layers.txt` khai báo lớp của từng crate; `scripts/check-layers.sh` (ci.sh, bước "DAG crate theo lớp") đọc `cargo metadata` và đối chiếu. Crate chỉ được phụ thuộc crate ở lớp thấp hơn; cùng lớp thì chỉ crate khai báo phía trên trong file. `only:<crate>,...` giới hạn ai được phụ thuộc vào crate đó (ví dụ `vanta-rt-real` chỉ cho `vanta-rt`, `vanta-sim-run`). Phụ thuộc `dev` được miễn `LAYER-UP` nhưng vẫn chịu `LAYER-ONLY`.

| TAG | Nghĩa |
|---|---|
| `LAYER-UNDECLARED` | crate có trong workspace mà không có trong `layers.txt`, hoặc ngược lại |
| `LAYER-UP` | phụ thuộc lên lớp cao hơn (hoặc cùng lớp nhưng khai báo phía dưới) |
| `LAYER-ONLY` | phụ thuộc vào crate có `only:` mà mình không nằm trong danh sách |

**Tạo crate mới (K1):** thêm một dòng vào `docs/layers.txt` trong cùng commit, chọn lớp thấp nhất đủ dùng (lớp 2 là chỗ của crate domain M1+; `vanta-sim`/`vanta-workload` ở lớp 3 nên domain không thể phụ thuộc harness/checker). Cần lớp mới hoặc nới `only:` thì nêu lý do trong message commit. Fixture tự kiểm: `guardrail-fixtures/layers/{up,undeclared,only}`.

**Ngưỡng kích thước** (`check-structure.sh`, TAG `SIZE`, mọi crate kể cả miễn trừ): một tệp `.rs` trong `src/` > 1500 dòng, hoặc tổng `src/` của crate > 8000 dòng (đếm `wc -l`, gồm dòng trống và comment). Đây là ngưỡng cứng, không phải ratchet: chạm ngưỡng thì phải quyết định tách (có lý do) hoặc nâng ngưỡng bằng một commit có lý do. Ngoại lệ có lý do: `vanta-workload` có trần 16000 (mỗi workload kèm oracle riêng và ADR-0013 K1 cấm tách crate theo số dòng; nâng lên 12000 ở M2a phase 04 khi thêm `coord-register`, lên 16000 ở M3a phase 02 khi thêm `btree-engine` cùng oracle theo sector); `vanta-kv` có trần 10000 (hệ KV nhiều vai trò của M2a; nâng ở phase 06a khi thêm failure detector). Tự kiểm: `ci.sh` sinh crate tạm trong `target/size-selftest/` (tên thường, `vanta-sim-run`, và tổng > 8000).

## Baseline alloc (ADR-0013 D1)
`vsim allocs` đếm số alloc và byte yêu cầu của `run(seed)` cho 20 seed (0..20) mỗi workload golden, so với `golden/allocs.txt`, tolerance 0: tăng hay giảm đều đỏ, thông báo in từng dòng `workload seed: allocs A→B (+d), bytes X→Y` kèm tổng mỗi workload. Sim đơn luồng và `vsim` chạy mỗi seed một thread nên số đếm tất định; lệnh tự kiểm `-j1` so với `-jN` và đỏ nếu khác nhau.
- Chỉ gate ở release x86_64 (debug bị từ chối: LLVM bỏ alloc ở release mà debug thì không). Đo ở `crates/vanta-sim-run/src/alloc_count.rs` (`#[global_allocator]` bọc `System`, bộ đếm `thread_local!` const, đếm `alloc`/`alloc_zeroed`/`realloc`, không đếm dealloc), reset/read nằm trong closure `catch_unwind` quanh `run(seed)` ở `runner.rs`.
- Đổi có chủ ý (đường dữ liệu dài hơn hoặc ngắn đi, đổi toolchain làm `std` đổi alloc): `vsim allocs --update` (build release sim), commit diff của `golden/allocs.txt`. Không gắn với `SEED_EPOCH`.
- Digest (`vsim golden`): đổi lịch hay cách rút RNG ⇒ tăng `SEED_EPOCH` rồi `--update`. Tính cả RNG do workload rút (đổi mix thao tác, thêm/bớt một lần `below`), không chỉ executor và swarm: cùng seed đã không còn cùng lịch sử. `SEED_EPOCH` chỉ là nhãn, tăng nó không đổi digest nào. Chỉ byte do workload gửi/ghi đổi (lịch và RNG giữ nguyên, ví dụ thêm framing) thì được `vsim golden --update --force` không tăng epoch, nhưng commit message phải nêu lý do và nói rõ lịch không đổi. Không dùng `--force` cho thay đổi nào khác.
## Tất định chéo kiến trúc (ADR-0013 A6)
- **Phạm vi**: chỉ sim. Digest của 1000 seed cho mỗi workload golden (>= 3) phải giống hệt giữa x86_64 và aarch64. Không
  chạy `cargo test` hay backend thật (io_uring) trên ARM, không gate alloc trên aarch64.
- **Một script, hai nơi gọi**: `scripts/arch-digests.sh <out-file>` (biến `VSIM` là lệnh, có thể có tiền tố qemu) chạy
  `vsim golden` rồi `vsim digests` từng workload; hai nơi chạy rồi `cmp` hai tệp.
- **GitHub là nơi có thẩm quyền**: `.github/workflows/cross-arch.yml` build native trên `ubuntu-24.04` và
  `ubuntu-24.04-arm`, job `compare` chạy `cmp`, tự chạy mỗi lần push. Repo public nên runner ARM không tính phút.
- **Workflow khác trên GitHub** (máy local dùng chung, không chạy kiểm dài ở local): `ci.yml` chạy `scripts/ci.sh` đầy đủ mỗi
  lần push; `soak.yml` (chạy tay) chạy
  `vsim run` chia shard cho cổng 10⁵/10⁶ và đo catalog; `determinism.yml` (chạy tay) chạy determinism ở process mới và
  debug vs release cho từng workload.
- **Local tuỳ chọn**: `ci.sh` có bước "aarch64 (qemu, tuỳ chọn)" (target dir `target/sim-aarch64`). Muốn chạy thật:
  cài `qemu-aarch64-static` và `rustup target add aarch64-unknown-linux-musl`; thiếu một trong hai thì bước in `SKIP`.
  `VANTA_SKIP_QEMU=1` bỏ hẳn bước này (workload kv dưới qemu quá chậm).
  Không thêm `targets` vào `rust-toolchain.toml` để máy khác khỏi tải target không dùng.
- **Fixture âm** (thử tay, không commit): làm digest của một workload phụ thuộc `cfg!(target_arch = "aarch64")` thì
  bước aarch64 của `ci.sh` đỏ ở `cmp`.

## Lỗ hổng đã biết
- **`REPR`/`ARCH` theo dòng**: grep từng dòng, nên attribute bị ngắt dòng (`#[cfg(\n target_arch = ..)]`, `#[repr(\n C)]`), code do macro sinh, và nhiều site `unsafe` trên cùng một dòng đều lọt. Lưới cuối: digest chéo kiến trúc (A6) và golden byte fixture (`vanta-io/src/frame.rs`; mỗi format M1 sau thêm bảng của nó) và `codec-fuzz` (byte ngẫu nhiên vào mọi decoder).
- **Float literal suy luận**: `let x = 1.5; x > 0.0` không bị bắt (không có tên kiểu, không phải số học, không phải `==`). Chỉ phép toán số học, so sánh bằng, và chỗ viết tên `f32`/`f64` bị bắt.
- **`UNIX_EPOCH`** là const: clippy không cấm được const. Chặn gián tiếp bằng cách cấm kiểu `SystemTime` và `Instant`.
- **`rand::thread_rng`** nằm trong ban list nhưng chưa được kiểm (crate `rand` chưa là dependency, path không phân giải được, clippy im lặng). Xoá ngoại lệ trong `ci.sh` khi/nếu `rand` vào đồ thị (hiện `deny.toml` đã chặn nó).
- **Gọi qua con trỏ/đường vòng**: clippy chỉ thấy path tường minh. Lọt: wrapper do crate ngoài cung cấp (đã chặn bằng allowlist), `libc::syscall` (chỉ ở crate miễn trừ).
- **Symbol**: `open64` và `syscall` có sẵn trong binary rỗng của Rust nên không phân biệt được. `std::fs` chỉ bị clippy chặn. Kiểm symbol là lưới thô (xem comment đầu `check-symbols.sh`).
- **Miễn trừ không bị grep** (trừ `vanta-sim-run`, phase 06): `allow(...)` trong `vanta-rt-real` không bị kiểm. Quy ước "không sinh dữ liệu cho sim" ở `vanta-sim-run` có lưới thô `scripts/check-sim-run.sh` (ci.sh, có tự kiểm): trong `src/` và `tests/` không `rand`/`getrandom`/`RandomState`/`thread_rng`/`SystemTime`, không `env::var`, `Instant` chỉ ở `runner.rs`/`determinism.rs` (đo thời gian hiển thị, watchdog). Chỉ là grep, không phải chứng minh.
- **Stub không-sim** (phase 06): `vanta-sim`/`vanta-workload` là crate lõi, cấm `cfg(vanta_sim)`, nhưng workload gọi `vanta_rt::sim::*`. `crates/vanta-rt/src/sim_stub.rs` là bản không-sim của `vanta_rt::sim` (cùng chữ ký, mọi hàm điều khiển `panic`; harness đọc `vanta_rt::SIM_BACKEND` trước khi chạy). Thêm hàm vào `sim/mod.rs` mà workload dùng thì thêm stub cùng chữ ký, nếu không build thường đỏ.
- **`memcmp`/`bcmp` trong kiểm symbol** (phase 06): binary `vsim` có hai symbol này vì so byte (khoá `&str` của `BTreeMap`, `==` trên chuỗi) chứ không do executor; `check-symbols.sh` loại chúng khỏi "ngoài baseline" vì là hàm thuần, không phải nguồn bất tất định/I/O.
- **Id executor toàn cục**: `exec/raw.rs` có thêm một `static NEXT_ID: AtomicU64` (id executor để so danh tính waker, không vào digest). Phải toàn cục vì `vsim` chạy một thread mỗi seed: bộ đếm theo thread cho hai executor cùng id, và waker gửi sang thread khác trong một `run()` sẽ đánh thức nhầm executor thay vì dính `assert!` cứng. Clippy không cấm atomic nên không cần ngoại lệ mới, và `check-structure.sh` không đổi (`thread_local!` vẫn đúng một lần). Test: `crates/vanta-sim-run/tests/exec_id.rs` (crate miễn trừ, vì `vanta-rt` cấm thread).
- **Feature của io-uring/libc** (chốt ở phase 04): `io-uring = { version = "0.7", default-features = false }`,
  `libc = { version = "0.2", default-features = false, features = ["std"] }`; kéo theo `bitflags` và `cfg-if` (không
  feature), cả hai thêm vào allowlist `deny.toml`. `approved-features.txt` được cập nhật có chủ ý: `vanta-rt` (không-sim)
  và `vanta-sim-run` (demo `kill9-log`) phụ thuộc `vanta-rt-real`. Dưới `--cfg vanta_sim` `vanta-rt` vẫn không link
  backend thật (`check-structure.sh` + `check-symbols.sh` không đổi).
- **`cargo deny advisories`** không chạy trong CI (cần mạng).
- Lưới cuối vẫn là digest chạy ở process mới (phase 06).
