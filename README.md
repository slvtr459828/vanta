# Vanta

Relational database phân tán, OLTP-first, viết bằng Rust. Kiến trúc unbundled kiểu FoundationDB: sequencer, commit proxy,
resolver, log, storage. Mọi dòng code lõi chạy được trong một simulator tất định: một lịch sử lỗi tái hiện được bằng một
con số seed.

Vì sao có Vanta và cách nghĩ: [`why.md`](why.md). Quyết định kiến trúc: [`docs/adr/`](docs/adr/README.md).
Lộ trình: [`docs/roadmap.md`](docs/roadmap.md).

## Cam kết đúng
- **Strict serializability.**
- **Commit đã ack thì không mất**, trong mô hình lỗi đã công bố ([`docs/fault-model.md`](docs/fault-model.md)).
- **Lỗi phải lộ ra**: dữ liệu hỏng bị phát hiện bằng checksum, không trả về như dữ liệu tốt.

## Trạng thái

| Milestone | Nội dung | Trạng thái |
|---|---|---|
| M0 | Runtime tất định + simulator (Net, Disk, Clock, Rng, fault domain, tiêm lỗi) | Đã đóng |
| M1 | Đường transaction KV: một bản mỗi vai trò, log trong RAM, không recovery | Đã đóng 2026-12-06 |
| M2a | Log replicate 3/3, coordinator, recovery theo thế hệ, master tự động | Đã đóng 2026-12-13 ([kết quả](plans/261208-m2a-log-replicate-recovery/plan.md)) |
| M3 | Storage engine bền, phân phối dữ liệu | Chưa bắt đầu |
| M2b, M4+ | Nhiều proxy/resolver, SQL hẹp, pgwire, hardening | Chưa bắt đầu |

Hiện tại Vanta **chưa phải database dùng được**: chưa có storage bền (storage MVCC còn trong RAM, dựng lại từ log), chưa có SQL,
mới một proxy và một resolver. Từ M2a, tầng transaction chịu được crash mọi vai trò lõi, crash máy, mất một AZ và partition
giữa các AZ: log ghi bền 3/3, coordinator là quorum register, master tự phát hiện lỗi và chạy recovery theo thế hệ
(ADR-0016, ADR-0017; mô hình lỗi ở [`docs/fault-model.md`](docs/fault-model.md)).

## Cấu trúc

| Crate | Vai trò |
|---|---|
| `vanta-io` | Kiểu dùng chung của bề mặt I/O (`IoBuf`, `IoError`, `Addr`), codec, frame |
| `vanta-rt` | Executor tự viết + API I/O hẹp; backend chọn bằng `cfg(vanta_sim)` |
| `vanta-rt-real` | Backend thật: một thread, một ring io_uring |
| `vanta-sim` | Harness tất định: seed → swarm, trait `Workload`, digest, coverage |
| `vanta-kv` | Hệ KV: sequencer kiêm master recovery, proxy, resolver, log server bền, storage, coordinator, worker, failure detector, client |
| `vanta-workload` | Workload và checker (witness theo version, WGL), catalog bug cài sẵn |
| `vanta-sim-run` | Binary `vsim`: chạy, repro, determinism, golden digest/alloc |

Thư mục khác:
- `docs/`: ADR, roadmap, mô hình lỗi, hợp đồng Net/Disk, hợp đồng message M2a, catalog bug, luật rào chắn.
- `plans/`: plan từng milestone và báo cáo brainstorm.
- `golden/`: digest và số alloc cố định cho các seed golden.
- `scripts/`: CI và các kiểm tra rào chắn.
- `guardrail-fixtures/`: workspace riêng, cố ý vi phạm luật để kiểm rào chắn.

## Build và chạy

Cần Rust theo `rust-toolchain.toml`, Linux (backend thật dùng io_uring).

```bash
# Toàn bộ CI: fmt, build hai backend, test, khói simulator, rào chắn (chạy hàng giờ; CI chính thức chạy trên GitHub)
scripts/ci.sh

# Build vsim (bắt buộc --cfg vanta_sim, target dir riêng để không lẫn build thường)
RUSTFLAGS="--cfg vanta_sim" CARGO_TARGET_DIR=target/sim \
  cargo build --release -p vanta-sim-run --bin vsim
VSIM=target/sim/release/vsim

$VSIM workloads                                            # liệt kê workload
$VSIM run --workload kv-random --seeds 0..10000 -j 8
$VSIM repro --workload kv-random --seed 1234 --trace       # chạy lại đúng một seed
$VSIM determinism --workload kv-random --seeds 0..1000     # so digest ở process mới
$VSIM golden                                               # kiểm golden digest
```

Một seed fail luôn tái hiện được bằng `vsim repro` với đúng các cờ của lần chạy gốc.

## Kiểm chứng
- **Mỗi lần push** (workflow `ci` chạy `scripts/ci.sh` trên GitHub Actions): 10³–10⁴ seed cho mỗi workload, fault bật, có
  ngưỡng coverage.
- **Catalog bug** ([`docs/bug-catalog.md`](docs/bug-catalog.md)): mỗi bug cài sẵn phải bị checker bắt trong ngân sách seed
  (≤ 10⁴ cho bug đơn, ≤ 10⁵ cho bug kết hợp).
- **Soak**: 10⁶ seed mỗi workload gate qua workflow `soak` (chạy tay trên GitHub Actions, chia shard); seed fail thì
  `vsim repro` ở local.
- **Determinism**: cùng seed cho cùng digest ở process mới, ở build debug và release (workflow `determinism`, chạy tay),
  trên x86_64 và aarch64 (workflow `cross-arch`).

## Giới hạn đã chọn
Một region, ba AZ. SQL hẹp, không optimizer kiểu Cascades. Khi tầng transaction gặp lỗi, cả cụm dừng ghi vài giây để
phục hồi. Replication không thay thế backup. Chi tiết và điều kiện xét lại nằm trong từng ADR.

## Giấy phép
Chưa cấp phép (`UNLICENSED`).
