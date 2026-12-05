# Phase 06 — Digest chéo aarch64: GitHub runner ARM native + qemu local tuỳ chọn (A6)

## Overview
- Priority: P1 · Effort: 0.5d · Status: Completed
- Biến luận điểm "sim cho cùng digest trên hai kiến trúc" từ giả thuyết thành kiểm tra liên tục. Spike S1/S2 đã xanh
  (qemu, 3000 digest khớp).
- **Quyết định người dùng (validate 2026-12-05):** kiểm có thẩm quyền chạy trên GitHub CI. Máy không có qemu thì local
  bỏ qua bước này. Repo đã **public** (người dùng mở 2026-12-05), nên runner `ubuntu-24.04` và `ubuntu-24.04-arm` miễn phí.

## Thiết kế
Một script dùng chung, hai nơi gọi (không viết logic so sánh hai lần):

`scripts/arch-digests.sh <out-file>`: biến `VSIM` (mảng lệnh, có thể có tiền tố `qemu-aarch64-static`) trỏ tới
`vsim` bản release sim.
- chạy `vsim golden` (khớp `golden/digests.txt`, kiểm 60 digest);
- với mỗi workload golden (`vsim workloads | awk 'NF==1'`, khẳng định ≥ 3), chạy `vsim digests --workload W --seeds 0..1000`,
  gán vào biến (set -e bắt mã thoát), khẳng định đủ 1000 dòng `D `, nối vào `<out-file>` với tiền tố `W `.
- Không dùng `diff <(..) <(..)`: process substitution nuốt mã thoát, nên cả hai phía cùng lỗi thì output rỗng bằng nhau
  và bước xanh giả.

So sánh: `cmp a.txt b.txt` (khác nhau thì in `diff | head`, thoát 1).

### GitHub: `.github/workflows/cross-arch.yml`
```yaml
on: [push, pull_request]
permissions: { contents: read }
jobs:
  digests:
    strategy: { matrix: { os: [ubuntu-24.04, ubuntu-24.04-arm] } }
    runs-on: ${{ matrix.os }}
    steps:
      - uses: actions/checkout@<sha cố định>
      - run: rustup show            # rust-toolchain.toml tự cài 1.97.1; nếu image thiếu rustup: cài bằng script chính thức
      - run: RUSTFLAGS="--cfg vanta_sim" cargo build --release -p vanta-sim-run --bin vsim
      - run: VSIM=target/release/vsim scripts/arch-digests.sh digests-${{ matrix.os }}.txt
      - uses: actions/upload-artifact@<sha cố định>
        with: { name: digests-${{ matrix.os }}, path: digests-${{ matrix.os }}.txt }
  compare:
    needs: digests
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/download-artifact@<sha cố định>
      - run: cmp digests-ubuntu-24.04/*.txt digests-ubuntu-24.04-arm/*.txt
```
- Trên ARM build native `aarch64-unknown-linux-gnu`, không cần musl hay rust-lld.
- Action pin theo commit SHA, không theo tag (chuỗi cung ứng).
- Repo public, nên PR từ fork chạy workflow này: chỉ `contents: read`, không dùng secret, không `pull_request_target`.
  Mặc định GitHub bắt chờ duyệt cho người đóng góp lần đầu. Giữ nguyên mặc định đó.
- Workflow chỉ làm kiểm chéo kiến trúc. **Không** chạy toàn bộ `ci.sh` trên GitHub (cần `cargo-deny`, `jq`, nhiều phút).
  Xét lại nếu muốn CI đầy đủ trên GitHub.

### Local: `ci.sh`, bước "aarch64 (qemu, tuỳ chọn)"
- Có `qemu-aarch64-static` và target `aarch64-unknown-linux-musl`: build `vsim` cho musl
  (`RUSTFLAGS="--cfg vanta_sim -C linker=rust-lld"`, target dir riêng `target/sim-aarch64`), rồi
  `VSIM="qemu-aarch64-static <bin>" scripts/arch-digests.sh` và `VSIM=$VSIM scripts/arch-digests.sh`, sau đó `cmp`.
- Thiếu một trong hai: in `SKIP aarch64: không có qemu/target; GitHub CI (cross-arch.yml) là nơi kiểm có thẩm quyền`, chạy tiếp.
- **Không** thêm `targets` vào `rust-toolchain.toml`: làm vậy thì mọi máy, kể cả runner GitHub, phải tải target musl dù
  không dùng. Ai muốn kiểm local thì `rustup target add aarch64-unknown-linux-musl`, ghi trong `guardrails.md`.
- Đặt bước **trước** `cd guardrail-fixtures`.

## Bước
1. `scripts/arch-digests.sh`.
2. Đưa `digests` vào `usage()` của `vsim` như lệnh công khai (giờ nó có người dùng thứ hai ngoài `determinism`).
3. Bước tuỳ chọn trong `ci.sh`.
4. `.github/workflows/cross-arch.yml`.
5. `docs/guardrails.md`: mục "Tất định chéo kiến trúc": phạm vi (chỉ sim, không backend thật), GitHub là nơi có thẩm
   quyền, cách bật qemu local.
6. **Không push.** Việc push và bật Actions do người dùng làm, hoặc yêu cầu rõ ở bước sau.

## Ghi chú kỹ thuật
- Đường dẫn `golden/digests.txt` được nhúng lúc compile (`CARGO_MANIFEST_DIR`), đúng trên runner (build tại chỗ) và qemu
  local (cùng cây).
- Thời gian đo bằng qemu (2026-12-05): golden 0.35s, 1000 seed smoke 2.8s / register 4.4s / durablelog 2.5s. ARM native
  sẽ nhanh hơn nhiều. Phần lớn thời gian job trên GitHub là build (cold khoảng 10–30s, chưa đo trên runner).

## Success Criteria
- Local: có qemu thì xanh, không có thì SKIP rõ ràng.
- GitHub: hai job digest xanh, `compare` xanh (kiểm khi người dùng push).
- Fixture âm (thử tay một lần, không commit): workload có digest phụ thuộc `cfg!(target_arch = "aarch64")` làm `cmp`
  đỏ (qemu local). `check-structure` cũng đỏ `ARCH`. Ghi kết quả vào báo cáo phase.

## Rủi ro
- Image `ubuntu24-arm64` có sẵn rustup (bản 2026-05-31 kèm Rust 1.96). `rustup show` đọc `rust-toolchain.toml` rồi
  tự cài 1.97.1, nên không cần bước cài rustup riêng.
- Remote `origin` = `github.com/slvtr459828/vanta`, **PUBLIC**, nhánh `main`, chưa có `.github/` (kiểm 2026-12-05).

## KHÔNG làm
- Không chạy `cargo test` hay backend thật (io_uring) trên ARM. Runner native thì chạy được, nhưng ngoài phạm vi: để tới
  khi port (ADR-0012 "xét lại khi").
- Không gate alloc trên aarch64.
- Không đổi cam kết hỗ trợ của ADR-0012.
