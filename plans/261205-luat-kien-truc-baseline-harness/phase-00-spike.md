# Phase 00 — Spike khả thi (đã chạy 2026-12-05, code bỏ đi)

## Overview
- Priority: P1 · Effort: 0.5d · Status: Completed
- Mục đích: kiểm ba giả định mà plan dựa vào, trước khi viết phase.

## Kết quả
| # | Giả định | Thử | Kết quả |
|---|---|---|---|
| S1 | `vsim` build cho aarch64 không cần cross gcc | `rustup target add aarch64-unknown-linux-musl`; `RUSTFLAGS="--cfg vanta_sim -C linker=rust-lld" cargo build --release -p vanta-sim-run --bin vsim --target aarch64-unknown-linux-musl` | Xanh, 8s. ELF aarch64 static. `io-uring`/`libc` (kéo qua `vanta-rt-real`) build được cho musl. |
| S2 | Digest sim giống nhau giữa hai kiến trúc | `qemu-aarch64-static vsim golden`; `vsim run --workload durablelog --seeds 0..1000` | `golden ok: 60 digest, epoch 2` trong 0.35s. 1000 seed durablelog pass, 2.3s (438 seed/s dưới qemu). |
| S3 | Số alloc theo seed là tất định khi `vsim` chạy mỗi seed một thread | Bản sao repo: `#[global_allocator]` đếm bằng `thread_local!` `const Cell<u64>`, reset trước `run(seed)`, đọc sau. So `-j1`/`-j8` (durablelog 0..300), `-j3`/`-j8` (register 0..300) | Khớp 100%. Ví dụ durablelog seed 0: 807 alloc, 819260 byte. |
| S4 | Clippy `disallowed_methods` bắt được method của kiểu nguyên thủy | Crate thử với `clippy.toml` = `["u32::to_ne_bytes","u64::from_ne_bytes","usize::to_le_bytes","core::primitive::u16::to_ne_bytes"]` | Ba dạng `u32::...` nổ (gọi kiểu method lẫn kiểu path). Dạng `core::primitive::...` chỉ warn "không phân giải được" → **phải viết `u32::to_ne_bytes`**. `u32::to_le_bytes` không bị ảnh hưởng. |

## Hệ quả cho plan
- S1, S2 → phase 06 khả thi, rẻ. Đường dẫn golden được nhúng lúc compile (`CARGO_MANIFEST_DIR`) nên chạy dưới qemu trên cùng máy vẫn đúng.
- S3 → phase 05: bộ đếm theo thread, đặt quanh `run(seed)` trong closure của thread seed. Không cần `-j1`.
- S4 → phase 02: dạng path `uNN::method`. Dòng warn "does not refer to a reachable function" phải làm CI đỏ
  (nếu không thì gõ sai một path sẽ lặng lẽ tắt luật). Fixture phủ hiện có đã bắt trường hợp này: mục không nổ thì `diff` lệch.
