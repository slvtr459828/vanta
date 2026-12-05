# Phase 04 — Backend real tối thiểu + bộ test semantics chung
<!-- Red Team: F2, F9, F15 — làm sớm để kiểm hình dạng API (đã chốt khi validate) -->

## Overview
- Priority: P1 · Effort: 1.5w · Status: Completed

## Phạm vi
- Crate `vanta-rt-real`: một luồng, một ring io_uring. Hỗ trợ `read_at`, `write_at`, `sync` (fdatasync), `open`. TCP gồm accept, connect, send, recv. Clock dùng `CLOCK_MONOTONIC`.
- **Cancel đúng cách**: `IORING_OP_ASYNC_CANCEL`, chờ CQE rồi mới giải phóng `IoBuf`.
- Khi `sync` trả lỗi thì `abort()` process.
- Metadata (`rename`, `sync_dir`) gọi syscall đồng bộ. Đây là trade-off: chỉ ảnh hưởng hiệu năng, không ảnh hưởng tính đúng. Xét lại khi stub M2/M3 hoặc profile cho thấy chúng nằm trên đường nóng.

## Bộ test semantics chung
Viết một lần, chạy trên cả sim (không lỗi) và real. Gồm các trường hợp: thành công, timeout, **cancel trong lúc I/O đang chạy**, drop future khi I/O đang chạy (chạy dưới ASAN), đóng kết nối, EOF.

## Crash test trên real (đặt tên trung thực)
Script `kill -9` ngẫu nhiên rồi restart: **chỉ kiểm đường crash ở mức process** và recovery. Đây **không** phải gate kiểm độ bền khi mất điện. Độ bền thật (dm-log-writes hoặc cắt điện VM) để sang M3, khi storage engine ra đời.

## KHÔNG làm
Multi-core, `sched_setaffinity`, tối ưu hiệu năng, vòng lặp 1000 lần làm gate.

## Success Criteria
- Bộ test chung xanh trên cả hai backend. ASAN sạch trong test cancel/drop.

## Kết quả (hoàn tất)
- Reactor `vanta-rt-real/src/reactor.rs` (một ring/thread, slot sở hữu `IoBuf`+fd tới khi CQE về, cancel bằng `ASYNC_CANCEL`);
  vòng lặp non-sim của executor ở `vanta-rt/src/exec/real.rs` (timer vẫn trong `timers` của executor, đỗ bằng `park(timeout)`).
- API thêm: `vanta_rt::crash_self(why).await` (real `abort()`, sim kill process gọi rồi treo), `vanta_rt_real::{set_disk_root, ops_live, testkit}`.
- Test chung: `crates/vanta-rt/tests/semantics.rs` (sim + real, trong `scripts/ci.sh`). ASAN: `scripts/asan.sh` (ngoài CI, cần nightly).
  kill -9: `scripts/kill9.sh` + `crates/vanta-sim-run/src/bin/kill9_log.rs` (mức process, KHÔNG phải mất điện).
- Chưa kiểm: nhánh `sync` lỗi ⇒ `abort()` (không gây được lỗi fdatasync thật trong test; code 3 dòng).
