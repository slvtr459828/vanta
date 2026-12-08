# Phase 06a — Master tự động, R5, `LogStuck` (A4a)

## Context
- ADR-0017 R5; `docs/fault-model.md`; `crates/vanta-rt/src/sim/{mod,faults}.rs`.

## Overview
- Ưu tiên: P1 · Trạng thái: Pending · Effort: 1.5w
- Bỏ harness kích recovery. Hệ tự phát hiện lỗi và tự phục hồi trước **crash process**. Crash máy, mất AZ, cổng thời gian
  là phase 06b.
  <!-- Red Team: tách phase 06 thành 06a (master tự động, cổng chỉ crash process) và 06b - 2026-12-08 -->

## Architecture
- Heartbeat master ↔ mọi vai trò của gen; ứng viên (worker có quyền làm master, một mỗi AZ) theo dõi master qua heartbeat
  + `peek`.
- `T_fd = k × p99.9` trễ mạng của profile (k chốt trong phase, ghi lý do). **`T_fd` chốt từ profile trễ tĩnh kể cả đuôi
  swarm** (đuôi do swarm bật, không chỉ profile mặc định); ghi công thức và giá trị vào `plan.md`.
  <!-- Red Team: T_fd chốt từ profile trễ tĩnh kể cả đuôi swarm, ghi công thức - 2026-12-08 -->
  Ứng viên `i` chờ thêm `i × T_fd`; `read` bị từ chối ⇒ lùi luỹ thừa, jitter từ `Rng` sim.
- Master gửi `Hb{gen, step}` trong lúc recovery; ứng viên chỉ ngắt khi không thấy `step` đổi trong timeout recovery,
  timeout này tăng sau mỗi lần thất bại. Thay các timeout tạm từng bước của 05a.
- Proxy báo `LogStuck` khi log không ack trong `T_fd`; master tự chạy recovery `g+1`.
- Timer dồn sau resume: gộp thành một lần kiểm (`peek` + heartbeat) rồi mới hành động.

## Requirements
- Fault: crash mọi vai trò (process), partition, trễ đuôi, fault đĩa trong swarm. **Chưa** crash máy, mất AZ.
- Gài D16 (liveness: ứng viên không lùi), ≤ 10⁴ seed.
- Chạy lại heal M2a (phase 05a) với công thức `T` dùng `T_fd` thật.

## Related Code Files
- Sửa: `crates/vanta-kv/src/master.rs`, `worker.rs`, `proxy.rs` (`LogStuck`), `coord.rs` (backoff ở client), `kv_harness.rs`
  (bỏ kích của harness).

## Success Criteria (cổng A4a)
- 4 workload gate × N (10⁶) seed sạch, mọi fault **process** M2a bật; `--liveness-k 3` đạt.
- D16 ≤ 10⁴; catalog D1–D14, D17, D18 vẫn bắt với fault bật.
- Đo lại ms/seed, cập nhật bảng CPU-h.

## KHÔNG làm
- Crash máy, mất AZ, partition theo AZ, cổng thời gian, pause (06b).
- Lease, cluster controller riêng (đã bác).
