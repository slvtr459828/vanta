# Phase 06b — Crash máy, mất AZ, fault budget, cổng thời gian (A4b)

## Context
- ADR-0017 R5; `docs/fault-model.md` (spec pause, mục "Pause process"); `crates/vanta-rt/src/sim/{mod,faults,store}.rs`
  (`lose_az`, `partition`, `link()`, `set_partitioned`, `FaultKind`).

## Overview
- Ưu tiên: P1 · Trạng thái: Pending · Effort: 2w (+ pause tuỳ chọn 1w, không tính vào ước lượng)
- Bật crash máy, mất 1 AZ, partition theo AZ trên master tự động của 06a; đo cổng thời gian. Phase này cũng cập nhật
  `docs/fault-model.md` (mục M2a, fault budget) cùng phase 07.
  <!-- Red Team: 06b gồm crash máy, mất AZ, partition AZ, fault budget, cổng thời gian, ablation D8, coverage - 2026-12-08 -->

## Architecture
- **Hạ tầng sim:**
  <!-- Red Team: hạ tầng sim - FaultKind cuối enum, sửa link()/set_partitioned, giải phóng FileData - 2026-12-08 -->
  - `FaultKind::AzLoss` và `FaultKind::AzPartition` thêm **cuối enum** (không đổi luồng Rng cũ) + tăng `SEED_EPOCH`
    (`crates/vanta-rt/src/sim/faults.rs`, `crates/vanta-sim/src/swarm.rs`, `crates/vanta-rt/tests/golden.rs`).
  - Sửa `link()`/`set_partitioned` (`crates/vanta-rt/src/sim/mod.rs` ~248–283): bản ghi cặp máy **đã heal** không được che
    partition AZ đang bật. Test sim cho từng tổ hợp (cặp heal trước/sau, partition AZ chồng partition máy).
  - Đĩa sim giải phóng `FileData` khi `Remove` bền (`crates/vanta-rt/src/sim/store.rs`), vì `Retire` xoá segment và recovery
    liên tục sẽ làm RAM phình.
  - `swarm::disable(MachineCrash)` bỏ; `lose_az` chỉ cho AZ1–3 (assert `sim/mod.rs:393`).
- **Fault budget** (ghi vào `docs/fault-model.md`, mục M2a):
  <!-- Red Team: fault budget - một miền lỗi tại một thời điểm, ≤1 coordinator Corrupt, placement, dựng lại trước heal - 2026-12-08 -->
  - Một miền lỗi (máy/AZ/process) hỏng tại một thời điểm.
  - Không fault mới tới khi `write(g+1)` thành công hoặc recovery bị bỏ.
  - ≤ 1 coordinator `Corrupt` mỗi seed: harness tắt bit flip trên file coordinator sau `Corrupt` đầu tiên (có ghi vào history).
  - AZ/máy đã mất được dựng lại trước heal.
  - Luật placement (từ 05a): không đặt hai log của cùng gen trên một máy.
- **Kẹt hợp lệ:** oracle tính **từ trạng thái đĩa** (không từ nhật ký fault): mọi log của `CoreState` chốt cuối đều nghi ngờ,
  hoặc mất đa số coordinator do `Corrupt`. Seed kẹt hợp lệ **đếm riêng**, có **ngưỡng công bố** trước khi chạy cổng (**≤ 1% seed**,
  chốt ở Validation Session 1); vượt ngưỡng thì báo, không âm thầm bỏ seed và không tự đổi ADR.
<!-- Updated: Validation Session 1 - ngưỡng kẹt hợp lệ chốt ≤ 1% -->

## Requirements
- Fault: toàn bộ fault M2a (crash mọi vai trò, crash máy, mất AZ, partition theo AZ) trong swarm, theo fault budget.
- **Cổng thời gian** (tách khỏi swarm):
  <!-- Red Team: cổng thời gian - kv-random --preload-bytes × lịch một fault tường minh ~10³ seed, seed không hoàn tất = ∞ - 2026-12-08 -->
  tập seed riêng ≈ 10³ = `kv-random --preload-bytes` (lịch sử tới ~64 MiB; **không phải workload mới**) × **lịch một fault
  tường minh** (crash master, crash log, mất AZ…). Đo từ lúc tiêm fault tới commit ack đầu tiên của thế hệ mới, profile trễ
  đã khai báo, log server tính trễ `Copy`/`Fetch`/`Pull` theo `THROUGHPUT` (phase 02). **Seed không hoàn tất tính là ∞**
  (không loại khỏi mẫu). Báo p50/p99/max và ngân sách từng bước (phát hiện, khoá, chép, ghi register). p99 < 5 s.
- Đo tỷ lệ seed mà recovery phải chờ vì chỉ còn log nghi ngờ, và tỷ lệ kẹt hợp lệ (rủi ro của `plan.md`).
- **Ablation D8 dưới mất AZ** (thay cho C2 cũ, không còn là bug riêng): `RV` tính cả log nghi ngờ ∧ mất AZ ∧ xé; ≤ 10⁵ seed.
- **Tuỳ chọn (làm nếu còn ngân sách sau khi cổng A4b xanh; người dùng đã chốt giữ ở A4):** `FaultKind::Pause` theo spec
  `fault-model.md` (sửa executor, digest), kèm D12 đo lại dưới pause. **Nếu làm thì chạy lại cổng 06b**, và chi phí (1w + vòng
  CPU-h chạy lại) nằm ngoài ước lượng. Không kịp thì dời M3, ghi vào roadmap.

## Related Code Files
- Sửa: `crates/vanta-rt/src/sim/{mod,faults,store}.rs`, `crates/vanta-sim/src/swarm.rs`, `crates/vanta-rt/tests/golden.rs`,
  `crates/vanta-workload/src/kv_harness.rs`, `docs/fault-model.md` (mục M2a).

## Success Criteria (cổng A4b)
- 4 workload gate × N (10⁶) seed sạch, mọi fault M2a bật, theo fault budget; `--liveness-k 3` đạt.
- Cổng thời gian p99 < 5 s đạt (seed không hoàn tất = ∞), có bảng ngân sách từng bước.
- Tỷ lệ kẹt hợp lệ ≤ ngưỡng công bố; ablation D8 dưới mất AZ ≤ 10⁵; catalog D1–D14, D17, D18 vẫn bắt với fault đầy đủ.
- Coverage: mọi fault M2a ≥ 100 hit/10⁴ seed; mọi nhãn crash ≥ 10 hit.
- Test sim cho `link()`/`set_partitioned` xanh; RAM đĩa sim không phình khi `Retire`.

## KHÔNG làm
- Băng thông giới hạn (M3). Mất > 1 AZ.
- Chép lịch sử chạy nền để kịp cổng (đã bác): vượt cổng thì báo và giới hạn lịch sử, không thêm protocol.
- Tính p99 chỉ trên swarm, hay loại seed không hoàn tất.
