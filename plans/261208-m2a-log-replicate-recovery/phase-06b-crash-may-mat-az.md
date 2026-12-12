# Phase 06b — Crash máy, mất AZ, fault budget, cổng thời gian (A4b)

## Context
- ADR-0017 R5; `docs/fault-model.md` (spec pause, mục "Pause process"); `crates/vanta-rt/src/sim/{mod,faults,store}.rs`
  (`lose_az`, `partition`, `link()`, `set_partitioned`, `FaultKind`).

## Overview
- Ưu tiên: P1 · Trạng thái: Gate A4b đo xong ở 10⁴ (xem Kết quả), chờ chạy 10⁶ · Effort: 2w (+ pause tuỳ chọn 1w, không tính vào ước lượng)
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

## Kết quả (gate A4b, đo ở 10⁴; chưa chạy 10⁶ theo chỉ định)
Mọi số đo là `soak` trên GitHub Actions (`ubuntu-24.04`), `--liveness-k 3`, 10 shard × 1000 seed, trừ khi ghi khác.

- **Hạ tầng sim:** `AzLoss`/`AzPartition` cuối enum, `link()`/`set_partitioned` sửa kèm test tổ hợp, `FileData` giải phóng khi `Remove` bền,
  `swarm::disable(MachineCrash)` bỏ, `lose_az` chỉ AZ1–3. `SEED_EPOCH` 17 → 18, golden và allocs cập nhật.
- **Hai lỗi hệ thật lộ ra khi bật crash máy / mất AZ (sửa trong 06b, không đổi ADR):**
  (1) `rpc` watchdog không bao giờ cắt kết nối tới máy đã chết vì `RPC_TIMEOUT` 120 ms < `STALL` 200 ms làm `owed()` reset giữa hai lần gọi: client kẹt `peek` Unavailable
  mãi (3/200 seed kv-random). Sửa: `Progress.unanswered`, tính chưa-trả-lời qua các lần timeout. (2) bit rot sau crash máy cắt đuôi log, log dựng lại thiếu batch đã ack, proxy nhận `Gap` và panic;
  nay `Gap` xử như fence (`crash_self`), recovery chạy lại.
- **ms/seed (user time, run 48949655476, commit `d48b842`; M1 trong ngoặc):** kv-random 150,3 (62,1) = 2,42×; kv-bank 165,0 (75,2) = 2,19×; kv-register 134,0 (42,2) = 3,18×; kv-write-skew 159,0 (47,4) = 3,35×.
  **Chỉ số kế hoạch = 75,5 × 2,42 = 182,8 ms < 200.** (Lần đo trước oracle kẹt hợp lệ, run 48945426356: 172,0.)
- **4 workload gate:** 10⁴ seed mỗi cái sạch (run 48949655476).
- **Cổng thời gian** (`vsim run --workload kv-random --preload-bytes 67108864 --one-fault K --seeds 0..1000`, một job mỗi loại; đo từ lúc tiêm tới commit ack đầu của gen mới; 1000/1000 seed hoàn tất, không có ∞):

| Lịch một fault | p50 | p99 | max | phát hiện (p50) | khoá (p50) | chép (p50) | ghi register (p50) | mở tới ack (p50/p99) |
|---|---|---|---|---|---|---|---|---|
| crash master (run 48946899606) | 160,7 ms | 285,6 ms | 311,4 ms | 125,8 | 1,0 | 4,7 | 2,2 | 23,4 / 120,9 |
| crash 1 log (48946906822) | 1712,5 ms | 1879,4 ms | 1915,9 ms | 169,5 | 30,0 | 1391,5 | 2,2 | 100,3 / 160,8 |
| mất AZ của master (48946914011) | 2040,1 ms | 2130,4 ms | 2165,2 ms | 316,3 | 30,0 | 1630,0 | 2,3 | 59,0 / 146,9 |

  (Cột bước là p50 theo ms; p99 từng bước nằm trong log các run.) **p99 < 5 s đạt**, lớn nhất 2,13 s: phần lớn là `Copy` 64 MiB theo `THROUGHPUT` (log chết) cộng phát hiện.
- **Kẹt hợp lệ:** 0/10⁴ seed kv-random (ngưỡng ≤ 1%); `coord_corrupt` 0; **seed recovery phải chờ vì chỉ còn log nghi ngờ: 0/10⁴**. Coordinator `Corrupt` gần như không với tới (bit flip chỉ lật một bit mỗi file mỗi lần crash máy, hai slot không cùng hỏng) và fault budget chỉ cho một miền lỗi mỗi lần. Oracle có test đơn vị (`valid_stuck_is_not_a_violation_but_is_counted`) nhưng chưa có seed thật đi qua nhánh này.
- **Ablation D8 dưới mất AZ** (`kv-d8-rand`: đột biến D8, không lịch `LogRot`, chỉ fault ngẫu nhiên; 10⁵ seed, 10 shard × 10⁴): **5/10⁵ đỏ** (4 safety + 1 liveness, run 48949642355).
  Tắt `az_loss`,`az_partition` (`--disable-fault`): **0/10⁵** (run 48950800591). Tức là D8 chỉ bị fault ngẫu nhiên lộ khi có mất AZ; p rất thấp nên D8 vẫn cần lịch tường minh (`kv-d8`, p = 40,4%).
- **Catalog với fault đầy đủ (10⁴ seed mỗi fixture, trừ ghi chú):**

| Bug | fixture | seed đỏ / N | ghi chú |
|---|---|---|---|
| D1 / D2 / D3 | `coord-register-d1/d2/d3` | 8593 / 2213 / 29 (10⁴) | D3: 27 safety + 2 liveness |
| D4 / D17 / D18 | `log-server-d4/d17/d18` | 9273 / 9933 / 4503 (10⁴) | |
| D5 | `kv-d5` | 504 (5,04%) | |
| D6 | `kv-d6` | 89 (0,89%) | |
| D7 | `kv-d7` | 6371 (63,71%) | 6105 panic + 266 liveness |
| D8 | `kv-d8` | 4044 (40,44%) | 4042 safety + 2 panic |
| D9 | `kv-d9` | 973 (9,73%) | panic |
| D10 | `kv-d10` | 100 (1,00%) | |
| D11 | `kv-d11` | 203 (2,03%) | |
| D12 | `kv-d12` | 1719 (17,19%) | |
| D13 | `kv-d13` | 214 (2,14%) | |
| D14 | `kv-d14` | 3135 (31,35%) | safety |
| D16 | `kv-d16` | 1230 (12,30%) | 1220 liveness + 10 panic |
| K7 | `kv-k7` | 2 (0,02%) | seed thấp nhất 2692 |

  Đối chứng `kv-d5-ctl`, `kv-d8-ctl`, `kv-d10-ctl`, `kv-d11-ctl`: 0/10⁴ đỏ. D8 với `--faults off`: 0/3000 (cần fault).
  Ablation D8 theo từng nhóm (3000 seed `kv-d8`, lịch `LogRot` tường minh nên gần như không phụ thuộc fault ngẫu nhiên): tắt AZ 38,7%, tắt AZ + crash máy 39,1%, tắt bit flip 38,7%, tắt AZ + crash máy + bit flip + xé 39,1%.
- **Coverage (10⁴ seed kv-random, cộng 10 shard):** `machine_crash` 7868, `az_loss` 1602, `az_partition` 1822, `silent_peer_death` 63218, `process_crash` 24138, `sync_error` 199180 (đều ≥ 100); `crash_step_1..8`
  1593–1715, `zombie_master` 840 (đều ≥ 10).
- **Bảng seed pin của test fixture** đo lại sau epoch 18 (`crates/vanta-workload/tests/kv.rs`): seed đỏ thấp nhất đổi do lịch fault đổi, không do bug bị che.
- **`T`, `--liveness-k`, checker: không đổi.** Không có công thức `T` mới.
