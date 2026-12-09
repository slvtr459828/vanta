# Phase 05a — Worker, sổ vai trò, recovery do harness kích (A3)

## Context
- ADR-0017 R2, R3 (8 bước), R4; ADR-0015 V6 (barrier + pull); `crates/vanta-kv/src/{sequencer,resolver,storage}.rs`
  (`storage.rs:70` `assert!(v > applied)` vẫn đúng nhờ KCV).

## Overview
- Ưu tiên: P1 · Trạng thái: Done · Effort: 4w (lớn lên: nhận worker, `Recruit`, sổ vai trò, port/file theo `(role, gen)`,
  Driver đích động từ phase 03, thêm heal và harness kích)
- Master thật chạy recovery, nhưng **harness** quyết lúc nào kích (chưa có failure detector). Bật crash mọi vai trò lõi.
  Đây là người dùng đầu tiên của worker, nên hạ tầng nằm ở đây.
  <!-- Red Team: hạ tầng sim (worker, Recruit, sổ vai trò, đích động) dời về 05a nơi có người dùng đầu tiên - 2026-12-08 -->

## Architecture
- **Mô hình vai trò (chốt ở đây):**
  <!-- Red Team: chốt mô hình vai trò, ai restart worker, sổ vai trò ghi cả "đang tuyển" - 2026-12-08 -->
  - Mỗi máy AZ1–3 có **một worker** (process cố định). `Recruit{role, gen, params}` làm worker dựng vai trò thành
    **process riêng trên máy đó** (không phải task con), để `process_crash` giết đúng một vai trò, `crash_machine` giết tất cả.
  - Port và tên file theo `(role, gen)` để hai thế hệ không đụng nhau.
  - **Harness restart worker** sau `restart_machine` (đóng vai init của máy). Worker khởi động không tự dựng lại vai trò nào:
    vai trò đã chết do crash máy do master của thế hệ sau tuyển lại.
  - **Sổ vai trò (harness):** `gen → {role → (machine, pid, addr, trạng thái)}`, trạng thái gồm cả **"đang tuyển"**
    (đã `Recruit` chưa có `addr`). Chaos chọn đích theo vai trò từ sổ này, thay các cặp machine hard-code.
  - **Driver (client harness) có đích động:** `set_targets(CoreState)` hoặc callback; mỗi thế hệ mới harness cập nhật đích
    của Driver từ `peek`, không còn port cố định 9001–9005.
- **Placement:** không đặt hai log của cùng gen trên một máy; ưu tiên AZ khác nhau.
- **Master (gộp với sequencer):** process do worker dựng với `Recruit{master, g+1}`. Các bước:
  1. `read(g+1)` → `CoreState` cũ.
  2. `Lock{g+1, of_gen = value_gen}` tới 3 log cũ; chờ ≥ 1 trả lời không nghi ngờ (chỉ có nghi ngờ thì chờ tiếp).
  3. `RV = min(end)` trên log không nghi ngờ **đã trả lời `Lock` của chính lần recovery này**.
  4. **Chọn 3 log:** chỉ giữ log đã trả lời `Lock` của chính lần recovery này, không nghi ngờ, và `end ≥ RV`
     ⇒ `InitSegment{g+1, prev_gen, prefix_rv = RV}`; thiếu ⇒ tuyển worker khác, `InitSegment` + chép (`Fetch` từ
     một log không nghi ngờ đã khoá → `Copy` vào log thay thế, mỗi chunk sync). **Master đòi log thay thế báo `end == RV` (chunk
     cuối của `Copy`) trước bước 6**; sai thì tuyển lại. Placement như trên.
     <!-- Red Team: Lock of_gen; bước 4 chỉ giữ log trả lời Lock của chính lần này; Copy bền, end==RV trước bước 6 - 2026-12-08 -->
  5. Tuyển proxy, resolver mới (`Resolver::from(RV)`: rỗng, `oldest = RV`); storage cũ giữ nếu sống.
  6. `write(g+1, CoreState)`. Proxy chỉ nhận commit sau bước này (proxy chờ master báo "mở"); `kcv` khởi đầu của proxy = `RV`.
  7. `Sequencer::from(RV)`: chuỗi bắt đầu `(RV, v)`, `v > RV`.
  8. `Retire{g+1}` tới log cũ theo luật bắc cầu (phase 02).
  - **Timeout tạm từng bước:** master 05a có timeout cố định mỗi bước, hết thì thoát không chốt (R5 thay thế ở 06a).
- **Client:** proxy chết hoặc trả `WrongGen` ⇒ commit đang bay `Unknown` (V5), `peek` tìm proxy mới, thử transaction mới.
- **Storage (giao tiền tố, sửa theo red team):**
  <!-- Red Team: storage không đổi gen chỉ vì peek, chỉ đổi khi log gen mới chịu giao - 2026-12-08 -->
  `peek` thấy gen mới ⇒ dùng địa chỉ log gen mới để hỏi `Pull`; **chỉ chuyển gen khi log gen mới chịu giao** (đã nhận `Append`
  đầu của gen đó, phase 02; trước đó trả `NotYet`). `peek` chỉ để tìm địa chỉ. Sau khi chuyển, kéo tiếp từ `applied + 1`
  (tiền tố `≤ RV` rồi phần của chính gen mới).
- **Harness kích recovery:**
  <!-- Red Team: harness kích gen=max(promised)+1, watchdog, kích chồng, zombie master, nhãn crash có chủ đích - 2026-12-08 -->
  - Gen kích = `max(promised_gen quan sát được) + 1`.
  - Kích lại khi master báo `Rejected` hoặc thoát không chốt.
  - **Watchdog:** recovery không tới `write` trong Δ_rec ⇒ kích gen kế.
  - **Kích chồng với gen tăng dần** (g+1 rồi g+2 khi g+1 đã qua bước 1), tiêm có chủ đích để register chặn.
  - **Nhãn "zombie master tiếp tục sau khi bị vượt"** (master g+1 bị g+2 vượt, vẫn thực hiện bước sau): đếm hit.
- **Nhãn crash bước 1–8:** crash **có chủ đích "chết khi vào bước k"**, `k` rút từ `Rng`; ngưỡng hit tính trên lịch đó.
  `crash_point()` 200 µs của swarm không đủ hit cho các bước ngắn nên không dùng làm cơ chế đếm.
- **Barrier (V6):** commit barrier qua proxy gen hiện tại, pull từ một log gen hiện tại.
- **Heal M2a** (dùng cho kết thúc seed và cổng liveness):
  <!-- Red Team: mục Heal M2a, công thức T liveness, hiệu chỉnh bằng --faults off - 2026-12-08 -->
  1. Dừng mọi fault; dựng lại máy/AZ đã mất (nếu có, từ 06b).
  2. Chờ register có gen ổn định trong Δ (hai `peek` cách Δ cùng `value_gen`).
  3. Barrier V6 qua `peek`; **làm lại barrier khi gặp `WrongGen`/`Unknown`** (recovery có thể đang chạy).
  4. Pull từ log của gen chứa `barrier_cv`.
  - **Công thức `T` liveness** = `k × (cận trên recovery)`, với cận trên recovery = `T_fd + (số ứng viên × T_fd) + backoff tối đa
    + (chép lịch sử tối đa / THROUGHPUT)`. Hiệu chỉnh bằng chạy `--faults off` + lịch kích recovery cố định, đo thời gian thật,
    rồi chốt `k`. Ghi giá trị vào `plan.md`.

## Requirements
- Fault mới: crash sequencer/master, proxy, resolver, log, coordinator (process); crash "chết khi vào bước k" cho mỗi bước 1–8.
  Tối đa một crash vai trò lõi đang treo tại một thời điểm (tạm; luật fault budget đầy đủ ở phase 06b).
- Lịch sử dài: tham số `--preload-bytes` của workload `kv-random` (không phải workload mới) để buộc chép ~64 MiB sau khi
  crash log; ở đây chỉ cần chạy xanh, dùng cho cổng thời gian ở 06b.
- 4 workload gate chạy với recovery; checker witness M1 tạm thời chấp nhận `too_old` mọi lúc (phase 05b siết lại).

## Related Code Files
- Tạo: `crates/vanta-kv/src/master.rs`, `crates/vanta-kv/src/worker.rs`; sổ vai trò trong `kv_harness.rs` hoặc file riêng nếu > 300 dòng.
- Sửa: `sequencer.rs` (`from`), `resolver.rs` (`from`), `proxy.rs` (chờ "mở", `WrongGen`, `kcv` khởi đầu = `RV`), `client.rs`,
  `storage.rs`, `kv_harness.rs`, `crates/vanta-rt/src/sim/faults.rs` (crash có chủ đích theo nhãn), `crates/vanta-sim/src/swarm.rs`
  (bật fault mới, nhãn).

## Success Criteria
- <!-- Red Team: cổng 05a hạ còn 10³ seed không panic + nhãn đủ hit, không gate N vì checker còn nới - 2026-12-08 -->
  4 workload gate × **10³ seed không panic** (checker còn nới `too_old` nên **không gate N**; cổng N ở 05b).
- Mỗi nhãn crash bước 1–8 và nhãn zombie master có ≥ 10 hit trong 10³ seed của lịch "chết khi vào bước k".
- Heal chạy xong ở mọi seed (không kẹt) trừ ngoại lệ kẹt hợp lệ đã đếm (06b).
- Đo lại ms/seed; lệch phase 00 > 2× thì cập nhật bảng CPU-h.

## KHÔNG làm
- Failure detector, master tự kích, crash máy, mất AZ (phase 06a/06b).
- Storage rollback, đọc xuyên thế hệ, chép nền (đã bác).
- Chạy gate N seed (checker còn nới).

## Kết quả cổng A3 (2026-12-09)
- 4 workload gate × 10³ seed `--liveness-k 3` không panic, heal xong mọi seed; mỗi nhãn crash bước 1–8 và `zombie_master`
  119–202 hit/10³ seed (≥ 50). CI GitHub run 48233516097 (gồm `kv-random` 10⁴) và `cross-arch` run 48233516226 xanh,
  commit `f83e6ae`. Determinism 10³ seed hai process khớp.
- ms/seed: lần 1 tỉ lệ 3,18× M1 (≈ 240 quy về phase 00, ~23,5 gen/seed) ⇒ chạm điểm dừng; người dùng chọn **giảm tần suất
  kích**: `RANDOM_KICK_ODDS` 400, `STACK_KICK_ODDS` 150, `DEAD_GRACE` 300 ms, Δ_rec 1000 ms ⇒ ~5,2 gen/seed, tỉ lệ 2,24×
  (≈ 169 ms, đo xen kẽ trên máy tải 5–10; so mốc M1 máy rảnh ≈ 205 — sát ngưỡng, đo lại ở 06a).
- Lỗi harness lộ khi kích thưa: gen chốt có master `Exited("fenced")`, mọi vai trò sống, không ai kích ⇒ kẹt heal
  (seed 2251, 8368 ở 10⁴); sửa: harness kích khi master gen chốt đã thoát.
- Đổi ngoài spec: `revive_logs`/`revive_coords` trong heal (cả ba log gen chốt chết thì kẹt vĩnh viễn); `T = k × HEAL_BASE`
  thay công thức `T_fd + …` (chưa có failure detector; xét lại ở 06a); worker chỉ giết log gen thấp hơn; `Gap` trong `Copy`;
  `WrongGen` cao hơn ⇒ `Fenced`.
- Còn mở: witness nới `too_old` (05b siết), K7 tạm khỏi bảng `BUGS`; `SEED_EPOCH` = 14; bước qemu aarch64 của `ci.sh` không
  chạy được local với workload kv (watchdog 30 s) — `cross-arch` GitHub là nơi kiểm.
