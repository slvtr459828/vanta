# Phase 03 — Replicate 3/3 tĩnh, GRV qua append, đẩy KCV (A1)

## Context
- ADR-0017 R1, R4; red team #11 (harness và sim M1 không chạy được kịch bản M2); `crates/vanta-workload/src/kv_harness.rs`
  (port cố định 9001–9005, vai trò cố định trên machine, `swarm::disable(MachineCrash)`).

## Overview
- Ưu tiên: P1 · Trạng thái: Done · Effort: 2.5w (đường găng; nhỏ lại vì worker/`Recruit`/sổ vai trò dời sang 05a)
- Đường commit chạy với 3 log, gen cố định = 1, chưa có recovery. **Topology tĩnh:** harness spawn vai trò trực tiếp như
  M1 (không worker, không `Recruit`, không sổ vai trò, không port/file theo `(role, gen)`).
  <!-- Red Team: dời worker/Recruit/sổ vai trò/port theo (role,gen)/Driver đích động sang 05a - 2026-12-08 -->

## Architecture
- **Topology:** AZ0 = machine 0 (harness/ROOT) và máy client. AZ1–3 mỗi AZ ≥ 3 máy. Harness đặt 3 log trên 3 AZ khác nhau,
  **không bao giờ hai log của cùng gen trên một máy** (luật placement, giữ ở 05a). `lose_az` không bao giờ chạm machine 0
  (assert ở `sim/mod.rs:393` vẫn đúng).
- **Proxy:** append tới 3 log song song, ack client khi 3/3. Batch mang `gen`, `kcv`. GRV: gom request, đi kèm batch
  commit kế tiếp hoặc batch rỗng, trả `rv = v` khi 3/3; request đến sau khi batch đã gửi chờ batch kế. Proxy giữ batch
  tới khi 3/3 và gửi lại từ `end` khi nhận `Gap{end}` (phase 01).
- **Đẩy KCV:**
  <!-- Red Team: KCV trễ một batch - đẩy KCV bằng batch rỗng mang kcv=v sau Δ, Δ ≪ FUTURE_WAIT - 2026-12-08 -->
  batch `v` mang `kcv < v` ⇒ khi rảnh storage không bao giờ tới `rv` của GRV (heal kẹt). Sau khi batch `v` đủ 3/3 mà trong
  Δ không có batch kế, proxy gửi batch rỗng mang `kcv = v`. Δ ≪ `FUTURE_WAIT`; chốt cả hai ở phase này, ghi vào `plan.md`.
- **Lỗi có kiểu:** thay `panic!` khi nhận phản hồi lạ trong `proxy.rs`, `client.rs`, `storage.rs` bằng lỗi trả lên
  (proxy.rs:98,113,135,147; client.rs:78,212,233,301; **storage.rs:185** `panic!("storage: log trả {other:?} cho pull")`).
  Sau recovery sẽ có phản hồi gen khác là chuyện thường.
  <!-- Red Team: thêm storage.rs:185 vào danh sách panic -> lỗi có kiểu - 2026-12-08 -->
- **Storage:** kéo từ một log bất kỳ của gen hiện tại (đọc `CoreState` tĩnh do harness cấp), chỉ nhận `≤ KCV`.

## Requirements
- 4 workload M1 chạy trên topology mới, gen = 1.
- Fault: như M1 (trễ, rớt kết nối, partition, crash client/storage) + partition giữa proxy và từng log. Crash log ở phase
  này làm cụm kẹt (chưa recovery): **chưa** bật. Bug zombie dựng bằng message trễ dài (không cần pause).
- **Test đẩy KCV:** cụm rảnh, một client đọc liên tiếp: **không được có `FutureVersion`** (kiểm cả khi tắt fault).
  <!-- Red Team: test cụm rảnh, một client đọc liên tiếp, không FutureVersion - 2026-12-08 -->
- Golden pin nháp cho message mới (`FORMAT_EPOCH` = 2 đã chốt ở phase 01); `SEED_EPOCH` tăng nếu phase 00 quyết thế.
- D13 (ack 2/3), D6 (giao `> KCV`), D12 (GRV không qua append) gài cờ ngay ở đây; chúng chỉ lộ khi có recovery nên đo ở 05b.
  Ở đây chỉ kiểm cờ tắt không đổi digest.
- **Catalog M1 dưới replicate:** K8 đã chuyển vào log server (phase 02), không đo lại ở đây; C1 định nghĩa lại điều kiện lộ
  dưới R4 (GRV đi qua append nên đường partition khác: ghi điều kiện mới); K5 (`append` lần đầu lỗi) kiểm lại ngữ nghĩa
  với 3/3 (một trong ba append lỗi ≠ batch lỗi).
  <!-- Red Team: K8 sang log server, C1 định nghĩa lại dưới R4, K5 kiểm lại với 3/3 - 2026-12-08 -->

## Related Code Files
- Sửa: `crates/vanta-kv/src/{proxy,client,storage,msg,rpc}.rs`, `crates/vanta-workload/src/kv_harness.rs`.
- Không tạo `worker.rs`, không sổ vai trò (phase 05a).

## Success Criteria (cổng A1)
- <!-- Red Team: cổng trung gian dùng 10⁵, N chỉ ở 05b/06a/06b/07 - 2026-12-08 -->
  4 workload gate × 10⁵ seed sạch, fault bật (không crash vai trò lõi); `--faults off` sạch.
- Catalog M1 (NoResolver, K1–K10 trừ K8, C1) vẫn bắt. **Cho phép đổi ngân sách có lý do:** cột "trước/sau" trong
  `docs/bug-catalog.md`, mỗi dòng đổi ghi nguyên nhân (ví dụ K5 dưới 3/3); không bắt "ngân sách cũ", chỉ bắt "không bị mù".
  <!-- Red Team: cổng catalog M1 cho phép đổi ngân sách có lý do - 2026-12-08 -->
- Test cụm rảnh không `FutureVersion` xanh.
- Đo lại ms/seed, so với phase 00; lệch > 2× thì cập nhật bảng CPU-h trước khi sang phase 04.
- Determinism 10³ seed process mới; digest aarch64 qua CI.

## KHÔNG làm
- Worker, `Recruit`, sổ vai trò, port/file theo `(role, gen)`, Driver đích động (phase 05a).
- Recovery, coordinator thật (`CoreState` tĩnh do harness cấp).
- Crash sequencer/proxy/resolver/log, crash máy, mất AZ.
- N proxy (M2b). Nonce cho GRV (đã bác).

## Risk
- Phase hạ tầng nặng đã được chia: worker và registry nằm ở 05a, nơi có người dùng đầu tiên.
- Đổi topology làm chệch tỷ lệ bắt bug M1: cột "trước/sau" trong `docs/bug-catalog.md`.

## Kết quả cổng A1 (2026-12-09)
- 4 workload gate × 10⁵ seed fault bật sạch: GitHub Actions `soak` run 48152336780 (10 shard × 10⁴, `--liveness-k 3`),
  commit `6da7a44`; CI run 48152215954 và `cross-arch` run 48152216103 xanh (digest aarch64 thay bước qemu local).
- `--faults off` 10³ sạch; test cụm rảnh không `FutureVersion` xanh; determinism 10³ seed hai process khớp.
- Catalog M1 vẫn bắt, bảng trước/sau ở `docs/bug-catalog.md`. K8 (ngoài cổng) không còn là bug sạch trên log server mới
  (55% fail, phần lớn panic storage): quyết định số phận cờ ở 05b.
- ms/seed: đo local máy tải (load 13–22/8 core) M1 155, M2a 245 ⇒ tỉ lệ **1,58×** (spike 1,73×); quy về M1 phase 00
  (75,5) ≈ 119 ms < 200. Ngưỡng dừng xét theo tỉ lệ cùng máy, như phase 00 đã chốt. Soak GitHub: ≈ 22–28 s wall/10³ seed/job.
- Δ = 1 ms, `FUTURE_WAIT` = 50 ms; `SEED_EPOCH` 12 → 13, `FORMAT_EPOCH` = 2.
- Đổi ngoài spec: barrier harness chỉ đòi `last_version >= cv` (đẩy KCV làm pull rỗng không bao giờ tới); bỏ `crash_point`
  đầu vòng kéo storage (0 hit ở 10⁴), `KV_SITES_FLOOR` 9 → 8.
