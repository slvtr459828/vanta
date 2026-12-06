---
title: "M1 — Đường transaction (không replicate, không recovery)"
description: "Sequencer, commit proxy (kiêm GRV), resolver, log và storage trong RAM, mỗi vai trò một process sim qua Net và RPC tự viết; API KV strict serializable; checker witness theo version; codec có khoá (ADR-0013 D2)."
status: done
priority: P1
effort: 18-22w
branch: main
tags: [feature, critical, txn, simulation]
created: 2026-12-05
---

# M1 — Đường transaction (không replicate, không recovery)

## Overview
Lần đầu tiên có thứ đáng gọi là database. Đây là đường commit unbundled (ADR-0004/0005/0006/0007), chạy trên runtime
và simulator của M0. Mỗi vai trò là một process sim riêng, giao tiếp qua `Net` bằng RPC framed tự viết (ADR-0003,
ADR-0011). Mỗi loại vai trò chỉ một bản. Không persist, không replicate, không recovery.

Ngữ cảnh đã chốt: `../reports/brainstorm-261205-m1-duong-transaction.md`. Đọc thêm: `../../docs/roadmap.md`,
`../../docs/adr/`, `../../docs/net-contract.md`, `../../docs/guardrails.md`, `../261205-m0-runtime-simulator/plan.md`.

## Phases

| # | Phase | Status | Effort | Link |
|---|---|---|---|---|
| 0 | Spike đo chi phí seed (code bỏ đi) | Done | 4d | [phase-00](./phase-00-spike-chi-phi-seed.md) |
| 1 | Tài liệu, roadmap, ADR-0015, crate và lớp | Done | 2d | [phase-01](./phase-01-tai-lieu-crate.md) |
| 2 | Codec, RPC framing, D2, trả nợ Net (gồm sửa framing M0) | Done | 3.5w | [phase-02](./phase-02-codec-rpc-d2.md) |
| 3a | Đường đọc và commit không resolver, history, barrier | Done | 3w | [phase-03a](./phase-03a-duong-commit.md) |
| 3b | Checker witness và fixture đột biến đầu tiên | Done | 2w | [phase-03b](./phase-03b-checker-witness.md) |
| 4 | Resolver, range, `too_old` | Done | 2w | [phase-04](./phase-04-resolver.md) |
| 5 | Fault: crash storage/client, kết quả chưa biết, liveness | Done | 2.5w | [phase-05](./phase-05-fault.md) |
| 6 | Workload gate, catalog bug, cổng ra | Done | 3w | [phase-06](./phase-06-workload-catalog-gate.md) |

Tổng ≈ 17w, cộng khoảng 25% dự phòng, thành 18–22w (red-team mục 15: 12–16w không đáng tin so với M0 12–15w;
validation 1 thêm khoảng 1w để sửa framing M0).

## Thứ tự
Phase 0 → 1 → 2 → 3a → 3b là chuỗi bắt buộc. Mọi quyết định chạm format message chốt ở phase 1 (ADR-0015) trước khi
phase 2/3a khoá bằng golden fixture. Phase 3b kết thúc khi checker **báo vi phạm** trên hệ chưa có resolver và trên
K4, K5: checker có răng với nhiều loại lỗi trước khi resolver tồn tại. Phase 4 và 5 có thể xen kẽ, nhưng phase 5 chỉ
được đóng sau phase 4. Phase 6 cuối cùng. Nếu phase 3a lố quá 1 tuần: dừng, đo lại, ước lượng lại trước khi đi tiếp.

## Cổng ra M1 (tất cả phải đạt)
- 10⁶ seed sạch cho mỗi workload gate (random KV, bank, write-skew, register), fault bật. Nếu số đo sau phase 03 cho
  thấy quá đắt, giảm theo bảng của M0 kèm lý do; không bỏ gate.
- Catalog NoResolver, K1–K10 bắt được trong ≤ 10⁴ seed, C1 trong ≤ 10⁵ seed; báo tỷ lệ bắt 1 bug giữ kín.
- `kv-register`: witness và WGL cùng kết luận trên mọi seed (WGL `GaveUp` không tính là pass).
- D2: mọi message có golden byte fixture và `FORMAT_EPOCH`; decode toàn phần, fuzz trong sim xanh.
- Determinism: process mới, debug và release, x86_64 và aarch64 (A6).
- `golden/allocs.txt` và `golden/digests.txt` có workload M1.
- Nợ Net đã xoá khỏi `docs/net-contract.md`; chế độ chia/gộp khúc bật toàn cục trong swarm, workload M0 đã sửa framing
  và catalog M0 đo lại.
- Coverage: mọi fault M1 kích hoạt ≥ N lần (N như M0), ≥ 9 điểm crash có nhãn của vai trò, mỗi điểm ≥ 10 hit/10⁴ seed
  (hạ từ 10 ở phase 05: không có điểm thứ 10 có nghĩa, xem `phase-05-fault.md`).

## KHÔNG làm trong M1
- Replicate log, persist, recovery theo epoch, coordinator (→ M2).
- Nhiều proxy, nhiều resolver, false conflict (→ M2).
- Crash sequencer, proxy, resolver, log; crash machine (→ M2).
- Nhiều storage, shard, routing (→ M3).
- Cắt đuôi log (→ M2, khi storage bền).
- SQL, tuple encoding (→ M4).
- Elle list-append (chỉ thêm nếu một bug lọt witness mà bank hoặc WGL bắt).
- Crate `vanta-check` riêng; mỗi vai trò một crate (trái K1).
- Endpoint debug, `cfg(vanta_sim)` trong crate domain (guardrails cấm).
- Backend real cho cụm KV (chỉ sim; real chỉ cần bộ test semantics của RPC framing chạy được).
- Tối ưu hiệu năng đường commit ngoài batching đã thiết kế.

## Dependencies
- M0 đã đóng (executor, `Net`, fault, harness, `Workload`, digest, baseline alloc).
- ADR-0013 (A1–A6, D1–D3, K1) đã có lưới bắt.

## Số đo spike (phase 00, 2026-12-05)
Máy: i7-10510U, 4 core / 8 thread. Release `--cfg vanta_sim`, 10 s giả lập/seed, swarm fault bật, trung vị 7 lần.
Spike: 5 vai trò server + 3 client trên 6 machine, 3 AZ; message giả, resolver chỉ point key, checker giả
(sort `(cv, idx)` + replay `BTreeMap`); storage crash 3–5 lần/seed, kéo lại từ 0.

| Khoảng nghỉ giữa txn | txn/seed | poll/seed | ms/seed | µs/txn |
|---|---|---|---|---|
| 50 ms | 475 | 12 399 | 10,1 | 21 |
| 20 ms | 936 | 23 869 | 20,3 | 22 |
| 5 ms | 1 849 | 45 830 | 47,4 | 26 |
| 0 | 2 909 | 65 094 | 63,1 | 22 |

Dòng 5 ms: 236 517 event/seed, 219 715 alloc/seed, checker 1,6% chi phí chạy; p99 87 ms, max 133 ms.
- Chi phí tuyến tính theo txn (~1 µs/poll như M0), gần như không phụ thuộc `FAULT_WINDOW`. Replay storage < 10%.
- P(storage crash rơi vào lúc partition proxy↔log mở) ≈ 0,19%/seed (1 trong ~535) với `Driver` hiện có; chỉ 7,6%
  seed có ≥ 3 crash storage.
- Giới hạn: máy dùng chung (±15% lúc rảnh, ×2–3 lúc tải); thiếu codec, resolver range/`too_old`, client thật,
  witness thật, crash client. Hệ số an toàn: ×2 kế hoạch, ×3 xấu.

**Đã chốt** (đo lại sau phase 03a và 05; gate dùng số phase 05):
- ~1000 txn/seed (3 client, nghỉ ~20 ms) ⇒ kế hoạch 40–60 ms/seed.
- `FAULT_WINDOW` = 10 s: partition phải dài hơn timeout RPC thì đường retry mới bị chạm. Timeout RPC M1 phải nhỏ
  hơn partition dài nhất.
- PR: 10⁴ seed `kv-random` + 10³ mỗi workload còn lại. Gate: 10⁶ mỗi workload (≈ 55–70 CPU-giờ cho 4 workload).
  Nếu phase 03a/05 đo > 100 ms/seed ở 1000 txn thì giảm về 10⁵ theo bảng M0, không bỏ gate.
- Đo lại sau 03a: `kv-random` ≈ 42 ms/seed ở ~1330 txn (31,7 µs/txn, 1,5× spike), trong kế hoạch.
- Ngân sách checker ≤ 10% chi phí chạy (≤ 5 µs/txn); > 20% thì xem lại.
- Đo lại sau 03b (witness thật; máy dùng chung, load 10–40 nên ms/seed bị thổi phồng ×2): `kv-random` ≈ 1353 txn/seed
  không fault, 1275 có fault. Chi phí checker đo A/B (bản không gọi witness, bản hiện tại, bản gọi witness 11 lần; `-j2`,
  160 seed, 3 vòng xen kẽ, CPU time): ≈ 1,3–1,7 µs/txn (≈ 1,7–2,3 ms/seed), tức ≈ 1,4% CPU của một seed trong lúc máy tải
  và ≈ 5% so với nền 31,7 µs/txn của lần đo yên tĩnh ở 03a. Trong ngân sách (≤ 5 µs/txn, ≤ 10%). `vsim run` 400 seed
  `-j8` lúc tải: median 160 ms/seed không fault, 175 ms/seed có fault (nền yên tĩnh trước 03b: 76 ms/seed); polls/seed
  48 466 và 46 983. 10^4 seed bản đúng pass cả hai chế độ.
- Đo lại sau 04 (resolver, mix đọc-ghi tranh chấp, `SEED_EPOCH` 7; `-j8`, máy dùng chung): `kv-random` 10⁴ seed pass cả
  `--faults off` và fault bật. Tỷ lệ abort đo trên 1000 seed: không fault 1 313 526 txn, conflict 32 943 (2,5% mọi txn, khoảng
  7,5% của ~437 000 transaction trộn), `too_old` 0; fault bật 1 236 294 txn, conflict 35 579 (2,9%), `too_old` 0 (partition dài
  nhất 2,5 s < WINDOW 5 s), 17 400 `Unknown` và 57 712 abort lỗi đọc/RPC (không do resolver). Chi phí: polls/seed 59 660 (off)
  và 56 572 (on) so với 46 983 trước resolver (+20..27%, thêm một vai trò, một RPC mỗi batch và mix có thêm transaction trộn);
  median 141 ms/seed (fault bật) và 148 ms/seed (fault tắt) ở 2000 seed lúc ít tải, so với 130 ms/seed của bản trước ở 400 seed;
  hai lần 10⁴ seed chạy cùng lúc với các việc khác cho median 278..300 ms/seed (máy tải), không dùng làm số đo chi phí.
  Bậc thang của workload này nhỏ (biên chỉ nằm ở đầu mút của ~20 key), nên chi phí resolver chưa phản ánh keyspace lớn.
- C1: 10⁴ seed chỉ ≈ 18 lần trùng crash∧partition. Phase 05 phải cho workload chủ động crash storage trong lúc
  partition proxy↔log thay vì chờ swarm, để C1 bắt được trong ≤ 10⁵ seed.
- Coverage "crash storage" đếm crash thật của workload (workload restart ngay trong `on_event`), không dựa vào
  `Driver` (0,63 crash/seed).

- Đo sau phase 05 (crash storage/client, partition giữa vai trò, `SEED_EPOCH` 10; `-j8`; lúc đo `/proc/loadavg` ≈ 7,5 do job
  nền của chính phase này vừa xong, nên là cận trên): `kv-random` fault bật 131 ms/seed (median, 400 seed; CPU 120 ms/seed),
  62 735 poll/seed, ≈ 1203 txn/seed; fault tắt 164 ms/seed, 67 906 poll/seed, ≈ 1310 txn/seed. Đo lại một luồng (`-j1`, 200 seed,
  fault bật, load ≈ 4/8 lõi): **46 ms CPU/seed** (9,26 s user). Số `-j8` lúc load 7,5 bị tranh chấp làm phồng ~3×, không dùng
  làm gate. Gate 100 ms/seed KHÔNG vượt ⇒ soak phase 06 giữ **10⁶ seed mỗi workload** (≈ 13 CPU-giờ/workload ở 46 ms, trong
  dự toán 55–70 CPU-giờ cho 4 workload). Cơ cấu txn (400 seed, fault bật): commit 59,2%, chỉ đọc
  30,6%, abort 8,2% (conflict + lỗi đọc/RPC trước commit), `Unknown` 1,97%; fault tắt: commit 64,0%, chỉ đọc 33,4%, abort 2,6%,
  `Unknown` 0,015%. `HEAL_BASE` = 240 ms (hiệu chỉnh từ `--faults off`, `heal_max` ≈ 240 ms fault tắt, 338 ms trong 10⁵ seed).
- Soak 10⁵ seed `kv-random` fault bật: 100 000 pass, 0 fail; wall 2152 s, CPU 15 875 s = 4,41 CPU-giờ (≈ 159 ms CPU/seed lúc máy
  tải). Determinism 10⁴ seed process mới: khớp 10000/10000. Coverage 10⁵ seed: `process_crash` 75 918 hit/32 594 seed,
  `partition_sym` 63 510, `partition_asym` 51 917, `heal` 115 427, `partition_blocked` 350 159, `conn_drop` 12,6 triệu, `rechunk`
  266 triệu; 19 điểm crash có nhãn (`crash_untracked` là các `kill` ở chỗ không nhãn).
- C1 (crash storage trong lúc partition proxy↔log): lịch tường minh của `chaos` cho 8,25% seed (so với ≈ 0,18% của `Driver`
  thuần ở phase 00), đủ cho C1 bắt được trong ≤ 10⁵ seed.
- Đo phase 06a (ba workload gate, `SEED_EPOCH` 11; 10⁴ seed mỗi chế độ, `-j8`, máy dùng chung; một luồng `-j1` 100 seed, fault bật,
  `uptime` 06:57 load average 4,59 / 7,74 / 7,22 trước và 3,57 / 7,30 / 7,09 sau, nên là cận trên): ms/seed CPU `-j1` median
  `kv-bank` 66,9, `kv-write-skew` 37,4, `kv-register` 29,5 (`kv-random` cùng lượt 51,1). Cả ba 10⁴ seed fault bật (`--liveness-k 3`) và
  10⁴ seed `--faults off` đều pass; `vsim determinism` 1000 seed mỗi workload khớp 1000/1000. Cơ cấu txn (10⁴ seed, fault bật):
  `kv-bank` 7,31 triệu txn: commit 64,2%, chỉ đọc 23,8%, `Unknown` 2,03%, abort conflict 4,50%, `too_old` 0,26% (18 695),
  abort lỗi đọc/RPC 5,2%; `resolver_expires` 17 569 (≈ 1,8 lần/seed). `kv-write-skew` 11,23 triệu txn: commit 41,4%, chỉ đọc 44,4%,
  `Unknown` 1,40%, conflict 6,65%, `too_old` 0, lỗi đọc/RPC 6,2%, `expire` 0. `kv-register` 12,25 triệu txn: commit 47,5%, chỉ đọc 47,8%,
  `Unknown` 1,43%, conflict 0 (ghi mù, không có read set), lỗi đọc/RPC 3,3%. `HEAL_BASE` (sau vá review 06a, 5e8d0d8): bank 310 ms,
  write-skew 620 ms, register 450 ms, theo `heal_max` fault tắt 10⁴ seed 298 / 603 / 415 ms; `--faults off --liveness-k 1`
  10⁴ seed 0 fail cả ba (bản đầu 260 / 400 ms thấp hơn baseline, write-skew đỏ ở k=1 cả khi fault tắt). Chi phí `kv-bank` cao hơn vì
  audit `get_range` và churn 48 key làm step map lớn tới ngưỡng `expire`. Với 10⁶ seed ở `-j1`: bank ≈ 18 CPU-giờ, write-skew ≈ 10, register ≈ 8.

- Đo phase 06b (catalog bug, `SEED_EPOCH` 11, 10⁴ seed fault bật, `-j8`, máy dùng chung nên mỗi lần chạy 3-8 phút; số đầy đủ và ablation ở
  `docs/bug-catalog.md` mục "Đường transaction M1"): p của 12 fixture: không resolver 100%, K1 100%, K2 86,18%, K3 42,73%, K4 66,49%,
  K5 44,85%, K6 100%, K7 0,35% (median ~198 seed, seed nhỏ nhất 144), K8 51,53% (18,46% safety + 33,07% panic assert của storage), K9 0,55%
  (median ~126, seed 13), K10 52,68%, C1 1,58% (median ~44, seed 28). Mọi bug trong ngân sách (K <= 10⁴, C1 <= 10⁵) ngay lần đầu, không vòng tinh chỉnh. C1: bỏ
  `process_crash` -> 0, bỏ `partition_*` -> 0, tắt hết fault -> 0 ở 10⁴ seed ; ở 10⁵ seed bỏ `process_crash` -> 0, bỏ `partition_*` -> 0. Thêm 7 cờ vào `BugFlags` không đổi digest bản đúng; byte alloc của bốn workload kv tăng
  (`golden/allocs.txt` cập nhật), số lần alloc không đổi.

## Red Team Review
Ngày 2026-12-05. 4 reviewer song song (Protocol Correctness, Assumption Destroyer, Failure Mode, Scope & Estimate);
36 phát hiện thô, gộp còn 15, người dùng chọn áp toàn bộ.

| # | Mức | Phát hiện | Áp vào |
|---|---|---|---|
| 1 | Critical | Witness (b) kiểm đọc tại `rv` chỉ chứng minh SI; hệ không resolver vẫn pass | 03b: kiểm tại `(cv, idx)` cho transaction đã commit |
| 2 | High | Log không có ranh giới transaction, thứ tự trong batch chưa định nghĩa | 01 V4, 03a: `Vec<TxnSlice>`, `(cv, idx)` |
| 3 | Critical | `get_version` không idempotent làm thủng chuỗi, treo toàn hệ | 01 V1, 03a: `req_id`, version không bao giờ bỏ, test sớm |
| 4 | Critical | Version bước cố định vs theo thời gian mâu thuẫn; GRV cũ ⇒ `TooOld` mãi sau khi rảnh | 01 V1/V3, 03a, 04: `max(prev+1, now_µs)`, heartbeat |
| 5 | High | ADR-0014 đã có (tenant), L1 ràng buộc log | 01: ADR-0015, dẫn L1 |
| 6 | High | Kéo log khi proxy còn batch đang retry ⇒ báo sai | 01 V6, 03a: commit barrier |
| 7 | Medium | Marker: range quét qua, marker mồ côi, invoke ghi muộn | 03a, 03b: tiền tố riêng, invoke trước khi gửi, mồ côi = Unknown |
| 8 | High | K5, K7, K8, K10 là equivalent mutant dưới mô hình lỗi M1 | 06: cột "điều kiện lộ", K5 định nghĩa lại, delta-write, transaction ngủ |
| 9 | High | RPC: deadlock dispatch inline, reply thế hệ cũ, retry không backoff, chưa có bảng outcome | 01 V5, 02 |
| 10 | High | Rechunk toàn cục làm đỏ M0 và vô hiệu golden | 02: bật theo workload, digest M0 không đổi |
| 11 | Medium | `pull` cắt giữa batch, `FutureVersion` chưa định nghĩa, read range khi trộn write set | 03a |
| 12 | Medium | Cache dedupe resolver chưa có bất biến | 01 V2, 04: một kết quả, khoá `(v, hash)` |
| 13 | Medium | Crash site dồn vào `rpc.rs`; Driver khó sinh tổ hợp C1 | 00, 03a, 05: nhãn crash, đo xác suất, partition tường minh |
| 14 | High | Phạm vi phình | 02, 06: bỏ công cụ `--update`, K11, C2; giữ kín 2→1. Người dùng **giữ** CRC32C, WGL gate, đổi tên crate, 10⁶ × 4 workload |
| 15 | Critical | Phase 3 quá lớn, ước lượng không đáng tin | tách 3a/3b, 17–21w, đột biến đưa lên sớm |

Loại/ghi chú: RAM log/storage không giới hạn ⇒ trade-off trong ADR-0015 (log bị chặn bởi độ dài run), phase 00 đo
replay khi storage restart.

Trade-off mới: giữ CRC32C dù net sim không làm hỏng
byte; 10⁶ seed cho cả 4 workload (CPU-giờ lớn, số chốt ở phase 00).
Nợ: không có nợ mới.

## Validation Log

### Session 1 — 2026-12-05
**Trigger:** sau red-team, theo yêu cầu "plan rồi red team và validate".
**Questions asked:** 4

#### Questions & Answers
1. **[Tradeoffs]** Rechunk đang bật riêng cho workload M1, toy M0 vẫn dựa ranh giới `recv`. Có sửa luôn framing M0
   để bật rechunk toàn cục không?
   - Options: Chỉ bật cho M1 | Sửa M0, bật toàn cục
   - **Answer:** Sửa M0, bật toàn cục
   - **Rationale:** trả nợ Net trọn vẹn, không để toy M0 mô hình sai TCP; giá là tăng `SEED_EPOCH`, chạy lại catalog M0.
2. **[Architecture]** Cờ bug catalog trong `vanta-kv`: struct `BugFlags` runtime hay const generic?
   - Options: Struct BugFlags runtime | Const generic như register::B6
   - **Answer:** Struct BugFlags runtime
   - **Rationale:** không để tham số kiểu lan khắp năm vai trò.
3. **[Scope]** Ước lượng tăng lên 17–21w. Chấp nhận hay cắt về khoảng 15w?
   - Options: Chấp nhận 17–21w | Cắt về khoảng 15w
   - **Answer:** Chấp nhận 17–21w (sau câu 1 thành 18–22w)
   - **Rationale:** giữ phạm vi; điểm dừng là phase 03a lố quá 1 tuần.
4. **[Process]** Commit plan và báo cáo brainstorm?
   - Options: Commit, không push | Chưa commit
   - **Custom input:** "push lên"
   - **Answer:** commit và push.

#### Confirmed Decisions
- Rechunk: bật toàn cục, sửa framing M0 trong commit riêng trước khi bật.
- Cờ bug: `BugFlags` runtime.
- Ước lượng: 18–22w.

#### Impact on Phases
- Phase 02: thêm sửa framing M0, tăng `SEED_EPOCH`, chạy lại catalog M0; effort 2.5w → 3.5w.
- Phase 03b, 06: cờ bug là `BugFlags`.

## Kết quả exit gate M1
Chạy ở commit `3280fa5` (release `--cfg vanta_sim`, máy 8 lõi dùng chung, load nền 8–17, `nice`; CPU-giờ bị phồng bởi tranh chấp: 127–300 ms/seed ở 10⁴ seed, gấp ~2–3 lần số đo spike). Chi tiết bug: `docs/bug-catalog.md`.

| # | Mục cổng ra | Kết quả | Bằng chứng |
|---|---|---|---|
| 1 | 10⁶ seed sạch × 4 workload gate, fault bật, `--liveness-k 3` | ĐẠT | GitHub Actions workflow `soak` ([run](https://github.com/slvtr459828/vanta/actions/runs/47672383819), commit 46b68fd = 3280fa5 + workflow; code sim không đổi), 10 shard × 10⁵ seed/workload, runner 4 vCPU, `-j4`: `kv-random` pass=10⁶ fail=0 (16,2 CPU-h), `kv-bank` pass=10⁶ (21,1), `kv-write-skew` pass=10⁶ (16,2), `kv-register` pass=10⁶ (11,4); tổng 64,9 CPU-h, wall 1 giờ 4 phút. `kv-bank` ~95 ms/seed median trên runner. |
| 2 | Catalog NoResolver, K1–K10 ≤ 10⁴ seed, C1 ≤ 10⁵; tỷ lệ bắt bug giữ kín | ĐẠT (chỉ đọc, không đo lại) | Mục "Đường transaction M1" của `docs/bug-catalog.md`: 12 fixture đều bắt; seed fail nhỏ nhất NoResolver, K1, K3, K4: 0, K7 144 (p 0,35%), K9 13, C1 28 (10⁵). `hidden-3`: 18638/10⁵ = 18,64% trên `kv-random` (median ~3,7 seed), 0/10⁵ trên `kv-bank` (`hidden-3-bank`). |
| 3 | `kv-register`: witness và WGL cùng kết luận mọi seed, `GaveUp` không là pass | ĐẠT | `crates/vanta-workload/src/kv_register.rs::combine`: chỉ `Pass` khi cả hai pass, `GaveUp` và bất đồng đều là `SafetyViolation`. 10⁶ seed pass (mục 1). |
| 4 | D2: golden byte fixture + `FORMAT_EPOCH`, decode toàn phần, fuzz xanh | ĐẠT | 22 kind (`SEQ/LOG/ST/PX/RS_*_KINDS` = 1,2,10–15,20–24,30–35,40–42) đều có `pin` trong `golden_fixture_pins_every_byte` (`crates/vanta-kv/src/msg.rs`, 24 pin, frame mang `FORMAT_EPOCH` = 1). `vsim run --workload codec-fuzz-kv --seeds 0..10000`: xanh (có trong `scripts/ci.sh`). |
| 5 | Determinism: process mới, release và debug | ĐẠT (x86_64) | Release 10⁴ seed, process mới (env sạch, `-j` khác): `kv-random`, `kv-bank`, `kv-write-skew`, `kv-register` đều khớp 10000/10000. Debug vs release: khớp 1000/1000 mỗi workload (10⁴ debug đắt: ~1,2–1,5 s/seed ở debug trong đo thử 100 seed, 4 workload × 10⁴ vượt xa ngân sách 2 giờ; chọn 10³). CPU-giờ: release 0,53–0,96 CPU-h/workload (tổng 2,84 CPU-h), debug 0,34–0,50 CPU-h/workload (tổng 1,7). |
| 5b | Digest chéo aarch64 (A6) | ĐẠT | `cross-arch.yml` trên 46b68fd ([run](https://github.com/slvtr459828/vanta/actions/runs/47672386080)): digest `ubuntu-24.04` == `ubuntu-24.04-arm` (`arch-digests.sh` phủ mọi workload không-fixture, gồm 4 workload M1). |
| 6 | `golden/digests.txt`, `golden/allocs.txt` có workload M1 | ĐẠT | `vsim golden`: ok 180 digest, epoch 11; `vsim allocs`: ok 180 dòng; mỗi file có 20 dòng cho từng `kv-random`, `kv-bank`, `kv-write-skew`, `kv-register`. |
| 7 | Nợ Net xoá, `Rechunk` bật toàn cục, catalog M0 đo lại | ĐẠT | `docs/net-contract.md` không còn mục nợ (commit 754b14c xoá "Nợ đã biết"; mục 5 mô tả `rechunk_ppm` bật trong swarm cho mọi workload); `docs/bug-catalog.md` có mục "Chạy lại sau khi sửa framing và bật `Rechunk`" cho M0. |
| 8 | Coverage | ĐẠT | 10⁴ seed fault bật mỗi workload: 8 loại fault của M1 chạm ≥ 5307 lần (thấp nhất `partition_asym`, `kv-random`), ngưỡng N=100. `kv-random`: 9 điểm `crash_point()` có nhãn trong source, mỗi điểm 33–200 hit (thấp nhất `client.rs:296` = 35, `storage.rs:169` = 33), ngưỡng 10. |

Soak 10⁶ chạy trên GitHub Actions thay vì local: máy local dùng chung (load 8–17) cần cả ngày; repo public nên runner không tính phút, sim tất định nên kết quả runner là bằng chứng hợp lệ (seed fail thì `vsim repro` ở local).

**Kết luận: M1 đóng (2026-12-06), mọi mục cổng ra ĐẠT.**
