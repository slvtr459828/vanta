---
title: "M2a — Log replicate 3/3, coordinator, recovery theo thế hệ"
description: "Log bền trên Disk ack 3/3, coordinator là quorum register theo generation, sequencer kiêm master chạy recovery chép lịch sử ≤ RV; một proxy, một resolver; chịu crash mọi vai trò, crash máy, mất 1 AZ."
status: pending
priority: P1
effort: 19-24w
branch: main
tags: [feature, critical, replication, recovery, simulation]
created: 2026-12-08
---

# M2a — Log replicate 3/3, coordinator, recovery theo thế hệ

## Overview
M1 đúng nhưng mọi vai trò lõi là điểm chết. M2a giữ "commit đã ack không bao giờ mất" và strict serializable qua crash
mọi vai trò, crash máy và mất 1 AZ. Một proxy, một resolver (N proxy/resolver là M2b, sau M3).

Ngữ cảnh đã chốt, **không mở lại**: `../reports/brainstorm-261208-m2-phan-tan-recovery.md` (Q1–Q7, Red Team Review,
Validation Log), `../../docs/adr/0016-coordinator-la-quorum-register.md` (C1–C5),
`../../docs/adr/0017-replicate-log-3-3-va-recovery-theo-the-he.md` (R1–R6), `../../docs/roadmap.md` mục M2a.
Đọc thêm: ADR-0015 (V2, V4, V5, V6 vẫn đứng), `../261205-m1-duong-transaction/plan.md`, `../../docs/fault-model.md`,
`../../docs/bug-catalog.md`, `../../docs/disk-contract.md`, `../../docs/api-stubs/m2-log-server.md`.

## Phases

| # | Phase | Bước roadmap | Status | Effort | Link |
|---|---|---|---|---|---|
| 0 | Spike lát dọc đo ms/seed và RSS (code bỏ đi) | phase 0 | Pending | 3d | [phase-00](./phase-00-spike-chi-phi-seed.md) |
| 1 | Hợp đồng message toàn M2a, `CoreState`, epoch, catalog dự kiến | — | Pending | 3d | [phase-01](./phase-01-hop-dong-message.md) |
| 2 | Log server bền trên `Disk` (viết mới) | A0 | Pending | 3w | [phase-02](./phase-02-log-server-ben.md) |
| 3 | Replicate 3/3 tĩnh, GRV qua append, đẩy KCV | A1 | Pending | 2.5w | [phase-03](./phase-03-replicate-tinh-worker.md) |
| 4 | Coordinator register chạy riêng | A2 | Pending | 1.5w | [phase-04](./phase-04-coordinator-register.md) |
| 5a | Worker, sổ vai trò, recovery do harness kích, heal | A3 | Pending | 4w | [phase-05a](./phase-05a-recovery-harness.md) |
| 5b | Checker R6 và catalog recovery | A3 | Pending | 1.5w | [phase-05b](./phase-05b-checker-catalog-recovery.md) |
| 6a | Master tự động, R5, `LogStuck` (cổng chỉ crash process) | A4 | Pending | 1.5w | [phase-06a](./phase-06a-master-tu-dong.md) |
| 6b | Crash máy, mất AZ, fault budget, cổng thời gian (pause tuỳ chọn) | A4 | Pending | 2w | [phase-06b](./phase-06b-crash-may-mat-az.md) |
| 7 | Soak, determinism, golden, cổng ra M2a | — | Pending | 1.2w | [phase-07](./phase-07-cong-ra.md) |

Tổng base ≈ 18.4w (0.6 + 0.6 + 3 + 2.5 + 1.5 + 4 + 1.5 + 1.5 + 2 + 1.2), cộng 25% dự phòng ≈ 23w: vẫn trong 19–24w của
roadmap nhưng sát cận trên (trước red team ≈ 21w). Lý do tăng: log server viết mới (+0.5w), worker/registry/heal/harness
kích dồn về 05a (+1.5w), 06 tách đôi kèm hạ tầng sim (+0.5w); bù lại 03 nhỏ lại (−1w) và phase 00 thu nhỏ. Pause tuỳ chọn
(+1w ở 06b) không tính. Thang tuần giữ nhất quán với roadmap.
<!-- Red Team: cập nhật effort theo dời hạ tầng, tách 06, +0.5w phase 02; thang tuần giữ nhất quán roadmap - 2026-12-08 -->

**Điểm dừng xét lại ước lượng** (thước đo được, thay cho "phase 03 lố 1 tuần"): (1) một cổng đỏ mà sửa quá 3 vòng chạy
lại; hoặc (2) ms/seed đo ở một cổng vượt ngân sách phase 00 quá 2×. Chạm một trong hai thì dừng, báo, không tự mở rộng.
<!-- Red Team: điểm dừng đổi thành thước đo đo được - 2026-12-08 -->

## Thứ tự
0 → 1 → 2 → 3 → 4 → 5a → 5b → 6a → 6b → 7. Phase 04 không phụ thuộc 02/03 về code, có thể làm trước 03 nếu 03 bị chặn.
Phase 01 chốt mọi format message trước khi phase 02 viết codec; golden pin ở 02–06 là nháp, phase 07 khoá `FORMAT_EPOCH` = 2.
Mỗi phase 02–06b có cổng riêng (roadmap: "mỗi bước một cổng"); không sang phase sau khi cổng phase trước chưa xanh.
Hạ tầng sim: 03 giữ topology tĩnh (harness spawn trực tiếp như M1); worker, `Recruit`, sổ vai trò, Driver đích động ở 05a;
`FaultKind::AzLoss/AzPartition`, sửa `link()`, giải phóng `FileData` ở 06b.

## Kiến trúc tóm tắt (chi tiết ở ADR)
```
AZ0: harness/ROOT (machine 0, không bao giờ là đích fault)
AZ1..AZ3: mỗi máy một worker (từ 05a); mỗi AZ một coordinator (tĩnh)
worker nhận recruit(role, gen) -> dựng process riêng: master+sequencer | proxy | resolver | log | storage
client --peek--> coordinator  (tìm proxy của gen hiện tại)
commit: client -> proxy -> sequencer(v) -> resolver -> 3 log (sync, ack 3/3) -> ack client
storage <- log (chỉ phần ≤ KCV; tiền tố ≤ RV chỉ sau Append đầu của gen mới)
recovery (master g+1): read(g+1) -> lock(g+1, of_gen) -> RV=min(end) không nghi ngờ -> tuyển 3 log (giữ tiền tố / chép bền)
                       -> proxy, resolver mới -> write(g+1, CoreState) -> chuỗi từ (RV, v) -> retire log cũ
```

## Erratum ADR-0017 R4
<!-- Red Team: KCV trễ một batch - erratum ADR-0017 R4, plan sửa bằng đẩy KCV - 2026-12-08 -->
ADR-0017 R4 nói "batch rỗng mang KCV nên storage luôn nhận tới `rv`". Không chính xác: KCV của một batch luôn `< v` của nó,
nên batch GRV `v` chỉ đưa storage tới KCV < `v`; cụm rảnh thì storage không bao giờ tới `rv` và heal kẹt (`FutureVersion`).
Plan sửa bằng **đẩy KCV** (phase 01, 03): sau batch `v` đủ 3/3 mà trong Δ không có batch kế, proxy gửi batch rỗng mang
`kcv = v`; Δ ≪ `FUTURE_WAIT`. ADR-0017 đã có mục "Đính chính 2026-12-08" (Validation Session 1), không đổi quyết định nào.
<!-- Updated: Validation Session 1 - thêm đính chính vào ADR-0017, bỏ nợ tương ứng -->

## Quy ước catalog M2a
Bug mới đặt tên `D1..`; bản log server của bug M0 giữ tên gốc kèm tiền tố `L` (`LB4`, `LB5`, `LB11`). Danh sách đầy đủ,
điều kiện lộ, lớp phòng thủ che và phase gài: phase 01 (D15 gộp vào D4, C2 thành ablation D8 ở 06b). Ngân sách như M1: bug
đơn ≤ 10⁴ seed, bug kết hợp ≤ 10⁵.

## Ngân sách CPU-h
<!-- Red Team: ngân sách CPU-h, N=10⁶ cố định, cổng trung gian 10⁵, quy tắc giảm - 2026-12-08 -->
N = 10⁶ cố định (sàn roadmap). Cổng trung gian (02, 03, 04) dùng **10⁵**; 05a dùng 10³ (không gate N); chỉ 05b, 06a, 06b, 07
chạy N (riêng `coord-register`, `log-server` ở 07 chạy 10⁵). Công thức: `CPU-h = seed × workload × vòng × ms/seed × 1,4 / 3,6×10⁶`;
đơn vị `U` = 10⁶ seed·workload, nên `CPU-h = U × ms/seed × 0,389` (M1: 46 ms ⇒ ≈ 18 CPU-h/U). Phase 00 điền `ms/seed` thật.
**Trần cả M2a: 1.500 CPU-h** (Validation Session 1); phase 00 đo xong thì ghi lại dự báo so với trần.
<!-- Updated: Validation Session 1 - trần 1.500 CPU-h cho cả M2a -->

| Cổng | Seed × workload | Vòng chạy dự kiến | U |
|---|---|---|---|
| 02 | 10⁵ × 1 (`log-server`) | 3 | 0,3 |
| 03 | 10⁵ × 4 | 3 | 1,2 |
| 04 | 10⁵ × 1 (`coord-register`) | 3 | 0,3 |
| 05a | 10³ × 4 | 5 | 0,02 |
| 05b | 10⁶ × 4 | 2 (1 đóng + 1 dự phòng) | 8 |
| 06a | 10⁶ × 4 | 2 | 8 |
| 06b | 10⁶ × 4 (+ cổng thời gian 10³ × 3 vòng) | 2 | 8 |
| 07 | 10⁶ × 4 + 10⁵ × 2 | 1 | 4,2 |
| **Tổng** | | | **≈ 30** |

Ở 46 ms/seed tổng ≈ 540 CPU-h; mỗi 2× ms/seed nhân đôi. Cộng RAM đỉnh (RSS/seed × số seed song song) ở phase 00.
**Quy tắc giảm nếu dự báo vượt trần 1.500 CPU-h:** (1) vòng sửa lỗi chạy 10⁵ hoặc seed fail + 10⁴, chỉ vòng đóng cổng mới chạy N; (2) giảm số
vòng dự phòng; (3) vẫn vượt thì **báo người dùng** (thêm runner hoặc đổi N), không tự hạ N dưới sàn 10⁶.

## Rủi ro chính
- Chi phí seed tăng mạnh (≈ 13+ process, recovery, đĩa) ⇒ tổng CPU-h M2a lớn (bảng trên). Đo ở phase 00, đo lại 03, 05a, 06a,
  06b; quy tắc giảm ở trên.
- Chép 64 MiB trong sim vượt ngân sách thời gian giả lập hoặc CPU/RSS ⇒ phase 00 tính bằng công thức throughput, phase 06b
  đo thật.
- Hạ tầng sim thiếu: harness M1 đóng cứng địa chỉ và vai trò (worker/registry ở 05a, nặng nhất, đường găng); sim cần
  `AzLoss`/`AzPartition`, sửa `link()`/`set_partitioned`, giải phóng `FileData` (06b). Làm ở phase có người dùng đầu tiên.
- Log có bản ghi xé thành nghi ngờ (ADR-0017 R3) và **kẹt hợp lệ**: mọi log của `CoreState` chốt cuối đều nghi ngờ, hoặc mất
  đa số coordinator do `Corrupt`. Oracle tính từ trạng thái đĩa, đếm riêng, ngưỡng công bố (06b); quá cao thì báo, không tự
  đổi ADR.
- Thiết kế ADR có lỗ hổng khi hiện thực (KCV trễ một batch, giao tiền tố trước bước 6, `Lock` trỏ segment nào, `Copy` bền):
  đã xử lý trong phase 01/02/05a; còn lỗ hổng mới thì dừng và báo (điểm dừng 1).

## Trade-off và nợ
Trade-off gốc nằm ở ADR-0016/0017. Plan thêm các trade-off sau (hệ thống vẫn đúng, chỉ đắt hơn/hẹp hơn):

**Trade-off**
- Cổng trung gian 10⁵, chỉ 05b/06a/06b/07 chạy 10⁶: bug p thấp có thể lọt tới cổng muộn, sửa muộn hơn. Xét lại nếu cổng
  muộn đỏ vì bug xác suất ~10⁻⁵ lặp lại.
- Fault budget (một miền lỗi tại một thời điểm, ≤ 1 coordinator `Corrupt`/seed): vùng phủ test hẹp hơn mất đồng thời nhiều
  miền; đã là ngoài phạm vi thiết kế M2a (ADR). Xét lại ở M5 (membership, khôi phục coordinator).
- D4 gộp thành một mutant kép (hai lệch đơn che nhau), D15/C2 gỡ: không đo từng lớp riêng. Xét lại nếu một lớp bị gỡ khỏi code thật.
- Kẹt hợp lệ được đếm riêng, không coi là lỗi: một phần seed không hoàn tất liveness. Xét lại nếu vượt ngưỡng công bố.
- Pause tuỳ chọn ở 06b: D12 có thể chưa đo dưới pause trong M2a. Xét lại ở M3.

**Nợ** (sẽ gây lỗi nếu không trả)
- Checker witness nới `too_old` mọi lúc trong khoảng 05a → 05b. Kịch bản lỗi: D11 (resolver mới không từ chối `rv < RV`) lọt
  qua cổng 05a mà không ai thấy. Điều kiện xoá: phase 05b siết `too_old` (chỉ khi vượt WINDOW hoặc `rv < RV` của gen đã chốt).
  Không lan vào data model hay signature công khai; cổng 05a vì thế chỉ là "không panic + đủ nhãn", không gate N.

## Red Team Review

### Session — 2026-12-08
Findings: 15 (15 accepted, 0 rejected)
Severity breakdown: 6 Critical, 9 High, 0 Medium

| # | Finding | Severity | Disposition | Applied To |
|---|---|---|---|---|
| 1 | KCV trễ một batch, storage không bao giờ tới `rv`, heal kẹt | Critical | Accept | phase 01, 03, plan.md (Erratum) |
| 2 | Giao tiền tố trước bước 6 | Critical | Accept | phase 02, 05a |
| 3 | `Lock` phải trỏ đúng segment (`of_gen`), `end(seg)` | Critical | Accept | phase 01, 02, 05a |
| 4 | `Copy` bền, `end == RV` trước bước 6, `Fetch` riêng | Critical | Accept | phase 01, 02, 05a |
| 5 | Ngữ nghĩa `Append` (ack lại, `Gap`, `Conflict`), phản ứng `Locked`/`WrongGen` | High | Accept | phase 01, 02, 03 (D17) |
| 6 | Fault budget và kẹt hợp lệ | Critical | Accept | phase 04, 06b |
| 7 | Hạ tầng sim, tách phase 06 thành 06a/06b | Critical | Accept | phase 03, 05a, 06a, 06b |
| 8 | Log server viết mới, không dựa `durablelog` | High | Accept | phase 00, 02 |
| 9 | Cổng thời gian: trễ theo byte, tập seed riêng, seed không xong = ∞ | High | Accept | phase 00, 02, 06a, 06b |
| 10 | Ngân sách CPU: N = 10⁶ cố định, cổng trung gian 10⁵, bảng CPU-h | High | Accept | phase 00, 02, 03, 04, 05a, 07, plan.md |
| 11 | Catalog: cột lớp phòng thủ, gộp D4/D15, bỏ C2, D3/D8/D9/D10, D17/D18, M1 K8/C1/K5 | High | Accept | phase 01, 02, 03, 05b, 06b, 07 |
| 12 | Harness kích recovery ở 05a, nhãn crash có chủ đích, cổng 10³ | High | Accept | phase 05a |
| 13 | Heal M2a, công thức `T`, tiền tố nhiều tầng, Retire bắc cầu | High | Accept | phase 02, 05a |
| 14 | Checker log-server/witness/coord-register chặt hơn | High | Accept | phase 02, 04, 05b |
| 15 | Phạm vi và ước lượng: spike thu nhỏ, phase 01 mở rộng, điểm dừng đo được, trade-off/nợ trung thực | High | Accept | phase 00, 01, 03, 05a, plan.md |

**Bác/nhận một phần trong từng mục**
- (a) Bỏ pause khỏi M2a: **bác**. Người dùng đã chốt pause tuỳ chọn ở A4; ở lại 06b, nếu làm thì chạy lại cổng 06b và chi
  phí ngoài ước lượng.
- (b) Hiệu chỉnh thang tuần theo M1 thực tế: **nhận một phần**. Giữ thang tuần nhất quán roadmap; điểm dừng đổi sang thước đo
  đo được (cổng đỏ sửa quá 3 vòng, hoặc ms/seed vượt ngân sách phase 00 quá 2×).
- (c) Gộp phase 01 vào 02: **bác**. Phase 01 mở rộng thành hợp đồng message toàn M2a (client/proxy/storage/log/coordinator).
- (d) Dùng WGL cho coord-register: **bác**. Oracle trạng thái bền đủ và đơn giản hơn (phase 04).

## Validation Log

### Session 1 — 2026-12-08
**Trigger:** validate plan sau red team.
**Questions asked:** 4

#### Questions & Answers
1. **[Thiết kế]** ADR-0017 R4 có câu không chính xác về KCV (KCV của batch luôn < `v`). Xử lý ADR thế nào?
   - Options: Thêm mục Đính chính vào ADR-0017 ngay (Recommended) | Để sau, giữ nợ trong plan
   - **Answer:** Thêm mục Đính chính ngay.
   - **Rationale:** người hiện thực đọc ADR không bỏ sót "đẩy KCV"; plan bớt một khoản nợ.
2. **[Cổng]** Ngưỡng seed kẹt hợp lệ ở cổng 06b?
   - Options: ≤ 1% seed, báo tỷ lệ (Recommended) | Ép về 0 bằng fault budget chặt hơn | ≤ 0.1%
   - **Answer:** ≤ 1% seed, báo tỷ lệ.
   - **Rationale:** không thu hẹp fault budget thêm; vượt 1% là tín hiệu xem lại budget/placement.
3. **[Chi phí]** Trần CPU-h cho cả M2a?
   - Options: 1.500 CPU-h, vượt thì báo (Recommended) | 600 CPU-h | Không đặt trần
   - **Answer:** 1.500 CPU-h, vượt thì báo.
   - **Rationale:** đủ cho M2a đắt hơn M1 2–3×; vượt thì dừng hỏi, không tự hạ N.
4. **[Phạm vi]** Ước lượng ≈ 23w sát cận trên; có cắt gì không?
   - Options: Giữ nguyên, dựa vào điểm dừng đo được (Recommended) | Dời pause sang M3 | Dời cổng thời gian sang M3
   - **Answer:** Giữ nguyên.
   - **Rationale:** điểm dừng (quá 3 vòng sửa, hoặc ms/seed vượt 2×) đủ để xét lại khi cần.

#### Confirmed Decisions
- ADR-0017 có mục "Đính chính 2026-12-08" cho R4 (đẩy KCV), không đổi quyết định.
- Ngưỡng kẹt hợp lệ cổng 06b: ≤ 1% seed.
- Trần CPU-h cả M2a: 1.500.
- Phạm vi và ước lượng giữ nguyên (≈ 23w, pause tuỳ chọn ở 06b).

#### Action Items
- [x] Thêm đính chính vào ADR-0017.
- [x] Cập nhật plan.md (Erratum, ngân sách CPU-h, bỏ nợ R4) và phase 06b (ngưỡng).

#### Impact on Phases
- Phase 00: so dự báo CPU-h với trần 1.500.
- Phase 06b: ngưỡng kẹt hợp lệ chốt ≤ 1% (không còn là đề xuất).
