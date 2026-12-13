---
title: "M2a — Log replicate 3/3, coordinator, recovery theo thế hệ"
description: "Log bền trên Disk ack 3/3, coordinator là quorum register theo generation, sequencer kiêm master chạy recovery chép lịch sử ≤ RV; một proxy, một resolver; chịu crash mọi vai trò, crash máy, mất 1 AZ."
status: done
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
| 0 | Spike lát dọc đo ms/seed và RSS (code bỏ đi) | phase 0 | Done | 3d | [phase-00](./phase-00-spike-chi-phi-seed.md) |
| 1 | Hợp đồng message toàn M2a, `CoreState`, epoch, catalog dự kiến | — | Done | 3d | [phase-01](./phase-01-hop-dong-message.md) |
| 2 | Log server bền trên `Disk` (viết mới) | A0 | Done | 3w | [phase-02](./phase-02-log-server-ben.md) |
| 3 | Replicate 3/3 tĩnh, GRV qua append, đẩy KCV | A1 | Done | 2.5w | [phase-03](./phase-03-replicate-tinh-worker.md) |
| 4 | Coordinator register chạy riêng | A2 | Done | 1.5w | [phase-04](./phase-04-coordinator-register.md) |
| 5a | Worker, sổ vai trò, recovery do harness kích, heal | A3 | Done | 4w | [phase-05a](./phase-05a-recovery-harness.md) |
| 5b | Checker R6 và catalog recovery | A3 | Done | 1.5w | [phase-05b](./phase-05b-checker-catalog-recovery.md) |
| 6a | Master tự động, R5, `LogStuck` (cổng chỉ crash process) | A4 | Done | 1.5w | [phase-06a](./phase-06a-master-tu-dong.md) |
| 6b | Crash máy, mất AZ, fault budget, cổng thời gian (pause tuỳ chọn) | A4 | Done | 2w | [phase-06b](./phase-06b-crash-may-mat-az.md) |
| 7 | Soak, determinism, golden, cổng ra M2a | — | Done | 1.2w | [phase-07](./phase-07-cong-ra.md) |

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

## Số đo spike
<!-- Phase 00 (2026-12-08): spike lát dọc đã xoá, số đo ghi lại ở đây -->
Máy: i7-10510U, 4 core / 8 thread, load 2,5–4 suốt lúc đo (dùng chung). Release `--cfg vanta_sim`, `vsim run -j 1 --liveness-k 3`,
swarm fault bật, 10 s giả lập/seed, 300 seed/lần (lịch sử dài: 10 seed/lần), **trung vị 7 lần xen kẽ**; CPU = user+sys của process
chia số seed (`/usr/bin/time`), cùng phương pháp M1. Mọi lần: pass, 0 fail.

Spike (code bỏ đi, trên đường commit M1): AZ0 chỉ harness và 3 client; AZ1–3 mỗi AZ một máy chạy 1 log + 1 coordinator giả; sequencer
(AZ1), proxy (AZ2), resolver + storage (AZ3) rải đều. Log tự viết: bản ghi `[len][crc32c][payload]`, `write_at` + `sync` trước khi
ack, `kcv` = `prev` của append mới nhất, chỉ giao cho storage phần `≤ kcv`. Coordinator giả: ghi 512 B + sync mỗi request; master giả
ghi slot cả 3 mỗi 1 s. Proxy append 3 log song song, ack khi 3/3. GRV gom theo batch, mỗi batch GRV đi qua sequencer, resolver,
3 log (batch rỗng nếu không có commit), trả `rv = v` khi 3/3; sau batch đã trả GRV, nếu rảnh Δ = 1 ms thì đẩy KCV bằng batch rỗng.
Checker giả (không witness), không recovery.

| Cấu hình | ms CPU/seed | txn/seed | poll/seed | event/seed | alloc/seed | RSS đỉnh | µs/txn |
|---|---|---|---|---|---|---|---|
| M1 hiện có (`kv-random`) | **75,5** | 1 142 | 60 041 | 217 k | 384 582 | 9,4 MiB | 66 |
| + 3 log bền + 3 coordinator giả (GRV trả ngay, `kcv = v`) | 93,6 | 1 071 | 73 127 | 251 k | 458 528 | 11,4 MiB | 87 |
| + GRV qua append rỗng (`kcv = v`, chưa đẩy KCV) | 123,2 | 867 | 97 960 | — | 619 317 | 11,2 MiB | 142 |
| **M2a spike đầy đủ** (+ `kcv = prev` và đẩy KCV) | **130,7** | **832** | **106 682** | **343 k** | **675 818** | **11,0 MiB** | 157 |
| Đầy đủ + lịch sử dài 64 MiB qua đường append | 4 100 | 741 | 112 140 | — | 592 132 | **784 MiB** | — |

- Tỉ lệ M2a/M1 = **1,73×** ms/seed (cùng điều kiện, xen kẽ); mỗi txn 2,4× vì GRV qua append kéo dài từng txn nên 1 seed chứa ít txn hơn
  (832 so với 1 142). CPU tỉ lệ theo poll: ≈ 1,25 µs/poll ở mọi cấu hình.
- **Phần append rỗng GRV + đẩy KCV** = +29,6 ms (GRV qua append) + 7,5 ms (đẩy KCV) = **37,1 ms, 28% của 130,7 ms**
  (+33,5 k poll). Replicate 3/3 + đĩa + coordinator giả = +18,1 ms (+24% so M1). Cả hai đều là giá của quyết định (R1, R4).
- Nền cố định lớn: quét `THINK` ×1/×2/×3 (nghỉ 10–30 / 20–60 / 30–90 ms; 7 lần × 150 seed) cho 120,5 / 94,7 / 72,7 ms ứng với
  831 / 534 / 394 txn. Hạ một nửa txn chỉ giảm ≈ 21–25% CPU (≈ 40–50 ms/seed không phụ thuộc txn: tick watchdog/ping RPC, long-poll
  pull, heal). Vì vậy giảm txn/seed là đòn bẩy yếu.
- **Lịch sử dài** sinh bằng 128 commit × 4 value 128 KiB (64 MiB) qua proxy -> resolver -> 3 log, trước client. 4,1 s CPU/seed
  (≈ 3,9 s user), `perf`: ≈ 65% ở `encode_frame` + `FrameReader::pop` + `serve_conn` (CRC32C khung RPC ở `vanta-io`, mỗi byte đi qua
  khung 5–6 lần: client->proxy, proxy->3 log, storage pull, barrier pull), digest payload < 1%. Không tối ưu (ngoài phạm vi).
- **RSS đỉnh lịch sử dài** 748–784 MiB. Tách bằng biến thể log không giữ payload trong RAM: 217 MiB (= 3 ảnh đĩa sim ≈ 192 MiB + ~25 MiB).
  Phần còn lại ≈ 530 MiB = log giữ RAM (3 × 64 MiB, **là kết quả của spike**; log thật có thể không giữ) + storage RAM 64 MiB (thật tới
  M3) + bản log kéo về cho barrier V6 (≈ 64 MiB × nhân bản tạm) + đệm khung. Dự báo cho M2a thật: 550–850 MiB/seed lịch sử dài
  (thêm ảnh đĩa thứ 4 + đệm chunk của log thay thế). Seed thường: **11 MiB**. 10³ seed lịch sử dài `-j4` ≈ 3,4 GiB, `-j8` ≈ 6,3 GiB.
- Giới hạn: spike nhẹ hơn thật (không khoá bền, không register thật, không recovery, không worker, không heartbeat master->vai trò, một
  storage kéo một log, checker giả, bỏ qua `sync` lỗi và zombie). Máy tải nên số tuyệt đối thổi phồng so với số yên tĩnh của M1 (M1 spike
  46 ms/seed; `kv-random` M1 hôm nay đo 75,5 ms cùng máy, cùng code 60 k poll): **chỉ tỉ lệ 1,73× và số cùng máy là đáng tin**.
  `alloc/seed` lấy từ bộ đếm `vsim` (`alloc_count`), `event/seed` từ `vsim repro --trace` (trung vị 7 seed).

### Thời gian chép 64 MiB (công thức)
Sim không có băng thông (net: 200–300 µs mỗi chiều; disk: write 100–200 µs, sync 500–1 000 µs, cố định theo op, không theo byte;
`docs/net-contract.md`, `docs/disk-contract.md`, `sim/disk.rs`), nên thời gian chép chỉ có nghĩa nhờ trễ theo byte của log server
(phase 02). **`THROUGHPUT` = 128 MiB/s.** Lý do: ≈ 1 Gbit/s hiệu dụng cho một luồng chép liên AZ có CRC và `fsync` mỗi chunk
(chừng 1/10 liên kết 10 GbE và 1/10 ghi tuần tự NVMe, nên không bao giờ là nút thắt giả); với chunk 256 KiB, trễ byte 1,95 ms/chunk
lớn hơn trễ op cố định (≈ 1,2–2,5 ms/chunk gồm RTT + `read_at` + `write_at` + `sync`), tức là tham số này mới là thứ quyết định, không
bị chìm trong trễ cố định (ở 256 MiB/s thì bằng cỡ trễ cố định).
- Chép: `64 MiB / 128 MiB/s = 0,5 s` trễ byte một chiều; Fetch và Copy nối tiếp thì tính hai lần = 1,0 s; cộng 256 chunk × ≈ 2,5 ms cố
  định ≈ 0,64 s. **Tổng ≈ 1,1–1,7 s, dưới ngưỡng 3 s** (kể cả nhân 1,5 cho đuôi trễ: ≤ 2,6 s). Chưa vượt; cổng p99 < 5 s còn dư ≥ 2 s cho
  phát hiện + khoá + register. Phase 06b đo thật.
- CPU thật của một lần chép 64 MiB trong sim ≈ +1 s/seed (khung RPC + CRC); cổng thời gian 10³ seed × 3 vòng × ≈ 5 s ≈ 4,2 CPU-h local,
  ≈ 6 CPU-h runner.

## Ngân sách CPU-h
<!-- Red Team: ngân sách CPU-h, N=10⁶ cố định, cổng trung gian 10⁵, quy tắc giảm - 2026-12-08 -->
<!-- Updated: phase 00 - điền ms/seed thật, tính lại, áp quy tắc giảm - 2026-12-08 -->
N = 10⁶ cố định (sàn roadmap). Cổng trung gian (02, 03, 04) dùng **10⁵**; 05a dùng 10³ (không gate N); chỉ 05b, 06a, 06b, 07
chạy N (riêng `coord-register`, `log-server` ở 07 chạy 10⁵). Công thức: `CPU-h = seed × workload × vòng × ms/seed × 1,4 / 3,6×10⁶`;
đơn vị `U` = 10⁶ seed·workload, nên `CPU-h = U × ms/seed × 0,389`. **`ms/seed` = 130,7 (đo phase 00, mục "Số đo spike")** ⇒ ≈ 50,8 CPU-h/U
(M1 thật ở 75,5 ms ⇒ ≈ 29 CPU-h/U, tức ≈ 117 CPU-h cho 4 workload, không phải 65 như ước từ spike M1 46 ms).
**Trần cả M2a: 1.500 CPU-h** (Validation Session 1).
<!-- Updated: Validation Session 1 - trần 1.500 CPU-h cho cả M2a -->

| Cổng | Seed × workload | Vòng chạy dự kiến | U (bảng gốc) | CPU-h gốc | U (sau quy tắc giảm) | CPU-h sau giảm |
|---|---|---|---|---|---|---|
| 02 | 10⁵ × 1 (`log-server`) | 3 | 0,3 | 15 | 0,3 | 15 |
| 03 | 10⁵ × 4 | 3 | 1,2 | 61 | 1,2 | 61 |
| 04 | 10⁵ × 1 (`coord-register`) | 3 | 0,3 | 15 | 0,3 | 15 |
| 05a | 10³ × 4 | 5 | 0,02 | 1 | 0,02 | 1 |
| 05b | 10⁶ × 4 | gốc 2; giảm: 1 đóng N + 1 sửa 10⁵ | 8 | 408 | 4,4 | 224 |
| 06a | 10⁶ × 4 | như trên | 8 | 408 | 4,4 | 224 |
| 06b | 10⁶ × 4 | như trên | 8 | 408 | 4,4 | 224 |
| 07 | 10⁶ × 4 + 10⁵ × 2 | 1 | 4,2 | 214 | 4,2 | 214 |
| Cổng thời gian 06b | 10³ lịch sử dài × 3 vòng | 3 | — | 6 | — | 6 |
| **Tổng** | | | **30,0** | **≈ 1.536** | **19,2** | **≈ 985** |

- **Dự báo bảng gốc 1.536 CPU-h = 102% trần** (vượt 2%, trước hệ số an toàn). Áp quy tắc giảm (1)+(2) (vòng sửa chạy 10⁵, chỉ một vòng
  đóng gate chạy N, bỏ vòng dự phòng N) còn **≈ 985 CPU-h = 66% trần**, chưa phải báo người dùng theo quy tắc (3).
- **Hệ số an toàn ×2** (spike nhẹ hơn thật, Risk của phase 00): bảng gốc ≈ 3.070 (205% trần), bảng giảm ≈ 1.970 (131% trần). Nghĩa là
  nếu M2a thật chậm gấp đôi spike thì **vượt trần ngay cả sau khi giảm**. Ngưỡng hoà: bảng giảm vừa trần khi ms/seed ≈ 201 (1,54× spike).
  **Báo người dùng**: đây là rủi ro đã biết, chưa cần quyết định; đo lại sau 03, 05a, 06a, 06b, và nếu ms/seed đo ≥ 200 thì dừng, báo
  (thêm runner hoặc đổi N), không tự hạ N dưới 10⁶. Điểm dừng 2 của plan (vượt ngân sách phase 00 quá 2×) = 262 ms/seed.
- CPU của PR (10⁴ `kv-random` + 10³ mỗi workload còn lại ≈ 1,3×10⁴ seed ≈ 28 CPU-phút local, ≈ 40 CPU-phút runner mỗi lần chạy) **không nằm
  trong bảng** (bảng chỉ cộng cổng); ~12 phút wall ở `-j4`.
- RAM đỉnh: seed thường 11 MiB (`-j8` ≈ 90 MiB, không đáng kể); seed lịch sử dài 550–850 MiB (`-j4` ≈ 2,2–3,4 GiB), chỉ ở cổng thời gian.
**Quy tắc giảm nếu dự báo vượt trần 1.500 CPU-h:** (1) vòng sửa lỗi chạy 10⁵ hoặc seed fail + 10⁴, chỉ vòng đóng cổng mới chạy N; (2) giảm số
vòng dự phòng; (3) vẫn vượt thì **báo người dùng** (thêm runner hoặc đổi N), không tự hạ N dưới sàn 10⁶.

## Quyết định chốt (phase 00, cho phase 01 trở đi)
- **`FAULT_WINDOW` = 10 s** (như M1). Chu kỳ crash/partition của swarm tỉ lệ theo cửa sổ (`w/10 .. 2w`), partition dài nhất 2,5 s
  < `WINDOW` 5 s của resolver; recovery p99 < 5 s (cổng 06b) nằm gọn trong một cửa sổ. Không đo được tương tác với recovery ở spike
  (không có recovery), xét lại ở 05a khi hiệu chỉnh `T` (`--faults off` + lịch kích cố định). Đổi `FAULT_WINDOW` tăng CPU gần tỉ lệ.
- **txn/seed ≈ 830** (3 client, nghỉ 10–30 ms như M1; số thật 832 vì GRV qua append kéo dài txn). Không hạ: quét 394–831 txn cho thấy
  giảm một nửa chỉ tiết kiệm ≈ 21–25% CPU (nền cố định ≈ 40–50 ms) mà mất ≈ 50% độ phủ txn. Giữ `think` M1.
- **Số seed PR = 10⁴ `kv-random` + 10³ mỗi workload gate còn lại** (giữ như M1: ngân sách bug đơn ≤ 10⁴ seed). ≈ 28 CPU-phút local
  (≈ 40 CPU-phút runner) mỗi PR. Cổng: N = 10⁶ như bảng trên.
- **`THROUGHPUT` = 128 MiB/s** (chunk 256 KiB: 1,95 ms/chunk); chép 64 MiB ≈ 1,1–1,7 s, **không vượt 3 s**.
- **`SEED_EPOCH`: có tăng, 11 → 12.** Lý do: topology đổi (4 AZ, 3 log, 3 coordinator, master giả → khác thứ tự `create_az`/`create_machine`/
  spawn, khác số lần rút RNG và lập lịch) nên digest golden của mọi workload `kv-*` đổi, và cổng golden đỏ nếu digest đổi mà
  `SEED_EPOCH` giữ nguyên. Tăng **một lần, ở commit đầu tiên làm đổi digest golden M1** (dự kiến phase 02 nếu log mới đổi digest,
  nếu không thì phase 03), cùng commit cập nhật `crates/vanta-rt/tests/golden.rs` (assert dòng 19) và `golden/digests.txt`; không tăng
  mỗi phase. Phase 06b tăng tiếp lần nữa (12 → 13) khi thêm `AzLoss`/`AzPartition` (đã ghi ở mục Thứ tự). Phase 01 không đổi digest nên
  không tăng ở đó; dòng `SEED_EPOCH` của phase 01 chốt theo đây.
  <!-- Updated: phase 03 - SEED_EPOCH đã tăng 11 → 12 ở `288f879` (phase 02/04), nhưng phase 03 đổi topology làm đổi digest mọi `kv-*` nên tăng thêm 12 → 13; 06b thành 13 → 14 -->
  **Thực tế (phase 03):** `SEED_EPOCH` 12 → 13 (commit phase 03), 06b sẽ là 13 → 14.
  **Thực tế (phase 05a):** 13 → 14 (worker, master recovery, client dò gen đổi lịch và RNG của mọi `kv-*`; `codec-fuzz-kv` đổi vì thêm
  message 38/39/80/81); 06b sẽ là 14 → 15.
  **Thực tế (phase 05b):** 14 → 16 (hai vòng sửa harness ở cổng 10⁶ đổi lịch recovery); 06b sẽ là 16 → 17.
  **Thực tế (phase 06a):** 16 → 17 (bỏ kicker, master tự động, failure detector); 06b sẽ là 17 → 18.
  **Thực tế (phase 06b):** 17 → 18.
- **Đo lại ms/seed sau phase 03 (`kv-random`, 300 seed, `user+sys`/300, trung vị 5 lần xen kẽ với build M1 trên main, máy tải cao, load avg ~13-22):**
  M1 155 ms, M2a phase 03 245 ms (tỉ lệ 1,58×; từng cặp 1,33-2,2×). Số tuyệt đối đo trên máy đang tải gấp đôi hôm đo phase 00 (M1
  hôm đó 75,5 ms), nên chỉ tỉ lệ đáng tin: 1,58 × 75,5 ≈ 119 ms, dưới ngưỡng 200 (và dưới 130,7 của spike). txn/seed ≈ 794 (100 seed).
  Chưa đo lại trên máy rảnh; nếu cần số tuyệt đối thì đo lại lúc runner rảnh.
- **Đẩy KCV (phase 03): Δ = 1 ms, `FUTURE_WAIT` = 50 ms (giữ).** Δ = `KCV_PUSH` trong `proxy.rs`: sau batch đã trả GRV mà chưa đẩy KCV,
  proxy rảnh 1 ms thì gửi batch rỗng `kcv = v`; còn lại nhịp rảnh là `HEARTBEAT` 100 ms. Δ ≪ `FUTURE_WAIT` (50 lần), nên storage
  không gặp `FutureVersion` trên cluster rảnh (test `idle_cluster_single_reader_never_sees_future_version`). Giá: mỗi batch có commit kéo thêm một
  batch rỗng 3 log sau 1 ms; xét lại nếu số batch rỗng chi phối CPU seed hoặc nếu hạ `FUTURE_WAIT`.

- **Hiệu chỉnh recovery và `T` (phase 05a; `--faults off`, lịch kích cố định = một lần kích master giữa cửa sổ fault, `-j 2`):**
  - **Mỗi recovery không lỗi mất 15–35 ms** (genesis ≈ 20 ms): 0/600 recovery vượt 50 ms trên 300 seed mỗi workload. Cận trên recovery theo bước
    (cố định, `STEP_TIMEOUT` trong `master.rs`): **bước 1–8 = 1000, 1000, 50, 4000, 1000, 1000, 50, 1000 ms**. Bước 3 và 7 chỉ tính toán/mở
    listener nên 50 ms; bước 4 có chép lịch sử (64 MiB ở 128 MiB/s ≈ 0,5 s, trần 4 s); còn lại gồm một vòng RPC qua `RPC_TIMEOUT` 120 ms cộng retry.
  - **Δ_rec (`REC_WATCHDOG`) = 1000 ms** (harness): một gen không `Opened` sau chừng này thì kích gen kế (master cũ không bị giết, thành zombie).
    Lớn hơn 25× recovery không lỗi, nhỏ hơn timeout bước 4, và cộng một recovery (~35 ms) vẫn nằm trong `T` nhỏ nhất (kv-bank 1260 ms): với 1500 ms thì một gen kẹt lúc heal bắt đầu chỉ được kích khi `T` đã hết.
  - **`HEAL_BASE` giữ như M1 (500 / 420 / 660 / 540 ms cho `kv-random` / `kv-bank` / `kv-write-skew` / `kv-register`) và `k` = 3** (cờ `--liveness-k 3` của CI): `heal_max`
    `--faults off`, 10³ seed: 458 / 365 / 564 / 589 ms (`kv-register` vượt `HEAL_BASE` 9%, các workload còn lại dưới; đều dưới `T`); lỗi bật, 10³ seed mỗi workload: `heal_max` 785 / 800 / 857 / 767 ms so với `T` = 1500 / 1260 / 1980 / 1620 ms (dư ≥ 1,6×). Công thức `T = k × HEAL_BASE`
    thay công thức `T_fd + …` của kế hoạch gốc vì chưa có failure detector ở M2a (06a thêm; xét lại `T` lúc đó).
  - Kích của harness (cửa sổ fault): kích ngẫu nhiên 1/400 mỗi nhịp 5 ms khi khoẻ, kích chồng 1/150 mỗi nhịp khi đang recovery, master chết khi vào bước k (k đều trên 1–8) ở 40% gen; kích `dead_role` chỉ sau `DEAD_GRACE` 300 ms (log chết được dựng lại tại chỗ trong ≤ 200 ms nên không cần gen mới) và cả khi gen chốt có master đã thoát (bị gen cao hơn chặn rồi gen đó không chốt được: không kích thì heal kẹt, thấy ở seed 2251 và 8368 của kv-random 10⁴). Số gen mở: ≈ 5,2/seed (trước khi giảm: 23,5; 10³ seed mỗi workload: 5147–5232 gen); nhãn `crash_step_1..8` 149–203 hit và `zombie_master` 111–154 hit mỗi 10³ seed.
- **Failure detector, `T_fd` và `T` (phase 06a).** Công thức và giá trị:
  - `T_fd = k × NET_P999`, `NET_P999` = p99.9 trễ MỘT CHIỀU của hồ sơ mạng tĩnh kể cả đuôi swarm: nền `DEFAULT_LINK` 200 µs + jitter < 100 µs (tối đa 300 µs),
    đuôi dài nhân tối đa 128× (`TAIL_Q8`) ở `tail_ppm` lớn nhất của swarm (200 000) = 38,4 ms, làm tròn **`NET_P999` = 40 ms**.
  - **`k` = 4 ⇒ `T_fd` = 160 ms.** Lý do: một vòng `Hb`+`HbAck` ở p99.9 tệ nhất là 2 × 40 = 80 ms, cộng một chu kỳ nhịp (`HB_PERIOD` 40 ms) vẫn dưới `T_fd` với dư; k = 3 (120 ms) sát cận
    đó nên nghi nhầm master khoẻ khi đuôi dài + mất kết nối; k lớn hơn chỉ làm phát hiện chậm. Cận dưới cứng: `T_fd` > `RpcClient` assert (70 ms) nên k ≥ 2. Kết nối rớt (`conn_drop`) không được tính là master chết: `beat` thử lại, chỉ coi chết khi `T_fd` không có ack từ lần ack cuối (bản đầu coi mọi lỗi RPC là chết nên nghi nhầm).
  - Candidate `i` chờ thêm `i × T_fd`, jitter `below(T_fd << min(fails-1, 4))` từ `Rng` sim khi recovery trước hỏng; timeout kẹt của một bước recovery `2000 ms << min(fails, 3)`
    (> bước 4 chép 64 MiB ≈ 1,7 s, thay `STEP_TIMEOUT`).
  - **`T` xét lại:** `T = k_live × HEAL_BASE`, `HEAL_BASE = (heal ổn định đo ở --faults off) + DETECT`, **`DETECT` = 3 × `T_fd` = 480 ms** (`fd::DETECT_MS`): lúc heal bắt đầu một master có thể vừa chết
    mà hệ cần `T_fd` để nghi, tối đa `2 × T_fd` stagger của candidate cuối rồi mới tuyển, trước khi recovery (~35 ms) chạy. Giá trị mới (`k_live` = 3): **`kv-random` 980 → T = 2940 ms; `kv-bank` 900 → 2700; `kv-write-skew` 1140 → 3420;
    `kv-register` 1020 → 3060**. Không phải nới để xanh: gate preload 64 MiB (`--preload-bytes 67108864`) cần một recovery chạy dở lúc heal bắt đầu (phát hiện + dựng lại log tại chỗ + replay 64 MiB ≈ 1,1 s) trước
    khi barrier chạy, và `T` cũ (1500 ms) không có chỗ cho phần phát hiện. D16 vẫn bắt (15,11%).
  - Đo (10^4 seed mỗi workload, GitHub, lỗi bật): `heal_max` 2165 / 1412 / 2028 / 2002 ms (`kv-random` / `kv-bank` / `kv-write-skew` / `kv-register`) so với `T` = 2940 / 2700 / 3420 / 3060 ms. Dư của `kv-random` chỉ 1,36×:
    nếu soak 10^6 lộ liveness của `kv-random`, nghĩ tới `DETECT` lớn hơn trước khi nghi ADR.
  - **Cập nhật 06b (cổng 10⁶ vòng 1): `DETECT` = 19 × `T_fd` = 3040 ms.** Cận tệ nhất của candidate từ lúc master chết: `T_fd` (nghi) + `i × T_fd` (stagger, i ≤ 2) + jitter `T_fd << min(fails − 1, 4)` (≤ 16 × `T_fd` khi `fails ≥ 5`); bản `3 × T_fd` ở trên bỏ qua jitter nên sai khi nhiều recovery hỏng liên tiếp (kv-bank 860802: jitter 2,2 s). `T = k_live × (heal ổn định + 3040)`, `k_live` = 3 giữ nguyên. Chi tiết: `phase-06b-crash-may-mat-az.md` mục Vòng sửa 1.
  - ms/seed (wall, trung vị 10 shard GitHub, 10^4 seed) so với 05b (run 48565167518, trung vị 10 shard × 10^5): `kv-random` 36,2 vs 27,5 ms (1,32×); `kv-bank` 38,0 vs 30,4 (1,25×); `kv-write-skew` 34,9 vs 27,4 (1,27×);
    `kv-register` 34,4 vs 26,9 (1,28×); đều dưới ngưỡng dừng 1,5×.
  - `SEED_EPOCH` 16 → 17; **06b sẽ là 17 → 18**.
- **Cổng 10⁶ của 06a (run 48724470076, 1/4·10⁶ seed đỏ: kv-write-skew 429393, liveness).** Không phải lỗi hệ, không phải `T` quá chặt: lỗi của `Probe`. Master gen 6 `write(6)` xong ở 2/3 coordinator lúc 10224 ms, gen 7
  `read(7)` thấy gen 6, `write(7)` xong lúc 10245 ms (hợp lệ), nhưng `Ok` của `write(6)` tới master 6 muộn (trễ đuôi) lúc 10260 ms và master 6 ghi đè `confirmed` về gen 6. Harness chờ gen 6 (master, proxy đã chết) ổn định
  trong khi gen 7 đã `Opened` và khoẻ. Sửa: `confirmed` chỉ tăng gen. `T`, `T_fd`, `DETECT`, digest (golden 220 dòng giữ nguyên) và `SEED_EPOCH` (17) không đổi; 06b vẫn là 17 → 18.
- **Log process chết không tự về (05a).** Cả ba log của gen chốt chết (`SyncError`, crash) thì `Lock` không bao giờ có trả lời và recovery kẹt vĩnh viễn: 9/100 seed kẹt ở heal trước khi sửa.
  Harness dựng lại tại chỗ (từ đĩa, độ trễ 0–200 ms) mọi log của `CoreState` chốt đã chết; log thay thế của gen chưa chốt do master tuyển lại (`call_new`). `Probe` (master → harness) là
  nguồn đích crash động, không phải `peek` register: cùng thông tin, ghi ngay sau khi `write` thành công.
- **Soak 10⁶ (run 48284058429, 9 seed liveness ~1/10⁵, sửa ở `SEED_EPOCH` 15).** Hai nguyên nhân, cả hai ở harness (không phải ADR): (A) 8/9 seed: `barrier` kéo log của một gen đã bị thay giữa lúc heal; `Pull` trên segment gen cũ bị khoá không bao giờ tới KCV của commit barrier và trả `Batches` rỗng (không `WrongGen`), nên kéo mãi. Sửa: sau `STALE_PULLS` = 8 lần `Pull` rỗng liên tiếp (~400 ms, 4 nhịp heartbeat) dò lại `CoreState`, đổi gen thì làm lại. (B) kv-bank 234349: gen 13 ghi `CoreState` dở (log mới của nó chưa chốt), gen 15 đọc lại đúng core đó làm `old`, `Lock` xong thì log chết (`SyncError`) mà kicker chỉ dựng lại log của core CHỐT nên `InitSegment` (bước 4) chờ tới `REC_WATCHDOG` 1 s, cộng recovery kế và barrier là 1,26 s = `T`. Sửa: `revive_logs` dựng lại cả log của gen cao hơn gen chốt. `T` giữ nguyên; heal seed đó 425 ms.
  **Vòng 2 (run 48340571392, 20 seed panic, `SEED_EPOCH` 16):** bản sửa B làm dựng lại log cũ mà không xét một máy chỉ một log sống (`Recruit(Log)` giết log gen thấp hơn của máy): log bị gen sau thay vẫn bị dựng lại, hai process ghi chung đĩa, ra `Log { resp: Gap }` của proxy (13 seed) và `record độ dài khác chỉ mục` của log (7 seed). Sửa: chỉ dựng lại log mới nhất của máy (`newest_log_on_machine`). Assert của log đúng (hai incarnation sống trên một đĩa nằm ngoài mô hình fault), không đổi log server.
- **Đo ms/seed sau phase 06a (GitHub runner `ubuntu-24.04`, user time/seed, 4 workload gate × 10⁴, cùng ma trận):** M1 (`6d757fa`, run 48724041551)
  kv-random 62,1 / kv-bank 75,2 / kv-register 42,2 / kv-write-skew 47,4 ms; 06a (`b76e8d6`, run 48709467687) 161,8 / 145,8 / 148,7 / 152,4 ms.
  Tỉ lệ kv-random (cùng phép đo các phase trước) **2,61×** → 75,5 × 2,61 ≈ **197 ms < 200**, sát ngưỡng. Workload khác tỉ lệ cao hơn
  (1,9–3,5×) vì M1 rẻ hơn ở chúng; ngưỡng vẫn theo kv-random như đã chốt. Phase 06b gần như chắc vượt 200: phải hỏi người dùng trước khi làm.
- **Đo ms/seed sau phase 06b (run 48949655476, `d48b842`, user time/seed, 4 workload gate × 10⁴):** kv-random 150,3 / kv-bank 165,0 / kv-register 134,0 / kv-write-skew 159,0 ms. Tỉ lệ kv-random **2,42×** → 75,5 × 2,42 ≈ **182,8 ms < 200** (dưới ngưỡng dừng; tăng bao nhiêu so với 06a là do khác máy runner và oracle kẹt hợp lệ, không phải ngưỡng bị nới).
- **Đo ms/seed sau phase 05a (kv-random, 300 seed, `-j 2`, user+sys, 7 lượt xen kẽ với binary M1 6d757fa, máy có tải 5–10 từ tiến trình khác):** M1 77,6 ms/seed, M2a 173,8 ms/seed, tỉ lệ **2,24×** (trung vị theo cặp 2,22×); 75,5 × 2,24 = **169 ms < 200 ms**. Lần đo trước khi giảm kích (máy rảnh): 3,18× (M1 56,1, M2a 178,4 ms/seed, 23,5 gen/seed), chạm ngưỡng dừng. Lưu ý: ở lần đo rảnh M1 chỉ 16,8 s/300 seed; so M2a lượt nhanh nhất lần này (45,8 s) với mốc rảnh đó ra 2,7× (≈ 205 ms), nên con số nằm sát ngưỡng và phụ thuộc tải máy. `polls/seed` 59.944 (M1) → ~140.000 (M2a): chi phí còn lại chủ yếu là hạ tầng recovery chạy cả khi ít kích, không phải số gen.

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

## Kết quả exit gate M2a
Code sản phẩm (`crates/`) giống hệt từ `23988d2` tới `8212175` và tới branch cổng ra (chỉ khác docs, workflow `determinism.yml`, `scripts/determinism-dr.sh`); `SEED_EPOCH` 19, `FORMAT_EPOCH` 2.
Mọi số đo là GitHub Actions `ubuntu-24.04` (4 vCPU), release `--cfg vanta_sim`, `--liveness-k 3` cho workload `kv-*`. Chi tiết bug: `docs/bug-catalog.md` (mục "Số đo cổng ra M2a").

| # | Mục cổng ra | Kết quả | Bằng chứng |
|---|---|---|---|
| 1 | 10⁶ seed sạch × 4 workload gate, mọi fault M2a, `--liveness-k 3`; `coord-register` và `log-server` 10⁵ | ĐẠT | soak 10⁶ [48985631524](https://github.com/slvtr459828/vanta/actions/runs/48985631524) (`23988d2`, 40/40 shard xanh): `kv-random` pass=10⁶ fail=0 (46,0 CPU-h), `kv-bank` pass=10⁶ (50,0), `kv-write-skew` pass=10⁶ (44,3), `kv-register` pass=10⁶ (40,3). `coord-register` và `log-server` 10⁵ (10 shard × 10⁴, `--min-crash-sites 10`) [49131366434](https://github.com/slvtr459828/vanta/actions/runs/49131366434): pass=10⁵ fail=0 cả hai (0,24 và 0,93 CPU-h). |
| 2 | Catalog M2a (LB4, LB5, LB11, K8, D1–D14, D16–D18, ablation D8 dưới mất AZ) trong ngân sách; catalog M1 vẫn bắt | ĐẠT | D1–D3, D4/D17/D18, D5–D14, D16, K7: 10⁴ seed mỗi fixture, `SEED_EPOCH` 19, [48982499394](https://github.com/slvtr459828/vanta/actions/runs/48982499394) và [48982502169](https://github.com/slvtr459828/vanta/actions/runs/48982502169) (4 `-ctl` sạch); đủ bảng ở phase 06b. Ablation D8 dưới mất AZ: 5/10⁵ đỏ và 0/10⁵ khi tắt AZ ([48949642355](https://github.com/slvtr459828/vanta/actions/runs/48949642355), [48950800591](https://github.com/slvtr459828/vanta/actions/runs/48950800591), đo trước vòng sửa 06b; D8 vẫn bắt 4044/10⁴ sau sửa). Đo lại ở epoch 19 cho bug chưa có số: [49131464536](https://github.com/slvtr459828/vanta/actions/runs/49131464536): `kv-noresolver` 8489, K1 8536, K2 6477, K3 2518, K4 9477, K5 3424, K6 9138, K9 371, K10 4329, C1 984 (đều /10⁴, seed đỏ nhỏ nhất ≤ 45); [49131468210](https://github.com/slvtr459828/vanta/actions/runs/49131468210): LB4 250, LB5 3277, LB11 83 (seed 144), K8 (`log-server-k8`) 9996 (/10⁴). K7 2/10⁴ (seed 2692). Không bug nào vượt ngân sách (đơn ≤ 10⁴, kết hợp ≤ 10⁵). Tỷ lệ bắt bug giữ kín (`hidden-*`): chỉ đọc bảng M0/M1 của `docs/bug-catalog.md`, không đo lại (như M1). |
| 3 | Cổng thời gian phục hồi p99 < 5 s, lịch sử ≤ 64 MiB | ĐẠT | `--preload-bytes 67108864 --one-fault K --seeds 0..1000`, 1000/1000 seed hoàn tất, không có ∞. Crash master [48982505405](https://github.com/slvtr459828/vanta/actions/runs/48982505405): p50 162,9 ms, p99 288,5 ms, max 303,6 ms. Crash 1 log [48982508251](https://github.com/slvtr459828/vanta/actions/runs/48982508251): 1712,1 / 1878,5 / 1913,1 ms. Mất AZ của master [48982510944](https://github.com/slvtr459828/vanta/actions/runs/48982510944): 2036,8 / 2133,1 / 2158,7 ms (lớn nhất; `Copy` 64 MiB chiếm ~1,6 s, phát hiện ~0,3 s). Ngân sách từng bước p50 (phát hiện / khoá / chép / ghi register): master 125,8 / 1,0 / 4,7 / 2,2 ms; log 169,5 / 30,0 / 1391,4 / 2,2; AZ 316,3 / 30,0 / 1630,0 / 2,3. Chạy ở `5e16c50`, code không đổi tới nay. |
| 4 | D2: golden byte fixture mọi message M2a mới, khoá `FORMAT_EPOCH` = 2, decode toàn phần, `codec-fuzz-kv` xanh | ĐẠT | `FORMAT_EPOCH` = 2 (`crates/vanta-io/src/codec.rs`), đã chốt: gỡ ghi chú "pin nháp" trong `docs/m2a-messages.md`. `golden_fixture_pins_every_byte` (`crates/vanta-kv/src/msg/tests.rs`): 51 pin, mọi frame mang epoch 2, phủ đủ 48 `kind` của `*_KINDS` (1, 2, 10–15, 20–24, 30–35, 38, 39, 40–42, 50–60, 70–76, 80, 81, 90–93), gồm `Hb` 90, `LogStuck` 92, `Recruit` 80, `Recruited` 81, `Lock`/`Fetch`/`InitSegment`/`Retire`/`Copy` và các phản hồi 55–60, coordinator 70–76. `vsim run --workload codec-fuzz-kv --seeds 0..10000`: pass=10⁴ fail=0, trong ci [49131389571](https://github.com/slvtr459828/vanta/actions/runs/49131389571) (xanh, test `vanta-kv` chạy bảng pin). |
| 5 | Determinism: process mới 10⁴ seed release, debug vs release 10³, digest aarch64 | ĐẠT | Workflow mới `determinism` [49131389636](https://github.com/slvtr459828/vanta/actions/runs/49131389636) (6/6 job xanh). Process mới release 10⁴ seed (`-j4` vs `-j1`, env sạch): `kv-random`, `kv-bank`, `kv-write-skew`, `kv-register`, `coord-register`, `log-server` đều khớp 10000/10000, lệch 0. Debug vs release 10³ seed: cả 6 workload khớp 1000/1000, lệch 0. Digest chéo kiến trúc `cross-arch.yml` [49131389536](https://github.com/slvtr459828/vanta/actions/runs/49131389536) (`ubuntu-24.04` == `ubuntu-24.04-arm`; `arch-digests.sh` phủ mọi workload golden gồm 4 `kv-*`, `coord-register`, `log-server`), và [48982252927](https://github.com/slvtr459828/vanta/actions/runs/48982252927) ở `23988d2`. |
| 6 | `golden/digests.txt`, `golden/allocs.txt` có workload M2a | ĐẠT | `vsim golden`: ok 220 digest, epoch 19; `vsim allocs`: ok 220 dòng (trong ci [49131389571](https://github.com/slvtr459828/vanta/actions/runs/49131389571)). Mỗi file có 20 dòng cho từng `kv-random`, `kv-bank`, `kv-write-skew`, `kv-register`, `coord-register`, `log-server`, `codec-fuzz-kv`; `digests.txt` 223 dòng (220 + `epoch 19` + 2 dòng chú thích), `allocs.txt` 222. |
| 7 | Coverage fault và nhãn crash; kẹt hợp lệ ≤ 1% | ĐẠT | Cộng 10 shard của [48985631524](https://github.com/slvtr459828/vanta/actions/runs/48985631524) (10⁶ seed mỗi workload; ngưỡng ≥ 100 hit/10⁴ seed): fault M2a `kv-random` mỗi 10⁴ seed: `machine_crash` 8104, `az_loss` 1664, `az_partition` 1793, `silent_peer_death` 65382, `process_crash` 23618, `sync_error` 197415 (3 workload còn lại cùng cỡ, thấp nhất `az_loss` 1663). Nhãn recovery: `crash_step_1..8` 1577–1599/10⁴, `zombie_master` 901/10⁴ (ngưỡng 10). 8 điểm `crash_point()` có nhãn (cổng của `kv-random`): thấp nhất `client.rs:372` = 1320/10⁶ = 13/10⁴ (≥ 10). Ngoài cổng `kv-random`: `kv-write-skew` thấp nhất `client.rs:366` = 361/10⁶ (4/10⁴), vẫn > 0. Kẹt hợp lệ: `valid_stuck` 0/10⁶ seed ở cả 4 workload (ngưỡng ≤ 1%); `susp_only_seeds` 0; `coord_corrupt` 0. `log-server` (workload đơn vai trò): `stuck` 703 lần chuyển gen / 10⁵ seed (≤ 0,70%). |

**CPU-h thực tế** (user time `/usr/bin/time -v` cộng mọi job; sys thêm ≈ 0,6 CPU-h mỗi run 10⁶, bỏ qua):

| Cổng | Plan sau giảm (CPU-h) | Thực tế (CPU-h) | Run |
|---|---|---|---|
| 05b | 224 | 311,5 | 3 vòng 10⁶: [48284058429](https://github.com/slvtr459828/vanta/actions/runs/48284058429) 38,5 (đỏ, 9 seed liveness), [48340571392](https://github.com/slvtr459828/vanta/actions/runs/48340571392) 145,1 (đỏ, 20 seed panic), [48565167518](https://github.com/slvtr459828/vanta/actions/runs/48565167518) 127,8 (đóng) |
| 06a | 224 | 341,2 | 2 vòng 10⁶: [48724470076](https://github.com/slvtr459828/vanta/actions/runs/48724470076) 167,4 (đỏ), [48752042328](https://github.com/slvtr459828/vanta/actions/runs/48752042328) 173,8 (đóng) |
| 06b | 224 | 349,9 | 2 vòng 10⁶: [48955817583](https://github.com/slvtr459828/vanta/actions/runs/48955817583) 170,0 (đỏ), [48985631524](https://github.com/slvtr459828/vanta/actions/runs/48985631524) 179,9 (đóng; cũng là mục 1 của 07) |
| Cổng thời gian, catalog, ablation, soak 10⁴, ms/seed của 06b | 6 | 26,8 | cổng thời gian 7,2 (6 run); catalog 7,7; soak 10⁴ 1,8; ablation D8 8,5; ms/seed 1,7 |
| 07 (phần chạy mới) | 214 | 10,1 | `coord-register`+`log-server` 10⁵ 1,2; catalog M1/LB/K8 4,6; determinism 4,4. 10⁶ × 4 dùng lại [48985631524](https://github.com/slvtr459828/vanta/actions/runs/48985631524), không cộng lần hai |
| **Tổng đã đo** | **≈ 985** | **≈ 1.039** | = 105% bảng sau giảm, 69% trần 1.500 |

Cổng 02, 03, 04, 05a (bảng ước 92 CPU-h) và CPU của CI mỗi PR không cộng lại; cộng ước lượng 92 vào thì ≈ 1.131 (75% trần). Vượt bảng sau giảm +5% chủ yếu do 05b/06a/06b mỗi cổng chạy lại **N đầy đủ** ở vòng sửa (bảng giả định vòng sửa 10⁵): 3 + 2 + 2 vòng 10⁶ thay vì 2 × 3. Số đo ms/seed CPU ở 10⁶ (user+sys/10⁶): `kv-random` 165,6, `kv-bank` 179,8, `kv-register` 145,0, `kv-write-skew` 159,3 ms (10⁴ ở 06b: 150,3 / 165,0 / 134,0 / 159,0). Chỉ số kế hoạch theo kv-random 75,5 × (165,6 / 62,1) ≈ 201 ms, nhỉnh trên ngưỡng dừng 200 ở số đo 10⁶ (cổng đã xong, không còn quyết định tiếp; ghi để M2b/M3 đo lại với runner cùng loại và M1 cùng phiên).

**Kết luận: M2a đóng (2026-12-13), mọi mục cổng ra ĐẠT.** Pause process (`FaultKind::Pause`) không làm ở M2a, dời M3 (trade-off đã ghi ở mục "Trade-off và nợ": D12 chưa đo dưới pause).
