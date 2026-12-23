---
title: "M3a — Engine bền thay storage RAM"
description: "Crate vanta-btree (B+tree COW một version, page tự nhận dạng, write_gen không dùng lại, meta luân phiên, durable point D); storage giữ cửa sổ MVCC trong RAM phủ lên engine; fault đĩa mới (LSE, misdirected, đĩa đầy) trên file engine; cổng phân tầng E 10⁷, cluster 10⁶."
status: completed
priority: P1
effort: 12-13w
branch: main
tags: [feature, critical, storage, simulation]
created: 2026-12-22
---

# M3a — Engine bền thay storage RAM

## Overview
Storage của M2a giữ MVCC trong RAM và dựng lại từ log version 0 mỗi lần restart, nên RAM và thời gian restart tăng theo
toàn bộ lịch sử. M3a thay phần đó bằng một engine bền trên `Disk` cho **một replica**. Log vẫn giữ toàn bộ lịch sử (cắt
log là việc của M3b), nên page hỏng thì xoá file và dựng lại từ log: chưa có đường mất dữ liệu mới.

Ngữ cảnh đã chốt, **không mở lại**: `../reports/brainstorm-261222-m3-storage-phan-phoi.md` (mục 1–4, 7–15; quyết định
của người dùng ở đầu report). Đọc thêm: ADR-0008, 0012, 0013 (K1), 0015 (V4, V5), 0017 (R4, R6),
`../../docs/{disk-contract,fault-model,guardrails,bug-catalog}.md`, `../../docs/api-stubs/m3-btree-pager.md`,
`../261208-m2a-log-replicate-recovery/plan.md` (quy ước catalog, luật vòng chạy).

## Phases

| # | Phase | Bước report | Status | Effort | Link |
|---|---|---|---|---|---|
| 0 | ADR-0018 (quiesce lúc `open`, meta fallback), sửa ADR-0012/0008, hợp đồng đĩa, catalog dự kiến có p ước | §16.1–2 | Done | 3d | [phase-00](./phase-00-adr-hop-dong.md) |
| 1 | Fault đĩa trong sim: sổ fault theo sector, LSE, misdirected, đĩa đầy (tiền tố `eng-`); không cổng riêng | 3a-0 | Done | 1w | [phase-01](./phase-01-fault-sim.md) |
| 1b | Pause trong executor; D12 đo dưới pause (track riêng) | 3a-0 | Done | 1w | [phase-01b](./phase-01b-pause.md) (D12 đo xong; bằng chứng pause = bug client `e3e1c87`; "4 `kv-*` sạch 10⁵ khi bật pause" xong cùng 04a, run 51150886096) |
| 2 | `vanta-btree`: pager, page, meta, commit, insert/split/get; workload `btree-engine`; chứng minh fault đĩa | 3a-1 | Done | 3w | [phase-02](./phase-02-pager-cay.md) |
| 3 | Xoá, range scan, overflow, cache nhỏ; đo ms/seed tầng E và thời gian `open` | 3a-2 | Done (10⁶ sạch, E1..E14 đỏ, -j1 21,9 ms/seed) | 1.5w | [phase-03](./phase-03-cay-day-du.md) |
| 4a | Storage trên engine: cửa sổ RAM, range-tombstone, flush `D`, `TooOld`, restart từ `D`, `Corrupt`, bộ đếm độ phủ | 3a-3 | Done (4 `kv-*` 10⁵ sạch, S1..S6 và catalog M1/M2a đỏ ở 10⁴, độ phủ ≥ 1% trừ `rtomb_deployed` ở 3 workload không có `ClearRange`; ms/seed M3a/M2a ≈ 1,0) | 2.5w | [phase-04a](./phase-04a-storage-tren-engine.md) |
| 4b | Value tự mô tả, `corrupt_reached_client` | 3a-3 | Done (4 `kv-*` 10⁵ sạch, `corrupt_reached_client` = 0; `kv-e1` 396/10⁵ đỏ) | 1w | [phase-04b](./phase-04b-value-tu-mo-ta.md) |
| 5 | Kiểm đĩa thật trên GitHub (spike, replay prefix bất kỳ, binary engine) | 3a-3 | Done (bản đúng 100 chu kỳ sạch, E5 bắt ở điểm đổi thứ tự) | 1.5w | [phase-05](./phase-05-dia-that.md) |
| 6 | Cổng ra M3a: E 10⁷, 4 `kv-*` 10⁶, determinism, golden | cổng M3a | Done (xem "Kết quả exit gate M3a") | 1w | [phase-06](./phase-06-cong-ra.md) |

Đường găng 0 → 1 → 2 → 3 → 4a → 4b → 6 có base 10.6w; cộng 20% dự phòng thì ≈ 12.7w. Con số này vượt cận trên 12w của
report. Phần tăng do red team thêm quiesce/zombie, chế độ reuse cao, range-tombstone và tách 04b. Phase 01b và 05 chạy song song,
không nằm trên đường găng.

**ms/seed cluster M3a/M2a (điểm dừng 3), đo cùng job** (run 51127918272, 7 vòng xen kẽ x 150 seed, -j1): `kv-random` 105,9 →
106,6 ms (≈ 1,01), `kv-bank` 78,4 → 74,4 ms (≈ 0,95). Xa ngưỡng 2×. Phía M3a đo trên cây đã bật pause và đĩa đầy dày mặc định
cho `kv-*` (04a phần B).

**Điểm dừng xét lại** (kế thừa từ M2a): (1) một cổng đỏ mà sửa quá 3 vòng chạy lại; (2) ms/seed tầng E > 30 ms ở phase
03; (3) ms/seed cluster M3a/M2a > 2× trong cùng job ở phase 04a; (4) CPU-h luỹ kế vượt 780. Chạm một trong bốn điểm thì
dừng, báo lại, không tự mở rộng phạm vi.

## Thứ tự
0 → 1 → 2 → 3 → 4a → 4b → 6. 1b chạy song song từ sau 0, phải xong trước 4a (4a bật pause trong swarm cùng lần tăng
`SEED_EPOCH`). 5 chạy sau 3 (cần engine đủ) và song song với 4a/4b. Không sang phase sau khi cổng của phase trước
chưa xanh. Kiểm dài (≥ 10⁵ seed, soak, determinism) chạy trên GitHub Actions (`soak.yml`, `determinism.yml`), không chạy
ở local. Vòng sửa chạy 10⁵, chỉ vòng đóng cổng chạy N.

## Kiến trúc tóm tắt (chi tiết ở ADR-0018, phase 02/04)
```
vanta-btree (lớp 2, trên vanta-kv):  Engine::open(path) -> Engine (quiesce ZOMBIE_MAX rồi mới đọc), durable_point() = D; mọi hàm &self
  get(k) / range(r, limit)            đọc cây ở root đã bền, giữ vé (Drop), Err(Corrupt(page)) khi page không tự khớp
  commit(batch: [(k, Option<v>)], D') COW, write_gen = seq -> chờ mọi write -> sync -> meta luân phiên -> sync
                                      -> nhả page cũ khi hết vé
storage (vanta-kv):  RAM Store giữ (D, applied] + range-tombstone; đọc rv: chờ applied, rv < D -> TooOld,
  chụp RAM + vé engine trong một bước đồng bộ, RAM tại rv phủ lên engine
  flush: D' = version batch lớn nhất <= applied - WINDOW, gộp giá trị cuối + tombstone triển khai, commit, rồi dọn RAM <= D'
  restart: open -> D, kéo log từ D;  Corrupt -> xoá file, kéo log từ 0 (log còn đủ lịch sử ở M3a)
```

## Quy ước catalog M3a
Bug engine đặt tên `E1..` (tầng E, workload `btree-engine<{En}>`), bug storage trên engine `S1..` (cờ trong `BugFlags`,
4 workload `kv-*`). Pause không có mutant riêng (phase 01b). Ngân sách như M1/M2a: bug đơn bị bắt trong ≤ 10⁴ seed, bug kết hợp ≤ 10⁵. Danh sách
dự kiến ở phase 00, số đo p ghi vào `docs/bug-catalog.md` ở từng phase.

## Lệch so với report brainstorm (có lý do)
- **Băng thông giới hạn dời sang M3b.** M3a không có thao tác chuyển dữ liệu lớn nào để bug chứng minh (fetch timeout cố
  định) bám vào. Giá phải trả: M3b tăng `SEED_EPOCH` thêm một lần, tức sinh lại golden.
- **`SEED_EPOCH` tăng một lần, ở phase 04a.** Phase 01/01b thêm fault nhưng giữ núm swarm tắt cho workload cũ, nên digest
  không đổi; `btree-engine` là workload mới nên golden của nó không cần tăng epoch.
- **`FORMAT_EPOCH` không tăng.** `StResp::TooOld` thêm ở cuối enum không đổi byte message cũ; page có `PAGE_EPOCH` riêng.
- **Pause tách khỏi đường găng, bỏ mutant P1** (red team): xem phase 01b.
- **Phase 05 (đĩa thật) không chặn cổng M3a** (Validation Session 1); chặn ở M3b.
- **Phase 3a-1 làm split ngay.** Cây không split chỉ chứa được một page, quá nhỏ để catalog E có nghĩa. Phase 03 làm
  xoá, range, overflow.
- **Không merge page khi xoá:** chỉ gỡ page rỗng khỏi cha. Xem mục Trade-off.
- **`join_all`:** quyết ở phase 02 theo phiếu của stub (spawn + đếm trước; chỉ thêm `sync::join_all` nếu cách đó làm
  commit khó đọc).

## Kết quả exit gate M3a
Commit `ad69b0b` (branch `m3a-engine-ben`), `SEED_EPOCH` 20 (tăng một lần, phase 04a), `FORMAT_EPOCH` 2, `PAGE_EPOCH` 1,
`--liveness-k 3`, fault M2a + fault đĩa M3a trên `eng-` + pause mặc định cho `kv-*`. Runner GitHub 4 lõi.

| Mục | Run | Seed | Kết quả | job-h | ms/seed (wall, -j4) |
|---|---|---|---|---|---|
| E `btree-engine` | 51179856873 | 10⁷ (10 × 10⁶) | 0 đỏ | 23,3 | 8,4 (≈ 34 CPU-ms; -j1 đo ở phase 03: 21,9) |
| `kv-random` | 51179878952 | 10⁶ | 0 đỏ, `corrupt_reached_client` 0 | 8,8 | 32 |
| `kv-bank` | 51179878952 | 10⁶ | 0 đỏ, `corrupt_reached_client` 0 | 12,2 | 44 |
| `kv-write-skew` | 51179878952 | 10⁶ | 0 đỏ, `corrupt_reached_client` 0 | 10,9 | 39 |
| `kv-register` | 51179878952 | 10⁶ | 0 đỏ, `corrupt_reached_client` 0 | 11,1 | 40 |
| Catalog E1..E14, S1..S6, `kv-e1`, K1..K7, K9, K10, C1, noresolver, D5..D14, D16 | 51179907224 | 10⁴ mỗi mutant | 43/43 đỏ (thấp nhất: K7 5, D10 68, S3 74, S6 85, E14 251) | 3,5 | — |
| Determinism (process mới 10⁴, debug/release 10³, 7 workload gồm `btree-engine`) | 51179930814 | — | khớp hết, lệch 0 | 4,3 | — |
| Cross-arch (aarch64) và ci | 51179824101, 51179824144 | — | xanh | — | — |
| Golden | `vsim golden`, `vsim allocs` trong ci | 240 digest | xanh, epoch 20 | — | — |
| Đĩa thật (không chặn) | phase 05, run 51108056347 | 100 chu kỳ | sạch; E5 bắt 4/4 shard ở điểm đổi thứ tự | 3,7 | — |

Độ phủ storage trên 10⁶ seed mỗi `kv-*` (số seed có bộ đếm > 0; ngưỡng 1% = 10⁴): mọi bộ đếm đạt
(`st_corrupt_rebuild` thấp nhất 12501 ở `kv-write-skew`), trừ `st_rtomb_deployed` = 0 ở `kv-bank`, `kv-write-skew`,
`kv-register` vì ba workload không phát `ClearRange` (cấu trúc; range-tombstone phủ bởi `kv-random` 959482 seed và S5).

**Ngân sách:** toàn bộ run GitHub từ 2026-12-22 = 128 job-h ≈ 512 CPU-h (soak 101, ci 14,9, determinism 4,3, realdisk 3,7,
cross-arch 3,5), dưới 780. Không chạm điểm dừng nào ngoài điểm 2 ở phase 03 (đã xử lý bằng crc32c slicing-by-8).

**Xét lại trade-off có điều kiện đo được:**
- Cửa sổ RAM = `WINDOW`: mọi bộ đếm độ phủ ≥ 1% trên 10⁶ seed → giữ.
- Quiesce lúc `open` dựa vào trần trễ zombie: đĩa thật phase 05 sạch → giữ (trên backend thật vẫn là giả định, M3b xét lại).
- ms/seed M3a/M2a cùng job ≈ 1,0 (điểm dừng 3 không chạm). Tầng E ≈ 34 CPU-ms/seed ở -j4 (cao hơn -j1 21,9 vì tranh lõi).
- Cổng phân tầng E 10⁷ / C 10⁶: chưa có bug cluster lọt → giữ.

## Trade-off
| Quyết định | Cái giá | Xét lại khi |
|---|---|---|
| Không merge/rebalance page khi xoá, chỉ gỡ page rỗng | Khuếch đại chỗ chứa khi workload xoá nhiều mà không xoá hết page | Đo được page fill < 50% trên workload M4 |
| `MAX_KEY` 1 KiB (assert ở client), value bị chặn bởi `MAX_TXN_BYTES` 16 KiB trong giao dịch và `MAX_VALUE` 128 KiB ở preload (không đổi wire) | Vượt trần là lỗi lập trình (panic), chưa trả lỗi có kiểu | M4 nhận key/value từ người dùng ngoài |
| Đi cây lúc `open` để tính trang trống | Restart O(số page sống); không merge nên số page tăng theo lịch sử xoá | Thời gian `open` đo ở phase 03 vượt ngân sách phục hồi |
| Quiesce `ZOMBIE_MAX` lúc `open` để chặn zombie write (cùng cơ chế `ZOMBIE_QUIESCE` của coordinator) | Mỗi restart storage tốn thêm `ZOMBIE_MAX` sim-time; đúng đắn dựa vào giả định trần trễ zombie trên backend thật | Backend thật cho thấy write mồ côi đáp xuống muộn hơn trần (kiểm ở phase 05) |
| Fault đĩa chỉ trên tiền tố `eng-` | Log và coordinator chưa được thử với LSE/đĩa đầy/misdirect | Nợ 1 và 3 được trả |
| `Corrupt` ở M3a thì dựng lại từ log 0 | Replica không phục vụ trong lúc dựng lại (O(lịch sử)) | M3b: fetch từ peer thay dựng lại |
| Cửa sổ RAM bằng `WINDOW` của resolver (5 s), chỉ buggify `FLUSH_EVERY` | Seed ngắn ít đọc do engine phục vụ, nên tầng C phủ engine thưa; tầng E bù | Một bộ đếm độ phủ của phase 04a khác 0 ở < 1% seed |
| Cổng phân tầng E 10⁷ / C 10⁶ | Bug tương tác với p ~10⁻⁷ ở tầng C có thể lọt | Một bug cluster lọt ra có p trong khoảng 10⁻⁶–10⁻⁷ |

## Nợ
1. **Misdirected write chỉ tiêm vào file engine** (report mục 13). Kịch bản lỗi: lost write ở đuôi segment log đọc ra
   `Stop::Clean` (`crates/vanta-kv/src/log/format.rs:100`, `:195`), nên `RV = min(end)` bỏ một commit đã ack. Coordinator
   có kịch bản tương tự với `promised`. Điều kiện xoá: ADR phòng thủ cho log và coordinator, bật fault cho mọi file, có bug
   chứng minh; mục tiêu là M3b. Ở M3a nợ chỉ nằm trong cờ tiền tố đường dẫn của sim (phase 01), cộng một dòng ở
   `fault-model.md` và ADR-0012.
2. **Meta engine bị lost write thì `D` lùi.** Ở M3a điều này vô hại, vì storage kéo lại log từ `D` cũ và log còn đủ. Ở M3b
   nó thành mất dữ liệu trên replica đó nếu log đã cắt qua `D` cũ. Điều kiện xoá: ADR-0019 (M3b) dựa vào 2 replica khác
   hoặc thêm phòng thủ (ví dụ storage chỉ báo `D` sau khi đọc lại meta). Ghi ở ADR-0018 mục "xét lại khi M3b".

3. <!-- Red Team: phạm vi fault đĩa - 2026-12-22 --> **Log và coordinator không chịu được EIO/NoSpace.** Kịch bản lỗi: đĩa
   đầy trên máy có log làm `write_sync` (`crates/vanta-kv/src/log/writer.rs:255-267`) trả lỗi qua `?`, coordinator `die`
   (`coord.rs:249-262`), process chết lặp, master recover liên tục, cụm mất liveness. Ở M3a không lộ vì fault đĩa chỉ áp
   cho tiền tố `eng-`. Điều kiện xoá: log và coordinator xử lý `NoSpace` (chờ, không chết) và EIO (coi như mất replica),
   có bug chứng minh, rồi bỏ giới hạn tiền tố; mục tiêu M3b cùng nợ 1.
4. **Proxy không kiểm trần key/value** (thêm ở review phase 04a). Kịch bản lỗi: một peer gửi `Commit` có key > `MAX_KEY` hoặc
   value > `MAX_VALUE`; proxy ack, log giữ; storage flush tới batch đó thì `engine.commit` assert, restart kéo lại log rồi panic
   lại, lặp mãi. Không lộ trong sim vì mọi client đi qua `Transaction::set`. Điều kiện xoá: proxy trả lỗi có kiểu cho batch
   vượt trần (M4), hoặc sớm hơn nếu có client không qua `vanta_kv::client`. Comment tại `proxy.rs` nhánh `PxReq::Commit`,
   ghi ở ADR-0018 mục Nợ.

Không có nợ nào khác. Các mục lùi ở report (snapshot dài, prefix compression, scrub, so chéo replica) là trade-off. Zombie
write được chặn bằng quiesce lúc `open` (trade-off, dựa vào giả định trần trễ trong hợp đồng đĩa), không phải nợ.

## Ngân sách
- CPU-h M3a ≈ 780 (report mục 3). Mỗi vòng đóng cổng: E 10⁷ ≈ 20–80 CPU-h, 4 `kv-*` 10⁶ ≈ 335 CPU-h.
- Trần dòng: `vanta-workload` nâng 12000 → 16000 ở phase 02 (commit riêng, có lý do K1). `vanta-btree` dưới trần mặc định
  8000 (ước 3–4,5 nghìn dòng). `vanta-kv` ước +600–900 dòng, vẫn dưới 10000.
- `FORMAT_EPOCH` giữ 2; `PAGE_EPOCH` 1 riêng của `vanta-btree`. `SEED_EPOCH` 19 → 20 một lần ở phase 04a.
- Vòng chạy lại N chỉ chạy nhóm đỏ cộng tầng chịu ảnh hưởng của bản sửa (phase 06), vì 780 CPU-h chỉ đủ khoảng hai vòng
  cluster đầy đủ.

## Red Team Review

### Session 2026-12-22
**Reviewer:** 4 (Failure Mode Analyst, Assumption Destroyer, Oracle & Test-Power Skeptic, Scope & Complexity Critic).
Lens "Security Adversary" thay bằng lens oracle vì M3a không có bề mặt tấn công mới.
**Phát hiện:** 15 sau khi gộp trùng, trên 37 phát hiện thô. Nhận 14, nhận một phần 1, loại 2.
**Mức:** 4 Critical, 7 High, 4 Medium.

| # | Phát hiện | Mức | Xử lý | Áp vào |
|---|---|---|---|---|
| 1 | `ClearRange` chỉ che key trong RAM; key đã flush sống lại | Critical | Nhận: range-tombstone, triển khai lúc flush, S5 | 00, 04a |
| 2 | `write_gen` dùng lại sau restart; zombie write vượt mọi phép kiểm | Critical | Nhận: quiesce lúc `open` (Validation 1), chờ write khi `NoSpace`, E14 | 00, 02 |
| 3 | API `&mut self`/`&self` không chồng được; vé rò; chụp RAM↔engine không nguyên tử; `range` thiếu dòng | High | Nhận: `&self` + `Rc`, vé có `Drop`, chụp đồng bộ, nạp lại tới đủ `limit`, S6 | 00, 02, 04a |
| 4 | Sổ fault không theo sector; oracle `Corrupt` không viết được | Critical | Nhận: tập sector hỏng còn sống theo file | 01, 02 |
| 5 | Meta fallback, `D` lùi, cả hai meta hỏng chưa đặc tả; rebuild cho đỏ liveness giả | High | Nhận: đặc tả `open`, vòng 2–3 state, quét toàn bộ, `REBUILD_CAP` | 00, 02 |
| 6 | E2/E3 gần như không với tới; fault đĩa không có bug chứng minh trong phase 01 | High | Nhận: misdirect căn page, chế độ reuse cao, p ước, chứng minh ở cổng 02 | 00, 01, 02 |
| 7 | S1/S3 tương đương; "flush ≥ 2" không đo độ phủ; E6–E8 trùng lớp | High | Nhận: `D'` là version batch, bộ đếm độ phủ, buggify `FLUSH_EVERY`, E8 có điều kiện | 00, 04a |
| 8 | LSE/đĩa đầy rơi vào log/coord không chịu được; thiếu file `vanta-io`/`sim_stub`/`rt-real` | High | Nhận: tiền tố `eng-`, nợ 3, bổ sung file | 01, plan |
| 9 | Đĩa thật replay tới mốc flush không bắt được E5; chặn cổng M3a với giá trị thấp | High | Nhận một phần: replay prefix bất kỳ, oracle ghi trước commit; không chặn cổng M3a (Validation 1) | 05, 06 |
| 10 | P1 trùng D12, ablation vòng tròn; pause nằm trên đường găng | High | Nhận: bỏ P1, bằng chứng là D12 dưới pause, tách 01b | 01b, plan |
| 11 | `eng/storage` bị EINVAL trên backend thật; O_DIRECT không có thật | Medium | Nhận: tiền tố phẳng `eng-`, rủi ro là page cache | 00, 04a, 05 |
| 12 | Bump `FORMAT_EPOCH` không cần; fixture page gắn epoch toàn cục | Medium | Nhận: `PAGE_EPOCH` riêng, không bump | 00, 04a, plan |
| 13 | `SEED_EPOCH` tăng hai lần; 780 CPU-h chỉ đủ ~2 vòng cluster | Medium | Nhận: một lần ở 04a; chạy lại chỉ nhóm đỏ | 01, 04a, 06, plan |
| 14 | `btree-engine` không golden, không có trong `determinism.yml` | Medium | Nhận | 02, 06 |
| 15 | Phase 04 quá tải; trade-off `MAX_VALUE` ghi sai trần | Medium | Nhận: tách 04a/04b, ghi đúng `MAX_TXN_BYTES`/`FRAME_MAX_LEN`, dự phòng 20% | 04a, 04b, plan |

**Loại:**
- Hoãn ADR-0018 tới phase 02 (Scope): mục 2 và 5 cho thấy format phải chốt trước golden, nên ADR vẫn ở phase 00. Catalog
  chỉ điền số đo khi có mutant.
- Cắt misdirected write khỏi M3a (Scope): E2 là bug chứng minh của nó, và cách căn page ở mục 6 làm E2 với tới được.

## Validation Log

### Session 1 — 2026-12-22
**Trigger:** người dùng yêu cầu "red team rồi validate"; chạy ngay sau khi áp kết quả red team.
**Số câu hỏi:** 4

#### Câu hỏi và trả lời

1. **[Kiến trúc]** Chặn zombie write sau restart (động tới cả page và meta của engine) bằng cơ chế nào?
   - Options: Quiesce lúc open, bỏ nonce (Recommended) | Nonce cho page + quiesce cho meta | Chỉ nonce, meta zombie là nợ
   - **Answer:** Quiesce lúc open, bỏ nonce
   - **Rationale:** một cơ chế phủ cả page lẫn meta, cùng giả định với `ZOMBIE_QUIESCE` của coordinator M2a; `write_gen`
     giữ là `seq`. Nonce vẫn cần quiesce cho meta, nên thành hai cơ chế cho một việc.

2. **[Phạm vi]** Kiểm trên đĩa thật (phase 05) có chặn cổng ra M3a không?
   - Options: Làm trong M3a, không chặn cổng (Recommended) | Chặn cổng M3a | Dời cả phase sang M3b
   - **Answer:** Làm trong M3a, không chặn cổng
   - **Rationale:** M3a chưa có đường mất dữ liệu mới (page hỏng thì dựng lại từ log); kết quả vẫn có sớm để chuẩn bị M3b.

3. **[Phạm vi]** Pause và đo D12 dưới pause đặt ở đâu?
   - Options: M3a, track song song (Recommended) | Dời sang M3b
   - **Answer:** M3a, track song song
   - **Rationale:** trả việc treo từ M2a; dùng chung lần tăng `SEED_EPOCH` duy nhất ở 04a; không nằm trên đường găng.

4. **[Thời lượng]** Đường găng ≈ 12.7w vượt cận trên 12w của report. Xử lý thế nào?
   - Options: Chấp nhận 12–13w (Recommended) | Dời 04b sang M3b
   - **Answer:** Chấp nhận 12–13w
   - **Rationale:** phần tăng đến từ các sửa về đúng đắn của red team.

#### Quyết định đã chốt
- Zombie: quiesce `ZOMBIE_MAX` trước khi `open` đọc gì; `write_gen = seq`; hợp đồng đĩa ghi trần trễ zombie; E14 = bỏ quiesce.
- Phase 05 chạy trong M3a, không chặn cổng; thành điều kiện chặn M3b.
- Phase 01b (pause) ở M3a, song song, xong trước 04a.
- Effort 12–13w.

#### Action items
- [x] Phase 00: thay nonce bằng quiesce trong ADR-0018, bỏ mục meta zombie riêng, đổi E14.
- [x] Phase 02: `open` quiesce, `write_gen = seq`, rủi ro quiesce chưa đủ dài.
- [x] Phase 05/06: phase 05 không chặn cổng.
- [x] Phase 01b/04a/06: pause cố định trong M3a.
- [x] plan.md: trade-off quiesce thay trade-off nonce; bỏ khả năng nợ 4.

#### Ảnh hưởng tới phase
- Phase 00, 02: cơ chế chặn zombie.
- Phase 05, 06: phase 05 ra khỏi cổng chặn.
- Phase 01b, 04a, 06: pause trong swarm cluster.

