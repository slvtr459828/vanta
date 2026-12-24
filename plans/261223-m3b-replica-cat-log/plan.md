---
title: "M3b — Team 3 replica, cắt log, fetch từ peer, thay replica"
description: "RV = max(end) từ ít nhất 2 log ở 2 AZ; fault đĩa cho mọi file trong một AZ mỗi seed; 3 storage trong CoreState; log cắt theo D nhỏ nhất của team; storage tụt sau điểm cắt thì fetch từ peer; replica chết được thay bằng thế hệ mới; cổng cluster 10⁶."
status: in-progress
priority: P1
branch: main
tags: [feature, critical, storage, log, recovery, simulation]
created: 2026-12-23
---

# M3b — Team 3 replica, cắt log, fetch từ peer, thay replica

## Overview
Sau M3a, storage bền nhưng chỉ có một bản, log giữ toàn bộ lịch sử, và recovery thay log phải chép cả lịch sử đó. M3b đưa
storage lên 3 bản ở 3 AZ, cắt log theo điểm bền `D`, cho storage lấy lại dữ liệu từ peer, và thay được một replica chết hẳn.

Ngữ cảnh đã chốt, **không mở lại**: `../reports/brainstorm-261223-m3b-replica-cat-log.md` (gọi tắt là *report*). Bốn quyết định của
người dùng ngày 2026-12-23:
1. Thay replica qua thế hệ mới; danh sách team nằm trong `CoreState`.
2. `RV = max(end)`, recovery chờ ít nhất 2 log.
3. Fault đĩa âm thầm chỉ đánh một AZ mỗi seed.
4. Bỏ scrub và fault băng thông. Bản đồ shard và DD thuộc M3c.

Đọc thêm: ADR-0012, 0014 (L1), 0017 (R1–R6), 0018; `../../docs/{disk-contract,fault-model,bug-catalog,guardrails}.md`;
`../261222-m3a-engine-ben/plan.md` (quy ước catalog, luật vòng chạy, nợ 1–4).

## Phases

| # | Phase | Report | Status | CPU-h | Link |
|---|---|---|---|---|---|
| 1 | Đuôi log và fault: `max(end)`, bù đuôi, trải lại log ra 3 AZ, coordinator đọc lại, kẹt theo tiến độ, fault đĩa cho mọi file trong AZ xấu | §3.2, §3.6 | Pending | 112 | [phase-01](./phase-01-duoi-log-va-fault.md) |
| 2 | Team 3 storage, client thử replica khác, cuối seed so 3 replica | §3.3 | Pending | 55 | [phase-02](./phase-02-team-3-replica.md) |
| 3 | Cắt logic (`Pop`, `base`, `Cut`) và fetch từ peer; chưa xoá file | §3.1, §3.4, §3.7 | Pending | 107 | [phase-03](./phase-03-cat-logic-va-fetch.md) |
| 4 | Cắt vật lý: xoay file, xoá file, recovery chép từ `base` | §3.1, §3.2 | Pending | 77 | [phase-04](./phase-04-cat-vat-ly.md) |
| 5 | Thay replica qua thế hệ mới, fault mất máy vĩnh viễn | §3.5 | Pending | 55 | [phase-05](./phase-05-thay-replica.md) |
| 6 | Cổng ra M3b | §9 | Pending | 335–585 | [phase-06](./phase-06-cong-ra.md) |

Thứ tự 1 → 2 → 3 → 4 → 5 → 6, không phase nào song song: mỗi phase dùng cơ chế của phase trước (bảng ở report §2, câu 2). Không
sang phase sau khi cổng của phase trước chưa xanh. Vòng sửa chạy 10⁵; chỉ phase 6 chạy 10⁶. Mọi vòng ≥ 10⁵ seed, soak và
determinism chạy trên GitHub Actions, không chạy ở local.

**Điểm dừng xét lại.** Chạm một điểm thì dừng và báo lại, không tự mở rộng phạm vi:
1. Một cổng đỏ mà sửa quá 3 vòng chạy lại.
2. ms/seed > 1,5 × M3a trong cùng job, đo ở phase 4.
3. CPU-h luỹ kế của M3b vượt 1.000 (dự toán 741–991; cận trên gần như không còn dư).
4. Phase 3: dưới 1% seed hoàn tất một lần fetch sau khi đã tăng tỉ lệ fault "mất file engine".
5. Phase 4: bước chép khi thay log quá 2,5 s (50% ngân sách phục hồi) ở tải ghi 20 MiB/s, kể cả sau khi đã thử ghép đường ống.

## Chỗ plan sửa report (cần đọc trước khi duyệt)
Đối chiếu report với code cho ra bốn lỗ hổng và một ước sai. Bốn quyết định đã chốt giữ nguyên; các sửa dưới đây là chi tiết bên trong chúng.

| # | Report viết | Vấn đề | Plan sửa thành | Phase |
|---|---|---|---|---|
| 1 | `max(end)` chỉ tính log **không đáng ngờ** | **Mất commit đã ack.** Log ở AZ lành crash giữa lúc ghi thì đuôi bị xé và nó thành đáng ngờ (`recover.rs` không phân biệt được xé với rot). Log ở AZ xấu mất đuôi mà vẫn trông sạch. Nếu loại log thứ nhất thì `RV` lấy từ log nói sai | Log đáng ngờ **có** tham gia `max`: phần hợp lệ của nó đã qua crc và nối chuỗi. `end` phải là mốc **đọc được liền mạch**, không phải cuối segment trên cùng (red team #1). Nó vẫn bị thay như cũ | 1 |
| 2 | Chờ ≥ 2 log | `Ctx::order` (`master.rs:214`) chỉ *ưu tiên* AZ chưa dùng. Sau khi mất một AZ, hai log có thể cùng nằm ở AZ xấu và cùng nói sai | Chờ ≥ 2 log **ở ≥ 2 AZ khác nhau**, và trải lại log khi AZ thiếu về (red team #2) | 1 |
| 3 | Im quá `T_DEAD` thì thay | Hai lần thay liên tiếp có thể bỏ nốt replica lành cuối cùng khi replica mới chưa fetch xong | Chỉ thay khi **hai replica còn lại đều `ready` và ở hai AZ**; `HbAck` của storage mang cờ `ready` | 5 |
| 4 | Không nói về cắt trong lúc recovery | Log nguồn có thể cắt đúng đoạn master đang chép | Log đã khoá thì không cắt; chỉ cắt khi thế hệ đã nhận `Append` đầu tiên | 3 |
| 5 | Đuôi log sau cắt ≈ `S` + 1–2 s ghi | `D' ≤ applied − WINDOW` (`flush.rs`), `WINDOW` = 5 s. Đuôi thật ≈ `S` + 6 s ghi, tức khoảng 130 MiB ở 20 MiB/s, chép mất khoảng 3,3 s ở 39 MiB/s [suy] | Phase 4 đo trực tiếp; quá 2,5 s thì ghép `Fetch` và `Copy` thành đường ống trước khi xét đọc xuyên thế hệ | 4 |

Hệ quả của sửa 5 cho cổng phục hồi: preload xong phải chờ `base` tiến rồi mới tiêm fault. Nếu không, cả lịch sử vẫn nằm trong
`WINDOW`, chưa có gì bị cắt, và cổng đo nhầm thứ khác.

## Kiến trúc tóm tắt (chi tiết ở ADR-0019)
```
CoreState:  generation, rv, logs[3], master, proxy, resolver, storages[3]

Log:        InitSegment{gen, prev_gen, prefix_rv, base, readers[3]}
            Pop{gen, reader, D}  gửi cả 3 log mỗi nhịp flush;  D đã báo chỉ nằm trong RAM của log
            base = min(D của cả 3 reader); chưa đủ 3, log đang khoá, hoặc gen chưa có Append -> không cắt
            Pull from < base  ->  Cut{base};  Fetch cũng vậy từ phase 4
            chuỗi segment dừng ở tầng có prefix_rv <= base

Recovery:   chờ >= 2 log ở >= 2 AZ;  RV = max(end đọc được) của mọi log trả lời, kể cả đáng ngờ
            hai log giữ lại chung AZ mà AZ thiếu đã về -> bỏ một, tuyển ở AZ thiếu
            log i nối tiền tố p_i rồi chép (p_i, RV]:  đủ -> RV;  thiếu đuôi -> end_i;  thay thế -> max(base của nguồn)

Storage:    pull -> Cut{base} -> xoá engine, applied = base, từ chối đọc
            đuổi kịp đuôi, rồi lặp: ngừng áp -> xin khúc tại rv = applied từ peer -> chèn -> áp tiếp
            hết keyspace -> flush với D = applied -> phục vụ (rv < D còn trong WINDOW: NotReady) -> bắt đầu Pop
            boot thấy D = 0 -> xoá file, kéo từ 0 (nhận Cut thì fetch). Một đường duy nhất cho mọi ca hỏng
```

## Ngân sách fault (dùng chung mọi phase)
- Mỗi seed rút một **AZ xấu** trong AZ1–3. LSE, misdirected write, bit flip và mất máy vĩnh viễn chỉ xảy ra ở AZ đó.
- Crash, mất điện, xé write, pause, partition, mất AZ tạm thời, `SyncError` và đĩa đầy vẫn xảy ra ở mọi AZ như M3a.
- Mất máy vĩnh viễn phải nằm trong AZ xấu. Nếu ở AZ lành thì cùng một log hỏng ở AZ xấu, cụm chỉ còn 1 log dùng được và kẹt mãi. Đó là
  hai miền lỗi cùng lúc, ngoài mô hình. Cũng vì vậy chỉ tiêm khi bộ log đang phủ đủ 3 AZ.
- Mất file engine (phase 3): 20% seed, một storage ở AZ xấu, để đường fetch chạy đủ dày.
- Các núm mới đều rút một lần ở phase 1 từ luồng con `(seed, 19)`; harness bỏ qua tới phase dùng nó.

## Quy ước catalog
- Bug log/recovery/coordinator nối tiếp dãy `D` (`D19..`), bug storage nối tiếp dãy `S` (`S7..`). Mỗi bug là một cờ trong `BugFlags`.
- Bug đơn bắt trong ≤ 10⁴ seed. Bug nào p ước < 10⁻³ thì dùng **lịch tường minh** như D5 và D8 của M2a (`kv_sched.rs`) và ghi rõ
  trong catalog.
- Ba mutant cũ đổi nghĩa theo luật `max`. Sửa ở phase 1, không giữ nguyên tên mà để nghĩa cũ:

| Mutant | Nghĩa cũ | Vì sao phải đổi | Nghĩa mới |
|---|---|---|---|
| D9 | `max` thay `min` | `max` nay là thiết kế đúng | `min(end)` thay `max` |
| D8 | log đáng ngờ tham gia `RV` | Nay là thiết kế đúng (sửa 1) | **Loại** log đáng ngờ khỏi `max` |
| D13 | ack khi 2/3 log | Trong 2 log bất kỳ luôn có một log giữ batch, nên chỉ lộ khi log kia nói sai | Giữ nguyên code, thêm lịch tường minh: batch nằm ở {xấu, lành A}, lành A tắt, log xấu mất đuôi |

- D6 (giao quá `KCV`) và D14 (chép sót batch cuối) giữ nguyên nghĩa. p của D6 sẽ giảm vì `max` hiếm khi bỏ đuôi; đo lại ở phase 1.

## Epoch và trần dòng
- `FORMAT_EPOCH` 2 → 3 ở phase 1 (`Hb` đổi). Các phase sau đổi message trong cùng epoch 3 và sinh lại fixture; epoch 3 chỉ đóng băng ở
  phase 6.
- `SEED_EPOCH` tăng 1 ở mỗi lần đổi lịch sử của seed (`docs/guardrails.md`), không dùng `--force`: 1a → 21, 1b → 22, các phase
  sau tiếp tục. Bản đầu của plan ghi "một lần ở phase 1", trái guardrail; sửa 2026-12-25.
- `PAGE_EPOCH` giữ 1. `vanta-btree` không đổi, nên không chạy lại E 10⁷.
- Trần `vanta-kv` 10.000 → 11.500 (`scripts/check-structure.sh:33`), commit riêng ở phase 1, kèm lý do. Trần 1.500 dòng mỗi file giữ
  nguyên. Đang gần trần: `kv_harness.rs` 1.253, `msg.rs` 1.026.

## Trade-off
| Quyết định | Giá | Xét lại khi |
|---|---|---|
| Team trong `CoreState`, thay replica = một recovery | Mỗi lần thay ngừng ghi một nhịp recovery | M3c có nhiều team |
| Chờ ≥ 2 log ở ≥ 2 AZ | Hai log chung một AZ và AZ kia tắt tạm thì chờ AZ đó về, dù còn 2 log sống | Có cách biết log nào nói sai |
| Trải lại log khi AZ về | Thêm một nhịp recovery sau mỗi lần mất AZ | Nhịp đó chi phối thời gian ngừng ghi |
| Thay replica đòi hai bản còn lại ở hai AZ | Hai bản chung AZ mà bản thứ ba tắt tạm thì chờ nó về, log phình trong lúc đó | Có trải lại replica (M3c, DD) |
| Log đáng ngờ vẫn bị thay dù `end` đáng tin | Chép lại một log mỗi khi đuôi bị xé | Thời gian chép chi phối phục hồi |
| Bên đọc chậm nhất giữ log của cả cụm | Đĩa log và đuôi chép lớn theo replica chậm nhất | Có điều tiết tốc độ ghi (M2b) |
| Đuôi log luôn ≥ `WINDOW` (5 s ghi) | Thay log tốn thời gian chép tỉ lệ với tốc độ ghi | Điểm dừng 5 |
| Fetch ngừng áp log khi chờ khúc | Fetch chậm hơn làm song song | Đo với dữ liệu lớn thấy fetch không đuổi kịp |
| Mỗi storage kéo toàn bộ log | Log gửi gấp 3 | M3c có nhiều shard |
| Một AZ xấu mỗi seed | Không phủ chuỗi "hỏng AZ1, sửa xong, hỏng AZ2" | Fault model mở rộng |

## Nợ
**Trả nợ cũ:** nợ 1 và 3 của M3a ở phase 1; nợ 2 (`D` lùi) ở phase 3 qua `Cut` và fetch; nợ "recovery tự đè khi chép dài" ở phase 1. Nợ 4 (trần
key/value có kiểu) mang tiếp tới M4.

**Nợ để lại sau M3b:**

| Nợ | Kịch bản lỗi | Điều kiện xoá |
|---|---|---|
| A. Không có scrub | LSE ẩn tích tụ trên replica chạy lâu; cả 3 hỏng cùng vùng page thì mất dữ liệu | Có scrub, trước khi chạy dữ liệu thật |
| B. Replica chậm kéo dài | Vẫn ack `Hb` nhưng áp chậm hơn tốc độ ghi: `D` tụt, log đầy đĩa, cụm dừng ghi. Đĩa của một storage đầy lâu cũng vậy. Khi log đã đầy thật, `Append` đầu của thế hệ mới hỏng nên không cắt được, phải thêm đĩa bằng tay | Có điều tiết tốc độ ghi, hoặc thay theo số byte log bị giữ |
| C. `ZOMBIE_MAX` là giả định | Đĩa mạng hoàn tất write cũ sau 60 ms: `promised` của coordinator có thể lùi | Đo hoặc fence ở backend trước khi hỗ trợ đĩa mạng |
| D. Đọc lại của coordinator đi qua page cache | Trên backend thật (chưa dùng O_DIRECT), đọc lại trả bản trong RAM nên không thấy write bị mất trên đĩa. Trong sim thì thấy | `rt-real` có đường đọc bỏ qua cache cho file coordinator, trước khi chạy dữ liệu thật |
| E. Cửa sổ A-A-B | Mất một AZ, và trước khi trải lại xong thì log lẻ ở AZ kia mất hẳn hoặc hỏng header: 2 log sống chung AZ, recovery không bao giờ đủ điều kiện. Dữ liệu còn nguyên, cụm ngừng ghi tới khi có người can thiệp | Có lệnh vận hành chấp nhận bộ log chung AZ, hoặc cụm có > 3 AZ |
| F. Coordinator chưa kiểm trên đĩa thật | Thứ tự bền của hai slot chỉ được kiểm trong sim; ext4 hoặc đĩa thật đảo khác mô hình thì `promised` có thể lùi | Chạy coordinator dưới dm-log-writes, trước khi chạy dữ liệu thật |

## Red Team Review

### Session — 2026-12-23
Bốn reviewer độc lập, chỉ đọc plan và code: an toàn giao thức, chế độ hỏng, giả định sai, phạm vi. Hệ không có auth hay web nên góc "Security" được thay
bằng an toàn giao thức. 26 finding thô, gộp trùng còn 15.
**Findings:** 15 (14 nhận, 1 loại). **Severity:** 5 Critical, 7 High, 3 Medium.

| # | Finding | Severity | Disposition | Applied To |
|---|---|---|---|---|
| 1 | `Lock` trả `end` của segment trên cùng dù tiền tố thủng: `RV` không log nào giao được, kẹt mãi | Critical | Accept | Phase 1 |
| 2 | Bộ log A-A-B cộng luật 2 AZ: mất hẳn log lẻ thì kẹt dù còn 2 log lành | Critical | Accept | Phase 1, 5, nợ E |
| 3 | Phase 3 trả `Cut` cho `Fetch` khi master còn chép từ 0: panic | Critical | Accept | Phase 3, 4 |
| 4 | Xoá hết file của thế hệ tiền tố làm đứt chuỗi ở cả 3 log | Critical | Accept | Phase 4 |
| 5 | Luật thay replica đếm `ready` mà không xét AZ; replica rỗng cũng báo `ready` | Critical | Accept | Phase 5 |
| 6 | Fetch và cắt thật quá thưa để đạt cổng độ phủ | High | Accept | Phase 1, 3, 4, 6 |
| 7 | `D = applied` sau fetch sinh `TooOld` oan | High | Accept | Phase 3 |
| 8 | Flush với `D = 0` giữ range-tombstone cũ, xoá nhầm key | High | Accept | Phase 3 |
| 9 | Tập máy fault mặc định rỗng tắt bit flip của workload cũ | High | Accept | Phase 1 |
| 10 | Log mới gặp đĩa đầy bị tuyển lại đúng máy cũ; hai phòng thủ `NoSpace` không có bug chứng minh | High | Accept | Phase 1, 5, nợ B |
| 11 | D22 hết đỏ sau khi cắt log | High | Accept | Phase 1 |
| 12 | Rơi việc kiểm log trên đĩa thật đã hẹn ở M3a | High | Accept | Phase 4, 6, nợ F |
| 13 | `decode_rec` đã kiểm crc; D23 sai tiền đề | Medium | Accept | Phase 1 |
| 14 | `valid_stuck` che lỗi liveness theo luật mới | Medium | Accept | Phase 1 |
| 15 | Ngân sách không có chỗ chạy lại | Medium | Reject: dự toán phase 1–5 đã gồm vòng dự phòng, và chạm trần nghĩa là dừng để hỏi | — |

## Validation Log

### Session 1 — 2026-12-23
**Trigger:** sau red team. **Questions asked:** 4

1. **[Risks]** Áp 15 finding của red team thế nào?
   - Options: Áp 14 finding đã nhận | Duyệt từng cái | Không áp cái nào
   - **Answer:** Áp 14 finding đã nhận
2. **[Architecture]** Bộ log có thể nằm A-A-B sau khi mất một AZ; chọn luật nào?
   - Options: Trải lại log khi AZ về | Giữ luật 2 AZ, không trải lại | Chỉ cần 2 log, bất kể AZ
   - **Answer:** Trải lại log khi AZ về
   - **Rationale:** không trải lại thì nguy cơ kẹt kéo dài vô hạn; bỏ luật AZ thì có thể mất commit đã ack
3. **[Tradeoffs]** Trần CPU-h?
   - Options: Giữ 1.000 | Nâng lên 1.250
   - **Answer:** Giữ 1.000
4. **[Scope]** Kiểm giao thức đĩa mới của log trên đĩa thật?
   - Options: Kiểm log ở phase 4 | Kiểm cả log và coordinator | Không kiểm, ghi thành nợ
   - **Answer:** Kiểm log ở phase 4

#### Impact on Phases
- Phase 1: trải lại log (mục 5), D33. Phase 4: `crashtest-log` (mục 9). Phase 5: điều kiện tiêm mất máy. Phase 6: thêm dòng đĩa thật.

## KHÔNG làm (cả milestone)
- Bản đồ shard, DD, nhiều shard, split/move, cân bằng: M3c.
- Scrub, fault băng thông, LSE tự phát lúc máy đang chạy, kiểm `ZOMBIE_MAX` trên đĩa thật.
- Workload `storage-log` mới: mở rộng `log-server`, còn fetch chạy trong `kv-*`.
- Thêm `ClearRange` vào `kv-bank`, `kv-write-skew`, `kv-register`: `kv-random` đã phủ.
- Đổi `vanta-btree` hay format page; đọc xuyên thế hệ; ngưỡng `T_lag`; nhiều proxy/resolver; đổi tập coordinator.
