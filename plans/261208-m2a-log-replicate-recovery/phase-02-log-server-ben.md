# Phase 02 — Log server bền trên `Disk` (A0)

## Context
- ADR-0017 R1, R3 bước 2–4; `docs/api-stubs/m2-log-server.md` (lưu ý: `recover()` ở stub **cắt** log khi CRC sai, ADR-0017
  thay bằng cờ nghi ngờ, sửa stub trong phase này); `crates/vanta-workload/src/durablelog.rs` (chỉ **mượn ý**: segment mỗi
  incarnation, sync sau khi đọc lúc recovery: bản đúng của B4/B11).

## Overview
- Ưu tiên: P1 · Trạng thái: Done · Effort: 3w (+0.5w: viết mới, chỉ mục, tiền tố nhiều tầng)
- Thay `crates/vanta-kv/src/log.rs` (RAM) bằng log server bền. Chạy một mình qua workload `log-server` (harness đóng vai
  proxy và master), chưa nối vào đường commit.
- <!-- Red Team: log server là VIẾT MỚI, không dựa durablelog - 2026-12-08 -->
  Log server là **code viết mới**: writer gom nhóm, **chỉ mục offset theo `v`** để `Pull`/`Copy`/`Fetch` không quét lại,
  không đọc cả file vào RAM. Từ `durablelog` chỉ mượn ý (segment mỗi incarnation, sync sau khi đọc lúc recovery).

## Architecture
- **Một writer task sở hữu file** (như stub). Mọi lệnh làm thay đổi log (`Append`, `Lock`, `InitSegment`, `Copy`,
  `Retire`) đi qua hàng đợi của writer, nên tuần tự với nhau.
- **Segment theo gen:** `log-<gen>`; trong một gen, mỗi incarnation một segment con (`log-<gen>-<inc>`), header có bảng
  `(inc, n)`. Metadata segment: `{prev_gen, prefix_rv}`. Không bao giờ cắt hay ghi lại tại chỗ.
- **`end(seg)`** = `prefix_rv` + chuỗi liền mạch bắt đầu bằng `prev == prefix_rv`, đúng CRC. `end ≥ prefix_rv` luôn đúng.
  <!-- Red Team: định nghĩa end(seg) theo prefix_rv - 2026-12-08 -->
- **`Append{gen}`:** từ chối khi `gen < locked_gen`. Gom nhóm, ghi, sync, **kiểm `gen ≥ locked_gen` ngay trước khi gửi
  ack**. Ngữ nghĩa trùng/lệch theo phase 01: `v ≤ end` đúng danh tính ⇒ ack lại không ghi (D17 là bản lệch); `prev > end`
  ⇒ `Gap{end}`; `prev < end` khác danh tính ⇒ `Conflict`. Log restart vẫn nhận `Append`.
  <!-- Red Team: ngữ nghĩa Append, bỏ luật restart chỉ trả lời Lock/Pull/Copy - 2026-12-08 -->
- **`Lock{gen, of_gen}`:** writer xử lý sau nhóm đang bay (nhóm đó sync và ack trước), ghi bản ghi khoá, sync, trả
  `(end(of_gen), suspicious)`. Bản ghi khoá đọc lại khi `recover()`.
- **`recover()`:** quét như `durablelog`; gặp CRC sai ở bất kỳ đâu ⇒ `suspicious = true`, không cắt. Sync mọi thứ vừa
  đọc trước khi trả lời ai (bài học B4). Dựng chỉ mục offset trong lúc quét.
- **Giao cho storage (chuỗi tiền tố nhiều tầng g → g+1 → g+2):**
  <!-- Red Team: log chỉ giao tiền tố sau Append đầu của gen mới; chuỗi tiền tố nhiều tầng - 2026-12-08 -->
  - Segment gen `g` chưa nhận `Append` nào: `Pull` trả `NotYet`.
  - Segment gen `g+1` chỉ giao phần tiền tố `≤ prefix_rv` (đọc từ segment `prev_gen`, đệ quy tới tận gen gốc) **sau khi
    nhận `Append` đầu tiên của gen g+1**. Lý do: proxy gen mới chỉ mở sau `write(g+1)` (bước 6) và KCV khởi đầu của proxy
    gen mới = `RV`, nên `Append` đầu mang `kcv ≥ RV` ⇒ log biết bước 6 đã xong, tiền tố ≤ RV an toàn để giao.
  - Phần của chính segment: chỉ `v ≤ max KCV đã nhận`.
  - Storage **không đổi gen chỉ vì `peek`**: `peek` để tìm địa chỉ, chỉ đổi khi log gen mới chịu giao (không `NotYet`).
- **`Fetch{of_gen, from, to}`:** đọc theo chỉ mục trên log đã khoá, không qua giới hạn KCV, chỉ `≤ end`; dùng làm nguồn chép.
- **`InitSegment{gen, prev_gen, prefix_rv}`, `Copy`:** tạo segment gen mới, ghi metadata, sync dir + header trước khi
  trả lời. `Copy` ghi bản chép vào segment gen mới; **mỗi chunk sync xong mới trả lời**, chunk cuối trả `end` (sau sync).
  <!-- Red Team: Copy bền, chunk cuối mang end, Fetch riêng - 2026-12-08 -->
- **Trễ theo byte:** `Copy`/`Fetch`/`Pull` chờ `bytes / THROUGHPUT` (hằng khai báo, giá trị chọn ở phase 00) trong
  executor sim, không sửa sim.
  <!-- Red Team: trễ theo byte với hằng throughput khai báo - 2026-12-08 -->
- **`Retire{gen}`:** xoá segment các gen `< gen` mà **không còn** là tiền tố (bắc cầu) của segment được `CoreState` hiện
  tại trỏ tới. Segment còn trong chuỗi tiền tố không bao giờ xoá (D18 là bản lệch).

## Requirements
- Workload `log-server`: harness gửi `Append` theo chuỗi (kèm gửi lại, lệch `prev`), ngẫu nhiên `Lock`, restart log, tạo gen
  mới và gen kế tiếp (g → g+1 → g+2), `Copy` sang log khác, `Pull`, `Fetch`, `Retire`.
- **Checker log-server** (không miễn trừ log nghi ngờ):
  <!-- Red Team: checker log-server bỏ miễn trừ log nghi ngờ, đối chiếu bộ đếm fault đĩa - 2026-12-08 -->
  - (a) log **không** nghi ngờ ⇒ mọi `v` đã ack `≤ end` của mọi `Lock` sau đó;
  - (b) log nghi ngờ ⇒ oracle harness xác nhận sim thật sự đã xé/lật trên file đó (bộ đếm `TornWrite`/`BitFlip` của sim);
    nghi ngờ mà không có fault đĩa là **vi phạm**; đo tỷ lệ seed có log nghi ngờ;
  - `end ≥ prefix_rv` luôn đúng; mọi `v ≤ prefix_rv` vẫn đọc được (bắt D18);
  - `Pull` không bao giờ trả `v > KCV` của chính segment, và không giao tiền tố trước `Append` đầu của gen mới;
  - sau `Lock(g)` không có ack nào cho gen `< g`; `Append` trùng không làm `end` hoặc số bản ghi tăng (bắt D17).
- Fault: mọi fault đĩa M0 (xé, bit flip, `sync` lỗi, zombie write, subset loss), crash process, crash máy (đĩa sống).
- Codec + golden pin nháp cho message log mới (`FORMAT_EPOCH` = 2 đã chốt ở phase 01; pin chưa khoá).
- Sửa `docs/api-stubs/m2-log-server.md`: `recover()` không cắt, cờ nghi ngờ, khoá qua writer, `Fetch`, tiền tố nhiều tầng.

## Related Code Files
- Sửa: `crates/vanta-kv/src/log.rs` (thay hẳn), `crates/vanta-kv/src/msg.rs`, `crates/vanta-io/src/codec.rs` (epoch).
- Tạo: `crates/vanta-workload/src/log_server.rs` (workload + checker + `BugFlags` LB4/LB5/LB11, K8, D4 gộp, D17, D18).
- Tham khảo, không sửa: `durablelog.rs`.

## Success Criteria (cổng A0)
- <!-- Red Team: cổng trung gian dùng 10⁵, N chỉ ở 05b/06a/06b/07 - 2026-12-08 -->
  `log-server` 10⁵ seed sạch fault bật, `--faults off` sạch. (Cổng trung gian dùng 10⁵; N đầy đủ ở 05b, 06a, 06b, 07.)
- LB4, LB5, LB11, K8, D4 (gộp), D17, D18 bị bắt ≤ 10⁴ seed (D4 gộp ≤ 10⁵ vì là bug kết hợp); ghi p, seed fail nhỏ nhất
  vào `docs/bug-catalog.md`. D4 gộp: ghi lý do gộp (hai lệch đơn che nhau).
- Workload M1 vẫn chạy trên log mới với 1 log (chưa replicate), 10⁴ seed sạch: chưa đổi đường commit.
- Determinism 10³ seed process mới. RSS đỉnh mỗi seed trong ngân sách phase 00.

## KHÔNG làm
- Replicate, recovery thật, master (phase 03, 05a).
- Cắt log theo bên đọc chậm (M3).
- Phân biệt bản ghi xé với lật bit (đã bác: tốn 2 sync/batch).
- Dựa vào `durablelog.rs` làm writer (viết mới).

## Risk
- Copy nhầm cấu trúc `durablelog` (incarnation) chồng lên gen làm rối: nếu bảng hai tầng phình, giữ một tầng
  `log-<gen>-<inc>` và để `prefix_rv` trong header. Quyết trong phase, ghi lý do.
- Chuỗi tiền tố nhiều tầng + Retire bắc cầu là chỗ dễ sai: D18 và checker "mọi `v ≤ prefix_rv` đọc được" là lưới an toàn.

## Kết quả cổng A0 (2026-12-08)
- `log-server` 10⁵ seed fault bật sạch: GitHub Actions `soak` run 48076728732 (10 shard × 10⁴, `--min-crash-sites 10`), commit `377b653`.
  Vòng 1 (run 48068223691) đỏ 9/10⁵: cờ nghi ngờ oan khi `sync` lỗi của incarnation chết vứt header giữa lúc `recover()` đọc
  (oracle đúng, server sai); sửa ở `377b653`.
- 7 mutant bắt ≤ 10⁴ (p ở `docs/bug-catalog.md`); D4 gộp p ≈ 92% nên không cần 10⁵. Workload M1 chạy trên log mới (1 log) 10⁴ sạch qua CI.
- Epoch hoà với phase 04: `FORMAT_EPOCH` = 2, `SEED_EPOCH` = 12, không tăng thêm.
- Còn mở (không chặn cổng): harness M1 tạm tắt `MachineCrash`/`SyncError` tới 05a (log bền tự dừng khi sync lỗi, M1 chưa dựng
  lại log); checker bỏ qua hỏng sau `Lock` (xét ở 05b); LB5/LB11 bắt chủ yếu qua panic server; số catalog M1 còn ở epoch 11,
  cần đo lại; M1 ms/seed +21% trên log bền (165,6 → 200,3, máy tải).
