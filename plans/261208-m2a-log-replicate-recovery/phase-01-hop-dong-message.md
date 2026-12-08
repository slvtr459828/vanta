# Phase 01 — Hợp đồng message M2a, `CoreState`, epoch, catalog dự kiến

## Overview
- Ưu tiên: P1 · Trạng thái: Done (trừ dòng `SEED_EPOCH`, chờ quyết định phase 00) · Effort: 3d
- Chốt **toàn bộ** message M2a (client, proxy, storage, log, coordinator, worker, master) trước khi golden fixture khoá.
  Không quyết định thiết kế ADR mới: dịch ADR-0016/0017 thành bảng message và kiểu, kèm các sửa của red team.
  <!-- Red Team: phase 01 mở rộng thành hợp đồng message toàn M2a, FORMAT_EPOCH tăng một lần - 2026-12-08 -->

## Requirements
- **Bảng message** (thêm vào `docs/api-stubs/m2-log-server.md` hoặc tài liệu mới `docs/m2a-messages.md`), mỗi dòng: kind,
  trường, ai gửi, lỗi có thể trả:
  - Client → proxy: `Grv` → `{gen, rv}`; `Commit{rv, txn}` → `Committed{gen, v}` | `WrongGen{gen}` | `TooOld` | `Unknown`.
    **Mọi phản hồi mang `gen`** (cả `Ack`, `Grv`, phản hồi đọc của storage) để bên nhận phát hiện sang thế hệ khác.
  - Client → storage: đọc `{rv, key}` → giá trị | `WrongGen{gen}` | `TooOld` | `FutureVersion`.
  - Proxy → log: `Append{gen, prev, v, kcv, txns}` → `Ack{gen, v}` | `Gap{end}` | `Locked{locked_gen}` | `WrongGen{gen}` |
    `Conflict` (lỗi có kiểu: `prev < end` mà khác danh tính batch). Ngữ nghĩa:
    <!-- Red Team: ngữ nghĩa Append - ack lại, Gap, Conflict; bỏ luật log restart chỉ trả lời Lock/Pull/Copy - 2026-12-08 -->
    - `v ≤ end` và đúng danh tính `(gen, prev, v)` ⇒ ack lại, **không ghi** (proxy gửi lại sau mất kết nối).
    - `prev > end` ⇒ `Gap{end}`; proxy gửi lại từ `end`. **Proxy giữ batch tới khi 3/3 ack.**
    - `prev < end` khác danh tính ⇒ `Conflict`.
    - Log restart trong một gen **vẫn nhận `Append`** theo các luật trên: an toàn dựa vào bản ghi khoá bền + kiểm chuỗi
      `prev` (đúng ADR-0017 R3), không thêm luật "restart thì câm".
  - **Đẩy KCV:**
    <!-- Red Team: KCV trễ một batch - proxy đẩy KCV bằng batch rỗng - 2026-12-08 -->
    batch `v` mang `kcv < v` nên khi cụm rảnh storage không bao giờ tới `rv` của GRV. Sau khi batch `v` đủ 3/3 ack
    mà trong Δ không có batch kế, và có `rv` đã trả `> kcv` đã gửi, proxy gửi một batch rỗng mang `kcv = v`. Δ ≪ `FUTURE_WAIT`
    (giá trị chốt ở phase 03). Batch đẩy là một `Append` thường (có `v` mới); nó không kích đẩy tiếp vì `kcv` đã gửi
    đã `≥ rv` đã trả.
  - Master/storage → log:
    - `Lock{gen, of_gen}` → `{end, suspicious}` | `Locked` | `WrongGen`. `of_gen` là `value_gen` của `CoreState` master
      đã đọc: log biết khoá **segment nào** (segment gen `of_gen`). <!-- Red Team: Lock trỏ segment bằng of_gen - 2026-12-08 -->
    - `Pull{gen, from}` → batch `≤` mức giao được (xem phase 02), hoặc `NotYet` khi segment gen mới chưa nhận `Append` đầu.
    - `Fetch{of_gen, from, to}` → batch: đọc trên log **đã khoá** cho nguồn chép, **không** qua giới hạn KCV của `Pull`,
      chỉ `≤ end`. <!-- Red Team: Fetch riêng cho nguồn chép - 2026-12-08 -->
    - `InitSegment{gen, prev_gen, prefix_rv}` (metadata chuỗi tiền tố); `Retire{gen}`.
    - `Copy{gen, from, chunk}` → `Ok` | khi chunk cuối: `Ok{end}`. **Mỗi chunk sync xong mới trả lời.**
      <!-- Red Team: Copy bền, chọn chunk cuối trả end thay vì thêm Seal - 2026-12-08 -->
      Chọn "chunk cuối mang `end`" (một message ít hơn `Seal`): master đòi log thay thế báo `end == RV` (sau sync) trước
      bước 6, nếu không thì tuyển lại.
  - Coordinator: `Read{g}`, `Write{g, value}`, `Peek` → `{value_gen, value}` | `Rejected{promised_gen}` | `Corrupt`.
  - Worker: `Recruit{role, gen, params}` → `{addr}`.
  - Heartbeat: `Hb{gen, step}`; proxy → master: `LogStuck{gen, log}`.
  - Lỗi có kiểu cho client: `WrongGen{gen}`, `TooOld`, `Unknown` (V5).
- **Phản ứng với `Locked`/`WrongGen` theo vai trò** (ghi vào bảng để phase 03/05a không đoán):
  <!-- Red Team: phản ứng Locked/WrongGen cho từng vai trò - 2026-12-08 -->
  - Proxy gen cũ: dừng nhận commit, trả `Unknown` cho client đang chờ, thoát.
  - Storage: `peek` để tìm địa chỉ log gen mới; **chỉ chuyển gen khi log gen mới chịu giao** (phase 02), không đổi chỉ vì `peek`.
  - `RpcClient` (client/proxy ↔ proxy/log): thay đích khi `CoreState` đổi.
- **`CoreState`**: `{gen, rv, logs: [Addr;3], master, proxy, resolver, storage, domains: cây (ADR-0014)}`. Storage nằm
  trong `CoreState` để client và storage tìm nhau qua `peek`; master giữ storage cũ nếu còn sống, chỉ tuyển mới khi nó chết.
- **Epoch:**
  <!-- Red Team: FORMAT_EPOCH tăng 1→2 một lần, pin trung gian là nháp, phase 07 khoá, liệt kê golden.rs - 2026-12-08 -->
  `FORMAT_EPOCH` 1 → 2 **một lần duy nhất** (sinh lại toàn bộ 24 golden pin). Pin sinh ở phase 02–06 là nháp, sinh lại tự do
  trong khi `FORMAT_EPOCH` = 2 chưa khoá; phase 07 khoá. `SEED_EPOCH` theo quyết định phase 00. Cập nhật
  `crates/vanta-rt/tests/golden.rs` (assert `SEED_EPOCH`, dòng 19) mỗi lần `SEED_EPOCH` đổi.
- **Catalog dự kiến** (gài và đo ở phase ghi trong ngoặc). Cột "lớp phòng thủ che" = lớp nào của bản đúng làm bug
  khó lộ, để biết cần lịch chaos nào:
  <!-- Red Team: thêm cột lớp phòng thủ, gộp D4+D15, bỏ C2, D9 một lệch, D3/D8/D10 chốt, thêm bug trùng/retire - 2026-12-08 -->

| Bug | Lệch khỏi bản đúng | Điều kiện lộ | Lớp phòng thủ che | Phase |
|---|---|---|---|---|
| LB4, LB5, LB11 | như B4/B5/B11 của M0, trên log server | crash process + mất đuôi / sync lỗi / write mồ côi | không (đơn lớp) | 02 |
| K8 (M1) | retry sau reply mất, nay ở log server (kiểm lại `Append` ack lại, không ghi) | rớt kết nối khiến reply không về | `Append v ≤ end` ack lại | 02 |
| D4 | **gộp:** bỏ cả hai lớp (`Lock` không qua writer VÀ chỉ kiểm gen lúc nhận, không ngay trước ack). Hai lệch đơn che nhau (một lệch bị lớp kia chặn) nên chỉ mutant kép mới lộ | khoá giữa lúc append đang bay / giữa nhận và ack | `Lock` qua writer; kiểm gen trước ack | 02 |
| D17 | ghi lại batch trùng (`Append v ≤ end` bị ghi thêm thay vì ack lại) | proxy gửi lại sau mất kết nối | `Append` ack lại không ghi | 02 |
| D18 | `Retire` xoá segment đang là tiền tố của segment `CoreState` trỏ tới | recovery chồng g → g+1 → g+2 rồi retire | luật Retire bắc cầu | 02 |
| D1 | `write(g)` nhận khi `g > promised_gen` sai chiều / không nâng `promised_gen` | ứng viên đua + zombie write | đa số 2/3 | 04 |
| D2 | coordinator hỏng reset về rỗng | bit flip / xé cả hai slot | `Corrupt` khi hai slot hỏng | 04 |
| D3 | register ghi một slot tại chỗ. **Oracle:** số coordinator vào `Corrupt` mà harness đếm được ≤ số đĩa hỏng thật (một fault đĩa chỉ hỏng được một slot ⇒ `Corrupt` sau một xé là vi phạm). Chọn oracle, không chọn định nghĩa lại "không kiểm incarnation liền trước": cái sau khó lộ vì cần hai fault trùng slot | torn write lúc ghi register | hai slot luân phiên | 04 |
| D5 | bản ghi khoá không bền (giờ lộ được vì log restart vẫn nhận `Append`) | log restart sau khi bị khoá | kiểm chuỗi `prev` che một phần | 05b |
| D6 | log giao storage cả phần `> KCV` | recovery bỏ đuôi đã tới storage | không | 05b |
| D7 | cắt log tại chỗ về `RV` / dùng lại segment gen cũ | master zombie, write mồ côi | segment theo gen | 05b |
| D8 | `RV` tính cả log nghi ngờ. Cần bit flip vào bản ghi đã ack ⇒ **lịch tường minh** (crash máy lên log, giữ ≥ 1 log không nghi ngờ). Tiêu chí bắt: mất commit đã ack (safety) | bit flip trong segment đã ack | cờ nghi ngờ; ≥ 1 log không nghi ngờ | 05b |
| D9 | `RV = max(end)` thay `min` (một lệch duy nhất) | log lệch đuôi | `min` + `end ≥ RV` | 05b |
| D10 | proxy gen mới nhận commit trước khi `write(g+1)` xong. **Lịch tường minh:** `write` tới đúng 1 coordinator + `peek` trúng nó | master chết giữa recovery | đa số register | 05b |
| D11 | resolver mới không trả `too_old` khi `rv < RV` | txn có `rv` cũ qua recovery | không | 05b |
| D12 | GRV trả `committed_version` không qua batch append | thế hệ mới commit khi proxy cũ còn sống | R4 | 05b |
| D13 | proxy ack khi 2/3 | log chậm bị khoá, recovery chọn nó | không | 05b |
| D14 | chép lịch sử bỏ sót batch cuối | thay log | kiểm `end == RV` sau `Copy` | 05b |
| D16 | ứng viên không lùi | nhiều ứng viên cùng hết timeout (liveness) | không | 06a |

  Đã gỡ khỏi catalog: **D15** (gộp vào D4); **C2** (thành dòng ablation của D8 dưới mất AZ ở phase 06b: không phải bug
  riêng). Catalog M1: K8 chuyển vào log server (phase 02); C1 định nghĩa lại điều kiện lộ dưới R4 (phase 03: GRV qua
  append thay đổi đường partition); K5 (`append` lần đầu lỗi) kiểm lại ngữ nghĩa với 3/3 (phase 03).

## Success Criteria
- Bảng message toàn M2a, `CoreState`, bảng phản ứng `Locked`/`WrongGen`, catalog dự kiến đã commit.
- Quyết định epoch ghi trong `plan.md`.

## KHÔNG làm
- Viết codec (phase 02/03 viết, kèm golden nháp).
- Thêm trường dự trữ cho M2b (đã bác ở red team).
- Thêm `Seal` (chọn chunk cuối mang `end`).
