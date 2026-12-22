# Phase 04a — Storage server trên engine

<!-- Red Team: tách phase 04 thành 04a/04b - 2026-12-22 -->

## Context
`crates/vanta-kv/src/storage.rs` (`Store` RAM, `apply` đồng bộ ở `:76`, `ClearRange` chỉ duyệt RAM ở `:83-90`,
`take_batches` ở `:236`, `get_at`, `range_at`, `wait_applied` với `FUTURE_WAIT` 50 ms ở `:129-149`, vòng `pull`, cờ
K9/C1), `crates/vanta-kv/src/{msg,client,resolver,sequencer}.rs` (`StResp`, `resolver::WINDOW` = 5 s, version batch
`max(prev+1, now_us)` ở `sequencer.rs:49`), `client.rs:176-237` (scan trộn theo chunk dựa vào `limit`),
`crates/vanta-workload/src/{kv_harness,witness}.rs` (storage crash thì dựng lại rỗng; witness mục (d) về `too_old`),
ADR-0015 V4/V5, ADR-0017 R6, ADR-0018.

## Overview
- Ưu tiên P1 · Done (cổng 3a-3 phần cluster xanh, xem `docs/bug-catalog.md` mục cổng 3a-3) · 2.5w.
- Storage giữ cửa sổ `(D, applied]` trong RAM bằng `Store` hiện có, phần `≤ D` nằm trong `vanta-btree`. Restart mở engine
  tại `D` rồi kéo log từ đó, thay cho việc dựng lại từ 0.
- Value tự mô tả và `corrupt_reached_client` nằm ở phase 04b.

## Yêu cầu
1. <!-- Red Team: ClearRange - 2026-12-22 --> **`ClearRange`.** `apply` vẫn đồng bộ. Ngoài tombstone theo key cho key
   đang có trong RAM, nó ghi một **range-tombstone** `(version, range)` vào một danh sách trong RAM.
   - Khi đọc tại `rv`, một giá trị lấy từ engine bị che nếu có range-tombstone phủ key với `version ≤ rv`, và RAM không
     có version nào của key đó trong khoảng `(version, rv]`.
   - Khi flush tới `D'`, mỗi range-tombstone có `version ≤ D'` được triển khai thành tombstone theo key bằng
     `engine.range` trên khoảng đó (tại root đã bền), gộp vào batch rồi bỏ khỏi danh sách.
   - Số key triển khai được bao bởi số key trong engine; chia thành nhiều commit nếu batch vượt một trần cố định.
   - Mutant S5: `ClearRange` chỉ che key trong RAM, tức hành vi hiện tại.
2. <!-- Red Team: chụp nguyên tử, thứ tự đọc - 2026-12-22 --> **Đọc tại `rv`**, theo thứ tự:
   (a) chờ `applied ≥ rv` như cũ (V5); (b) kiểm `rv < D` thì trả `StResp::TooOld` (biến thể mới thêm ở cuối enum);
   (c) trong **cùng một bước đồng bộ**, không có `await` xen giữa, chụp phần RAM cần dùng và lấy vé đọc engine.
   Flush không dọn RAM mà một vé cũ hơn còn cần. Thứ tự (a) trước (b) là bắt buộc, vì `D` có thể tiến trong lúc chờ
   `applied`. Mutant S6: chụp RAM, `await`, rồi mới lấy vé engine.
   - **Get:** giá trị RAM lớn nhất `≤ rv`. Không có version nào trong cửa sổ thì dùng giá trị engine, sau khi xét
     range-tombstone.
   - **Range:** trộn RAM tại `rv` (kể cả tombstone và range-tombstone) với `engine.range`. Nếu tombstone che mất dòng của
     engine làm kết quả thiếu so với `limit`, thì gọi `engine.range` tiếp từ key cuối cho tới khi đủ `limit` hoặc hết
     khoảng. Có test đơn vị cho tombstone ở biên `limit` và cho trường hợp nhiều lượt nạp.
3. **Flush:** một task, mỗi `FLUSH_EVERY` (1 s giả lập). <!-- Red Team: D' là version batch - 2026-12-22 --> `D'` là
   version batch **lớn nhất** đã áp có `version ≤ applied − WINDOW` (dùng chung hằng `WINDOW` của resolver), không phải
   chính số `applied − WINDOW`. Nhờ vậy `D'` luôn là version của một batch có thật, và S3 lộ được.
   Nếu `D' > D`: gộp giá trị cuối của mỗi key có entry trong `(D, D']`, cộng tombstone triển khai từ mục 1, rồi gọi
   `engine.commit(batch, D')`. **Sau khi** `Ok` mới đặt `D = D'` và dọn mọi entry `≤ D'` khỏi RAM mà không vé đọc nào còn
   cần.
   - Dọn là đúng vì mọi đọc hợp lệ đều có `rv ≥ D'`. Với key không còn entry nào trong `(D', rv]`, giá trị tại `rv` chính
     là giá trị engine giữ tại `D'`.
   - Bất biến `D ≤ applied − WINDOW`, nên `TooOld` của storage luôn hợp lệ theo witness (d), không phải sửa checker.
   - `Err(NoSpace)`: giữ `D`, giữ RAM, thử lại ở nhịp sau. RAM lớn lên trong khoảng đĩa đầy, có trần nhờ `disk_full_len`.
   - `Err(Corrupt)` trong lúc commit hoặc đọc: xem mục 5.
4. **Restart:** `Engine::open`, `applied = D`, kéo log từ `D` (batch có version `> D`). Cờ K9 giữ nguyên nghĩa. Lần boot đầu
   của một storage mới tạo file rỗng, `D = 0`.
5. **`Corrupt`** (cả `open` trả `Corrupt{0}`): M3a không có replica khác, nên storage ngừng phục vụ (đọc chờ, như lúc
   restart), xoá file engine, `sync_dir`, `crash_self`. Khi khởi động lại, storage mở file rỗng và kéo log từ 0. Log còn
   đủ lịch sử nên không mất gì.
6. **Client:** `TooOld` từ storage xử lý như `TooOld` từ resolver (abort, workload retry). Assert `key.len() ≤ MAX_KEY` ở
   `set`. <!-- Red Team: trần value thật - 2026-12-22 --> Trần value do `MAX_TXN_BYTES` (16 KiB, `client.rs:23,357`) đã
   chặn ở client. Chỉ preload thô (`kv_harness.rs:978`) ghi 128 KiB; nó phải ≤ `MAX_VALUE`.
7. <!-- Red Team: tên file phẳng - 2026-12-22 --> **Harness:** storage chạy trên đĩa của máy mình với file `eng-storage`;
   `disk_fault_prefix = "eng-"`. Crash storage không còn có nghĩa "rỗng": dựng lại từ `D`. Bật trong swarm cluster: fault
   đĩa của M3a và pause (phase 01b).
8. <!-- Red Team: bộ đếm độ phủ - 2026-12-22 --> **Bộ đếm độ phủ** vào report của run, đếm theo seed: số đọc do engine
   phục vụ (không có version trong RAM), số restart có `D > 0`, số crash giữa `engine.commit`, số rebuild do `Corrupt`, số
   lần thử lại do `NoSpace`, số range-tombstone đã triển khai. `buggify!` rút `FLUSH_EVERY` xuống 100–200 ms ở một phần
   seed (không đụng `WINDOW`), để các bộ đếm này không thưa.
9. **Mutant S1..S6** (cờ trong `BugFlags`, workload `kv-s1`..`kv-s6`), theo catalog ở phase 00.
10. **Đo ms/seed M3a so với M2a** trong cùng job (khuôn đo của brainstorm, branch tạm, đo xong xoá). Tỉ lệ > 2× là điểm
    dừng 3 của plan.md.
11. <!-- Red Team: một lần bump - 2026-12-22 --> Tăng `SEED_EPOCH` 19 → 20, **lần duy nhất của M3a**. Lần này gồm cả việc
    bật núm swarm của fault đĩa và pause cho `kv-*`. Sinh lại golden. `FORMAT_EPOCH` giữ 2: `TooOld` thêm ở cuối enum
    không đổi byte của message cũ (luật ở `msg.rs:17`). Thêm fixture cho message mới.

## File liên quan
- Sửa: `crates/vanta-kv/{Cargo.toml,src/storage.rs,src/msg.rs,src/msg/tests.rs,src/client.rs,src/lib.rs}`,
  `crates/vanta-workload/src/{kv_harness,lib}.rs`, nơi in report của run (chỗ in bộ đếm sẵn có của harness), golden fixture,
  `docs/m2a-messages.md` (hoặc tài liệu message tương ứng), `docs/bug-catalog.md`.
- `storage.rs` có thể vượt 1500 dòng: tách phần flush/engine sang `storage/flush.rs`.

## Tiêu chí xong (cổng 3a-3, phần cluster)
- S1..S6 mỗi bug bị bắt trong ≤ 10⁴ seed.
- 4 `kv-*` sạch ở 10⁵ seed với fault đĩa trên storage và pause.
- <!-- Red Team: thay "flush ≥ 2" - 2026-12-22 --> Trên 10⁵ seed, mỗi bộ đếm ở mục 8 khác 0 ở ít nhất 1% số seed. Bộ đếm nào
  thấp hơn thì đó là điều kiện xét lại trade-off "cửa sổ = `WINDOW`": báo lại trước khi tăng thời lượng seed.
- Catalog M1/M2a (K*, D*, C1) vẫn bị bắt.
- Tỉ lệ ms/seed M3a/M2a đã đo và ghi vào plan.md.

## Rủi ro
- **Thứ tự `D` và dọn RAM** là chỗ mất dữ liệu kiểu S1/S2: đặt `D` hoặc dọn RAM trước khi `commit` trả `Ok` thì một crash
  giữa chừng làm đọc thiếu. S1 cần `NoSpace` mới lộ, nên bộ đếm `NoSpace` ở mục 8 phải khác 0.
- **Triển khai range-tombstone** đọc engine trong task flush. Nếu nó chạy qua `await` mà RAM đổi giữa chừng thì batch sai.
  Triển khai dựa trên root đã bền và range-tombstone đã ≤ `D'`, cả hai không đổi trong lúc flush.
- **Witness (d):** nếu thấy `TooOld` của storage bị coi là vi phạm thì bất biến `D ≤ applied − WINDOW` đã gãy. Sửa storage,
  không nới witness.

## KHÔNG làm
- Value tự mô tả, `corrupt_reached_client` (phase 04b).
- Fetch từ peer, team replica, báo `D` cho log, cắt log (M3b).
- Buggify thu nhỏ cửa sổ dưới `WINDOW` (sẽ phá witness (d)); chỉ rút `FLUSH_EVERY`.
- `apply` thành async (đã cân nhắc: phải đổi mọi call-site đồng bộ của `take_batches`, và mở cửa cho đọc chen giữa `apply`).
- Đường sửa từng page; scrub.
- Tăng `FORMAT_EPOCH`.
