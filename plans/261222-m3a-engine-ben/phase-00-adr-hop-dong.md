# Phase 00 — ADR-0018, sửa ADR-0012/0008, hợp đồng đĩa, catalog dự kiến

## Context
Report mục 2, 4, 7, 14, 16. `docs/adr/0008-versioned-btree-thay-rocksdb.md`, `0012-gia-dinh-phan-cung-luu-tru.md`,
`docs/disk-contract.md`, `docs/fault-model.md`, `docs/roadmap.md`, `docs/api-stubs/m3-btree-pager.md`,
`crates/vanta-kv/src/coord.rs:30-33,252` (tiền lệ `ZOMBIE_QUIESCE` của M2a), `crates/vanta-kv/src/log/writer.rs:192`
(incarnation trong tên segment).

## Overview
- Ưu tiên P1 · Pending · 3d · chỉ sửa tài liệu.
- Chốt mọi format và hợp đồng trước khi viết code, để phase 01–04 không phải tự quyết. Golden fixture của phase 02 khoá
  format, nên mọi trường của header page và meta phải đúng ngay từ đây.

## Cổng chặn
Nếu không làm phase này: phase 01 và phase 02 cùng phải quyết ngữ nghĩa EIO và ENOSPC của `read`/`write`, và hai bên có
thể quyết khác nhau. Red team cũng cho thấy hai lỗ hổng format (zombie write sau restart, meta hỏng) chỉ sửa rẻ khi chưa có
golden. Phase này ghi lại những gì report đã chốt, cộng các sửa của red team, không thiết kế thêm.

## Việc cần làm
1. **ADR-0018 "Engine: format page, COW, durable point"** (theo `0000-template.md`):
   - Page 4096 B. Header little-endian gồm `magic u32`, `kind u8` (meta / branch / leaf / overflow), `page_epoch u16`,
     `page_no u64`, `write_gen u64`, `crc32c u32`. CRC phủ cả page, trường crc tính là 0.
     <!-- Red Team: epoch page tách khỏi FORMAT_EPOCH - 2026-12-22 -->
     `page_epoch` là hằng riêng của `vanta-btree` (`PAGE_EPOCH = 1`), không lấy `vanta_io::FORMAT_EPOCH`. Nhờ vậy đổi
     message không làm vỡ fixture page và ngược lại.
   - <!-- Red Team: zombie write trùng write_gen - 2026-12-22 --> <!-- Updated: Validation Session 1 - quiesce lúc open thay nonce -->
     **Quiesce lúc `open`.** `open` chờ `ZOMBIE_MAX` (hợp đồng đĩa, mục 3) **trước khi đọc bất kỳ byte nào** của file.
     Process cũ đã chết trước khi `open` chạy, nên sau khoảng chờ này mọi write zombie của nó đã đáp xuống. Đi cây và chọn
     meta lúc đó thấy đĩa đã ổn định, và không write cũ nào còn có thể đè page hay meta của incarnation mới. `write_gen`
     của page là `seq` của commit (bền trong meta). Lý do: M2a đã gặp đúng lớp lỗi này ở coordinator và đã giải bằng cùng
     cơ chế (`ZOMBIE_QUIESCE`, `coord.rs:30-33`); một cơ chế phủ cả page lẫn meta. Giá: mỗi lần `open` tốn thêm
     `ZOMBIE_MAX` sim-time. Sim đã có trần (`zombie_delay_max`, `simtypes.rs:56-59`) nhưng `disk-contract.md:70-73`
     chưa ghi thành điều khoản; mục 3 dưới đây ghi nó vào hợp đồng.
     Phương án đã loại: nonce `inc` trong `write_gen` (vẫn cần quiesce cho meta, thành hai cơ chế cho một việc); nonce chỉ
     cho page, meta zombie là nợ (`D` lùi, thành mất dữ liệu ở M3b).
   - Meta ở page 0 và 1, luân phiên theo `seq % 2`, gồm `root`, `root_write_gen`, `D: u64` (số mờ đối với engine), `seq`,
     `page_count`.
   - <!-- Red Team: meta fallback và D lùi - 2026-12-22 -->
     **Chọn meta lúc `open`:** đọc cả hai slot. Slot hợp lệ khi crc, `kind`, `page_no` (0 hoặc 1) đều khớp. Chọn slot hợp
     lệ có `seq` lớn hơn, rồi kiểm root của nó. Root `Corrupt` thì lùi sang slot còn lại nếu slot đó hợp lệ và root
     của nó đọc được. Cả hai slot hỏng, hoặc cả hai root hỏng, thì `open` trả `Corrupt{page: 0}`, không tạo file rỗng
     ngầm. Người gọi quyết (storage xoá file và dựng lại). `D` lùi khi lùi meta là hợp lệ, xem nợ 2 của plan.
   - Con trỏ con ở branch gồm `(page_no, write_gen)`. Đọc con mà `page_no` hoặc `write_gen` không khớp thì trả `Corrupt`.
   - Thứ tự commit: mọi write COW hoàn tất → `sync` → ghi meta → `sync` → mới nhả page cũ. `sync` lỗi thì `crash_self`
     (disk-contract), không retry. `NoSpace` giữa commit thì **chờ mọi write đã phát của commit đó trả về** rồi mới đưa
     page vừa cấp về tập trống.
   - Page cũ được dùng lại chỉ khi đủ hai điều kiện: meta mới đã bền, và không còn vé đọc nào giữ root cũ.
   - Trang trống: không có free-list bền. Lúc `open` đi cây từ root để đánh dấu page sống, gồm cả chuỗi overflow; mọi page
     `< page_count` không sống là trống. Thời gian `open` được đo (phase 03), xem trade-off.
   - Overflow: value > `INLINE_MAX` (chốt ở phase 03, khoảng 1/4 page) nằm ở chuỗi page overflow. `MAX_KEY` 1 KiB,
     `MAX_VALUE` 128 KiB.
   - <!-- Red Team: API borrow và vé đọc - 2026-12-22 -->
     **Bề mặt Rust:** mọi phương thức nhận `&self`; trạng thái nằm trong `Rc<Inner>` với `Cell`/`RefCell`, không giữ
     `borrow_mut` qua `await`. Một commit chạy tại một thời điểm (người gọi bảo đảm, engine assert). Vé đọc là guard có
     `Drop`, nên future bị huỷ giữa chừng vẫn trả vé.
   - Mô hình phiên bản: cửa sổ `(D, applied]` nằm trong RAM của storage, đĩa giữ một version tại `D ≤ applied − WINDOW`.
     Không có snapshot chỉ đọc kéo dài. Đọc ở `rv < D` trả `TooOld`.
   - Mục "Xét lại khi M3b": lost write của meta làm `D` lùi (nợ 2 của plan); prefix compression; scrub.
   - Sửa ADR-0008: thêm một dòng "MVCC lưu bền và snapshot: thay bằng ADR-0018".
2. **Sửa ADR-0012 mục "Ngoài mô hình":** đưa LSE, đĩa đầy và misdirected write vào trong mô hình, **chỉ cho file engine**
   (tiền tố `eng-`). Phần log/coordinator là nợ 1 và 3 của plan. Băng thông giới hạn dời sang M3b.
3. **`docs/disk-contract.md`:**
   - `read_at` có thể trả `Err(Io(EIO))` khi chạm sector hỏng; sector đó hỏng tới khi được ghi lại.
   - `write_at`/`set_len` có thể trả `Err(NoSpace)` đồng bộ khi vượt dung lượng. Write báo `NoSpace` thì không có byte nào
     của nó được coi là đã ghi.
   - Misdirected write: một write đã `sync` có thể đã đáp xuống offset khác trong cùng file. Ổ cứng không báo gì.
   - Write của incarnation đã chết đáp xuống trong vòng `ZOMBIE_MAX` kể từ khi process chết (sim: `zombie_delay_max`
     cộng trễ đuôi). Ghi rõ đây là giả định về backend thật, cùng giả định mà `ZOMBIE_QUIESCE` của coordinator đang dùng.
   - <!-- Red Team: đường dẫn phẳng - 2026-12-22 --> Nhắc lại: đĩa là thư mục phẳng, tên file engine dùng tiền tố `eng-`
     (ví dụ `eng-storage`), không dùng `/`.
4. **`docs/fault-model.md`:** thêm dòng cho LSE, misdirected, đĩa đầy (phạm vi tiền tố `eng-`). Đổi Pause từ "hoãn" sang
   "M3a phase 01b"; bằng chứng là D12 đo dưới pause.
5. **`docs/roadmap.md`:** tách M3 thành M3a/M3b/M3c, ghi cổng phân tầng, ghi snapshot dài lùi lại (report §16.2).
6. **Catalog dự kiến** (đưa vào `docs/bug-catalog.md`, mục M3a): mỗi bug ghi điều kiện lộ, lớp phòng thủ, phase gài, và
   <!-- Red Team: ước p trước khi gài - 2026-12-22 --> **p ước lượng** (cận dưới thô theo tần suất fault cần thiết).
   Bug nào có p ước < 10⁻⁴ thì phải nêu chế độ workload làm nó dày lên (phase 02).
   - E1 bỏ kiểm crc; E2 bỏ `page_no` khỏi phép kiểm (cần misdirect căn page); E3 cha không kiểm `write_gen` của con (cần
     lost write ở page được dùng lại); E4 nhả page cũ trước meta bền; E5 ghi meta trước `sync` dữ liệu; E6 nuốt lỗi I/O
     khi đọc (EIO coi là page rỗng); E7 `NoSpace` giữa commit coi là xong; E8 retry `sync` lỗi (chỉ gài nếu sim mô hình
     mất page bẩn sau `sync` lỗi, không thì bỏ khỏi catalog và ghi lý do); E9 dùng lại page khi vé đọc còn giữ root cũ;
     E10 `open` chọn meta theo slot thay vì theo `seq` (phase 02).
   - <!-- Red Team: E14 zombie - 2026-12-22 --> E14 `open` bỏ quiesce (cần process crash có zombie write rồi
     `open` lại ngay) (phase 02).
   - E11 split làm mất cell biên; E12 nhả chuỗi overflow khi value cũ còn sống ở root đã bền; E13 range scan bỏ key đầu
     của leaf kế (phase 03).
   - <!-- Red Team: S1/S3 tương đương, thêm S5/S6 - 2026-12-22 -->
     S1 đặt `D` trước khi `commit` trả `Ok` (chỉ lộ khi commit lỗi `NoSpace` rồi đọc khoảng giữa); S2 dọn RAM `≤ D'` trước
     khi commit bền; S3 restart kéo log từ `D + 1` (bỏ batch tại đúng `D`, lộ được vì `D'` luôn là version của một batch);
     S4 đọc `rv < D` lấy từ engine thay vì `TooOld`; S5 `ClearRange` chỉ che key trong RAM; S6 chụp RAM và lấy vé engine
     qua một `await` (flush chen giữa) (phase 04a).
   - Pause: bằng chứng là D12 đo dưới pause, không gài mutant P1 nhân tạo (xem phase 01b).

## Tiêu chí xong
- ADR-0018 có mục Quyết định, Trade-off, Xét lại; ADR-0008 và ADR-0012 có dòng trỏ sang.
- `scripts/check-structure.sh` vẫn xanh (link tài liệu).
- Catalog dự kiến có đủ cột theo khuôn M2a, cộng cột p ước lượng.

## KHÔNG làm
- Không viết ADR-0019/0020 (thuộc M3b/M3c).
- Không đổi code.
- Không thêm format free-list, MVCC trên đĩa hay snapshot dài vào ADR, kể cả ở dạng "tuỳ chọn".
- Không thêm nonce/incarnation vào `write_gen` (Validation Session 1: quiesce đã phủ cả page lẫn meta).
