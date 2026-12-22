# 0018 — Engine: format page, COW, durable point

- Trạng thái: Accepted
- Ngày: 2026-12-22

## Bối cảnh
Storage của M2a giữ MVCC trong RAM và dựng lại từ log version 0 mỗi lần restart, nên RAM và thời gian restart tăng theo toàn bộ lịch sử. ADR-0008 chọn B+tree tự viết nhưng giữ cả MVCC lưu bền lẫn snapshot chỉ đọc kéo dài. Hiện chưa có người dùng của snapshot dài: backfill F1 (M4) chạy theo khúc bằng transaction mới, backup (M5) dùng range snapshot cộng log. Đồng thời engine là nguồn rủi ro mất dữ liệu số một, nên format phải chốt trước khi có golden fixture: thêm trường vào header page sau đó phải sinh lại fixture. Nguồn: `plans/reports/brainstorm-261222-m3-storage-phan-phoi.md` mục 2, 4, 7, 14; red team trong `plans/261222-m3a-engine-ben/plan.md`.

## Quyết định
Engine là một B+tree COW **một version** trên một file `Disk` (crate `vanta-btree`). Cửa sổ MVCC `(D, applied]` nằm trong RAM của storage; đĩa chỉ giữ trạng thái tại `D ≤ applied − WINDOW`. Engine không biết version: nó lưu `key → value` và một số `u64` mờ `D`.

**E-1 Page.** 4096 B, little-endian. Header: `magic u32`, `kind u8` (meta / branch / leaf / overflow), `page_epoch u16`, `page_no u64`, `write_gen u64`, `crc32c u32`. CRC phủ cả page, trường crc tính là 0. `page_epoch` là hằng riêng của `vanta-btree` (`PAGE_EPOCH = 1`), không lấy `vanta_io::FORMAT_EPOCH`: đổi message không làm vỡ fixture page và ngược lại.

**E-2 Meta.** Page 0 và 1, ghi luân phiên theo `seq % 2`. Nội dung: `root`, `root_write_gen`, `D: u64` (số mờ với engine), `seq`, `page_count`. `write_gen` của page là `seq` của commit tạo ra nó (bền trong meta).

**E-3 Con trỏ.** Con trỏ con ở branch là `(page_no, write_gen)`. Đọc con mà `page_no` hoặc `write_gen` không khớp, crc sai, `kind` sai, hoặc `read` trả EIO thì trả `Corrupt(page)`; không đoán, không retry trên cùng page. `page_no` bắt misdirected write (page rơi sai chỗ vẫn có crc đúng); `write_gen` ở cha bắt lost write (chỗ đáng lẽ được ghi vẫn giữ page cũ, tự nhất quán).

**E-4 Quiesce lúc `open`.** `open` chờ `ZOMBIE_MAX` (`disk-contract.md`, mục "Process crash và machine crash") **trước khi đọc bất kỳ byte nào** của file. Process cũ đã chết trước khi `open` chạy, nên sau khoảng chờ này mọi write zombie của nó đã đáp xuống; đi cây và chọn meta thấy đĩa đã ổn định, và không write cũ nào còn đè được page hay meta của incarnation mới. Cùng cơ chế với `ZOMBIE_QUIESCE` của coordinator M2a (`crates/vanta-kv/src/coord.rs:30-33`, hằng `:60`, dùng ở `:252`); một cơ chế phủ cả page lẫn meta. Trần sim là `zombie_delay_max` (`crates/vanta-rt/src/simtypes.rs:56-59`), được ghi thành điều khoản hợp đồng ở `disk-contract.md`.

**E-5 Chọn meta lúc `open`.** Đọc cả hai slot. Slot hợp lệ khi crc, `kind`, `page_no` (0 hoặc 1) đều khớp. Chọn slot hợp lệ có `seq` lớn hơn rồi kiểm root của nó. Root `Corrupt` thì lùi sang slot còn lại nếu slot đó hợp lệ và root của nó đọc được. Cả hai slot hỏng, hoặc cả hai root hỏng, thì `open` trả `Corrupt{page: 0}`, không tạo file rỗng ngầm; người gọi quyết (storage xoá file và dựng lại). `D` lùi khi lùi meta là hợp lệ (xem "Xét lại khi M3b").

**E-5b Làm rõ khi hiện thực (phase 02).**
- Hai slot meta đều toàn byte 0 nghĩa là file chưa từng commit (tạo dở, crash trước lần sync đầu): `open` khởi tạo cây rỗng (page 2 là leaf rỗng, meta seq 0). Slot hỏng không toàn 0 thì vẫn là `Corrupt`.
- Meta khởi động: sau khi chọn meta và dựng `free`, `open` ghi lại một meta mới với `seq = max(seq đã thấy ở cả hai slot, seq đã chọn) + 1` (cộng thêm 2 khi phải lùi hoặc có slot hỏng), cùng root/`D`, rồi `sync`. Lý do: commit chết giữa chừng đã ghi page dở dang mang `write_gen = seq` của nó; nếu commit kế tiếp dùng lại đúng `seq` đó thì page dở dang lọt qua kiểm E-3 (lost write cùng `write_gen`). Đẩy `seq` qua mọi giá trị đã từng xuất hiện đóng lỗ này.
- Slot đích của meta khởi động đảo chẵn lẻ nếu `seq%2` trùng slot đang giữ meta được chọn, để không bao giờ ghi đè bản hợp lệ duy nhất.

**E-5c `seq` đã đốt.** Commit hỏng (NoSpace, lỗi write) hoặc bị huỷ sau khi đã phát write để lại page dở dang mang `write_gen = seq` của nó. Commit kế trong cùng process không được dùng lại `seq` đó: nếu write của nó tới page trùng số bị lost write, page dở dang cùng `write_gen` lọt qua kiểm E-3. Engine nhớ `seq` lớn nhất đã phát write và chọn `seq` kế cùng chẵn lẻ (slot meta) nhưng lớn hơn nó. Đi cây có trần `MAX_DEPTH` (32 tầng): vòng con trỏ cho `Corrupt`, không đệ quy vô hạn.

**E-6 Thứ tự commit.** Mọi write COW hoàn tất, `sync`, ghi meta, `sync`, rồi mới nhả page cũ. Chờ N write: `spawn` mỗi write kèm `oneshot`, commit chờ tất cả; không thêm `join_all` vào runtime (hai người dùng chưa tồn tại). `sync` lỗi thì `crash_self` (`disk-contract.md`), không retry. `NoSpace` giữa commit thì **chờ mọi write đã phát của commit đó trả về** rồi mới đưa page vừa cấp về tập trống (write chưa về có thể vẫn đáp xuống page đó).

**E-7 Dùng lại page.** Page cũ chỉ được dùng lại khi đủ hai điều kiện: meta mới đã bền, và không còn vé đọc nào giữ root cũ.

**E-8 Trang trống.** Không có free-list bền. Lúc `open` đi cây từ root để đánh dấu page sống, gồm cả chuỗi overflow; mọi page `< page_count` không sống là trống. Lần đi cây này cũng là một lần kiểm toàn bộ page sống.

**E-9 Overflow và trần.** Value > `INLINE_MAX` (chốt ở phase 03, khoảng 1/4 page) nằm ở chuỗi page overflow. `MAX_KEY` 1 KiB, `MAX_VALUE` 128 KiB.

**E-10 Bề mặt Rust.** Mọi phương thức nhận `&self`; trạng thái nằm trong `Rc<Inner>` với `Cell`/`RefCell`, không giữ `borrow_mut` qua `await`. Một commit chạy tại một thời điểm (người gọi bảo đảm, engine assert). Vé đọc là guard có `Drop`, nên future bị huỷ giữa chừng vẫn trả vé.

**E-11 Mô hình phiên bản.** Cửa sổ `(D, applied]` ở RAM của storage, đĩa giữ một version tại `D ≤ applied − WINDOW`. Không có snapshot chỉ đọc kéo dài. Đọc ở `rv < D` trả `TooOld`. ADR-0008 được thay ở điểm "MVCC lưu bền và snapshot": xem Đính chính ở ADR-0008.

## Trade-off
- Giá phải trả:
  - Mỗi `open` tốn thêm `ZOMBIE_MAX` sim-time; đúng đắn dựa vào giả định trần trễ zombie trên backend thật.
  - `open` đi cây nên restart O(số page sống); không merge page khi xoá nên số page tăng theo lịch sử xoá.
  - Không có đọc ở `rv < D`; mỗi storage giữ cửa sổ mutation (`WINDOW`) trong RAM.
  - Không có prefix compression: chỗ chứa lớn hơn.
  - Value tối đa 128 KiB, key tối đa 1 KiB; vượt là lỗi lập trình ở client, chưa có lỗi có kiểu.
- Xét lại khi:
  - Backend thật cho thấy write mồ côi đáp xuống muộn hơn `ZOMBIE_MAX` (kiểm ở phase 05 của M3a).
  - Thời gian `open` (đo ở phase 03) vượt ngân sách phục hồi.
  - Có người dùng thật của snapshot dài, hoặc RAM của cửa sổ là nút thắt.
  - Đo được page fill < 50% (prefix compression, merge page): dự kiến khi M4 đưa tiền tố tenant vào key.

## Xét lại khi M3b
- **Lost write của meta làm `D` lùi.** Meta ở slot mới hơn bị lost write thì `open` chọn slot cũ, `D` nhỏ đi. Ở M3a vô hại: storage kéo lại log từ `D` cũ và log còn đủ lịch sử. Ở M3b log bị cắt theo `min D`; nếu cắt qua `D` cũ thì replica đó mất dữ liệu. M3b phải chặn (ADR-0019: dựa vào replica khác, hoặc storage chỉ báo `D` sau khi đọc lại meta). Đây là nợ 2 của plan M3a, nằm ngoài code M3a vì log chưa cắt.
- **Prefix compression:** đổi format page nên tăng `PAGE_EPOCH` và sinh lại fixture; làm khi có số đo page fill (M4).
- **Scrub:** scrub cục bộ chỉ có nghĩa từ khi log được cắt (M3b); so chéo replica lùi M5.

## Phương án đã loại
- **Nonce `inc` trong `write_gen`:** vẫn cần quiesce cho meta, nên thành hai cơ chế cho một việc.
- **Nonce chỉ cho page, meta zombie là nợ:** `D` lùi, thành mất dữ liệu ở M3b.
- **MVCC lưu bền trên đĩa, snapshot chỉ đọc kéo dài:** chưa có người dùng; tốn GC version và format phức tạp hơn.
- **Free-list bền:** thêm một format có thể hỏng; đi cây lúc `open` thay thế và đồng thời là một lần kiểm.
- **`page_epoch` lấy từ `FORMAT_EPOCH`:** gắn fixture page với epoch message toàn cục.
- **Ghi tại chỗ:** một page bị xé ở ranh giới 512B mất cả nội dung cũ, log từ `D` không dựng lại được; COW là cách duy nhất để commit nguyên tử khi không có WAL.
