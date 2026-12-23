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

**E-4 Quiesce lúc `open`.** `open` chờ `ZOMBIE_MAX` (`disk-contract.md`, mục "Process crash và machine crash") **trước khi đọc bất kỳ byte nào** của file. Process cũ đã chết trước khi `open` chạy, nên sau khoảng chờ này mọi write zombie của nó đã đáp xuống; đi cây và chọn meta thấy đĩa đã ổn định, và không write cũ nào còn đè được page hay meta của incarnation mới. Cùng cơ chế với `ZOMBIE_QUIESCE` của coordinator M2a (`crates/vanta-kv/src/coord.rs:30-33`, hằng `:60`, dùng ở `:252`); một cơ chế phủ cả page lẫn meta. Trần sim là `ZOMBIE_LANDING_MAX` (`crates/vanta-rt/src/simtypes.rs`), được ghi thành điều khoản hợp đồng ở `disk-contract.md`. Nó phủ hai loại I/O mồ côi: write (trễ đuôi 128x cộng `zombie_delay_max`) và `sync` (trễ đuôi 128x của `sync`, lớn hơn). `sync` mồ côi đáng kể vì nó lỗi muộn thì `discard` luôn write mà `open` mới đã đọc thấy (meta của commit đang dở), làm `D` đã báo biến mất; trần chỉ theo write thì `sync` mồ côi gặp đuôi 128x vẫn hoàn tất sau quiesce.

**E-5 Chọn meta lúc `open`.** Đọc cả hai slot. Slot hợp lệ khi crc, `kind`, `page_no` (0 hoặc 1) đều khớp. Chọn slot hợp lệ có `seq` lớn hơn rồi kiểm root của nó. Root `Corrupt` thì lùi sang slot còn lại nếu slot đó hợp lệ và root của nó đọc được. Chỉ root mới lùi: page con hỏng (crc, `page_no`, `write_gen`, EIO) lúc đi cây của `open` trả `Corrupt{page}` của page đó, KHÔNG lùi sang meta còn lại (meta cũ có thể đã bị COW dùng lại, và lùi âm thầm che hỏng hóc). Cả hai slot hỏng, hoặc cả hai root hỏng, thì `open` trả `Corrupt{page: 0}`, không tạo file rỗng ngầm; người gọi quyết (storage xoá file và dựng lại). `D` lùi khi lùi meta là hợp lệ (xem "Xét lại khi M3b").

**E-5b Làm rõ khi hiện thực (phase 02).**
- Hai slot meta đều toàn byte 0 nghĩa là file chưa từng commit (tạo dở, crash trước lần sync đầu): `open` khởi tạo cây rỗng (page 2 là leaf rỗng, meta seq 0). Slot hỏng không toàn 0 thì vẫn là `Corrupt`.
- `open` không ghi meta (ngoài tạo file mới). Meta đang dùng là bản được chọn; commit kế đi vào slot đối diện (xem E-5c). `open` `sync` file trước khi trả: meta được chọn có thể mới chỉ nhìn thấy (write của incarnation trước chưa sync, process crash không làm mất nó), mà `durable_point()` báo `D` của nó; không `sync` thì crash máy sau đó làm `D` lùi dù engine đã báo.
- `D` không định danh nội dung. Sau khi `open` lùi (từ `D` xuống `D−1`), người gọi phát lại commit với cùng `D` mà nội dung khác, rồi crash trước khi commit đó bền, thì `open` sau có thể thấy lại **lần phát cũ** của `D`: meta cũ vẫn hợp lệ, root vốn hỏng có thể đọc được lại (page xé giữ nguyên sector cũ, crc vẫn đúng). Không trộn được hai lần phát: page của lần cũ bị lần mới đè trọn mang `write_gen` khác thì kiểm E-3 trả `Corrupt`. Người gọi phải chấp nhận bất kỳ lần phát nào của `D` chưa được báo bền. Storage (phase 04a) không chạm trường hợp này vì nội dung tại `D` do log quyết, phát lại cho cùng nội dung. Bắt bởi seed 463775 ở cổng 3a-2, oracle `btree-engine` đã sửa theo quy tắc này.

**E-5c Sàn `seq`.** Commit chết giữa chừng (crash), hỏng (NoSpace, lỗi write) hoặc bị huỷ sau khi đã phát write để lại page dở dang mang `write_gen = seq` của nó, ở chỗ chưa thuộc cây nào, kể cả ngoài `page_count`. Commit kế không được dùng lại `seq` đó: nếu write của nó tới page trùng số bị lost write, page dở dang cùng `write_gen` lọt qua kiểm E-3. Meta không nhớ được `seq` này (nó chỉ nhớ commit đã xong; crash trước meta, hoặc meta lùi, làm mất), nên:
- Sau quiesce, `open` đọc header mọi page trong `[2, file_len / PAGE)` (kể cả ngoài `page_count`), lấy `max_wgen` trên các page có crc hợp lệ (mọi `kind`, mọi `page_no`: page lạc chỗ vẫn mang `wgen` thật). Sàn `seq` = `max(seq meta hợp lệ, max_wgen)`.
- Commit chọn `seq` nhỏ nhất lớn hơn sàn và khác chẵn lẻ với `seq` của meta đang dùng (slot đối diện, không đè bản hợp lệ duy nhất). Trong một incarnation, sàn nâng lên `seq` của mỗi commit đã phát write (kể cả commit hỏng).
- Page EIO hoặc hỏng crc bị bỏ qua. Nếu sau này nó được cấp lại mà write bị lost, đọc lại vẫn EIO/hỏng crc (LSE, xé, bit rot chỉ mất khi page được ghi đè trọn), tức `Corrupt`, không lọt. Page crc hợp lệ nhìn thấy lúc `open` đều có mặt trong `max_wgen`; phiên bản cũ hơn của cùng chỗ mà crash máy có thể làm lộ lại luôn có `wgen` không lớn hơn phiên bản đang nhìn thấy (seq tăng đơn điệu qua mọi incarnation theo quy nạp).
Bản đầu của ADR này ghi một meta khởi động với `seq` đẩy lên (cộng 2 khi lùi) để đoán `seq` đã mất; quét page đọc thẳng nó nên meta khởi động bỏ.

Đi cây có trần `MAX_DEPTH` (32 tầng): vòng con trỏ cho `Corrupt`, không đệ quy vô hạn.

**E-6 Thứ tự commit.** Mọi write COW hoàn tất, `sync`, ghi meta, `sync`, rồi mới nhả page cũ. Chờ N write: `spawn` mỗi write kèm `oneshot`, commit chờ tất cả; không thêm `join_all` vào runtime (hai người dùng chưa tồn tại). `sync` lỗi thì `crash_self` (`disk-contract.md`), không retry. `NoSpace` giữa commit thì **chờ mọi write đã phát của commit đó trả về** rồi mới đưa page vừa cấp về tập trống (write chưa về có thể vẫn đáp xuống page đó).

**E-7 Dùng lại page.** Page cũ chỉ được dùng lại khi đủ hai điều kiện: meta mới đã bền, và không còn vé đọc nào giữ root cũ.

**E-8 Trang trống.** Không có free-list bền. Lúc `open` đi cây từ root để đánh dấu page sống, gồm cả chuỗi overflow; mọi page `< page_count` không sống là trống. Lần đi cây này cũng là một lần kiểm toàn bộ page sống.

**E-9 Overflow và trần.** Value > `INLINE_MAX` = **320 B** nằm ở chuỗi page overflow. `MAX_KEY` 1 KiB, `MAX_VALUE` 128 KiB (33 page: mỗi page chứa `OVF_CAP` = 4051 B).
- Cell leaf inline giữ nguyên byte (`klen u16, vlen u32, key, value`). Cell overflow dùng bit 31 của `vlen` làm cờ (`vlen` inline không bao giờ có bit này nên fixture cũ không đổi): `vlen = len | 1<<31`, rồi key, rồi `page_no u64, write_gen u64` của page đầu chuỗi (16 B thay cho value). Không đổi `PAGE_EPOCH`.
- Page `kind = overflow`: header chuẩn (E-1), body `next_no u64, next_write_gen u64, len u16, data[len]`; `next_no = 0` là page cuối (page 0 là meta, không bao giờ là đích). Mỗi page được kiểm như page cây (E-3: crc, `kind`, `page_no`, `write_gen`), tổng `len` phải đúng bằng `vlen` của cell và chuỗi phải kết thúc đúng lúc đủ byte; sai thì `Corrupt{page}` của page đó. Page overflow không vào cache page.
- `write_gen` của cả chuỗi là `seq` của commit tạo nó. COW chép cả chuỗi khi value đổi; value không đổi (cell được mang sang leaf mới do key lân cận sửa, hoặc do split) thì leaf mới trỏ lại chuỗi cũ. Chuỗi chỉ được nhả khi value bị đè hoặc xoá, và nhả theo E-7 (meta mới bền và hết vé của root cũ), không sớm hơn. Để nhả phải đọc chuỗi cũ (leaf chỉ giữ page đầu) nên đè/xoá một value 128 KiB tốn 33 lần đọc page. `open` đi chuỗi của mọi cell overflow để đánh dấu sống (E-8).
- `INLINE_MAX` chọn sao cho ba cell tệ nhất (key `MAX_KEY` và value `INLINE_MAX`: 3 x 1352 = 4056 B) vẫn vừa một leaf (4067 B), nên split luôn chia được. Bốn cell key tối đa không bao giờ vừa một page 4 KiB (4 x 1032 > 4067, dù value rỗng), nên "ít nhất 4" của kế hoạch phase 03 không đạt được với `MAX_KEY` 1 KiB; ba là mức cao nhất bảo đảm được. Branch tương tự: 3 khoá tối đa mỗi page.

**E-12 Xoá và range.** `commit` nhận `None` để xoá. Leaf rỗng gỡ khỏi cha (cùng một khoá phân cách), branch còn một con thu về con đó (kể cả root; xoá hết thì root là một leaf rỗng). Không merge hay chia lại page thiếu, nên cây có thể lệch tầng; mọi đường đi (get, range, commit, `open`) theo `kind` của page, không giả định độ sâu đều, trần `MAX_DEPTH` chỉ chặn vòng. `range(r, limit)` đọc ở một root đã bền, giữ vé suốt lượt scan (vé có `Drop`, nên E-7 giữ page của root đó suốt lượt scan kể cả khi `commit` chạy chồng), không có con trỏ anh em: xong một leaf thì quay lại cha chọn con kế (cha còn trong RAM của lượt scan). Kết quả dồn vào một `Vec` (không streaming).

**E-10 Bề mặt Rust.** Mọi phương thức nhận `&self`; trạng thái nằm trong `Rc<Inner>` với `Cell`/`RefCell`, không giữ `borrow_mut` qua `await`. Một commit chạy tại một thời điểm (người gọi bảo đảm, engine assert). Vé đọc là guard có `Drop`, nên future bị huỷ giữa chừng vẫn trả vé.

**E-11 Mô hình phiên bản.** Cửa sổ `(D, applied]` ở RAM của storage, đĩa giữ một version tại `D ≤ applied − WINDOW`. Không có snapshot chỉ đọc kéo dài. Đọc ở `rv < D` trả `TooOld`. ADR-0008 được thay ở điểm "MVCC lưu bền và snapshot": xem Đính chính ở ADR-0008.

## Đính chính (hiện thực M3a)
- **Chụp RAM + engine không ghim vé tường minh.** Storage kiểm `durable_point()` và gọi `Engine::get`/`range` trong cùng một
  bước đồng bộ; hai hàm này lấy vé đọc lúc **gọi** (trả `impl Future` sau khi đã lấy vé), nên root được đọc chắc chắn là root
  bền lúc kiểm. `range` của storage làm lại khi `durable_point()` đổi sau lượt đọc. Hợp đồng nằm trong kiểu, không trong comment.
- **Flush lớn chỉ tách commit ở ranh giới version** (`DEPLOY_CAP`), không theo số key: một commit dở nhãn `D'` không phải trạng
  thái của log tại `D'`, trái E-5b. Một range-tombstone phủ rất nhiều key vẫn thành một commit lớn (trade-off, xét lại khi cần
  xoá range > ~10^6 key: xoá theo range trong engine).

## Trade-off
- Giá phải trả:
  - Mỗi `open` tốn thêm `ZOMBIE_MAX` sim-time; đúng đắn dựa vào giả định trần trễ zombie trên backend thật.
  - `open` đi cây (O(số page sống)) và đọc header mọi page trong file để đặt sàn `seq` (E-5c), nên restart O(số page trong file), kể cả page trống chưa dùng lại; file chỉ thu khi cắt thủ công; không merge page khi xoá nên số page tăng theo lịch sử xoá.
  - `open` không ghi meta khởi động nên từ `open` tới commit đầu tiên chỉ có một bản meta hợp lệ: hỏng nó (bit rot, LSE) trong khoảng đó là `Corrupt{0}` và dựng lại, thay vì lùi về bản sao.
  - Không có đọc ở `rv < D`; mỗi storage giữ cửa sổ mutation (`WINDOW`) trong RAM.
  - Không có prefix compression: chỗ chứa lớn hơn.
  - Value tối đa 128 KiB, key tối đa 1 KiB; vượt là lỗi lập trình ở client, chưa có lỗi có kiểu.
  - Không merge page khi xoá: page thiếu nằm lại, cây có thể lệch tầng.
  - Đè hoặc xoá value overflow đọc cả chuỗi cũ để biết page nào nhả (tới 33 lần đọc); đọc value overflow không qua cache.
  - Commit chạm leaf có value overflow cũ bị hỏng trả `Corrupt`, vì phải đọc chuỗi cũ để biết page cần nhả: khoá đó không sửa được bằng cách ghi đè.
  - `open` fail-stop khi bất kỳ page sống nào hỏng, kể cả page overflow (đi cây đọc cả chuỗi): một page hỏng là cả engine không mở được.
  - `INLINE_MAX` 320 B thấp so với 1/4 page: value 321 B..1 KiB cũng tốn một page overflow riêng (4 KiB) và một lần đọc thêm.
- Xét lại khi:
  - Backend thật cho thấy write mồ côi đáp xuống muộn hơn `ZOMBIE_MAX` (kiểm ở phase 05 của M3a).
  - Thời gian `open` (đo ở phase 03) vượt ngân sách phục hồi.
  - Có người dùng thật của snapshot dài, hoặc RAM của cửa sổ là nút thắt.
  - Cần sửa khoá hỏng bằng ghi đè (cách khác: lưu số page của chuỗi ở cell để không phải đọc chuỗi cũ).
  - Có đường sửa từng page hoặc lấy page từ replica (M3b).
  - Đo được page fill < 50% (prefix compression, merge page): dự kiến khi M4 đưa tiền tố tenant vào key.

## Nợ
- **Proxy không kiểm trần key/value.** Chỉ client kiểm `MAX_KEY` (`client.rs`, `set`); proxy và log nhận mọi batch vừa
  `FRAME_MAX_LEN` (4 MiB). Kịch bản lỗi: một peer RPC gửi `Commit` có key > `MAX_KEY` hoặc value > `MAX_VALUE`; proxy ack, log
  giữ batch; storage flush tới batch đó thì `engine.commit` assert và process panic; restart kéo lại log từ `D` rồi panic lại,
  lặp mãi, dữ liệu đã ack không bao giờ xuống engine. Trong sim không lộ vì mọi client đi qua `Transaction::set`. Điều kiện xoá:
  proxy từ chối batch vượt trần bằng lỗi có kiểu trước khi gửi resolver/log (M4, cùng việc lỗi có kiểu cho value quá trần), hoặc
  sớm hơn nếu có client không qua `vanta_kv::client`. Comment tại chỗ: `proxy.rs`, nhánh `PxReq::Commit`.

## Xét lại khi M3b
- **Lost write của meta làm `D` lùi.** Meta ở slot mới hơn bị lost write thì `open` chọn slot cũ, `D` nhỏ đi. Ở M3a vô hại: storage kéo lại log từ `D` cũ và log còn đủ lịch sử. Ở M3b log bị cắt theo `min D`; nếu cắt qua `D` cũ thì replica đó mất dữ liệu. M3b phải chặn (ADR-0019: dựa vào replica khác, hoặc storage chỉ báo `D` sau khi đọc lại meta). Đây là nợ 2 của plan M3a, nằm ngoài code M3a vì log chưa cắt. `D` có thể lùi từ 2 commit trở lên: commit `D+2` ghi meta vào đúng slot đang giữ `D`; write meta (và page gốc) của nó bị lost/misdirect thì engine vẫn ack, rồi commit `D+3` tái dùng page mà `D+2` nhả, tức page của cây `D+1`, nên `open` rơi về `D`.
- **Prefix compression:** đổi format page nên tăng `PAGE_EPOCH` và sinh lại fixture; làm khi có số đo page fill (M4).
- **Scrub:** scrub cục bộ chỉ có nghĩa từ khi log được cắt (M3b); so chéo replica lùi M5.

## Phương án đã loại
- **Nonce `inc` trong `write_gen`:** vẫn cần quiesce cho meta, nên thành hai cơ chế cho một việc.
- **Nonce chỉ cho page, meta zombie là nợ:** `D` lùi, thành mất dữ liệu ở M3b.
- **MVCC lưu bền trên đĩa, snapshot chỉ đọc kéo dài:** chưa có người dùng; tốn GC version và format phức tạp hơn.
- **Free-list bền:** thêm một format có thể hỏng; đi cây lúc `open` thay thế và đồng thời là một lần kiểm.
- **`page_epoch` lấy từ `FORMAT_EPOCH`:** gắn fixture page với epoch message toàn cục.
- **Ghi tại chỗ:** một page bị xé ở ranh giới 512B mất cả nội dung cũ, log từ `D` không dựng lại được; COW là cách duy nhất để commit nguyên tử khi không có WAL.
