# Hợp đồng Disk (sim và real)

Nguồn: ADR-0012 (giả định phần cứng), red-team F3 của plan M0. Hiện thực sim: `crates/vanta-rt/src/sim/{store,disk}.rs`.
Mã tham chiếu tới tài liệu này: `sim/mod.rs`, `sim/store.rs`, `sim/disk.rs`, `vanta-rt-real/src/lib.rs`.
Backend real (phase 04) phải thoả cùng hợp đồng; bộ test semantics chung chạy trên cả hai.

## API
```rust
File::read_at(buf: IoBuf, off: u64) -> (IoResult<usize>, IoBuf)   // bất đồng bộ
File::write_at(buf: IoBuf, off: u64) -> (IoResult<usize>, IoBuf)  // bất đồng bộ
File::sync() -> IoResult<()>                                      // bất đồng bộ, per-file (fdatasync)
File::set_len(n) -> IoResult<()>;  File::len() -> IoResult<u64>   // đồng bộ
disk::{open(path, create), rename, remove, list, sync_dir}        // đồng bộ, thư mục PHẲNG của machine
```
- Mỗi machine có đúng một đĩa; process dùng đĩa của machine nó thuộc về. Không có thư mục con: `path` là một tên.
- `IoBuf` được runtime giữ tới khi op hoàn tất, **kể cả khi future bị drop** (hoặc process bị kill). Drop future không
  huỷ op: write vẫn đáp xuống đĩa, rồi buffer được thu hồi. (Real: `IORING_OP_ASYNC_CANCEL`, chờ CQE, rồi mới thả buffer.)
- Op được nộp ở lần poll đầu tiên của future, không phải lúc gọi hàm.
- Lỗi: `IoError`. Mọi op từ process không `Alive` trả `Err(Dead)` ngay, trả lại buffer, không có hiệu ứng.
- Tên file engine dùng tiền tố `eng-` (ví dụ `eng-storage`), không dùng `/`: đĩa là thư mục phẳng, và tiền tố này là phạm vi bật các fault của mục "Fault đĩa của file engine".

## Ba trạng thái của một write
```text
in-flight  ──(hoàn tất, thứ tự BẤT KỲ)──▶  completed/pending  ──(sync bắt đầu SAU lúc hoàn tất, rồi xong)──▶  durable
 (đã nộp, chưa hoàn tất)                    (đọc thấy ngay)                                                    (sống qua mất điện)
```
- **in-flight**: chưa ảnh hưởng gì tới trạng thái nhìn thấy. Các write đang bay hoàn tất theo thứ tự bất kỳ (sim:
  trễ = base + jitter đều từ `Stream::Disk`, nên hai write nộp liền nhau có thể hoàn tất đảo thứ tự). Hai write
  chồng lên nhau mà cả hai đang bay: kết quả cuối là của cái hoàn tất sau.
- **completed (pending)**: `read_at` hoàn tất sau đó thấy nó (read-your-writes). Một `read_at` thấy trạng thái
  của đĩa tại thời điểm read HOÀN TẤT, không phải lúc nộp.
- **durable**: `sync` hoàn tất làm bền vững mọi write đã hoàn tất **trước lúc sync bắt đầu**. Write hoàn tất sau lúc
  sync bắt đầu (kể cả trước lúc sync hoàn tất) KHÔNG được sync đó chốt. Đây là cách duy nhất tạo barrier.

## Đơn vị nguyên tử và thứ tự (quyết định ngữ nghĩa nhiều phiên bản)
- Đơn vị nguyên tử: **512B** (ADR-0012), tham số `Config::disk_atomic_unit`. Ranh giới là bội số của đơn vị tính
  theo **offset trong file**, không theo đầu write. Một write lớn hơn có thể bị xé ở bất kỳ ranh giới nào.
- Mỗi write hoàn tất-chưa-bền-vững là một **extent pending**, xếp theo THỨ TỰ HOÀN TẤT (sim: danh sách COW overlay
  trên ảnh `durable` liền mạch, layout (b) của spike). Khi mất điện, **từng phiên bản của từng sector sống hoặc mất
  độc lập**; giá trị sector sau đó là **phiên bản sống SAU CÙNG** theo thứ tự hoàn tất, nếu không có phiên bản nào
  sống thì là giá trị bền vững cũ. Hệ quả có chủ ý: bản cũ có thể sống trong khi bản mới mất (mô hình hoá cache ghi
  của đĩa xả không theo thứ tự). Engine không được giả định "bản mới mất thì bản cũ cũng mất".
- Chính sách khi `FaultConfig::enabled = false` (mặc định): **mất hết** mọi thứ chưa bền vững, tất định. Khi bật: tập con
  sector, xé ở ranh giới đơn vị, metadata sống ngẫu nhiên, bit flip lúc crash (phase 05, `docs/fault-model.md`), cắm vào đúng
  một chỗ: `store::Disk::crash(data_survives, dir_survives)`.

## Kích thước và metadata
- **Kích thước file** (`set_len`, write nối dài) chỉ bền vững sau `sync` **của file đó**. Cài đặt: size là một phần tử
  `SetLen` trong cùng danh sách pending; write nối dài sinh `SetLen` đi trước extent dữ liệu. Sau mất điện, dữ liệu
  của write sống nhưng nằm quá size bền vững bị cắt. Co rồi giãn đọc ra số 0, không lộ dữ liệu cũ.
- **Thư mục** (`open(create)`, `rename`, `remove`) chỉ bền vững sau `sync_dir` (toàn thư mục). Hiệu lực ngay cho
  mọi process trên machine (lớp pending). `sync_dir` không làm bền dữ liệu file; `sync` không làm bền tên file.
  Muốn file mới tồn tại sau mất điện: `open(create)`, `sync_dir`, rồi write, `sync`.
- `rename` ghi đè đích nếu có. `remove` không ảnh hưởng handle đang mở.
- Metadata là đồng bộ (không có trạng thái in-flight); sim áp ngay, real gọi syscall đồng bộ (trade-off ở phase 04).

## Lỗi `sync` = lỗi chết
`sync` trả `Err` ⇒ mọi write chưa bền vững của file coi như **mất** và process **phải crash** (không retry, không
tiếp tục dùng handle; khi khởi động lại đọc lại từ trạng thái bền vững, bài học fsyncgate). `sync` không tự crash
process (sim không biết "crash" nghĩa gì với code ứng dụng); real backend `abort()`. Sim sinh `sync` lỗi khi
`FaultConfig::sync_error_ppm > 0` (bug B5) tại `complete` trong `sim/disk.rs`: `Err(Io(EIO))`, các op pending của file có
`seq < upto` bị MẤT hẳn (`read` không còn thấy), và retry `sync` trả `Ok` mà không chốt gì.

## Process crash và machine crash
| | process crash (`crash_process`) | machine crash (`crash_machine`, `lose_az`) |
|---|---|---|
| đĩa | còn nguyên, pending còn nguyên | mọi thứ chưa bền vững đi qua chính sách mất dữ liệu (sim không lỗi: mất hết) |
| write in-flight | **vẫn đáp xuống** đĩa, gắn thẻ `(process, incarnation)` cũ | **biến mất** (chưa hoàn tất thì không để lại gì; `sync` in-flight cũng không chốt gì) |
| process | chết, restart tăng incarnation | mọi process của machine chết; phải `restart_machine` rồi `restart` từng process |

Thẻ incarnation nằm trên extent pending (`PendingOp.who`), quan sát bằng `sim::disk_pending_writers`. Write của
incarnation cũ đáp xuống **sau khi restart** là fault zombie write (B11, `FaultConfig::zombie_ppm`): op nằm trong bảng
backend cho tới khi hoàn tất, độc lập với process; fault hoãn thêm các op mồ côi để chúng đáp xuống sau recovery của
incarnation mới (`docs/fault-model.md`).

## Fault đĩa của file engine (M3a, chỉ tiền tố `eng-`)
Cơ chế sim: `docs/fault-model.md`. Hợp đồng cho code ứng dụng:
- **Latent sector error:** `read_at` có thể trả `Err(Io(EIO))` khi chạm sector hỏng. Sector đó hỏng tới khi được ghi lại. Caller không được coi EIO là dữ liệu rỗng.
- **Đĩa đầy:** `write_at`/`set_len` có thể trả `Err(NoSpace)` **đồng bộ** khi vượt dung lượng. Write báo `NoSpace` thì không có byte nào của nó được coi là đã ghi. (ENOSPC trễ của ext4 đi qua `sync` lỗi, tức lỗi chết ở trên.)
- **Misdirected write:** một write đã `sync` có thể đã đáp xuống offset khác trong cùng file. Ổ cứng không báo gì; chỉ page tự nhận dạng (`page_no`, `write_gen`, ADR-0018) phát hiện được.
- **Zombie write có trần:** write của incarnation đã chết đáp xuống, và `sync` của nó hoàn tất (lỗi thì `discard` write chưa bền), trong vòng `ZOMBIE_MAX` kể từ khi process chết (sim: `ZOMBIE_LANDING_MAX` = max của write chậm nhất ở đuôi 128x cộng `zombie_delay_max`, và `sync` chậm nhất ở đuôi 128x, `crates/vanta-rt/src/simtypes.rs`). Ngay cả khi `zombie_ppm = 0`, I/O đang bay của process chết vẫn hoàn tất theo trễ tự nhiên sau restart. Đây là **giả định về backend thật**, cùng giả định mà `ZOMBIE_QUIESCE` của coordinator (`crates/vanta-kv/src/coord.rs:30-33`) đang dùng; code chờ `ZOMBIE_MAX` trước khi đọc file lúc khởi động lại (ADR-0018 E-4). Backend real có thể vi phạm giả định này; phase 05 của M3a kiểm.

## Log server: phản ứng với lỗi đĩa (M3b phase 1a)
Luật cho code log, độc lập với việc sim có tiêm lỗi đó lên file log hay không (M3b phase 1b mới mở):
- `read` lỗi (khác `Dead`) lúc `recover()`: coi như record hỏng tại đó, segment đáng ngờ; không trả lỗi ra ngoài.
- `read` lỗi, đọc ngắn hoặc sai crc lúc phục vụ `Fetch`/`Pull`: `crash_self`; lần khởi động sau quét lại và đặt cờ đáng ngờ.
- Ghi lỗi (khác `Dead`, gồm `NoSpace`): `crash_self`.

## Sim KHÔNG mô hình
- Firmware nói dối về FLUSH/FUA; lỗi riêng của từng filesystem (ext4/xfs); tràn số lần ghi của ổ.
- Latent sector error, misdirected write, đĩa đầy trên file ngoài tiền tố `eng-` (log, coordinator: nợ 1 và 3 của plan M3a). Bit flip chỉ lật lúc crash máy, không lật lúc đọc.
- Đọc/ghi không căn lề (O_DIRECT), `fallocate`, vectored I/O, file thưa (file giữ ảnh liền mạch: `write_at` ở offset
  cực lớn tốn bộ nhớ tương ứng), thư mục con, quyền, mtime, `fsync` thư mục cha ngầm.
- Thứ tự hoàn tất của reads so với writes ngoài jitter đều và đuôi dài (`tail_ppm`).
- Lỗi `read` (EIO) ngoài file `eng-`: chưa có.

## Backend real (phase 04): khác sim ở đâu
- `sync` lỗi ⇒ real gọi `abort()` ngay trong `sync` (sim không lỗi nên không có nhánh này); `vanta_rt::crash_self(e).await` là cách
  code ứng dụng tự crash vì lỗi khác (real `abort()`, sim kill process gọi rồi treo).
- Drop future khi op còn bay ⇒ `IORING_OP_ASYNC_CANCEL`; buffer và fd do reactor giữ tới khi CQE về (`vanta-rt-real/src/reactor.rs`).
  Khác sim: write đã drop CÓ THỂ bị huỷ trước khi đáp xuống (sim luôn đáp). Code không được dựa vào cả hai.
- Đĩa là một thư mục phẳng thật (`vanta_rt_real::set_disk_root`, mặc định `.`); tên chứa `/`, rỗng, `.`, `..` ⇒ `Io(EINVAL)`.
- Kiểm bằng `tests/semantics.rs` (chung), `scripts/asan.sh`, `scripts/kill9.sh` (mức process, KHÔNG phải mất điện).
