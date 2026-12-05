# Phase 03 — API, hợp đồng, sim chưa có lỗi
<!-- Red Team: F2, F3, F4, F11, F15(stub M2/M3) -->

## Overview
- Priority: P1 · Effort: 1.5w · Status: Completed

## Topology (fault domain)
`Cluster → Az → Machine → Process`. Mỗi Machine sở hữu Disk; mỗi Process thuộc về một Machine.
- **Crash process**: disk còn nguyên; write đang bay vẫn có thể đáp xuống.
- **Crash machine** (mất điện): mọi process của machine chết, và áp chính sách mất dữ liệu lên `pending`.
- **Mất AZ**: mọi machine trong AZ đều crash.
- Partition và độ trễ được định nghĩa theo **cặp domain**. Kết nối loopback trong cùng một machine không bao giờ bị partition.

## API (owned buffer, tương thích io_uring)
```rust
type Addr = (MachineId, Port);          // sim; real ánh xạ sang SocketAddr
File::read_at(buf: IoBuf, off) -> (io::Result<usize>, IoBuf)
File::write_at(buf: IoBuf, off) -> (io::Result<usize>, IoBuf)
File::sync() / set_len() / len();  disk::{open, rename, remove, list, sync_dir}
Conn::send(buf: IoBuf) -> (Result<()>, IoBuf);  Conn::recv() -> Result<IoBuf>
```
- Runtime giữ `IoBuf` cho tới khi I/O hoàn tất, **kể cả khi future đã bị drop**. Cancel = gửi yêu cầu cancel, rồi chờ completion, rồi mới trả buffer.
- `IoBuf`: kiểu tự viết, căn chỉnh theo 512B. Không dùng crate `bytes`.

## Hợp đồng Disk (ghi vào `docs/disk-contract.md`, tham chiếu ADR-0012)
- Đơn vị nguyên tử: **512B** (đã chốt), cho đổi qua tham số. Write lớn hơn có thể bị xé ở ranh giới 512B.
- Các write đang bay **hoàn tất theo thứ tự bất kỳ**. Không có thứ tự nào được đảm bảo, ngoại trừ: `sync` hoàn tất thì mọi write đã hoàn tất *trước nó* trở nên bền vững.
- Đọc thấy write đã hoàn tất, kể cả khi chưa sync (read-your-writes sau khi complete).
- Kích thước file (`set_len`, ghi nối dài file) chỉ bền vững sau `sync`. Tạo, rename, xoá file chỉ bền vững sau `sync_dir`.
- Khi `sync` trả lỗi: mọi write chưa bền vững coi như mất, và process **phải crash**.
- **Phần sim không mô hình** (ghi rõ): firmware nói dối về FLUSH, lỗi riêng của từng filesystem, tràn số lần ghi của ổ đĩa.

## Hợp đồng Net
- Mỗi kết nối có thứ tự. `send` trả Ok **không có nghĩa là bên kia đã nhận**. Khi reset, các byte còn nằm trong buffer bị mất. Buffer gửi có giới hạn, tạo backpressure.
- Peer chết im lặng (machine crash): không có RST, `recv` chỉ kết thúc khi timeout của tầng trên kích hoạt.

## Kiểm API với người dùng tương lai
Viết pseudocode bằng API này cho hai thứ: (a) log server ở M2 (append theo nhóm, sync rồi mới ack), (b) pager của B+tree ở M3 (đọc ngẫu nhiên 4K, ghi COW, sync). Lưu tại `docs/api-stubs/`. Nếu API không diễn đạt được thì sửa ngay bây giờ. Vectored I/O và fallocate **chưa thêm**; chỉ thêm khi stub chứng minh là cần.

## Implementation
Sim không có lỗi: Clock (ảo, mỗi process có offset và độ trôi riêng), Rng chia thành nhiều stream, Net, Disk theo cấu trúc dữ liệu đã chọn ở phase 00.

## Success Criteria
- [x] Hai pseudocode stub diễn đạt được bằng API mà không phải dùng "lối thoát" (`docs/api-stubs/`).
- [x] Hợp đồng Disk và Net được viết xong và được tham chiếu từ code (`docs/disk-contract.md`, `docs/net-contract.md`).
