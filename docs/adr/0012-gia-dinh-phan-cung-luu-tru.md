# ADR-0012: Giả định phần cứng và môi trường lưu trữ

- **Trạng thái:** Accepted
- **Ngày:** 2026-12-05

## Bối cảnh
"Commit đã ack thì không mất" chỉ có nghĩa khi đã nói rõ đĩa và OS hứa những gì. Simulator chỉ bắt được lỗi trong phạm vi mô hình lỗi của nó. Vì vậy, phần nằm ngoài mô hình phải được ghi ra thành giả định có tên.

## Quyết định
1. **Ổ đĩa tôn trọng FLUSH/FUA**, hoặc có power-loss protection. `fdatasync` thành công thì dữ liệu đã bền vững.
2. **Đơn vị ghi nguyên tử mặc định là 512B.** Một write lớn hơn có thể bị xé ở bất kỳ ranh giới 512B nào. Có tham số để đổi, nhưng mặc định giữ mức bảo thủ.
3. Các write đang bay **hoàn tất theo thứ tự bất kỳ**. Chỉ `sync` mới tạo barrier.
4. Lỗi `fsync` là **lỗi chết**: process crash, và khi khởi động lại phải đọc lại từ trạng thái bền vững (theo bài học fsyncgate).
5. Filesystem: chỉ hỗ trợ **ext4 hoặc xfs** trên block device thật. Không hỗ trợ tmpfs, overlayfs, hay filesystem mạng.
6. Nền tảng: chỉ **x86_64 Linux ≥ 6.1**. Các luật giữ cho việc port sau này không phải đổi kiến trúc nằm ở ADR-0013.

## Ngoài mô hình (sim không bắt được)
- Firmware nói dối về FLUSH.
- Bug riêng của từng filesystem.
- Lỗi bộ nhớ RAM.
- Latent sector error, đĩa đầy và misdirected write trên mọi file ngoài file engine (log, coordinator): nợ 1 và 3 của plan M3a, dự kiến trả ở M3b.
- Băng thông giới hạn (dời sang M3b).

Những lỗi này được giảm thiểu bằng checksum end-to-end, so sánh chéo giữa các replica, scrub (M3b), và Jepsen trên phần cứng thật (M5).

## Đính chính 2026-12-22
Latent sector error (`read` trả EIO), đĩa đầy (`NoSpace` đồng bộ) và misdirected write nay nằm **trong** mô hình, **chỉ cho file engine** (tiền tố `eng-`, ADR-0018); hợp đồng ở `docs/disk-contract.md`, mô hình ở `docs/fault-model.md`. Lý do giới hạn phạm vi: log và coordinator chưa chịu được các fault này (mất commit đã ack nếu lost write ở đuôi segment log; process chết lặp khi đĩa đầy), nên bật cho chúng chỉ sinh đỏ giả. Lỗi RAM và firmware nói dối vẫn ngoài mô hình.

## Trade-off
- **Giá phải trả:**
  - Không hỗ trợ triển khai trên macOS hoặc aarch64 (sim được kiểm digest chéo aarch64 trên GitHub CI, ADR-0013 A6).
  - 512B làm tăng số trường hợp torn write mà engine phải xử lý, so với giả định 4K.
- **Xét lại khi:**
  - cần triển khai trên ARM;
  - hoặc có số liệu đo cho thấy phần cứng mục tiêu đảm bảo ghi nguyên tử 4K và việc xử lý 512B gây tốn kém đáng kể.

## Phương án đã loại
- **Giả định 4K nguyên tử:** không phải mọi thiết bị đều đảm bảo điều này, và lỗi ở đây gây mất dữ liệu một cách im lặng.
- **Hỗ trợ đa filesystem:** làm mô hình lỗi nhân lên mà không có lợi ích gì cho một người làm.
