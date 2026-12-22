# 0008 — Versioned B+tree tự viết thay RocksDB

- Trạng thái: Accepted
- Ngày: 2026-12-05

## Bối cảnh
Log tier đã là WAL và là điểm commit (ADR-0005). Storage server chỉ áp mutation theo thứ tự version, và có thể dựng lại từ replica khác. Với vai trò này, những thế mạnh lớn nhất của RocksDB (WAL, ghi nhanh có fsync trên đường commit) trở nên thừa. Ngược lại, chi phí của nó vẫn còn: write amplification do compaction, dependency C++ qua FFI, và không chạy được trên `Disk` của sim.

## Quyết định
Tự viết một versioned B+tree, lấy cảm hứng từ Redwood của FDB: page copy-on-write, checksum từng page, prefix compression, MVCC được lưu bền (nhờ đó có snapshot chỉ đọc kéo dài), không có WAL riêng (điểm khôi phục là version cuối cùng đã durable). Engine dùng O_DIRECT và chạy trên trait `Disk`, kể cả trong sim.

## Trade-off
- Giá phải trả: đây là nguồn rủi ro mất dữ liệu số một của dự án. Phải có fault injection ở mức đĩa (torn write, bit flip, misdirected write, lỗi fsync), scrub chạy nền, và đối chiếu chéo giữa các replica.
- Xét lại khi: engine trở thành điểm nghẽn mà không tối ưu được trong mô hình B+tree, hoặc workload chuyển sang chủ yếu ghi trên key mới tinh.

## Phương án đã loại
- RocksDB: lý do như phần bối cảnh, và nó không chạy được trong sim.
- LSM tự viết: write amplification không cần thiết khi log tier đã hấp thụ độ trễ ghi.

## Đính chính 2026-12-22
MVCC lưu bền và snapshot chỉ đọc kéo dài: thay bằng ADR-0018 (cửa sổ MVCC trong RAM, đĩa một version). Các phần còn lại của quyết định (COW, checksum từng page, không WAL riêng, chạy trên `Disk`) giữ nguyên; prefix compression lùi, xem ADR-0018 mục "Xét lại khi M3b".
