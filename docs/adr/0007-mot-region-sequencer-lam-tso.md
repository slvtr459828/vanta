# 0007 — 1 region, sequencer làm nguồn version

- Trạng thái: Accepted
- Ngày: 2026-12-05

## Bối cảnh
Đồng hồ vật lý có lệch (skew). Dùng HLC hoặc TrueTime thì phải đặt giả định về giới hạn độ lệch. Trong một region, độ trễ RTT giữa các AZ dưới 2ms.

## Quyết định
Version do sequencer cấp, tăng đơn điệu. Proxy xin version theo batch. Không có quyết định thứ tự nào dựa vào wall clock. Phạm vi triển khai: một region, ba AZ.

## Trade-off
- Giá phải trả: không hỗ trợ multi-region có ghi cục bộ ở từng region.
- Xét lại khi: cần multi-region. Đó là thay đổi kiến trúc (HLC, cấu hình replica theo region), sẽ được ghi bằng ADR mới.

## Phương án đã loại
- HLC: chỉ có giá trị khi chạy multi-region.
