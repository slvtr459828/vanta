# 0005 — Commit = append nguyên tử vào log tier, không 2PC

- Trạng thái: Accepted
- Ngày: 2026-12-05

## Bối cảnh
2PC sinh ra trạng thái "prepared mà chưa biết kết quả", và trạng thái này cần recovery riêng. Khi coordinator chết giữa chừng, participant bị kẹt giữ intent.

## Quyết định
Transaction được buffer ở phía client. Khi commit, proxy làm theo thứ tự: lấy commit version → gửi lên resolver → nếu không có xung đột thì đẩy batch mutation lên tất cả log server liên quan, gắn với version đó → khi đủ số bản sao bền vững thì ack. Một batch hoặc có mặt ở log ứng với version đó, hoặc không có; trạng thái trung gian của transaction không bao giờ lộ ra cho các transaction khác.

## Trade-off
- Giá phải trả: write set nằm ở client cho tới lúc commit, nên phải giới hạn kích thước transaction. Transaction đọc-ghi bị giới hạn bởi cửa sổ của resolver.
- Xét lại khi: workload thật cần transaction ghi lớn hoặc kéo dài.

## Phương án đã loại
- 2PC trên các nhóm Raft: xem ADR-0004.
