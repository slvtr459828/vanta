# 0010 — PostgreSQL wire protocol tự viết ở gateway

- Trạng thái: Accepted
- Ngày: 2026-12-05

## Bối cảnh
Hỗ trợ được driver PostgreSQL thì có ngay hệ sinh thái client. Nhưng crate `pgwire` phụ thuộc Tokio (ADR-0002). Phần protocol mà Vanta cần (startup, auth SCRAM, simple query, extended query, mã lỗi) chỉ là một tập con nhỏ.

## Quyết định
Tự hiện thực tập con wire protocol v3 ở gateway, trên trait `Net`, nên chạy được trong sim. Lỗi xung đột trả mã `40001` (serialization_failure) để client retry. Khi commit bị timeout, trả mã báo "kết quả chưa biết" (`08007`).

## Trade-off
- Giá phải trả: tự giữ độ tương thích với các driver.
- Xét lại khi: có một crate wire protocol không phụ thuộc runtime (sans-io).

## Phương án đã loại
- Crate `pgwire`: phụ thuộc Tokio.
- Protocol riêng của Vanta: mất toàn bộ hệ sinh thái driver.
