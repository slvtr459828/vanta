# 0011 — RPC framed tự viết, không gRPC

- Trạng thái: Accepted
- Ngày: 2026-12-05

## Bối cảnh
gRPC (tonic) chạy trên Tokio và HTTP/2, nên không chạy được trong sim. Nó cũng che mất những lỗi mà ta cần thấy: reset kết nối, message đến muộn sau khi đã timeout.

## Quyết định
Dùng frame nhị phân có độ dài và checksum, chạy trên kết nối của `Net`. Mỗi request mang một id tương quan (correlation id). Timeout tách bạch với kết quả: timeout có nghĩa là "chưa biết", không có nghĩa là "thất bại". Schema message dùng encoding tự viết, có version.

## Trade-off
- Giá phải trả: không có sẵn codegen hay tooling. Phải tự lo việc tiến hoá schema.
- Xét lại khi: số lượng loại message lớn tới mức codegen rõ ràng có lợi. Khi đó thêm codegen của riêng mình, vẫn không dùng gRPC.

## Phương án đã loại
- gRPC/tonic: phụ thuộc Tokio, không chạy trong sim.
- Cap'n Proto RPC: kéo theo runtime riêng của nó.
