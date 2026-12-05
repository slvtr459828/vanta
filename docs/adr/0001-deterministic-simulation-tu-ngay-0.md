# 0001 — Deterministic simulation từ ngày 0

- Trạng thái: Accepted
- Ngày: 2026-12-05

## Bối cảnh
Hệ phân tán có những bug chỉ lộ ra ở các tổ hợp lỗi hiếm: crash đúng giữa lúc fsync, partition bất đối xứng, timeout xảy ra sau khi commit đã thành công. Unit test không chạm được tới những tổ hợp này. Jepsen thì chạy chậm, không tái hiện được, và nếu chỉ đưa vào lúc cuối thì kiến trúc đã quá cứng để sửa. FoundationDB và TigerBeetle cho thấy simulation tất định là cách thực tế duy nhất để đạt độ tin cậy cao khi nhân lực ít.

## Quyết định
Toàn bộ code lõi chạy được trong một simulator đơn luồng. Simulator này kiểm soát mạng, đĩa, đồng hồ, nguồn ngẫu nhiên, và vòng đời tiến trình. Một seed xác định duy nhất một lịch sử chạy. Mọi milestone chỉ đóng khi workload của nó chạy sạch qua số seed mục tiêu, có fault injection và buggify. CI phải kiểm tra tính tất định: chạy cùng một seed hai lần thì trace digest phải trùng nhau.

## Trade-off
- Giá phải trả: phải tự viết runtime (ADR-0002) và không dùng được thư viện nào tự spawn thread, tự đọc giờ hệ thống hay tự làm I/O. Tốc độ phát triển giai đoạn đầu chậm, vì M0 chưa ra tính năng DB nào.
- Xét lại khi: không bao giờ, chừng nào mục tiêu vẫn là correctness. Simulator có thể thiếu một loại lỗi; phần này được bù bằng Jepsen ở M5, không phải bằng cách bỏ sim.

## Phương án đã loại
- Chỉ dùng Jepsen hoặc chaos test trên cụm thật: không tái hiện được, vòng phản hồi quá chậm.
- Kiểm chứng hình thức (TLA+) thay cho simulation: TLA+ kiểm chứng thiết kế chứ không kiểm chứng code. Vẫn có thể dùng TLA+ bổ sung cho protocol recovery, nhưng không thay thế sim.
- madsim/turmoil trên nền Tokio: xem ADR-0002.
