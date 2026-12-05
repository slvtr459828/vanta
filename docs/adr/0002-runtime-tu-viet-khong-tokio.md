# 0002 — Runtime tự viết, không Tokio ở lõi; backend chọn bằng `cfg`

- Trạng thái: Accepted
- Ngày: 2026-12-05

## Bối cảnh
Tokio là runtime đa luồng, có work-stealing, và đọc thẳng đồng hồ hệ thống. Lịch chạy task của nó không tất định. madsim đi vòng bằng cách thay API của Tokio trong lúc build sim, và turmoil chỉ giả lập mạng. Cả hai đều buộc ta theo mô hình của Tokio, trong khi mô hình thread-per-core với io_uring (ADR-0003) cần một executor khác hẳn.

## Quyết định
Tự viết một executor async đơn luồng, cùng một bề mặt API hẹp gồm `spawn`, `sleep`, `now`, `rng`, `net`, `disk` và `process`. Có hai backend: `sim` và `real`. Backend được chọn lúc build bằng `--cfg vanta_sim`, không dùng trait generic. Nhờ vậy code nghiệp vụ không phải mang tham số `E: Env` đi khắp nơi, và mỗi backend đều không tốn chi phí runtime. Ở crate lõi, các API gây bất tất định (`std::time`, `std::thread`, `std::net`, `std::fs`, `HashMap` với `RandomState`, `rand::thread_rng`) bị cấm bằng `clippy::disallowed_*` và `cargo-deny`.

## Trade-off
- Giá phải trả: không dùng được hệ sinh thái Tokio ở lõi (tonic, hyper, các crate pgwire). Phải tự viết RPC (ADR-0011) và wire protocol (ADR-0010). Hai backend phải được giữ khớp hành vi với nhau.
- Xét lại khi: có một runtime cộng đồng vừa tất định khi chạy sim, vừa là thread-per-core với io_uring, và vẫn được bảo trì tích cực.

## Phương án đã loại
- Trait `Env` truyền qua generic: làm bẩn mọi chữ ký hàm, compile chậm, mà không mang lại lợi ích nào vì mỗi binary chỉ chạy một backend.
- madsim: gắn với API của Tokio, và không hỗ trợ io_uring thread-per-core.
- Viết theo callback/state machine thuần không dùng async (như TigerBeetle): kiểm soát tốt hơn, nhưng với một người viết Rust thì quá tốn công và khó đọc.
