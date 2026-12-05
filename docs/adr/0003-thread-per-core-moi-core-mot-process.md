# 0003 — Thread-per-core: mỗi core là một process logic, giao tiếp qua Net

- Trạng thái: Accepted
- Ngày: 2026-12-05

## Bối cảnh
Thread-per-core tránh được lock, tránh cache line di chuyển qua lại giữa các core, và tránh context switch. Nhưng nếu thêm một API riêng cho giao tiếp giữa các core (channel, shared memory), simulator sẽ phải mô hình thêm một loại tương tác thứ hai.

## Quyết định
Mỗi core chạy một executor riêng và được coi là một **process logic**, có địa chỉ riêng. Giao tiếp giữa các core trong cùng một máy đi qua đúng API `Net`, giống hệt giao tiếp giữa các máy. Trong sim, mọi process của mọi máy đều chạy trên một luồng duy nhất. Simulator chỉ cần mô hình một loại tương tác: gửi message.

## Trade-off
- Giá phải trả: giao tiếp giữa các core trong cùng máy phải serialize và đi qua loopback, chậm hơn so với dùng channel. Các core không chia sẻ được cache trong RAM.
- Xét lại khi: profile cho thấy giao tiếp nội máy chiếm phần đáng kể của độ trễ commit. Khi đó, thêm một hiện thực `Net` cục bộ (ring buffer) mà vẫn giữ nguyên semantics message. Không thêm API mới.

## Phương án đã loại
- Executor đa luồng chia sẻ trạng thái: vừa bất tất định, vừa phải dùng lock.
- API channel riêng cho giao tiếp giữa các core: tạo ra mô hình lỗi thứ hai mà sim phải giả lập.
