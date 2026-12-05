# 0009 — SQL hẹp, planner theo luật, không Cascades

- Trạng thái: Accepted
- Ngày: 2026-12-05

## Bối cảnh
Optimizer kiểu Cascades và tương thích PostgreSQL rộng là việc tốn nhiều năm. Mục tiêu của Vanta là distributed-first: truy vấn nằm gọn trong một tenant và đi theo key.

## Quyết định
Dùng `sqlparser-rs` để parse. Planner dựa trên luật, cộng phần chọn index theo chi phí đơn giản. Executor xử lý theo hàng. Tập SQL được công bố: CRUD; truy vấn theo khoá và theo index; join qua key colocate; aggregate trong phạm vi một tenant. Truy vấn đi xuyên tenant bị từ chối, trừ khi khai báo tường minh.

## Trade-off
- Giá phải trả: ORM hoặc truy vấn ad-hoc phức tạp không chạy được.
- Xét lại khi: dự án dùng Vanta thật sự cần một truy vấn ngoài tập công bố. Lúc đó mở rộng tập SQL có chủ đích, mỗi lần một mẫu truy vấn.

## Phương án đã loại
- Cascades: thừa so với tập SQL hẹp.
- Vectorized executor: Vanta là OLTP.
