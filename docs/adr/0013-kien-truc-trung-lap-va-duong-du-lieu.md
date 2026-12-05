# 0013 — Kiến trúc trung lập nền tảng và đường dữ liệu ngắn

- Trạng thái: Accepted
- Ngày: 2026-12-05

## Bối cảnh
ADR-0012 chỉ hỗ trợ x86_64. Đó là trade-off về chi phí kiểm thử, và chỉ giữ được tính chất đó chừng nào giả định x86 chưa rò vào format hay code unsafe. Rò vào rồi thì thành nợ: cụm trộn x86 và ARM không so checksum được, phải đổi format mới port được. M1 sinh wire format đầu tiên (giao tiếp qua `Net`, ADR-0003), nên luật phải có trước khi format ra đời. Nếu giữ được, port sang ARM chỉ tốn vài tuần port và kiểm, không phải đổi kiến trúc.

Cùng lý do, đường dữ liệu và đồ thị crate cũng cần luật trước khi M1 mở rộng: thêm DTO, thêm alloc, hay phụ thuộc ngược lớp đều không ai thấy nếu không có lưới bắt.

## Quyết định
Các luật dưới đây có số hiệu để các tài liệu và kế hoạch khác trích dẫn.

**Trung lập kiến trúc**
- **A1 Format trung lập.** Mọi byte rời process (đĩa, dây, checksum) được encode tường minh. Số nguyên có độ rộng cố định, little-endian mặc định; big-endian được phép khi cần thứ tự byte giữ thứ tự số (key có thứ tự, M4). Cấm `to_ne_bytes`/`from_ne_bytes`. Không có `usize`/`isize` trong format. Không đọc struct thẳng từ buffer (`transmute`, `repr(C)`, `repr(packed)`).
- **A2 Page của engine** là hằng số của Vanta, không lấy từ OS. Căn chỉnh `O_DIRECT` theo 512B (ADR-0012), không theo page của OS.
- **A3 Không intrinsic hay nhánh theo kiến trúc** (`core::arch`, `std::arch`, `cfg(target_arch)`), trừ khi qua một module đã kiểm toán, có bản vô hướng cho cùng kết quả, kèm test so hai bản. Hiện chưa có module nào như vậy.
- **A4 Cache line** không vào layout hay tính đúng: không `repr(align(N))` ở crate lõi.
- **A5 Kiểm kê unsafe và atomic.** Mọi site được kê trong `docs/unsafe-inventory.txt`. Đây cũng là checklist audit khi port.
- **A6 Tất định chéo kiến trúc.** Digest của sim phải khớp giữa x86_64 và aarch64, kiểm liên tục trên GitHub CI (runner ARM native). qemu local là tuỳ chọn.

**Đường dữ liệu**
- **D1 Đường dữ liệu ngắn.** Byte từ mạng hoặc đĩa được decode **một lần** vào kiểu domain chuẩn, xử lý, rồi encode một lần. Không có DTO trung gian. Lưới bắt vi phạm: baseline alloc (`golden/allocs.txt`).
- **D2 Format có khoá.** Mỗi format có golden byte fixture (`encode(mẫu) == bytes`, `decode(bytes) == mẫu`); đổi format phải tăng `FORMAT_EPOCH`. Decode là hàm toàn phần: byte bất kỳ cho `Err`, không panic, được kiểm trong sim bằng byte lấy từ `Rng` của sim. Cơ chế làm ở M1, cùng format đầu tiên, và là cổng ra M1.
- **D3 Codec** nằm trong `vanta-io`. Tách crate khi có từ hai crate domain dùng **và** `vanta-io` vượt ngưỡng kích thước.

**Cấu trúc crate**
- **K1 DAG crate theo lớp** (`docs/layers.txt`). Tạo crate mới cần hai người dùng thật, hoặc một lý do về thời gian compile đo được. Không tách crate theo số dòng.

## Trade-off
- Giá phải trả:
  - Phải bảo trì thêm danh sách cấm và bản kiểm kê.
  - Kiểm aarch64 nằm trên GitHub: commit chưa push thì chưa được kiểm, trừ khi máy có qemu.
  - Baseline alloc với tolerance 0 buộc mọi thay đổi alloc trên đường chạy của workload golden phải được cập nhật có chủ ý, diff nằm trong commit.
- Xét lại khi: port ARM thật (khi đó thay mục 6 của ADR-0012), hoặc chi phí runner ARM đáng kể.

## Phương án đã loại
- Gắn page của engine với page OS: kéo giả định nền tảng vào format đĩa.
- `bytemuck`/`zerocopy` (đọc struct thẳng từ buffer): layout phụ thuộc kiến trúc, trái A1.
- Ratchet số dòng: số dòng đổi ở mọi commit, chỉ làm phiền mà không chặn được gì. Chỉ đặt ngưỡng cứng.
- Gate theo wall-clock: nhiễu, không tất định.
- Crate codec riêng ngay từ đầu: chưa có hai người dùng (D3).
- Chỉ ghi tài liệu, không thực thi: luật không có lưới bắt thì sẽ bị vi phạm im lặng.
