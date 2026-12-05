# Phase 01 — ADR-0013 + cập nhật tài liệu

## Overview
- Priority: P1 · Effort: 0.5d · Status: Completed
- Ghi các luật thành quyết định có tên, để phase 2–6 và M1 trích dẫn được.

## Tệp
- Tạo `docs/adr/0013-kien-truc-trung-lap-va-duong-du-lieu.md` (theo `0000-template.md`).
- Sửa `docs/adr/0012-gia-dinh-phan-cung-luu-tru.md`: mục 6 thêm một câu tham chiếu ADR-0013. Câu trade-off "Không chạy
  được trên macOS hoặc aarch64" sửa thành "Không hỗ trợ triển khai trên macOS hoặc aarch64 (sim được kiểm digest
  chéo aarch64 trên GitHub CI, ADR-0013 A6)". **Không đổi quyết định** (vẫn chỉ hỗ trợ x86_64).
- Sửa `docs/adr/README.md`: thêm dòng 0013.
- Sửa `docs/roadmap.md` mục M1: thêm vào cổng ra "mọi format có golden byte fixture + `FORMAT_EPOCH`; decode toàn phần
  được kiểm trong sim; `golden/allocs.txt` có workload M1".

## Nội dung ADR-0013
**Bối cảnh:** "chỉ x86" là trade-off chi phí kiểm thử. Nó thành nợ nếu giả định x86 rò vào format hay code unsafe.
Port sang ARM nên chỉ tốn vài tuần port + kiểm, không phải đổi kiến trúc.

**Quyết định** (đánh số để trích dẫn):
- **A1 Format trung lập.** Mọi byte rời process (đĩa, dây, checksum) được encode tường minh. Số nguyên cố định độ rộng:
  LE mặc định, BE được phép khi cần thứ tự byte giữ thứ tự số (key có thứ tự, M4). Cấm `to_ne_bytes`/`from_ne_bytes`.
  Không có `usize`/`isize` trong format. Không đọc struct thẳng từ buffer (`transmute`, `repr(C)`, `repr(packed)`).
- **A2 Page của engine** là hằng số của Vanta, không lấy từ OS. Căn chỉnh O_DIRECT theo 512B (ADR-0012), không theo page OS.
- **A3 Không intrinsic hay nhánh theo kiến trúc** (`core::arch`, `std::arch`, `cfg(target_arch)`) nếu không qua một
  module đã kiểm toán, có bản vô hướng cho cùng kết quả, kèm test so hai bản. Hiện chưa có module nào.
- **A4 Cache line** không vào layout hay tính đúng: không `repr(align(N))` ở crate lõi.
- **A5 Kiểm kê unsafe + atomic:** mọi site được kê trong `docs/unsafe-inventory.txt`. Đây cũng là checklist audit khi port.
- **A6 Tất định chéo kiến trúc:** digest sim phải khớp giữa x86_64 và aarch64, kiểm liên tục trên GitHub CI (runner ARM native); qemu local tuỳ chọn.
- **D1 Đường dữ liệu ngắn:** byte mạng/đĩa → decode **một lần** vào kiểu domain chuẩn → xử lý → encode một lần. Không có
  DTO trung gian. Lưới bắt vi phạm: baseline alloc (`golden/allocs.txt`).
- **D2 Format có khoá:** mỗi format có golden byte fixture (`encode(mẫu) == bytes`, `decode(bytes) == mẫu`); đổi
  format phải tăng `FORMAT_EPOCH`. Decode là hàm toàn phần: byte bất kỳ cho `Err`, không panic, được kiểm trong sim bằng
  byte lấy từ `Rng` của sim. Cơ chế làm ở M1, cùng format đầu tiên.
- **D3 Codec** nằm trong `vanta-io`. Tách crate khi có ≥ 2 crate domain dùng **và** `vanta-io` vượt ngưỡng kích thước.
- **K1 DAG crate theo lớp** (`docs/layers.txt`). Tạo crate mới cần hai người dùng thật, hoặc lý do compile đo được.
  Không tách crate theo LOC.

**Trade-off:**
- Phải bảo trì thêm danh sách cấm và kiểm kê.
- Kiểm aarch64 nằm trên GitHub: commit chưa push chưa được kiểm, trừ khi máy có qemu.
- Baseline alloc tolerance 0 làm mọi thay đổi alloc phải được cập nhật có chủ ý.
Xét lại khi: port ARM thật (thay mục 6 của ADR-0012), hoặc chi phí runner ARM đáng kể.

**Phương án đã loại:** gắn page engine với page OS; `bytemuck`/`zerocopy` (đọc struct thẳng); ratchet LOC;
gate wall-clock; crate codec riêng ngay từ đầu; chỉ ghi tài liệu, không thực thi.

## Success Criteria
- ADR-0013 có A1–A6, D1–D3, K1, trade-off kèm "xét lại khi", phương án đã loại.
- Roadmap M1 có cổng ra D2.
- ADR-0012 không đổi quyết định nào.

## KHÔNG làm
- Không viết code codec.
- Không đổi trạng thái hỗ trợ aarch64.
