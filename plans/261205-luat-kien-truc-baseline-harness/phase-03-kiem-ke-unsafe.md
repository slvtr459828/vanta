# Phase 03 — Kiểm kê unsafe + atomic (A5)

## Overview
- Priority: P2 · Effort: 0.25d · Status: Completed
- Mục đích: thêm một site unsafe hay atomic mới phải là việc có chủ ý, hiện ra trong diff. Danh sách này là checklist
  audit khi port ARM, nơi mô hình bộ nhớ lỏng hơn TSO.

## Thiết kế
`docs/unsafe-inventory.txt` do script sinh, không sửa tay (giống `golden/digests.txt`):
```
# <tệp> <số site>   — sinh bằng scripts/check-inventory.sh --update; KHÔNG sửa tay.
crates/vanta-rt-real/src/lib.rs 6
crates/vanta-rt-real/src/reactor.rs 2
crates/vanta-rt/src/exec/raw.rs 14
```
- Site = dòng code (không phải comment) khớp
  `unsafe\s*\{|unsafe\s+(fn|impl|trait|extern)|unsafe\(|Atomic[A-Z][A-Za-z0-9]*|Ordering::(Relaxed|Acquire|Release|AcqRel|SeqCst)|static mut`.
  `unsafe\(` bắt thuộc tính edition 2024 (`#[unsafe(no_mangle)]`). Repo dùng `edition = "2024"`.
- Quét `crates/*/src` và `crates/*/tests`, **mọi crate** kể cả miễn trừ. Rủi ro ARM nằm chính ở crate miễn trừ.
- `scripts/check-inventory.sh`: so bảng hiện tại với file. Lệch thì in `FAIL[INVENTORY] <tệp> có N, kê M` và
  thoát 1. `--update` thì ghi lại file.
- Đếm theo tệp chứ không theo dòng: sửa code xung quanh không làm đỏ, chỉ thêm hay bớt site mới làm đỏ.
- **Trade-off:** trong cùng một tệp, thêm một site và bớt một site thì vẫn xanh. Chấp nhận, vì tệp đó vẫn nằm trong
  checklist audit khi port. Xét lại nếu thấy việc hoán đổi site lọt qua review.

Vì sao không gộp vào `check-structure.sh`: script đó chạy theo từng crate và phân loại lõi/miễn trừ. Kiểm kê cần
một file toàn cục. Đây chỉ là 15–20 dòng bash.

## Bước
1. Viết `scripts/check-inventory.sh` (có `--update`, tự kiểm như `check-symbols.sh`: chạy trên một thư mục tạm có một
   tệp chứa `unsafe {`, khẳng định ra `FAIL[INVENTORY]`).
2. Sinh `docs/unsafe-inventory.txt`.
3. `ci.sh`: thêm bước "kiểm kê unsafe/atomic".
4. `docs/guardrails.md`: thêm mục ngắn: cách cập nhật, và rằng khi port ARM phải audit từng tệp trong danh sách
   (Ordering đủ mạnh chưa, có giả định TSO không).

## Success Criteria
- CI xanh trên cây hiện tại. Tự kiểm đỏ đúng TAG.
- Phase 05 (thêm `unsafe impl GlobalAlloc` vào `vanta-sim-run`) bắt buộc phải `--update` → chứng minh lưới hoạt động.

## KHÔNG làm
- Không phân tích ngữ nghĩa (không thử phân biệt atomic đúng hay sai). Danh sách chỉ ép con người nhìn vào.
- Không đếm `unsafe` trong `guardrail-fixtures/` hay `target/`.
