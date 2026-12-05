# Phase 03b — Checker witness và fixture đột biến đầu tiên

## Context
- ADR-0015 V4–V6; brainstorm M1 mục "Quyết định đã chốt" 3; phase 03a (history, barrier, log).

## Overview
- Ưu tiên: P1 · Trạng thái: Pending · Effort: 2w
- Viết checker witness theo **thứ tự tuần tự `(cv, idx)`** và chứng minh nó có răng bằng nhiều loại vi phạm, không
  chỉ một. Kết thúc khi checker báo vi phạm trên hệ chưa có resolver và trên các đột biến K4, K5.

## Architecture
- **Checker witness (`vanta-workload::witness`)**: hàm thuần trên history + log đã kéo sau barrier.
  - **Bước 0 (đối chiếu log ↔ history):** ánh xạ mỗi `TxnSlice` về transaction qua marker. Quy tắc:
    - `Committed(cv, idx)` phải xuất hiện ở đúng `(cv, idx)`; thiếu ⇒ `SafetyViolation`.
    - `Aborted` không được xuất hiện.
    - `Unknown` lấy `(cv, idx)` từ log nếu có; không có thì coi là chưa commit.
    - Slice có marker không khớp transaction nào trong history ⇒ `SafetyViolation`: history không bao giờ mất dấu
      transaction (client chết giữa chừng vẫn có `Unknown`), nên slice không chủ là ghi do hệ bịa. Slice không có
      marker, hoặc hai slice cùng marker ⇒ `SafetyViolation`.
  - **Log tự nhất quán:** version tăng nghiêm ngặt, chuỗi `prev` liền.
  - **(a) Thời gian thực:** `ack(T1) < invoke(T2)` ⇒ `(cv, idx)(T1) < (cv, idx)(T2)` (cả hai ghi) và
    `rv(T2) ≥ cv(T1)`. Sắp theo thời gian + max chạy, O(n log n).
  - **(b) Replay theo thứ tự tuần tự:** áp các slice theo `(cv, idx)` lên `BTreeMap`.
    - Transaction **đã commit** (kể cả Unknown đã commit): mọi lần đọc phải khớp trạng thái **ngay trước `(cv, idx)`**
      của nó, cộng write set của chính nó trước lần đọc đó. Đây là điều kiện serializable; kiểm tại `rv` chỉ chứng
      minh snapshot isolation (red-team mục 1).
    - Transaction `Aborted`/Unknown chưa commit: đọc phải khớp snapshot tại `rv` (client đã quan sát nó).
    - `get_range` có `limit`: tái tính tập kết quả kỳ vọng từ range yêu cầu và `limit` đã ghi trong history.
  - Kết quả: `Pass | SafetyViolation(thông điệp tất định: transaction, key, mong đợi, thấy)`.
- **Fixture đột biến** (`BugFlags` runtime, CỐ Ý fail, không golden):
  - `NoResolver`: hệ của phase 03a với transaction đọc-ghi tranh chấp.
  - `K4`: storage trả đọc khi `applied < rv`.
  - `K5`: proxy ack client ngay khi gửi `append`; append lỗi/timeout thì bỏ batch (lộ được dưới conn drop/partition).

## Requirements
- Test đơn vị của checker, history tay, mỗi ca đúng verdict: vi phạm (a); lost update; write skew; đọc sai trong cùng
  batch (T2 đọc giá trị trước khi T1 cùng batch ghi, T1 đứng trước); marker thiếu/trùng; marker mồ côi (vi phạm); đọc từ tương lai; `rv >= cv`; đọc mà thiếu `rv`; unknown đã
  commit; unknown chưa commit; read-your-writes; `get_range` có `limit`.
- Kiểm chéo một lần với WGL (`linearizability.rs`) trên vài history một-key viết tay (cross-check gate đầy đủ ở phase 06).
- `NoResolver` bị báo `SafetyViolation` trong ≤ 10³ seed; `K4`, `K5` bị bắt trong ≤ 10⁴ seed (K5 cần bật conn drop
  hoặc partition proxy↔log ở mức tối thiểu). Ghi số đo.
- Bản đúng (ghi mù/chỉ đọc) pass 10⁴ seed với checker thật.
- Đo chi phí checker so với chi phí chạy.

## Related Code Files
- Tạo: `crates/vanta-workload/src/witness.rs`.
- Sửa: `crates/vanta-workload/src/{kv_random,lib}.rs`, `crates/vanta-kv/src/{storage,proxy}.rs` (tham số đột biến),
  `scripts/ci.sh`.

## Success Criteria
- Các mục Requirements; fixture đột biến đăng ký như catalog M0 (CỐ Ý fail).

## KHÔNG làm
- Elle, tìm chu trình phụ thuộc tổng quát (witness đã có thứ tự tuần tự do hệ khai báo).
- Shrinking history.

## Risk
- Checker sai thì mọi gate sau vô nghĩa. Lưới: test tay đủ ca, nhiều loại đột biến ngay ở đây, WGL ở phase 06.
- Cờ đột biến trong `vanta-kv`: struct `BugFlags` truyền lúc dựng vai trò, mặc định tắt, không `cfg`, không tham số
  kiểu (validation 1).
