# Phase 04 — Coordinator register chạy riêng (A2)

## Context
- ADR-0016 C1–C5; `crates/vanta-workload/src/linearizability.rs` (WGL), `register.rs`, `hidden_register.rs` (khuôn workload
  register của M0).

## Overview
- Ưu tiên: P1 · Trạng thái: Done · Effort: 1.5w
- Coordinator là vai trò mới, kiểm riêng trước khi recovery dựa vào nó.

## Architecture
- 3 coordinator tĩnh (1/AZ). Trạng thái bền `(promised_gen, value_gen, value)` trong hai slot luân phiên
  `(incarnation, ..., crc)`; ghi đè slot cũ hơn rồi sync rồi mới trả lời.
- `read(g)`: nhận khi `g > promised_gen`; `write(g, v)`: nhận khi `g ≥ promised_gen`, ghi nguyên tử cả ba trường;
  `peek()`: không nâng gì.
- Khởi động: cả hai slot sai, hoặc slot mới nhất sai mà slot kia không liền trước ⇒ `Corrupt`, từ chối mọi thao tác.
  > Đã thay (ADR-0016 mục "Đính chính 2026-12-08"): ghi cả hai slot tuần tự (A sync, B sync, rồi ack), khởi động chọn slot hợp lệ
  > có `incarnation` lớn nhất, đúng một slot hợp lệ thì dùng nó và sửa lại cả hai, cả hai hỏng ⇒ `Corrupt`. Luật "liền trước" bỏ.
- Thư viện phía client (`coord::Client`): `read` / `write` / `peek` tới đa số, lấy `value_gen` lớn nhất; bị từ chối thì
  trả lỗi có kiểu, việc lùi thuộc R5 (phase 06a).
- **Liveness có giả định:**
  <!-- Red Team: coord-register có kiểm liveness với giả định nào - 2026-12-08 -->
  workload kiểm liveness (một ứng viên chạy một mình, không fault mới, đa số coordinator còn `Corrupt`-free và liên lạc được
  ⇒ `read`/`write` xong trong thời gian hữu hạn). Giả định ghi rõ: **tối đa 1 coordinator `Corrupt` mỗi seed** và
  một miền lỗi hỏng tại một thời điểm (fault budget, phase 06b). Ngoài giả định đó register kẹt là kẹt hợp lệ, không phải lỗi
  (phase 06b đếm riêng).

## Requirements
- Workload `coord-register`: 2–4 ứng viên đua, mỗi ứng viên lặp `read(g) → write(g, v)` với `g` tăng; client `peek`.
- **Checker (oracle trạng thái bền, không dùng WGL):**
  <!-- Red Team: tập đã chốt lấy từ trạng thái bền coordinator do harness đọc; phát biểu lại (b); không dùng WGL - 2026-12-08 -->
  tập "đã chốt" lấy từ **trạng thái bền của coordinator do harness đọc** (ground truth: `g` có giá trị chốt khi đa số
  coordinator có `value_gen ≥ g` với cùng giá trị).
  - (a) mỗi `g` có nhiều nhất một giá trị được chốt;
  - (b) `read(g')` thành công trả `value_gen ≥ max g < g'` đã chốt, và giá trị chốt ở `g'` dựng từ giá trị `read(g')` thấy;
  - (c) không thao tác nào thành công trên coordinator đã `Corrupt`;
  - (d) liveness theo giả định trên.
  Không dùng WGL cho coord: mô hình register có điều kiện (`read` nâng `promised_gen`, `write` có điều kiện) phức tạp hơn
  mà không thêm gì so với oracle trạng thái bền.
- Fault: crash process/máy coordinator, xé, bit flip, zombie write, `sync` lỗi, partition, trễ đuôi. Bit flip trên file
  coordinator tắt sau `Corrupt` đầu tiên của seed (ghi lại; quy tắc fault budget đầy đủ ở phase 06b).
- D1, D2, D3 gài và đo (D3 theo oracle "số coordinator `Corrupt` ≤ số đĩa hỏng thật", xem phase 01).

## Related Code Files
- Tạo: `crates/vanta-kv/src/coord.rs`, `crates/vanta-workload/src/coord_register.rs`.
- Sửa: `crates/vanta-kv/src/msg.rs` (golden pin nháp cho `Read`, `Write`, `Peek`).

## Success Criteria (cổng A2)
- <!-- Red Team: cổng trung gian dùng 10⁵, N chỉ ở 05b/06a/06b/07 - 2026-12-08 -->
  `coord-register` 10⁵ seed sạch fault bật.
- D1, D2, D3 bắt ≤ 10⁴ seed.
- Test thuần (không sim) cho layout hai slot: mọi tổ hợp slot hỏng/xé ra đúng trạng thái hoặc `Corrupt`.

## KHÔNG làm
- Membership change, khôi phục coordinator hỏng (M5).
- Backoff ứng viên (phase 06a, R5).
- Dùng WGL cho coord-register.

## Kết quả cổng A2 (2026-12-08)
- `coord-register` 10⁵ seed fault bật sạch: GitHub Actions `soak` run 48041814620 (10 shard × 10⁴, `--min-crash-sites 10`), commit `79dd9d1`.
- 10⁴ seed (CI mỗi push) và `--faults off` 10³ sạch; D1 p = 85,93%, D2 p = 22,13%, D3 p = 0,27% ở 10⁴ (số đo ở `docs/bug-catalog.md`).
- Lỗ hổng C4 (rot slot mới nhất đã ack ⇒ lùi lời hứa, seed 4534) đóng bằng ghi cả hai slot tuần tự; ADR-0016 có mục Đính chính.
- `FORMAT_EPOCH` 1 → 2 và `SEED_EPOCH` 11 → 12 đã tăng ở commit `288f879`; phase 02 hoà vào đó, không tăng lại.
