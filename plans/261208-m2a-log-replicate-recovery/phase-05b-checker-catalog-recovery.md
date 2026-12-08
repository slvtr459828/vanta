# Phase 05b — Checker R6 và catalog recovery (A3)

## Context
- ADR-0017 R6; `crates/vanta-workload/src/witness.rs` (`too_old` chỉ hợp lệ khi vượt WINDOW, mục (c) quanh dòng 540);
  `docs/bug-catalog.md`.

## Overview
- Ưu tiên: P1 · Trạng thái: Pending · Effort: 1.5w
- Siết checker lại sau khi 05a nới, rồi chứng minh checker bắt mọi lỗ hổng red team tìm ra.

## Requirements
- <!-- Red Team: thời điểm chốt gen lấy từ sự kiện master ghi "write ok" vào history - 2026-12-08 -->
  History ghi `(gen, RV, thời điểm write(g) thành công)` cho mọi thế hệ đã chốt. **Thời điểm chốt gen lấy từ sự kiện master
  ghi "write ok" vào history** (không phải harness đọc register sau recovery).
- Witness: `too_old` hợp lệ khi vượt WINDOW, hoặc khi `rv < RV` của một thế hệ có `write` thành công trước response.
  Ngoài hai trường hợp đó là vi phạm (bỏ phần nới của 05a).
- <!-- Red Team: kiểm đối xứng transaction commit ở gen g' phải có rv ≥ RV(g') cho D11 - 2026-12-08 -->
  **Kiểm đối xứng:** transaction commit ở gen `g'` phải có `rv ≥ RV(g')` (nếu không, resolver mới đã bỏ sót `too_old`: bắt D11
  từ phía commit chứ không chỉ phía từ chối).
- Gài và đo D5–D14 (bảng phase 01; D4 gộp, D17, D18 đã đo ở phase 02). Mỗi bug: p ở 10⁴ seed, seed fail nhỏ nhất, ablation
  fault (như M1 06b). D8 và D10 dùng lịch chaos tường minh theo bảng phase 01 (D8: tiêu chí bắt là mất commit đã ack).
- Bug nào không lộ ≤ 10⁴: thêm lịch chaos tường minh (như C1 của M1), không nới ngân sách.

## Success Criteria (cổng A3)
- 4 workload gate × N (10⁶) seed sạch với crash mọi vai trò lõi, recovery do harness kích.
- D5–D14 bắt ≤ 10⁴ seed; số đo vào `docs/bug-catalog.md` mục "M2a".
- Cờ bug tắt không đổi digest bản đúng.

## KHÔNG làm
- Bug của failure detector (D16, phase 06a), ablation D8 dưới mất AZ (phase 06b).
