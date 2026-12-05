# Phase 00 — Spike đo đạc (bỏ đi sau khi xong)
<!-- Red Team: F12 — gate số liệu phải dựa trên đo đạc, không đoán -->

## Overview
- Priority: P1 · Effort: 3d · Status: Completed
- Code của spike sẽ bị **xóa**. Chỉ giữ lại con số đo được và các bài học.

## Mục tiêu
Trả lời ba câu hỏi trước khi chốt layout dữ liệu của sim:
1. Executor tối giản (slab + ready + timer BTreeMap) chạy được bao nhiêu seed/giây trên một workload ~10 giây thời gian giả lập?
2. Disk sim lưu hai lớp theo sector (512B) tốn bao nhiêu trên một ghi 64 KiB? So sánh hai cách: map theo sector, và extent list kèm overlay COW.
3. Hash digest cho mọi sự kiện (gồm cả hash payload) tốn bao nhiêu phần trăm?

## Success Criteria
- Có một bảng số liệu ghi vào `plan.md` mục "Số đo spike". Các gate ở phase 06/07 được viết lại bằng chính các số này.
- Chọn xong cấu trúc dữ liệu cho Disk sim, kèm lý do.

## KHÔNG làm
Không viết API sạch, không viết test, không lưu code.
