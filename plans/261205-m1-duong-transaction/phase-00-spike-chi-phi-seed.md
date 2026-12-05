# Phase 00 — Spike đo chi phí seed (code bỏ đi)

## Overview
- Ưu tiên: P1 · Trạng thái: Pending · Effort: 4d
- Mục đích: có số thật trước khi chốt số seed của gate và ước lượng. M0 đo smoke ≈ 1 ms/seed. M1 có 6+ process,
  RPC, history dài và checker, nên có thể nặng hơn 10–50 lần.

## Requirements
- Một file spike trong scratch (không commit), dùng `vanta_rt` dưới `--cfg vanta_sim`:
  - 6 process trên 6 machine (3 AZ): seq, proxy, resolver, log, storage, cùng 3 process client.
  - Message giả có độ dài (không cần codec thật). Mỗi transaction: GRV → 2–4 lần đọc từ storage → commit
    (proxy → seq → resolver → log → ack) → storage kéo từ log. Proxy giữ chuỗi `(prev, v)` thật, một batch đang bay
    (đây là phần rủi ro nhất của phase 03a, phải có trong số đo).
  - Crash storage 3–5 lần mỗi seed, storage kéo lại log từ 0 (đo chi phí replay lặp, red-team mục 15).
  - History ghi lại mọi op; "checker" giả: sắp theo `(cv, idx)` rồi replay một `BTreeMap` và đối chiếu đọc (đo chi
    phí O(n log n)).
  - Đo xác suất mỗi seed rơi vào tổ hợp "storage crash ∧ partition proxy↔log cùng lúc" với `Driver` hiện có (đầu vào
    cho C1, red-team mục 13).
- Đo, release, trung vị của 7 lần chạy, 10 s giả lập/seed: ms/seed, poll/seed, event/seed, số transaction/seed,
  chi phí checker so với chi phí chạy, alloc/seed.

## Success Criteria
- Bảng số đo ghi vào `plan.md` (mục "Số đo spike"), kèm giới hạn của số đo.
- Chốt: số transaction/seed mục tiêu, `FAULT_WINDOW`, số seed cho PR (10⁴?) và gate (10⁶ hay giảm), ngân sách
  checker. Quy tắc: nếu > 100 ms/seed thì giảm 10⁶ theo bảng M0 **trước khi** bàn bỏ gate.
- Code spike đã xoá.

## KHÔNG làm
- Tối ưu executor (bài học M0: không phải nút cổ chai).
- Viết bất kỳ code nào sẽ giữ lại.

## Risk
- Spike nhẹ hơn thật (không resolver thật). Ghi rõ hệ số an toàn đã dùng; đo lại sau phase 03a và phase 05, cập nhật
  bảng nếu lệch > 2×. Gate cuối dùng số đo từ phase 05, không từ spike.
