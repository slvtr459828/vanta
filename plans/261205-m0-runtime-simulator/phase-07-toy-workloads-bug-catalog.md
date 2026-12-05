# Phase 07 — Workload toy + catalog lỗi
<!-- Red Team: F14, F15 — bỏ Echo, checker brute-force, bug kết hợp nhiều lỗi, bug giữ kín -->

## Overview
- Priority: P1 · Effort: 2w · Status: Completed

## Workload
1. **DurableLog**: append-only, mỗi record có checksum, recovery cắt bỏ phần đuôi hỏng. Checker: mọi append đã ack phải còn sau crash, và không record hỏng nào được đọc ra.
2. **PrimaryBackupRegister**: sao chép đồng bộ sang backup, client retry khi timeout. Checker kiểm linearizability của **một register**, bằng brute-force có cắt tỉa (history nhỏ). Checker này là hạt giống cho checker ở M1, không bị vứt đi. Liveness sau khi heal thay cho workload Echo cũ.

## Catalog

| # | Bug | Fault |
|---|---|---|
| B1 | Ack trước khi `sync` | machine crash |
| B2 | Tạo file nhưng không `sync_dir` | machine crash |
| B3 | Không kiểm checksum khi recovery | bit flip, torn |
| B4 | Giả định write bền vững theo tiền tố | mất tập con sector |
| B5 | Retry `sync` sau khi gặp lỗi | sync trả lỗi |
| B6 | Coi timeout là thất bại rồi apply lại, không idempotent | trễ hoặc drop |
| B7 | Ack trước khi backup xác nhận | process crash |
| B8 | Không có timeout, treo khi peer chết im lặng | peer chết im lặng |
| B9 | Đọc stale từ backup bị partition cô lập | partition bất đối xứng |
| B10 | Drop guard ghi marker khi bị kill | process crash |
| B11 | Recovery ghi đè vùng mà zombie write có thể đáp xuống | zombie write |
| C1 | Bug kết hợp: crash **trong lúc recovery** cộng với torn write | 2 lỗi |
| C2 | Bug kết hợp: partition cộng crash primary cộng retry | 3 lỗi |

**Bug giữ kín:** sau khi đóng băng mô hình lỗi, viết thêm 2 bug mới mà **không chỉnh sim** để bắt chúng. Chỉ ghi lại tỷ lệ bắt được. Đây là phép đo độ nhạy thật của sim, tránh việc tinh chỉnh vòng tròn.

## Giới hạn thời gian tinh chỉnh
Tối đa 2 vòng sửa mô hình lỗi hoặc swarm để bắt các bug chưa bị bắt. Sau đó dừng lại, ghi nhận, và quyết định có tiếp tục hay không.

## Success Criteria (số liệu cụ thể chốt sau phase 00)
- [x] Mọi bug B và C bị bắt trong ngân sách seed. Ghi lại số seed cần để bắt bug (trung vị và p95) cho từng bug.
- [x] Hai bản đúng chạy sạch: 10⁴ seed mỗi PR trong CI, 10⁵ seed làm gate, 10⁶ seed chạy soak một lần (ghi chi phí CPU-giờ).
- [x] Báo cáo tỷ lệ bắt được của bug giữ kín (hidden-1 8/10⁵, hidden-2 20,3%; xem `docs/bug-catalog.md`).
