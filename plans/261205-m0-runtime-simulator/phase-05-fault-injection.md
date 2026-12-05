# Phase 05 — Fault injection + buggify
<!-- Red Team: F1(zombie write), F4, F10, F11, F15(hoãn fault chưa có bug) -->

## Overview
- Priority: P1 · Effort: 2w · Status: Completed

## Luật
**Mỗi fault đưa vào M0 phải có ít nhất một bug trong catalog (phase 07) chứng minh nó.** Fault chưa có bug thì hoãn sang milestone đầu tiên cần tới nó.

| Fault | M0? | Bug chứng minh |
|---|---|---|
| Machine crash: mất tập con sector của `pending` | Có | B1, B4 |
| Torn ở ranh giới 512B | Có | B3, B4 |
| Metadata chưa `sync_dir` thì mất | Có | B2 |
| `sync` trả lỗi | Có | B5 |
| Bit flip lúc lưu | Có | B3 |
| Zombie write: write của incarnation cũ đáp xuống sau khi restart | Có | B11 |
| Process crash (disk còn nguyên) | Có | B7, B10 |
| Trễ đuôi dài, drop kết nối | Có | B6 |
| Partition (đối xứng và bất đối xứng) theo domain | Có | B8, B9 |
| Peer chết im lặng | Có | B8 |
| Misdirected write, latent sector error, đĩa đầy | Hoãn → M3 | (viết kèm bug trong M3) |
| Băng thông giới hạn | Hoãn → M2 | |
| Pause process | Hoãn → M2 | Spec chốt ngay: khi pause, **đồng hồ vẫn chạy**, task không được poll, timer dồn lại và kích hoạt hàng loạt khi resume. Độ lệch và trôi đồng hồ giữa các process đã có từ phase 03 |

## Lấy mẫu
**Chỉ dùng số nguyên**: phân phối độ trễ đuôi dài lấy bằng bảng tra fixed-point. Không dùng `f64` trong sim (lint ở phase 01). Lý do: libm khác nhau giữa các máy sẽ làm lệch kết quả repro.

## Buggify
`buggify!()` đặt ở callsite. Trạng thái bật/tắt nằm trong `ctx` của executor, key là `(file, line, column)`. Không có static.

## Hiện thực
Mô hình, tham số, bộ đếm, driver, buggify và spec pause process: `docs/fault-model.md`. Code: `crates/vanta-rt/src/sim/faults.rs`
cùng các điểm cắm ở `sim/{mod,disk,net,store}.rs`. Test: `crates/vanta-rt/tests/faults.rs`, `tests/buggify_off.rs`.
Đã sửa nợ phase 03: partition có heal (giữ gói theo thứ tự, giao lúc heal), bỏ "kẹt vĩnh viễn" (`wire_dead`).

## Success Criteria
- [x] Mỗi fault có test cho thấy nó thật sự xảy ra (`tests/faults.rs`, bộ đếm `FaultKind` tăng).
- [x] Mỗi fault đều có bug tương ứng trong catalog ở phase 07 (`docs/bug-catalog.md`).
- [x] Test zombie write: write phát ra trước khi process chết, đáp xuống sau khi restart, và có thể quan sát được
  (`zombie_write_lands_after_restart_and_clobbers_recovery`).
- [x] Tất định khi bật fault: 1000 seed x 2 lần cùng digest; tắt fault thì golden digest không đổi.
