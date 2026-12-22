# Phase 01b — Pause trong executor; D12 đo dưới pause

<!-- Red Team: tách pause khỏi đường găng, bỏ P1 nhân tạo - 2026-12-22 -->

## Context
`docs/fault-model.md:223-232` (spec Pause đã chốt), `crates/vanta-rt/src/exec/mod.rs` (1180/1500 dòng; hàng đợi task,
timer), `crates/vanta-sim/src/swarm.rs`, `docs/bug-catalog.md:413,456,469-487` (D12: 1,11% ở 10⁴ seed; tắt
`process_crash` còn 5/3000; tắt hết fault 0/3000), trade-off M2a "D12 chưa đo dưới pause".

## Overview
- Ưu tiên P2 · Done · 1w · track riêng trong M3a <!-- Updated: Validation Session 1 - 2026-12-22 -->, không chặn phase 02–03, phải xong trước 04a.
- Pause không liên quan tới engine. Nó nằm trong M3a chỉ vì là việc treo từ M2a.

## Vì sao bỏ P1
Red team chỉ ra: P1 ("GRV trả từ cache trong lease") gần trùng D12. Cửa sổ mà pause có ích là khoảng giữa kiểm lease và
gửi reply. Nếu khoảng đó chỉ là một lần yield thì nó rộng 0 sim-time, và pause không bao giờ chen vào được. Muốn p đo được
thì phải thêm `sleep` nhân tạo, tức một bug sinh ra để chỉ pause bắt được, nên ablation "tắt pause thì p thấp hơn" thành
vòng tròn. Bằng chứng thật cho pause là **D12 đo dưới pause**, cộng mọi bug M2a mà pause làm lộ ra.

## Yêu cầu
1. **Pause** (`FaultKind::Pause`, `pause_every`, `pause_len_max`, thêm ở cuối): đúng spec. Đồng hồ vẫn chạy, task không
   được poll, wake chỉ đặt cờ `queued`, timer đến hạn dồn lại và nổ hết theo khoá `(hạn, nguồn, seq)` khi resume, I/O đang
   bay vẫn hoàn tất, socket giữ nguyên, kill một process đang pause là hợp lệ. Đích pause giống đích crash process
   (`Targets`), máy 0 không bao giờ là đích.
2. **Trần dòng:** nếu `exec/mod.rs` vượt 1500, tách phần pause sang `exec/pause.rs`.
3. **D12 dưới pause:** đo p trên 10⁴ seed khi bật pause, và khi `--disable-fault pause`. Ghi cả hai vào `bug-catalog.md`.
4. Bug M2a mà pause làm lộ (ví dụ giả định thời gian của failure detector) là bug thật: sửa, ghi vào catalog kèm bản sửa,
   và nếu có thể thì dùng làm bug chứng minh cho pause.
5. Núm swarm cho pause mặc định tắt cho workload `kv-*` cho tới lần tăng `SEED_EPOCH` ở phase 04a.

## Tiêu chí xong
- Test executor: timer hết hạn trong lúc pause nổ đúng thứ tự khi resume; kill trong lúc pause; I/O hoàn tất trong lúc
  pause. Digest không đổi khi pause tắt.
- D12 dưới pause đã đo và ghi lại. Pause có ít nhất một bằng chứng: D12 có p dưới pause cao hơn hẳn khi tắt pause, hoặc
  một bug M2a thật mà pause làm lộ. Nếu không có cái nào thì ghi rõ "pause chưa có bug chứng minh" và báo lại, không bịa
  mutant.
- (Còn mở, chạy cùng 04a) 4 `kv-*` sạch ở 10⁵ seed khi bật pause (chạy cùng soak của phase 04a để không tốn thêm một vòng).

## KHÔNG làm
- Mutant P1 hay bất kỳ `sleep` nhân tạo nào để pause có việc làm.
- Thêm lease hay cache GRV vào bản đúng.
- Sửa gì trong `vanta-btree`.
