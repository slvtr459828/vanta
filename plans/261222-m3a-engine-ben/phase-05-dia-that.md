# Phase 05 — Kiểm đĩa thật trên GitHub

## Context
Report mục 8. `crates/vanta-sim-run/src/bin/kill9_log.rs` (khuôn binary chạy trên backend thật), `crates/vanta-rt-real`
(io_uring qua page cache, không dùng O_DIRECT: `vanta-rt-real/src/lib.rs:136-142`), `.github/workflows/`, tài liệu dm-log-writes ở kernel.org.

## Overview
- Ưu tiên P2 · Pending · 1.5w · chạy song song với phase 04a (chỉ cần engine của phase 03). 
  <!-- Updated: Validation Session 1 - 2026-12-22 --> **Không chặn cổng M3a**: kết quả ghi vào bảng cổng, đỏ thì báo lại. Thành điều kiện chặn
  ở M3b, khi cắt log làm page hỏng thành mất dữ liệu thật.
- <!-- Red Team: rủi ro thật là page cache, không phải O_DIRECT - 2026-12-22 --> Sim không mô hình hoá metadata ext4, kích
  thước file sau `set_len`, và việc `fdatasync` qua page cache có phủ cả phần nối dài file hay không. Phase này kiểm chính
  engine trên đĩa thật.

## Cổng chặn
Nếu không làm: hợp đồng đĩa chỉ đúng trong sim. Một giả định sai về backend thật (ví dụ kích thước file sau `set_len`, `fdatasync`
có phủ metadata nối dài file không) sẽ chỉ lộ ra khi triển khai. Phiên bản nhỏ nhất: một binary, một
workflow, một chế độ replay.

## Các bước
1. **Spike, một job GitHub** (`workflow_dispatch`, branch tạm, xoá sau khi xong): `uname -r`, `sudo modprobe dm-log-writes`,
   `sudo modprobe dm-flakey`, `losetup`, `ls /dev/kvm`, cùng phiên bản `dmsetup` và `replay-log` (xfstests, build từ
   nguồn nếu không có gói). Ghi kết quả vào phase này.
2. **Chọn cách, theo kết quả spike:**
   - <!-- Red Team: E5 chỉ lộ giữa hai mốc flush - 2026-12-22 --> (a) **dm-log-writes** có: ext4 trên `log-writes` (hai
     loop device). Binary ghi rồi crash bằng `kill -9`. Replay tới **prefix bất kỳ** của log ghi (`replay-log --limit N`
     với N rút ngẫu nhiên, cộng mọi mốc FUA), mount, chạy kiểm. Chỉ replay tới mốc flush thì không bắt được E5: thứ tự
     `[meta][data][FLUSH]` nhất quán ở mọi mốc flush, chỉ lộ ở prefix giữa hai mốc.
   - (b) Không có dm-log-writes nhưng có dm-flakey: chuyển sang `drop_writes` tại điểm ngẫu nhiên (bao gồm giữa hai `sync`
     của một commit), remount, rồi kiểm. Lặp N lần.
   - (c) Không có cả hai nhưng có `/dev/kvm`: VM qemu bị kill (cắt điện VM). Nếu cả ba đều không có thì dừng và báo lại;
     không tự dựng hạ tầng ngoài GitHub.
3. **Binary `crashtest_engine`** (`vanta-sim-run`, crate miễn trừ): mở engine trên đường dẫn được cho, chạy chuỗi batch
   theo seed, ghi oracle vào một file trên **đĩa khác**: <!-- Red Team: oracle ghi trước commit - 2026-12-22 --> **trước**
   mỗi `commit` ghi `(D' dự định, digest state tại D')` và `sync`, sau khi `Ok` ghi dấu đã xong. Tên file engine phẳng
   (`eng-crash`), dùng `set_disk_root`. Chế độ `--check`: `open`, đọc toàn bộ cây, đối chiếu với oracle. `D` phải là một
   `D'` đã ghi trong oracle, không nhỏ hơn `D` cuối cùng đã xong trước điểm replay, và state phải khớp digest tại `D` đó.
4. **Workflow `realdisk.yml`**: `workflow_dispatch` cộng lịch hằng tuần, N seed mỗi lần chạy. Không chạy trong mỗi push.

## Tiêu chí xong (không chặn cổng M3a)
- Spike đã ghi kết quả, đã chọn cách và nêu lý do.
- Cách (a): replay ít nhất 100 chu kỳ ghi-crash, mỗi chu kỳ gồm mọi mốc FUA cộng ít nhất 10 prefix ngẫu nhiên. Cách (b)/(c):
  ít nhất 1000 lần cắt. Không có điểm nào cho `open` lỗi hoặc state lệch.
- Mutant E5 (meta trước `sync` dữ liệu) bị bắt trên đĩa thật, để chứng minh phép kiểm có răng. Với cách (b)/(c), nếu E5
  không lộ trong ngân sách job thì ghi rõ cách đó yếu hơn (a), không coi là đạt.

## Rủi ro
- **Kernel runner không có module.** Đã có dự phòng (b) và (c). Nếu cả hai đều không có thì báo lại và ghi vào bảng cổng;
  M3a vẫn đóng được, nhưng M3b không đóng được khi chưa có đường kiểm đĩa thật. Không tự hạ tiêu chí.
- **`replay-log` phải build từ xfstests**, nên thời gian job tăng. Cache bản build bằng `actions/cache`.

## KHÔNG làm
- Chạy ở local (cần root, loop device, dễ làm hỏng máy dev).
- Kiểm cả cụm trên đĩa thật (chưa có launcher cụm thật; M5).
- Kiểm `ZOMBIE_MAX` trên kernel thật (ghi lại số đo nếu binary thấy được, nhưng không dựng phép kiểm riêng).
- Kiểm log server hay coordinator trên dm-log-writes (đã có `kill9_log`; mở rộng khi trả nợ 1 ở M3b).
