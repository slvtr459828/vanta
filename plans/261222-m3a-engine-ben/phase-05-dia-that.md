# Phase 05 — Kiểm đĩa thật trên GitHub

## Context
Report mục 8. `crates/vanta-sim-run/src/bin/kill9_log.rs` (khuôn binary chạy trên backend thật), `crates/vanta-rt-real`
(io_uring qua page cache, không dùng O_DIRECT: `vanta-rt-real/src/lib.rs:136-142`), `.github/workflows/`, tài liệu dm-log-writes ở kernel.org.

## Overview
- Ưu tiên P2 · Done (kiểm đĩa thật xanh, E5 bị bắt) · 1.5w · chạy song song với phase 04a (chỉ cần engine của phase 03). 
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

## Kết quả spike (2026-12-22, runs 51096730261, 51096982152, 51097245079; branch tạm `spike-realdisk`, đã xoá)
- Runner `ubuntu-24.04`, kernel `7.0.0-1020-azure`. `sudo modprobe dm-log-writes`, `dm-flakey`, `dm-mod`, `loop` đều rc=0 (module có sẵn
  dạng `.ko.zst`); `dmsetup targets`: `log-writes v1.1.0`, `flakey v1.5.0`. `/dev/kvm` có (root:kvm), `/dev/loop-control` có. `dmsetup`
  cần `sudo` (`/dev/mapper/control` chỉ root).
- `replay-log`: gói `xfstests` không có trên apt; build từ nguồn được: cài `build-essential libattr1-dev libacl1-dev libaio-dev uuid-dev
  libtool automake autoconf libgdbm-dev xfslibs-dev`, `git clone` xfstests-dev, `make configure && ./configure && make -C src/log-writes`
  (~1 phút, bản 1.1.1). Cờ `--num-entries` (không phải `--number-entries` như usage in ra).
- Đường ống đầy đủ chạy được: ext4 trên `log-writes` (hai loop device), mount, ghi, `replay-log --replay <loop>` tới mark.
- **Chọn (a) dm-log-writes**: có module và `replay-log` build được, nên không cần dự phòng (b)/(c).

## Kết quả chạy (commit `19b7110`, run 51108056347)
Cơ chế: `scripts/realdisk.sh` + `crashtest-engine` (`crates/vanta-sim-run/src/bin/crashtest_engine.rs`) + `.github/workflows/realdisk.yml`.
- **Bản đúng: 100 chu kỳ ghi-crash** (4 shard x 25, seed 0..99), mỗi chu kỳ replay tới MỌI mốc FUA (~60-70) cộng 10 prefix ngẫu nhiên cộng 20
  điểm đảo thứ tự: **9825 điểm kiểm, 0 `open` lỗi, 0 state lệch**, mount ext4 không lỗi lần nào. Chu kỳ 40 commit (trần) hoặc bị `kill -9` sớm hơn
  (kể cả lúc `open`, trước commit đầu).
- **E5 bị bắt trên đĩa thật**, 4/4 shard (e5, 25 chu kỳ, dừng ở lần bắt đầu tiên): `open` lỗi `Corrupt{page}` ở điểm đảo thứ tự (338..1751 điểm
  tới lần bắt đầu tiên). Các lần trước (run 51099951552, 51105305765): E5 bắt 3/4 shard với 20 điểm đảo thứ tự/chu kỳ; không bắt ở một shard trong 500 điểm
  => tỉ lệ thấp, nên job e5 dùng 100 điểm/chu kỳ.
- **Phát hiện quan trọng về mô hình: prefix thuần KHÔNG bắt được E5.** Hai run thử mọi prefix 1..N (6 chu kỳ x 2 shard, 6564 prefix, run
  51101970655): 0 lần bắt. Lý do: ext4 đẩy page theo thứ tự offset nên meta (page 0/1) đi trước dữ liệu, và `open` lùi về meta cũ khi root
  mới chưa tới; chỉ lộ khi một tập con có root nhưng thiếu lá. Phần "chỉ replay tới mốc flush thì không bắt được E5" của spec đúng, nhưng
  "prefix giữa hai mốc" cũng chưa đủ. Nên thêm điểm **đảo thứ tự trong một epoch**: ở prefix c, mọi write trước FLUSH cuối đã bền, các write sau đó tới
  c (cùng epoch) chỉ cần một tập con ngẫu nhiên đáp xuống (write FUA luôn đáp). Đó là hợp đồng thật của đĩa (chỉ FLUSH/FUA áp thứ tự).
- Không đo `ZOMBIE_MAX` (binary không thấy được I/O mồ côi); không kiểm cả cụm, không kiểm log server (theo spec).

## Tiêu chí xong (không chặn cổng M3a): ĐẠT
- [x] Spike đã ghi kết quả, đã chọn cách và nêu lý do.
- [x] Cách (a): replay ít nhất 100 chu kỳ ghi-crash, mỗi chu kỳ gồm mọi mốc FUA cộng ít nhất 10 prefix ngẫu nhiên. Cách (b)/(c):
  ít nhất 1000 lần cắt. Không có điểm nào cho `open` lỗi hoặc state lệch.
- [x] Mutant E5 (meta trước `sync` dữ liệu) bị bắt trên đĩa thật, để chứng minh phép kiểm có răng. Với cách (b)/(c), nếu E5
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
