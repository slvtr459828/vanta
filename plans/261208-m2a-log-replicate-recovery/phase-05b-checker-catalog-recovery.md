# Phase 05b — Checker R6 và catalog recovery (A3)

## Context
- ADR-0017 R6; `crates/vanta-workload/src/witness.rs` (`too_old` chỉ hợp lệ khi vượt WINDOW, mục (c) quanh dòng 540);
  `docs/bug-catalog.md`.

## Overview
- Ưu tiên: P1 · Trạng thái: Done (cổng A3 đạt 2026-12-10) · Effort: 1.5w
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

## Kết quả (2026-12-09, đo cục bộ; số đầy đủ ở `docs/bug-catalog.md` "Số đo phase 05b")
- Checker R6: `History.gens` lấy từ `Probe::chosen()` (master ghi sau `write(g)` ok); witness mục (d): `too_old` chỉ khi vượt `WINDOW` hoặc `rv < RV` của gen đã chốt
  trước response; commit ở gen `g'` phải có `rv >= RV(g')`. Phần nới của 05a đã gỡ. K7 về bảng test (`M2A_BUGS`).
- 4 workload gate (`kv-random`, `kv-bank`, `kv-write-skew`, `kv-register`) × 10⁴ seed sạch cục bộ; 10⁶ chạy ở CI (không chạy cục bộ).
- D5-D14 + K7 đều bắt ≤ 10⁴ seed (p: D5 32%, D6 4,25%, D7 57%, D8 44%, D9 33%, D10 0,81%, D11 46%, D12 1,11% sau sửa `Grv(0)`, D13 5,2%, D14 23%, K7 0,02%). D5/D8/D10/D11 cần lịch tường
  minh (`kv_sched.rs`; ở lịch thường D5 1/2000, D8/D10/D11 0/2000), có workload đối chứng `kv-dN-ctl` sạch 3000 seed.
- Quyết định K8: xoá fixture `kv-k8` khỏi `kv-random` (trùng `log-server-k8` và D17; chỉ bị bắt bằng assert storage); giữ cờ cho `log-server-k8`.
- Checker sau `Lock`: không thêm kiểm; commit đã ack bị recovery bỏ thành `Committed` không có trong log cuối, `match_log` đã bắt.
- Cờ bug tắt không đổi digest bản đúng. `SEED_EPOCH` cuối 16 (tăng ở hai vòng sửa harness dưới đây, không do cờ). `golden/allocs.txt` đổi có chủ ý.
- `scripts/ci.sh`: thêm `VANTA_SKIP_QEMU=1` bỏ bước qemu (mặc định vẫn chạy).

## Kết quả cổng A3 (2026-12-10)
- **Đạt** ở `79151a3`: soak 10⁶ × 4 workload (run 48565167518, 40/40 shard xanh, `--liveness-k 3`), ci 48565169270, cross-arch 48565169168.
- Dùng 3/3 vòng sửa, cả ba ở client/harness, không đổi ADR:
  1. `bf5d99a`: `Client::begin` coi `Grv(0)` (proxy hết `COMMIT_WAIT`) là `Error::Reset`, không phải read version 0.
  2. `18d5cfe` (run 48284058429 đỏ 9 seed liveness): `STALE_PULLS` dò lại `CoreState` khi kéo log rỗng; `revive_logs` dựng cả log của gen cao hơn gen chốt. Epoch 15.
  3. `79151a3` (run 48340571392 đỏ 20 seed panic `Log{resp: Gap}` / `record độ dài khác chỉ mục`): vòng 2 dựng lại log cũ trên máy đã có log mới, hai process ghi chung file; chỉ dựng lại log mới nhất của máy (`newest_log_on_machine`). Epoch 16.
- Chi tiết nguyên nhân ở `plan.md` mục số đo/quyết định.
