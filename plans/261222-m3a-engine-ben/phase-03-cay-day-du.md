# Phase 03 — Xoá, range scan, overflow, cache nhỏ; đo ms/seed tầng E

## Context
Phase 02 (`vanta-btree`, workload `btree-engine`), ADR-0018 (overflow, `MAX_KEY`/`MAX_VALUE`), report mục 3 (ngân sách
tầng E), `crates/vanta-workload/src/kv_harness.rs:978` (preload dùng value 128 KiB, nên storage phase 04a cần overflow).

## Overview
- Ưu tiên P1 · Done, cổng 3a-2 xanh (xem `docs/bug-catalog.md`, phase 03) · 1.5w.
- Engine đủ cho storage dùng: xoá, đọc khoảng, value lớn. Đo chi phí tầng E để chốt ngân sách 10⁷.

## Yêu cầu
1. **Xoá:** `None` trong batch xoá key. Leaf rỗng thì gỡ khỏi cha; branch còn một con thì thu về con đó (root cũng vậy).
   Không merge hay rebalance page thiếu (trade-off trong plan.md).
2. **`range(r: KeyRange, limit) -> Result<Vec<(Key, Value)>, EngineError>`:** đọc ở root đã bền và giữ vé đọc suốt lượt
   scan. Thứ tự tăng dần, `[begin, end)`, dừng ở `limit`. Không cần con trỏ anh em giữa các leaf: đi xuống lại từ cha (COW
   làm con trỏ anh em đắt, vì sửa một leaf phải chép cả anh em của nó).
3. **Overflow:** value > `INLINE_MAX` thì cell leaf chỉ giữ `(vlen, page_no đầu, write_gen đầu)`. Chuỗi overflow là các
   page `kind = overflow`, mỗi page mang `(next_no, next_write_gen)` và được kiểm như page cây. COW chép cả chuỗi khi value
   đổi. Value không đổi thì leaf mới trỏ lại chuỗi cũ, nên chuỗi chỉ được nhả khi không còn cây đã bền nào trỏ tới (phòng
   E12). Chốt `INLINE_MAX` sao cho một leaf chứa được ít nhất 4 cell có key tối đa.
4. **Đi cây lúc `open`** đánh dấu cả page overflow là sống. <!-- Red Team: open O(lịch sử) - 2026-12-22 --> Đo thời gian
   `open` (sim-time và số page đọc) theo số page sống, ghi vào catalog. Đây là dữ liệu cho trade-off "đi cây lúc `open`".
5. **Workload `btree-engine` mở rộng:** xen xoá, range (so với `BTreeMap::range` của mô hình, kể cả `limit`), value lớn
   theo phân bố đuôi dài lên tới `MAX_VALUE`, xoá cả khoảng để gỡ page rỗng nhiều tầng.
6. **Đo ms/seed tầng E:** 7 vòng × 300 seed, `-j 1`, cùng job với `kv-random` của M2a (khuôn workflow tạm của brainstorm:
   tạo trên branch tạm, đo xong thì xoá branch). Ghi trung vị vào plan.md mục Ngân sách.

## Tiêu chí xong (cổng 3a-2)
- E11..E13 mỗi bug bị bắt trong ≤ 10⁴ seed; E1..E10 vẫn bị bắt.
- Bản đúng sạch ở **10⁶ seed** (`soak.yml`, 10 shard × 10⁵).
- ms/seed tầng E ≤ 30 ms. Vượt thì dừng và báo lại (điểm dừng 2 của plan.md), không tự giảm workload.
- Với số vừa đo, tính lại CPU-h của E 10⁷ và ghi vào plan.md.
- Thời gian `open` đã đo theo số page sống.

## Kết quả hiện thực (local)
- `INLINE_MAX` = 320 B (không phải "≥ 4 cell key tối đa": bốn cell key 1 KiB không bao giờ vừa page 4 KiB; bảo đảm được ba). Cell overflow dùng bit 31 của `vlen`, không đổi format cell cũ, `PAGE_EPOCH` giữ 1. ADR-0018 E-9, E-12.
- `btree-engine` bản đúng 3000 seed xanh; E1..E14 bị bắt trong 1000 seed (E11 795, E12 867, E13 795). Chi tiết, thời gian `open` theo số page sống và ms/seed local: `docs/bug-catalog.md`, mục "Phase 03".
- ms/seed local `-j 1`: trước ~38 ms, sau ~46 ms (+20%), nguồn là CPU đọc chuỗi overflow (crc32c vô hướng). Bản cũ đã > 30 ms ở máy này, nên điểm dừng 2 chỉ quyết được bằng số đo trên GitHub (xem dưới).

## Lệnh cổng (chạy trên GitHub, không chạy local)
- Bản đúng 10⁶: `gh workflow run soak.yml -f workloads='["btree-engine"]' -f seeds_per_shard=100000 -f shards='[0,1,2,3,4,5,6,7,8,9]' -f args='--liveness-k 3'`.
- Mutant 10⁴ (mỗi job phải ĐỎ; số seed đỏ đọc ở dòng `pass=.. fail=..` của `out.txt`): `gh workflow run soak.yml -f workloads='["btree-engine-e1","btree-engine-e2","btree-engine-e3","btree-engine-e4","btree-engine-e5","btree-engine-e6","btree-engine-e7","btree-engine-e8","btree-engine-e9","btree-engine-e10","btree-engine-e11","btree-engine-e12","btree-engine-e13","btree-engine-e14"]' -f seeds_per_shard=10000 -f shards='[0]' -f args='--liveness-k 3'`.
- ms/seed tầng E (điểm dừng 2: > 30 ms): trong CÙNG một job với `kv-random`, 7 vòng, mỗi vòng `vsim run --workload btree-engine --seeds 0..300 -j 1` và `vsim run --workload kv-random --seeds 0..300 -j 1 --liveness-k 3`; lấy `ms/seed: median` của từng vòng rồi trung vị 7 vòng. Ghi vào plan.md mục Ngân sách và tính lại CPU-h của E 10⁷.

## Rủi ro
- **Range scan chồng với commit** là chỗ E9 dễ quay lại: scan dài giữ vé đọc qua nhiều `await`. Workload phải có scan dài
  chạy cùng lúc với nhiều commit liên tiếp.
- **Value 128 KiB làm mỗi commit ghi nhiều page**, nên ms/seed tăng. Giữ value lớn ở tỉ lệ nhỏ (ví dụ 1%), đủ để phủ chuỗi
  overflow mà không chi phối chi phí.

## KHÔNG làm
- Merge/rebalance, con trỏ anh em, prefix compression.
- Iterator lười hay streaming range (storage chỉ cần `limit`).
- Scrub (M3b).
