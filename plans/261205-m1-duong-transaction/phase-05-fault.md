# Phase 05 — Fault: crash storage/client, kết quả chưa biết, liveness

## Context
- `docs/fault-model.md` mục M1 (phase 01); `crates/vanta-sim/src/workload.rs` (`fault_phase`, `heal_phase`);
  `crates/vanta-rt/src/sim/faults.rs` (`Driver`, `Targets`).

## Overview
- Ưu tiên: P1 · Trạng thái: Done · Effort: 2.5w
- Bật mô hình lỗi M1 trên `kv-random` và sửa mọi chỗ hệ thống gãy.

## Key Insights
- `Driver` dùng `Targets.machines` cho cả crash machine lẫn partition. M1 không crash machine, nhưng cần partition
  giữa các machine của vai trò ⇒ **tắt `MachineCrash` bằng `swarm::disable`**, đưa mọi machine (trừ machine 0) vào
  `Targets.machines` để partition, và chỉ đưa process client và storage vào `Targets.processes` để crash. Không cần
  sửa `vanta-rt`. Workload gọi `disable` trên `ctx.faults` trước `fault_phase` và bật `rechunk_ppm` (phase 02).
- `Driver` chọn đích không theo vai trò: phần lớn partition rơi vào cặp vô nghĩa (client↔client). Dùng số đo phase 00
  về xác suất tổ hợp "storage crash ∧ partition proxy↔log"; nếu quá thấp cho C1 thì workload dựng thêm partition
  tường minh bằng `sim::partition` giữa các vai trò quan trọng (API có sẵn), không sửa `Driver`.
- Crash process storage khi machine còn sống ⇒ peer thấy `Reset` (hợp đồng Net). Cái chết im lặng của storage chỉ
  đến từ partition; chấp nhận ở M1 (trade-off: crash machine đưa sang M2).
- Fault đĩa không áp dụng (M1 không dùng đĩa); coverage chỉ đòi các loại mà workload chạm, như cách `register` của M0
  làm trong `scripts/ci.sh`.

## Requirements
- **Storage crash → restart:** `on_event(ProcessCrash(storage))` ⇒ spawn lại process storage với trạng thái rỗng,
  `applied = 0`, kéo lại từ log. Trước khi `applied ≥` một version đã biết là committed thì mọi `get` chờ (đường
  "đọc chờ `applied ≥ rv`" có sẵn từ phase 03a). Client gặp `Reset`/timeout khi **đọc** thì abort transaction đó
  (`Aborted`, chỉ khi chưa gọi `commit`; các lần đọc đã nhận kết quả giữ nguyên). Lỗi sau khi đã bắt đầu gửi `commit`
  luôn là `Unknown` (ADR-0015 V5). Kết nối lại có backoff (phase 02).
- **Client crash:** transaction đang commit ⇒ `Unknown` trong history (invoke đã ghi trước khi gửi, response `None`).
  Client mới thay thế dùng id/marker mới, không tái dùng giá trị. Client chết vẫn có transaction `Unknown`
  trong history (invoke ghi trước RPC đầu, marker `Op` ghi trước `commit`); marker trong log không khớp transaction nào
  của history là vi phạm (phase 03b).
- **Kết quả chưa biết khi timeout/reset ở proxy:** client ghi `Unknown`, không retry. Phía proxy: retry `append` tới
  log sau reset phải idempotent (log ack trùng); retry tới resolver trả cùng kết quả (phase 04).
- **Partition:** mọi RPC có timeout; proxy giữ chuỗi version và gửi lại batch sau heal (V1); không batch nào được ack
  trước khi log ack. Partition dài hơn WINDOW không được làm kẹt GRV (heartbeat V3).
- **Liveness:** trong `heal_phase`, mỗi client phải commit thành công ít nhất một transaction mới và storage phải
  `applied ≥ committed_version` của proxy; quá ngân sách ⇒ `LivenessViolation`. Hiệu chỉnh `HEAL_BASE` từ
  `--faults off`.
- **Ground truth:** sau heal, barrier rồi kéo log (V6, phase 03a), rồi chạy witness. Ít nhất một seed cố định phủ ca
  "transaction Unknown có batch đang retry lúc heal".
- **Còn lại từ review phase 03a:**
  - `client_loop` hiện tái dùng `cid` cho client thay thế (marker `\xff/w/<cid>` và trường `client` của history
    trùng client cũ). Phải cấp `cid` mới, nếu không witness trộn thứ tự chương trình của hai client.
  - Handler `commit` của proxy chờ `orx` không hạn: khi core kẹt trong vòng retry `append`, mỗi commit giữ một slot
    `SERVE_MAX_INFLIGHT` (256). Partition dài hơn swarm hiện tại (2,5 s) có thể nghẽn cả GRV. Cho handler một hạn
    (client đằng nào cũng ghi `Unknown` sau `RPC_TIMEOUT`).
  - `crash_point` quanh `store.apply` không thêm gì vì `apply` đồng bộ và state chỉ ở RAM; đừng đếm chúng là điểm
    crash có ý nghĩa khi đọc coverage.
- **Từ review phase 04:** resolver mất trạng thái khi crash (`last = 0`) làm mọi batch sau bị `Rejected` và proxy
  panic. M1 không crash resolver (như proxy, sequencer, log); nếu phase này đổi điều đó thì phải thiết kế khôi phục
  resolver (ví dụ khởi tạo `last` từ log, coi mọi read trước đó là `TooOld`) trước.
- Coverage: ≥ N lần chạm cho mỗi loại fault áp dụng (process crash, latency tail, conn drop, partition sym/asym, heal,
  partition blocked, rechunk), ≥ 9 **điểm crash có nhãn** của vai trò (phase 03a), mỗi điểm ≥ 10 hit trên 10⁴ seed;
  báo cả `crash_untracked` để gate không xanh nhờ vài điểm trong `rpc.rs`. Ngưỡng hạ từ 10 về 9 khi implement: mọi
  `await` còn lại của client/storage hoặc nằm quanh `store.apply` đồng bộ (cố ý bỏ, review 03a W4) hoặc cho cùng kết
  quả với một điểm đã có; thêm điểm thứ 10 chỉ để đủ số là điểm vô nghĩa. Xét lại khi vai trò có bước chuyển trạng
  thái mới.

## Related Code Files
- Sửa: `crates/vanta-kv/src/{storage,client,proxy,log,rpc}.rs`, `crates/vanta-workload/src/kv_random.rs`,
  `scripts/ci.sh`.

## Success Criteria
- `kv-random` 10⁴ seed sạch với fault bật (CI), 10⁵ seed sạch một lần; coverage đạt.
- Determinism 10⁴ seed ở process mới khớp.

## KHÔNG làm
- Crash sequencer/proxy/resolver/log, crash machine, mất AZ.
- Sửa `Driver` để tách đích crash khỏi đích partition (chưa cần; dùng `disable`).
- Retry commit tự động phía client.

## Risk
- Liveness gãy ở chuỗi version: các test chuỗi của phase 03a là lưới chính; phase này có dự phòng riêng vì sửa giao
  thức sau golden fixture tốn kém (tăng `FORMAT_EPOCH`).
- Client đọc từ storage vừa restart với `applied` thấp ⇒ chờ lâu, timeout ⇒ abort nhiều. Không phải lỗi an toàn,
  chỉ đo tỷ lệ.

## Kết quả
- Commit f6cb183 … 2d23d1e. `kv-random` 10⁴ seed fault bật sạch với `--liveness-k 3`; soak 10⁵ sạch; determinism
  10⁴ seed khớp; `scripts/ci.sh` xanh.
- Cổng crash: 9 điểm `crash_point()` lấy từ source, hit thấp nhất 33/10⁴ seed (sau khi `STEP` 20 → 200 µs,
  `SEED_EPOCH` 11).
- Còn lại cho phase 06: p fixture trong `docs/bug-catalog.md` đo ở `SEED_EPOCH` 10 (`STEP` 20 µs), phải đo lại khi
  làm ablation; bộ đếm tần suất crash∧partition của `chaos` chưa có (cần thêm trường vào `SeedReport`), con số 8–9%
  là đo tay.
