# Phase 03a — Đường đọc và commit không resolver, history, barrier

## Context
- ADR-0005, 0007, 0014 L1, 0015 V1–V6 (phase 01); brainstorm M1 mục "Quyết định đã chốt" 3.

## Overview
- Ưu tiên: P1 · Trạng thái: Pending · Effort: 3w
- Dựng đầy đủ đường đọc và đường commit, **trừ resolver** (proxy coi mọi transaction là không xung đột), cùng việc
  ghi history và ground truth. Checker là việc của phase 03b. Phase này kết thúc khi `kv-random` ghi mù/chỉ đọc chạy
  sạch và chuỗi version sống sót qua mất reply và partition proxy↔log.

## Architecture
```
client ──GRV──▶ proxy            client ──get/get_range(rv)──▶ storage
client ──commit(rv, reads, writes)──▶ proxy
proxy ──get_version(req_id)──▶ sequencer → (prev, v)
proxy ──append(prev, v, [TxnSlice])──▶ log → ack
proxy ── ack(cv, idx) ─▶ client; committed_version = v
storage ──pull(from_v) (long-poll)──▶ log → [(v, [TxnSlice])]
```
- **Kiểu domain** (`vanta-kv::types`): `Key = Vec<u8>`, `Value = Vec<u8>`, `Version = u64`, `KeyRange {begin, end}`
  nửa mở `[begin, end)`, `Mutation::{Set(k, v), ClearRange(r)}`, `TxnSlice = Vec<Mutation>`.
- **Sequencer (V1):** `v = max(prev + 1, now_µs)`; `get_version(req_id)` nhớ cấp phát gần nhất và trả lại đúng nó cho
  `req_id` trùng.
- **Proxy (V1–V3):** gom batch theo cửa sổ thời gian ngắn hoặc số lượng (một task, mpsc có giới hạn). Một batch ⇒ một
  version, transaction trong batch có `idx` theo thứ tự đến. Tối đa một batch đang bay (V2). Sau khi nhận `(prev, v)`,
  proxy giữ batch đó và retry `append` mãi (backoff) tới khi log ack; chỉ sau đó mới ack client với `(cv, idx)` và đặt
  `committed_version = v`. Rảnh quá chu kỳ heartbeat ⇒ phát batch rỗng. GRV trả `committed_version`.
- **Log:** `Vec<(Version, Vec<TxnSlice>)>` (ADR-0014 L1). `append(prev, v, ..)`: `prev == last_version` ⇒ nhận;
  `v` đã có và cùng nội dung ⇒ ack lại (idempotent); khác nội dung ⇒ lỗi tường minh (bug, không im lặng); lỗ hổng ⇒
  từ chối. `pull(from)` trả các batch có version > `from`, **luôn là batch nguyên vẹn** (ít nhất một batch dù vượt trần
  kích thước), kèm `last_version`; không có gì mới thì chờ tới khi có hoặc tới timeout (long-poll, không busy poll).
  `pull` dùng chung cho storage và checker.
- **Storage:** `BTreeMap<Key, Vec<(Version, Option<Value>)>>`, `applied: Version`. Vòng kéo: `pull(applied)` → áp
  từng batch **theo thứ tự `idx`, mutation theo thứ tự ghi** (V4), gộp thành giá trị cuối của mỗi key tại version đó
  rồi mới chèn (mỗi key tối đa một entry mỗi version) → `applied = v`. `ClearRange` ⇒ tombstone ở mọi key tồn tại
  trong range tại thời điểm áp (kể cả key vừa set trước đó trong cùng version; key set sau clear thì sống).
  `get(k, rv)` / `get_range(r, rv, limit)`: chờ `applied ≥ rv` (qua `Notify`) tối đa một timeout, quá thì
  `Err(FutureVersion)`; trả phiên bản lớn nhất ≤ rv.
- **Client (`vanta-kv::client`):** `Transaction { rv, reads: Vec<KeyRange>, writes: Vec<Mutation>, wranges }`.
  - `get` xem write set trước (read-your-writes), sau đó hỏi storage.
  - `get_range(r, limit)`: trộn kết quả storage với write set cục bộ (set và `clear_range` đã ghi) **rồi mới** cắt
    `limit`. Read range = `[r.begin, key_cuối_đã_trả\0)` nếu chạm `limit`, ngược lại `r`. Tính trên kết quả đã trộn.
  - API tường minh `add_read_conflict_range`/`add_write_conflict_range`. Giới hạn kích thước write set.
  - `commit()` ⇒ `Ok((cv, idx)) | Err(Conflict) | Err(TooOld) | Err(FutureVersion) | Err(Unknown)` theo bảng V5. Gặp
    `FutureVersion`/`Reset` khi đọc ⇒ abort cả transaction; các lần đọc đã nhận kết quả giữ nguyên trong history.
    Không tự retry commit.
- **History (`vanta-workload::history`):** mỗi transaction `{id, client, invoke, response, rv, reads: [(range/key,
  limit, kết quả)], writes, outcome}`, `outcome ∈ {Committed(cv, idx), Aborted(lý do), Unknown}`. **Invoke được ghi
  trước khi gửi RPC.** Thời gian lấy từ giờ toàn cục của harness, không lấy `now()` cục bộ của process.
- **Marker:** mỗi transaction ghi kèm `set(__w/<client>, giá trị duy nhất)` dưới một **tiền tố hệ thống nằm ngoài mọi
  range của workload** (không `get_range` nào của workload quét qua). Client thay thế sau crash dùng id mới.
- **Barrier (V6):** sau heal, checker client commit một transaction barrier (chỉ marker) và chờ `Committed`, rồi
  `pull(0)` lặp tới `last_version ≥ cv(barrier)`.
- **Điểm crash có nhãn:** mỗi vai trò đặt nhãn tường minh trước và sau mỗi bước chuyển trạng thái (storage: trước/sau
  áp batch; client: trước/sau gửi commit; proxy: không crash ở M1). Lý do: `track_caller` không đi qua `.await`, nếu
  không thì mọi crash dồn vào vài điểm trong `rpc.rs` (red-team mục 13).
- **Workload `kv-random`:** 3–5 client, key space nhỏ (8–32 key), mỗi transaction 1–4 thao tác trộn `get`,
  `get_range` (có `limit`), `set`, `clear_range` + marker; giá trị ghi duy nhất. Topology: mỗi vai trò một process,
  mỗi process một machine, rải 3 AZ.

## Requirements
- Đường đọc và commit chạy được trong sim, không fault: `kv-random` (ghi mù và chỉ đọc) chạy 10⁴ seed không treo,
  không lỗi giao thức (checker tạm: log tự nhất quán và mọi `Committed` có trong log).
- Test đơn vị/sim của chuỗi version (đưa lên sớm, không chờ phase 05):
  - reply `get_version` bị mất ⇒ proxy retry cùng `req_id`, chuỗi không thủng;
  - partition proxy↔log rồi heal ⇒ batch đang bay được append đúng một lần, commit tiếp tục;
  - rảnh 30 s giả lập rồi commit ⇒ thành công (heartbeat giữ `committed_version` trong cửa sổ);
  - append trùng cùng nội dung ⇒ ack; khác nội dung ⇒ lỗi.
- Test storage brute-force: set/clear_range xen kẽ trong một version, so với mô hình áp tuần tự.
- Property test `get_range` + write set cục bộ so với mô hình brute-force (read range đúng biên).
- Đo lại chi phí seed; cập nhật bảng phase 00 nếu lệch > 2×.
- Mọi điểm chờ RPC có timeout (hợp đồng Net).

## Related Code Files
- Tạo: `crates/vanta-kv/src/{types,msg,sequencer,proxy,log,storage,client}.rs`,
  `crates/vanta-workload/src/{history,kv_random}.rs`.
- Sửa: `crates/vanta-workload/src/lib.rs` (registry), `crates/vanta-kv/src/lib.rs`.

## Success Criteria
- Các mục Requirements; `scripts/ci.sh` xanh.
- Tất cả message có golden fixture (phase 02).

## KHÔNG làm
- Resolver (phase 04), checker witness (phase 03b), mô hình lỗi đầy đủ (phase 05).
- Batch thông minh, pipelining nhiều batch đang bay ở proxy (V2).
- Cache ở client, đọc snapshot không thêm read range (`snapshot read`).
- Watch, versionstamp, atomic op.
- RPC debug/drain cho checker (dùng barrier).

## Risk
- Chuỗi version là điểm kẹt dễ nhất; bốn test chuỗi ở trên là lưới chính và phải xanh trước khi đóng phase.
- Phase quá lớn: nếu tuần 2 chưa có commit end-to-end thì dừng, đo lại và báo trước khi đi tiếp.
