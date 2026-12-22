# Hợp đồng message M2a

Nguồn đúng cho mọi message của M2a (client, proxy, storage, log, coordinator, worker, master). Dịch từ ADR-0014..0017
(gồm mục Đính chính của 0017) và phase 01 của `plans/261208-m2a-log-replicate-recovery/`; không thêm quyết định thiết kế
mới. Phase 02/03/04/05a viết codec theo đúng bảng này; golden pin sinh sau khi bảng khoá (mục Epoch).

Quy ước (nhất quán với `crates/vanta-kv/src/msg.rs`, M1): mỗi RPC là cặp request/response kiểu domain, `kind: u16` ở
header frame chọn biến thể, request và response không dùng chung `kind` để frame lạc cho `BadKind`. Số nguyên theo
codec của `vanta-io`. Dòng ghi "chốt ở phase 01" là chỗ ADR chưa nêu, chọn cách đơn giản nhất.

## Kiểu dùng chung
| Kiểu | Định nghĩa | Ghi chú |
|---|---|---|
| `Gen` | `u64`, tăng một mỗi lần recovery | gen 0 chưa dùng; thế hệ đầu là 1 (chốt ở phase 01) |
| `Version` | `u64` (µs giả lập), như M1 | `0` = trước mọi commit |
| `Addr` | địa chỉ process (cùng kiểu địa chỉ của `vanta-rt`, mờ với message) | chốt ở phase 01 |
| `Batch id` | `(gen, prev, v)` | danh tính batch (ADR-0017 R1) |
| `kcv` | `Version`, KCV của proxy lúc gửi | luôn `< v` của batch mang nó, trừ batch đẩy KCV (xem dưới): cũng `< v` vì batch đẩy có `v` mới |

**Mọi phản hồi mang `gen`** (cả `Ack`, `Grv`, phản hồi đọc của storage) để bên nhận phát hiện sang thế hệ khác.
Phản hồi lỗi `WrongGen{gen}` mang gen **hiện hành của bên trả lời**.

## Bảng message

Cột "Lỗi trả" liệt kê mọi biến thể response khác ngoài thành công. Kind: giữ nguyên số của M1 cho cặp đã có; cặp mới
dùng dải trống (chốt ở phase 01). Cặp đã có đổi byte (thêm `gen`, đổi tên) thì thuộc `FORMAT_EPOCH` 2.

### Client → proxy
| Kind (req / resp) | Request | Response thành công | Lỗi trả |
|---|---|---|---|
| 30 / 32 | `Grv` | `Grv{gen, rv}` | `WrongGen{gen}` (kind 36) |
| 31 / 33 | `Commit{rv, reads, writes, wranges}` (trường như M1) | `Committed{gen, cv, idx}` | `Conflict`(34), `TooOld`(35), `WrongGen{gen}`(36), `Unknown`(37) |

`Unknown` (ADR-0015 V5): commit có thể đã hoặc chưa vào log; client không được coi là chưa commit. `Conflict` và `TooOld`
vẫn là "chắc chắn chưa commit". Phase 01 viết `Commit{rv, txn}` và `Committed{gen, v}`; ở đây giữ trường M1
(`reads/writes/wranges`, `cv/idx`) vì gộp lại là đổi nội dung mà không có lý do (xem mục Giả định cuối file).

### Client → storage
| Kind (req / resp) | Request | Response thành công | Lỗi trả |
|---|---|---|---|
| 20 / 22 | `Get{rv, key}` | `Value{gen, Option<Value>}` | `WrongGen{gen}`(25), `TooOld`(26), `FutureVersion{gen}`(24) |
| 21 / 23 | `GetRange{rv, range, limit}` | `Range{gen, Vec<(Key, Value)>}` | như trên |

`FutureVersion`: storage chưa áp tới `rv` sau `FUTURE_WAIT` (chốt ở phase 03). `TooOld`: `rv` thấp hơn mức storage còn giữ
(ADR-0015 V2, WINDOW). M3a phase 04a hiện thực `TooOld` (kind 26) không mang `gen`, thêm ở cuối `StResp` nên không đổi byte message cũ
(`FORMAT_EPOCH` giữ 2); storage trả nó khi `rv` < `D` (điểm bền của engine), luôn kèm `D <= applied - WINDOW`.

### Proxy → log
Đường nóng. Danh tính batch `(gen, prev, v)`.

| Kind (req / resp) | Request | Response thành công | Lỗi trả |
|---|---|---|---|
| 10 / 12 | `Append{gen, prev, v, kcv, slices}` | `Ack{gen, v}` | `Gap{end}`(13), `Conflict`(14), `Locked{locked_gen}`(55), `WrongGen{gen}`(56) |

`slices` là `Vec<TxnSlice>` như `LogReq::Append` của M1 (không đổi kiểu).

Ngữ nghĩa `Append` (so với `end` của segment gen đó):
- `v ≤ end` và đúng danh tính `(gen, prev, v)` ⇒ **ack lại, không ghi** (proxy gửi lại sau mất kết nối). Thiếu bước này là D17.
- `prev > end` ⇒ `Gap{end}`; proxy gửi lại từ `end`. **Proxy giữ batch tới khi 3/3 ack.** Hiện thực (phase 03): mỗi batch chờ 3/3
  trước batch kế nên proxy không còn batch cũ nào để gửi lại; `Gap` nghĩa là log mất batch đã 3/3 ack, proxy thoát với `ProxyError::Log`
  (lỗi có kiểu), không gửi lại; worker cho process proxy chết (như bị fence) để master phát hiện và recovery khoá các log (06b: log dựng
  lại từ đĩa sau khi máy mất điện có thể bị bit rot cắt đuôi). Gửi lại từ `end` chỉ có nghĩa khi proxy có nhiều batch đang bay (không có ở M2a).
- `prev < end` mà khác danh tính ⇒ `Conflict` (lỗi có kiểu, thay `AppendDiverged` của M1; là bug giao thức, không im lặng).
- `prev == end` ⇒ ghi, sync, kiểm `gen ≥ locked_gen` **ngay trước ack**, rồi `Ack`.
- Log restart trong một gen **vẫn nhận `Append`** theo các luật trên. An toàn dựa vào bản ghi khoá bền cộng kiểm chuỗi `prev`
  (ADR-0017 R3). Không có luật "restart thì câm".
- `Locked{locked_gen}`: segment đã bị khoá bởi gen `> gen` của request (request gen cũ). `WrongGen{gen}`: log không giữ
  segment gen của request (request tới nhầm log hoặc gen chưa `InitSegment`); `gen` trả về là gen mới nhất log biết.
  Chốt ở phase 01.

**Đẩy KCV** (đính chính ADR-0017 R4): batch `v` mang `kcv < v` nên khi cụm rảnh storage không bao giờ tới `rv` của GRV.
Sau khi batch `v` đủ 3/3 ack mà trong Δ không có batch kế, và proxy đã trả một `rv` `> kcv` đã gửi, proxy gửi một batch
rỗng mang `kcv = v`. Δ = `proxy::KCV_PUSH` = 1 ms ≪ `FUTURE_WAIT` = 50 ms (chốt ở phase 03). Batch đẩy là một `Append` thường (có `v` mới từ
sequencer); không kích đẩy tiếp vì `kcv` đã gửi `≥` mọi `rv` đã trả.

### Storage → log
| Kind (req / resp) | Request | Response thành công | Lỗi trả |
|---|---|---|---|
| 11 / 15 | `Pull{gen, from, max_bytes}` | `Batches{gen, last_version, batches}` (chỉ phần giao được, xem phase 02) | `NotYet`(58), `WrongGen{gen}`(56) |

`NotYet`: segment gen mới chưa nhận `Append` đầu, nên chưa được giao gì (tiền tố `≤ RV` chỉ giao sau bước 6 + `Append` đầu).
`max_bytes` giữ như M1.

### Master → log
| Kind (req / resp) | Request | Response thành công | Lỗi trả |
|---|---|---|---|
| 50 / 57 | `Lock{gen, of_gen}` | `Locked ok{end, suspicious}` | `Locked{locked_gen}`(55), `WrongGen{gen}`(56) |
| 51 / 15 | `Fetch{of_gen, from, to}` | `Batches{gen, last_version, batches}` | `WrongGen{gen}`(56) |
| 52 / 59 | `InitSegment{gen, prev_gen, prefix_rv}` | `Ok` | `Locked{locked_gen}`, `WrongGen{gen}` |
| 53 / 59 | `Retire{gen}` | `Ok` | `WrongGen{gen}` |
| 54 / 59, 60 | `Copy{gen, from, chunk}` | `Ok`; chunk cuối: `Ok{end}` (60) | `Locked{locked_gen}`, `WrongGen{gen}` |

- `Lock`: `of_gen` là `value_gen` của `CoreState` master đã đọc, nên log biết khoá **segment nào** (segment gen `of_gen`)
  và trả `end` của đúng segment đó. Đi qua writer task, ghi bản ghi khoá bền rồi mới trả `(end, suspicious)`. Lock lặp cùng
  `gen` idempotent (trả lại cùng kết quả). `Locked{locked_gen}` khi `gen < locked_gen`; `WrongGen` khi log không giữ segment
  `of_gen`. `suspicious` là cờ log nghi ngờ (CRC sai khi `recover()`); chốt ở phase 01.
- `Fetch`: đọc trên log **đã khoá** cho nguồn chép; **không** qua giới hạn KCV của `Pull`, chỉ `≤ end`; khoảng `(from, to]`.
- `InitSegment`: metadata chuỗi tiền tố. `prefix_rv` là `RV` mà segment gen cũ `prev_gen` chỉ đọc tới (ADR-0017 R3 bước 4).
  Một gen có thể nối nhiều tầng tiền tố (g → g+1 → g+2) qua `prev_gen` của từng segment.
- `Retire{gen}`: log xoá segment các gen `≤ gen` **trừ** segment nào còn là tiền tố (bắc cầu) của segment `CoreState` trỏ
  tới (D18). Mất message chỉ tốn đĩa. Log không tự xoá dựa trên `peek`.
- `Copy`: **mỗi chunk sync xong mới trả lời**. Chunk cuối trả `Ok{end}`; master đòi log thay thế báo `end == RV` (sau sync)
  trước bước 6, nếu không thì tuyển lại. Chọn "chunk cuối mang `end`" thay vì message `Seal`. Chunk nào là cuối:
  chốt ở phase 01, thêm cờ `last: bool` vào request (`Copy{gen, from, chunk, last}`); phase 01 chưa nêu cách đánh dấu.

### Coordinator
Quorum register (ADR-0016). Gửi tới từng coordinator; đa số quyết định ở phía bên gọi.

| Kind (req / resp) | Request | Response thành công | Lỗi trả |
|---|---|---|---|
| 70 / 73 | `Read{g}` | `{value_gen, value}` | `Rejected{promised_gen}`(75), `Corrupt`(76) |
| 71 / 74 | `Write{g, value}` | `Ok` | `Rejected{promised_gen}`, `Corrupt` |
| 72 / 73 | `Peek` | `{value_gen, value}` | `Corrupt` |

- `Read{g}` nhận khi `g > promised_gen`, nâng `promised_gen` bền. `Write{g, v}` nhận khi `g ≥ promised_gen`, ghi bền nguyên tử
  ba trường `(promised_gen, value_gen, value)`. `Peek` không nâng `promised_gen`; kết quả có thể cũ hoặc chưa chốt, chỉ
  dùng để tìm địa chỉ, không quyết định an toàn.
- `value` là `CoreState` (mục dưới), mờ với coordinator. `Peek` trước khi có giá trị nào: `value_gen = 0`, `value` rỗng
  (chốt ở phase 01).
- `Corrupt`: coordinator hỏng (C4) từ chối mọi thao tác.

### Worker và master
| Kind (req / resp) | Request | Response thành công | Lỗi trả |
|---|---|---|---|
| 80 / 81 | `Recruit{role, gen, params}` | `Recruited{addr}` | không có kiểu lỗi riêng: thất bại = RPC lỗi/timeout, master tuyển lại |
| 90 / 91 | `Hb{gen, step}` (master → mọi vai trò) | `HbAck{gen}` | `WrongGen{gen}`(56) |
| 92 / 93 | `LogStuck{gen, log}` (proxy → master) | `Ok` | `WrongGen{gen}` |

- `role`: `u8` enum `{Master, Proxy, Resolver, Log, Storage}` (chốt ở phase 01; thứ tự theo ADR). `params`: `Vec<u8>` mờ,
  do từng vai trò giải mã (như `Key`/`Value` mờ ở M1). Chốt ở phase 01 để không phát minh kiểu theo vai trò trước phase 05a.
- `Hb{gen, step}`: `step` là số bước recovery master đang chạy (0 = trạng thái bình thường); ứng viên chỉ ngắt khi `step` không
  đổi trong timeout recovery (ADR-0017 R5).
- `LogStuck{gen, log}`: proxy gửi khi một log không ack trong `T_fd` (lặp mỗi `T_fd` khi còn kẹt); master gen đó bàn giao cho gen kế
  (tuyển `Recruit(Master, g+1)` trên máy mình rồi thoát). **Đã hiện thực ở phase 06a** (`crates/vanta-kv/src/fd.rs`, `msg.rs`
  `CtlReq`/`CtlResp`, cổng điều khiển = cổng vai trò + 5): `Hb` gửi mỗi `HB_PERIOD` 40 ms, chết khi `T_FD` = 160 ms không có ack; candidate
  nghe `Hb` ở `CAND_PORT` 9001.

### Lỗi client (V5)
`WrongGen{gen}`, `TooOld`, `Unknown` (xem bảng proxy). Không thêm biến thể khác. `Conflict`: transaction bị resolver từ chối.

## Phản ứng với `Locked`/`WrongGen` theo vai trò

| Vai trò nhận | Khi nhận | Hành động |
|---|---|---|
| Proxy gen cũ | `Locked`/`WrongGen` từ log hoặc resolver | dừng nhận commit; trả `Unknown` cho client đang chờ; thoát |
| Storage | `Locked`/`WrongGen` từ log | `peek` để tìm địa chỉ log gen mới; **chỉ chuyển gen khi log gen mới chịu giao** (không `NotYet`, xem phase 02); không đổi chỉ vì `peek` |
| `RpcClient` (client/proxy ↔ proxy/log) | `WrongGen` | thay đích khi `CoreState` đổi (`peek`); không tự thử lại với gen cũ |
| Master | `Locked`/`WrongGen` từ log khi `Lock`/`Copy`/`InitSegment` | có master gen cao hơn: thoát; không thì tuyển lại log |
| Client | `WrongGen` từ proxy/storage | `peek` lại `CoreState`, thử lại trên proxy mới (với commit: gặp `Unknown` thì không tự retry, như M1 K10) |

## `CoreState`

Giá trị trong register (ADR-0016 C1), một giá trị mỗi gen:

```
CoreState {
    gen:      Gen,           // = value_gen khi ghi
    rv:       Version,       // recovery version của thế hệ này (ADR-0017 R3 bước 3)
    logs:     [Addr; 3],     // 3 log của gen này, đặt ưu tiên 3 AZ
    master:   Addr,          // master kiêm sequencer
    proxy:    Addr,
    resolver: Addr,
    storage:  Addr,
    domains:  Domain,        // cây miền lỗi (ADR-0014, ADR-0016 C5)
}
Domain = Node { label: bytes, children: Vec<Domain> } | Leaf { worker: Addr }
```

- Storage nằm trong `CoreState` để client và storage tìm nhau qua `peek`. Master giữ storage cũ nếu còn sống, chỉ tuyển mới
  khi nó chết.
- `domains` là cây tuỳ độ sâu, không hard-code "3 AZ" hay số tầng (C5). Chốt ở phase 01: decode giới hạn độ sâu (8) và đếm
  nút trước khi cấp phát, không đệ quy không giới hạn.
- `logs: [Addr; 3]`: cố định 3 (ADR-0017 R1, ack 3/3), không phải `Vec`.
- Gen đã chốt gần nhất mà master đọc dựng `CoreState` mới; `write(g+1, ·)` ở bước 6 mới làm nó hiệu lực. Proxy gen mới chỉ
  nhận commit sau bước 6.

## Epoch

- `FORMAT_EPOCH` (`crates/vanta-io/src/codec.rs`) = **2, ĐÃ KHOÁ ở phase 07 (cổng ra M2a)**: tăng 1 → 2 một lần duy nhất cho cả M2a
  (sinh lại toàn bộ golden pin). Mọi message của bảng này, kể cả sửa byte của message M1 (thêm `gen`, `Diverged` → `Conflict`),
  thuộc epoch 2. 52 pin trong `golden_fixture_pins_every_byte` (`crates/vanta-kv/src/msg/tests.rs`) phủ cả 49 `kind` của
  `*_KINDS` (1, 2, 10–15, 20–24, 26, 30–35, 38, 39, 40–42, 50–60, 70–76, 80, 81, 90–93), gồm `Hb` (90), `LogStuck` (92), `Recruit` (80).
  Từ đây đổi byte của một message = tăng `FORMAT_EPOCH` lên 3 (đổi format có chủ ý, không sinh lại pin trong epoch 2).
- `SEED_EPOCH` (`crates/vanta-rt/src/exec/mod.rs`, hiện = 20): 11 → 12 ở commit `288f879` (phase 00 quyết định, hoà cả log server và
  coordinator); 12 → 13 ở phase 03 (topology tĩnh mới: 3 log trên 3 AZ, GRV qua append, đẩy KCV làm đổi lịch sử mọi workload `kv-*`);
  13 → 14 ở phase 05a (worker, master recovery 8 bước, `Recruit`/`Open`, client dò gen: đổi topology, lịch spawn và số lần rút RNG của
  mọi workload `kv-*`; `codec-fuzz-kv` đổi vì thêm message 38/39/80/81); sửa harness (barrier dò lại gen, kicker dựng lại log của core ghi dở) 14 → 15 ở commit sửa liveness soak 10⁶ vòng 1; 15 → 16 ở vòng 2 (kicker không dựng lại log đã bị gen sau thay trên cùng máy); 16 → 17 ở phase 06a (bỏ kicker của harness, master tự động, failure detector, `Hb`/`LogStuck`: đổi lịch process và RNG của mọi `kv-*`; `codec-fuzz-kv` đổi vì thêm message 90–93 và 56 qua `CtlReq`/`CtlResp`); 17 → 18 ở phase 06b (`AzLoss`/`AzPartition`); 18 → 19 ở vòng sửa 1 của cổng 10⁶ 06b (`DETECT`, công thức `T`); 19 → 20 ở M3a phase 04a (storage `kv-*` trên engine: fault đĩa M3a, đĩa đầy dày và pause bật mặc định cho `kv-*`; lần duy nhất của M3a).
  `crates/vanta-rt/tests/golden.rs` (`assert_eq!(SEED_EPOCH, 20, …)`, dòng 19) phải sửa mỗi lần `SEED_EPOCH` đổi, cùng `golden/digests.txt`.

## Giả định đã dùng (chốt ở phase 01)
- Giữ trường M1 của `Commit` (`reads/writes/wranges`) và `Committed{cv, idx}`, thêm `gen`: phase 01 viết gọn `Commit{rv, txn}`,
  `Committed{gen, v}`; gộp lại là đổi nội dung đã khoá ở M1 mà không có lý do.
- `Append.slices` (như M1), không đổi tên thành `txns`.
- Thêm biến thể phản hồi chưa đặt tên ở phase 01 (`Ok`, `HbAck`, `Recruited`, `Locked ok`) chỉ vì RPC cần phản hồi, không thêm
  chức năng.
- Số `kind` mới: chốt ở phase 01 theo dải trống; không ảnh hưởng ngữ nghĩa.
