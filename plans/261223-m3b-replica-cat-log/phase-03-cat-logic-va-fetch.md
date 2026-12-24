# Phase 03 — Cắt logic và fetch từ peer

## Context
Report §3.1, §3.4, §3.7; plan.md (bảng sửa report, mục 4). Code: `msg.rs:138-230`, `log/mod.rs:215` (Pull), `:380` (`pull_plan`), `storage.rs:191-231` (`apply`),
`:459-540` (`pull`), `storage/flush.rs` (`open_store`, `settle`, `flush_loop`, `fatal`), `kv_harness.rs` (barrier kéo log từ 0).

## Overview
Ưu tiên P1 · Pending · 107 CPU-h · log trả lời **như thể** đã cắt nhưng chưa xoá file. Giao thức sai thì dữ liệu vẫn còn trên đĩa để so.

## Cổng chặn
Nếu không làm phase này: xoá file log ở phase 4 đồng nghĩa với mất dữ liệu ngay khi một storage gặp `Corrupt` hoặc `D` lùi (nợ 2).

## Việc cần làm
1. **ADR-0019** "Cắt log, fetch từ peer, thay replica" theo `0000-template.md`. Viết trước code. Phần xoay file ghi ở phase 4, phần thay replica ở phase 5.
2. **Message** (vẫn `FORMAT_EPOCH` 3):
   - `LogReq::Pop{generation, reader: Addr, d}` → `Ok` hoặc `WrongGen`.
   - `LogReq::InitSegment` thêm `readers: [Addr; 3]`, ghi vào header segment.
   - `LogResp::Cut{base}` **chỉ cho `Pull`** có `from < base`. `Fetch` vẫn giao từ 0 ở phase này: master còn chép từ 0 (`master.rs:424`) và sẽ panic
     nếu nhận `Cut`. `Fetch` trả `Cut` cùng lúc với chép từ `base` ở phase 4. <!-- Red team #3 -->
   - `StReq::FetchChunk{from: Key, rv}` → `StResp::Chunk{rows, next: Option<Key>}`; `StResp::NotReady`.
3. **Log, file mới `log/cut.rs`:**
   - Giữ `D` lớn nhất đã báo của từng reader, chỉ trong RAM. `Pop` từ địa chỉ không có trong `readers` thì bỏ qua.
   - `base = min` của cả 3, không bao giờ giảm trong một incarnation. **Không tiến** khi chưa đủ 3 reader, khi log đang bị khoá bởi thế hệ cao hơn, hoặc khi
     thế hệ chưa có `Append` đầu tiên.
   - `base` tính theo version trên cả chuỗi segment, kể cả tiền tố của thế hệ cũ.
4. **Storage gửi `Pop`** tới cả 3 log mỗi nhịp flush, chỉ **sau khi** `engine.commit` trả `Ok`. Storage đang fetch không gửi. Lỗi RPC thì bỏ, nhịp sau gửi lại.
5. **Fetch, file mới `storage/fetch.rs`:**
   - Vào fetch khi `Pull` trả `Cut{base}`: xoá file engine, mở rỗng, `applied = base`, mọi lần đọc trả `NotReady` (client đổi replica).
   - Kéo và áp log tới khi đuổi kịp. Rồi lặp: ngừng áp; xin `FetchChunk{from, rv: applied}`; chèn từng dòng ở version `rv`; áp tiếp.
   - Từ lúc gửi yêu cầu tới lúc chèn xong **không áp batch và không flush**. Key đã có trong RAM thì giá trị tại `rv` phải trùng với dòng của peer: giữ một
     `debug_assert`, vì đây là phép kiểm miễn phí cho chính giao thức này.
   - Flush giữa chừng để RAM không giữ cả shard, commit với nhãn `D = 0`. Trong lúc fetch không ai đọc, nên được đẩy tới `applied`.
   - **Tách mốc "đã xuống engine" khỏi nhãn `D`.** `Store` giữ `flushed` riêng; `settle(flushed)` dọn RAM, `batches` và range-tombstone theo mốc này. Dọn
     theo `D = 0` thì range-tombstone cũ còn lại, lần flush sau quét engine và xoá nhầm key đã `Set` lại sau tombstone. Ngoài lúc fetch thì
     `flushed = D`. <!-- Red team #8 -->
   - Hết keyspace: flush lần cuối với `D = applied`, rồi mở phục vụ và bắt đầu `Pop`. Từ đó tới khi `applied ≥ D + WINDOW`, đọc ở `rv < D` nhận `NotReady`,
     kể cả `FetchChunk`. Luật chung của storage: chỉ trả `TooOld` khi `rv < applied − WINDOW`. Nếu không, transaction vài ms tuổi bị `TooOld` và witness (d)
     báo abort oan. Hết cả 3 replica thì client chỉ báo `too_old` khi có replica trả `TooOld`. <!-- Red team #7 -->
   - `TooOld` ở một khúc: kéo log thêm rồi xin lại khúc đó. `NotReady`, `FutureVersion` hoặc lỗi RPC: đổi peer. `Cut` giữa chừng: làm lại từ đầu.
   - **Không có hạn chót tổng.** Mỗi RPC vẫn có timeout riêng, đặt lại sau mỗi khúc.
6. **Cỡ khúc:** peer dừng ở 1 MiB hoặc 1.024 dòng, tuỳ cái nào tới trước, và luôn trả ít nhất một dòng. Không dùng `GetRange` theo số dòng: 256 dòng × 128 KiB là
   32 MiB, còn 8 dòng thì quá chậm với value nhỏ.
7. **Gộp đường hỏng.** `Corrupt`, meta hỏng, `D = 0` lúc boot đều là: xoá file, kéo từ 0. Log chưa cắt thì áp như M3a, đã cắt thì nhận `Cut` và fetch.
   `fatal` không cần biết đang ở ca nào. Thêm test: `engine.commit` chấp nhận `D = 0` nhiều lần liên tiếp.
8. **Oracle** (`kv_harness.rs`; phần mới vào file `kv_cut.rs` vì harness gần trần dòng):
   - Log đưa đoạn sắp cắt cho harness qua kênh quan sát, như `coord::Events`. Sự thật = đoạn đã cắt + phần kéo từ `base`. Ba log cắt cùng một đoạn thì nội
     dung phải trùng nhau. Slice preload chỉ giữ hash và độ dài.
   - Mỗi lần `base` tiến: `base ≤ D` bền của mọi reader ở AZ lành, đọc từ sổ commit của engine.
   - Mỗi lần boot ở AZ lành: `D` mở ra ≥ `D` lớn nhất đã báo.
9. **Fault "mất file engine"** (núm đã rút ở phase 1), 20% seed: khi `base > 0`, harness xoá file engine của storage ở `bad_az` rồi crash process đó. Cần
   fault này vì `base ≤ D` của mọi replica: replica chỉ chậm hay tắt thì không bao giờ nhận `Cut`, mà `Corrupt` tự nhiên chỉ có ở khoảng 1,3% seed
   (M3a: 12.501–25.157 trên 10⁶). Nhịp flush dày không tạo ra `Cut`. <!-- Red team #6 -->
10. **Bộ đếm độ phủ:** số lần `Cut`, fetch xong, fetch bị crash cắt ngang, `ClearRange` áp vào trong lúc fetch, `TooOld` ở khúc, đổi peer.
11. **ADR-0018:** đóng nợ `D` lùi; ghi `D = 0` nghĩa là file chưa dùng được.

## File phải sửa
Mới: `vanta-kv/src/log/cut.rs`, `vanta-kv/src/storage/fetch.rs`, `vanta-workload/src/kv_cut.rs`, `docs/adr/0019-*.md`.
Sửa: `vanta-kv/src/{msg,lib,master,storage,client}.rs`, `log/{mod,format,recover,writer}.rs`, `storage/{flush,tests}.rs`;
`vanta-workload/src/{kv_harness,kv_fleet,log_server}.rs`; `vanta-sim-run/src/report.rs`; ADR-0018, `bug-catalog.md`.

## Bug chứng minh
| Bug | Nội dung | Oracle |
|---|---|---|
| D24 | log im lặng giao từ `base` thay vì `Cut` | cuối seed so 3 replica |
| D25 | cắt khi mới một reader báo | `base ≤ D` |
| S7 | gửi `Pop` trước khi `commit` bền | `D` lúc boot ≥ `D` đã báo |
| S8 | vẫn áp log trong lúc chờ khúc | cuối seed so 3 replica (key đã xoá sống lại) |
| S9 | phục vụ đọc khi fetch chưa xong | witness |
| S10 | đặt `D` thật từ khúc đầu, rồi crash giữa chừng | cuối seed so 3 replica |
| S11 | hạn chót tổng cố định cho cả lần fetch | liveness, với dữ liệu sống lớn |
| S13 | dọn RAM và tombstone theo nhãn `D = 0` thay vì `flushed` | cuối seed so 3 replica (key còn sống bị mất) |

D26 (log đang bị khoá vẫn cắt) chuyển sang phase 4, vì ở phase này `Fetch` chưa trả `Cut`.

## Cổng ra
- [ ] Tám bug bắt ≤ 10⁴.
- [ ] 4 `kv-*` và `log-server` 10⁵ sạch.
- [ ] ≥ 1% seed hoàn tất một lần fetch ở mỗi `kv-*`; ≥ 0,1% có crash cắt ngang fetch. Thiếu thì tăng tỉ lệ của fault ở mục 9 trước khi chạm điểm dừng 4.
- [ ] S5 và S6 của M3a vẫn đỏ.

## Ngân sách
4 vòng 10⁵ (100) + catalog (7) = **107 CPU-h**.

## KHÔNG làm
- Không xoá byte nào của log (phase 4).
- Không có message đăng ký hay huỷ đăng ký: danh sách đi theo thế hệ.
- Không đệm mutation, không snapshot tại một version cố định cho cả lần fetch.
- Không ghi bền `D` đã báo hay `base` ở log.
- Không thêm trạng thái "đang fetch" trên đĩa, không tiếp tục fetch dở sau crash.
- Không đọc lại meta trước khi báo `D`: `Cut` và fetch đã xử lý.
