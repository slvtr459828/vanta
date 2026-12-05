# Phase 02 — Codec, RPC framing, D2, trả nợ Net

## Context
- ADR-0011 (RPC framed, timeout = chưa biết), ADR-0013 A1, D1, D2, D3; ADR-0015 V5 (phase 01);
  `docs/net-contract.md` mục "Nợ đã biết".

## Overview
- Ưu tiên: P1 · Trạng thái: Pending · Effort: 3.5w
<!-- Updated: Validation Session 1 - rechunk bật toàn cục, sửa framing M0 -->
- Wire format đầu tiên của Vanta. Ba thứ ra đời cùng lúc: codec, frame và RPC. Đây cũng là lúc trả nợ Net.

## Architecture
- **Codec trong `vanta-io::codec`** (D3): `Writer` ghi vào `Vec<u8>`/`IoBuf` (LE, `u8/u16/u32/u64`, bytes có độ dài
  `u32`); `Reader` trên `&[u8]` trả `Result<_, DecodeError>`, không bao giờ panic, không đọc quá biên, giới hạn độ dài
  khai báo so với số byte còn lại trước khi cấp phát. Không `usize` trên dây.
- **Frame:** `[len: u32][crc32c: u32][FORMAT_EPOCH: u16][kind: u16][corr_id: u64][payload]`. `len` có trần
  (ví dụ 4 MiB; vượt ⇒ `Err` và đóng kết nối). CRC phủ mọi thứ sau trường crc. Epoch khác ⇒ `Err`, không đoán.
  CRC32C viết thuần Rust, vô hướng (A3: không intrinsic), kiểm bằng vector chuẩn. (Người dùng chọn giữ CRC ở
  red-team; trade-off: tốn CPU mà net sim không làm hỏng byte; đổi lại format frame không phải tăng epoch khi có
  transport/đĩa làm hỏng byte.)
- **Bộ đệm nhận** (`FrameReader`): nối các khúc `recv`, cắt ra frame hoàn chỉnh, giữ phần dư. Không dựa vào ranh giới
  `recv`. Một copy vào bộ đệm liền mạch là chủ ý (D1: decode một lần từ bộ đệm đó vào kiểu domain).
- **RPC trong `vanta-kv::rpc`** (red-team mục 9):
  - Một kết nối mỗi cặp process, tái kết nối khi `Reset`/`Closed`/`Refused`. **Mọi vòng retry/reconnect đều
    `sleep(backoff)`**: luỹ thừa có trần, jitter lấy từ RNG app của process. Không vòng nào chạy mà không tiến thời gian.
  - Mỗi kết nối có **reader task và writer task tách riêng**; server spawn một handler cho mỗi request (hoặc đẩy vào
    mpsc có giới hạn), không dispatch inline. Trần số request đang bay mỗi kết nối. Lý do: dispatch inline cộng
    backpressure 64 KiB của Net ⇒ hai bên cùng chờ tín dụng ⇒ deadlock.
  - `corr_id` là bộ đếm đơn điệu của cả `RpcClient` (không reset khi reconnect). Bảng `corr_id → oneshot` gắn với
    `conn_generation`; reader mang generation, frame của thế hệ cũ bị bỏ và đếm. Reply muộn sau timeout bị bỏ và đếm.
  - `call(req, timeout)` trả `Ok(resp) | Err(Unknown) | Err(NotSent)`. `NotSent` chỉ khi chưa byte nào của request
    được giao cho `send`. Bị timeout khi đang chờ tín dụng `send` dở dang ⇒ `Unknown`. Ánh xạ sang outcome theo
    ADR-0015 V5.
- **Message:** mỗi message là một enum/struct domain với `encode`/`decode` viết tay. Kiểu domain là kiểu duy nhất,
  không DTO (D1).
- **Trả nợ Net:** thêm vào `deliver` (`vanta-rt/src/sim/net.rs`) chế độ chia/gộp khúc theo `Stream::Net`. Chia một tin
  thành nhiều khúc và gộp các tin đang chờ trong `recv_q` thành một khúc, giữ thứ tự byte. Thêm `FaultKind` tương ứng
  để coverage đếm. **Bật toàn cục** (validation 1): `rechunk_ppm` trong `FaultConfig`, swarm rút nó như mọi tham số
  fault khác (thêm nhóm ở cuối để giữ thứ tự rút các nhóm cũ). Vì `deliver` rút thêm RNG ở `Stream::Net` ⇒ digest mọi
  workload đổi ⇒ tăng `SEED_EPOCH`, ghi lý do.
- **Sửa framing M0:** mọi workload M0 đang coi một `recv()` là một tin (`smoke.rs`, `register.rs`, `durablelog.rs`,
  `hidden_*`) chuyển sang đọc qua `FrameReader` với frame tối thiểu. Đây là bug thật dưới hợp đồng TCP, không phải
  việc trang trí. Catalog M0 (B*) và bug giữ kín M0 được chạy lại sau khi sửa; số đo trong `docs/bug-catalog.md`
  được cập nhật, không giữ số cũ.

## Requirements
- `FORMAT_EPOCH: u16 = 1` trong `vanta-io::codec`; đổi format ⇒ tăng, ghi trong commit message.
- **Golden byte fixture** cho mọi message và cho frame: bảng hex trong test (không có công cụ `--update` riêng; test
  đỏ in ra hex mới để người sửa format chép vào có chủ ý). Kiểm `encode(mẫu) == bytes` và `decode(bytes) == mẫu`.
  Sửa format mà không cập nhật fixture ⇒ đỏ.
- **Fuzz decode trong sim:** workload `codec-fuzz` (lớp 3) sinh byte từ `Rng` của sim (ngẫu nhiên thuần, frame hợp lệ
  bị lật bit/cắt cụt/đổi `len`), gọi mọi decoder; panic hoặc treo = fail. 10⁴ seed trong CI.
- Test semantics RPC framing chạy trên cả hai backend (bộ test chung của M0): gửi N frame, nhận đúng N frame dù khúc
  bị chia/gộp.
- Test RPC trong sim (thay cho bug K11 đã bỏ):
  - N frame lớn hai chiều đồng thời qua một kết nối, `SEND_BUF` 64 KiB: không treo.
  - Reset giữa chừng rồi reconnect: không reply nào của thế hệ cũ khớp vào request của thế hệ mới.
  - Peer chưa `listen` (`Refused` liên tục): số poll bị chặn trên, thời gian giả lập tiến.
- `docs/net-contract.md`: xoá mục "Nợ đã biết", ghi chế độ chia/gộp khúc vào mục hợp đồng 5 và mục fault.
- Cập nhật `docs/guardrails.md` nếu thêm lưới (fixture golden).

## Related Code Files
- Tạo: `crates/vanta-io/src/codec.rs`, `crates/vanta-io/src/crc32c.rs`, `crates/vanta-kv/src/rpc.rs`,
  `crates/vanta-kv/src/frame.rs` (hoặc trong `vanta-io` nếu chỉ là byte), `crates/vanta-workload/src/codec_fuzz.rs`.
- Sửa: `crates/vanta-rt/src/sim/net.rs`, `crates/vanta-rt/src/simtypes.rs`, `crates/vanta-sim/src/swarm.rs`,
  `crates/vanta-rt/src/sim_stub.rs` (nếu cần), `crates/vanta-workload/src/{smoke,register,durablelog,hidden_*}.rs`,
  `golden/*`, `docs/bug-catalog.md`, `docs/net-contract.md`, `scripts/ci.sh`.

## Implementation Steps
1. Codec + CRC32C + test vector; golden fixture cho frame rỗng.
2. `FrameReader` + test chia/gộp khúc (thuần, không runtime).
3. `grep` mọi chỗ M0 dựa vào ranh giới `recv`; sửa sang `FrameReader` trong commit riêng (digest chưa đổi vì chưa
   bật rechunk). Rồi thêm rechunk + `FaultKind` + swarm trong commit tiếp theo, tăng `SEED_EPOCH`, `vsim golden
   --update`, `vsim allocs --update` có chủ ý. Chạy lại catalog M0 (B*, bug giữ kín) và cập nhật `docs/bug-catalog.md`.
4. RPC (`call`, reader/writer tách, handler riêng, generation, backoff, timeout ⇒ `Unknown`), các test sim ở trên.
5. Workload `codec-fuzz`, vào CI.

## Success Criteria
- Mọi workload M0 xanh với rechunk bật; catalog M0 vẫn bắt được mọi bug trong ngân sách cũ (bug nào vượt thì ghi
  nhận, không hạ gate); golden cập nhật có chủ ý với `SEED_EPOCH` mới.
- Fuzz 10⁴ seed không panic; golden fixture xanh; test semantics RPC xanh trên sim và real; ba test RPC sim xanh.
- Fixture âm (thử tay): đổi một trường trong encode mà không tăng epoch/fixture ⇒ test đỏ.

## KHÔNG làm
- Codegen, schema IDL, serde, protobuf (ADR-0011).
- Nén, mã hoá, TLS.
- Multiplex nhiều luồng ưu tiên trên một kết nối.
- Crate `vanta-codec` riêng (D3: chưa có hai crate domain).
- Công cụ `--update` cho fixture format.

## Risk
- Sửa framing M0 có thể làm lộ hoặc che bug catalog M0: chạy lại đủ catalog, so tỷ lệ bắt trước/sau.
- Backoff tệ làm liveness chậm ⇒ `HEAL_BASE` phải hiệu chỉnh lại ở phase 05. Trần backoff nhỏ hơn timeout RPC.
- CRC thuần chậm: chấp nhận ở M1 (trade-off), đo trong phase 03a.
