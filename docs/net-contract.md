# Hợp đồng Net (sim và real)

Nguồn: red-team F11, ADR-0002. Hiện thực sim: `crates/vanta-rt/src/sim/net.rs`. Mã tham chiếu tới tài liệu này:
`sim/mod.rs`, `sim/net.rs`, `vanta-rt-real/src/lib.rs`.

## API
```rust
type Addr = (MachineId, Port);
net::listen(port) -> IoResult<Listener>            // đồng bộ; AddrInUse nếu cổng đã có người nghe trên machine
net::connect(addr) -> IoResult<Conn>               // bất đồng bộ
Listener::accept() -> IoResult<Conn>
Conn::send(buf: IoBuf) -> (IoResult<()>, IoBuf);   Conn::recv() -> IoResult<IoBuf>
```
`Drop` của `Conn` đóng kết nối (xem dưới). `recv`/`send` từ process không `Alive` trả `Err(Dead)`.

## Hợp đồng
1. **Có thứ tự trong từng kết nối, từng chiều.** Tin gửi sau không bao giờ tới trước tin gửi trước. Giữa hai kết nối
   hoặc hai chiều: không có thứ tự.
2. **`send` Ok không có nghĩa là bên kia đã nhận**, chỉ là dữ liệu đã vào buffer gửi. (Sim: `send` hoàn tất ngay khi
   vào buffer, không có trạng thái in-flight; real io_uring hoàn tất khi kernel nhận. Người gọi thấy cùng ngữ nghĩa.)
3. **Reset ⇒ byte trong buffer mất**: dữ liệu đang bay và dữ liệu đã tới `recv_q` mà chưa `recv` đều bị bỏ.
4. **Buffer gửi có giới hạn ⇒ backpressure.** `send` chờ (await) khi số byte đã gửi mà peer chưa `recv` vượt
   `SEND_BUF_BYTES` (64 KiB, mỗi chiều). Một tin lớn hơn giới hạn vẫn được nhận khi buffer rỗng. Tín dụng chỉ được trả
   khi peer `recv`, hoặc khi peer đã đóng.
5. **Chia khúc không được bảo đảm.** `recv` trả một khúc dữ liệu; real (TCP) có thể gộp/chia tuỳ ý. Sim cũng vậy, theo
   seed: fault `Rechunk` (`rechunk_ppm`, bật trong swarm cho mọi workload) chia một gói tới nơi thành 2..=4 khúc hoặc gộp
   nó với mọi khúc đang chờ trong `recv_q`, luôn giữ thứ tự và nội dung byte, không mất/lặp/đảo. Code KHÔNG được dựa vào
   ranh giới: framing là việc của tầng trên (`vanta_io::frame::FrameReader`; workload M0 dùng `vanta-workload/src/wire.rs`).

## Ba cách một kết nối kết thúc
| Sự kiện | Peer thấy |
|---|---|
| Đóng đàng hoàng (`drop Conn`, hết dữ liệu chưa đọc) | sau khi `recv` hết dữ liệu đã tới: `Err(Closed)` (FIN) |
| Đóng khi còn dữ liệu chưa đọc, hoặc **crash process** (machine còn sống) | `recv` và `send` trả `Err(Reset)` (RST) một trễ link sau; dữ liệu chưa đọc bị bỏ. Kernel của machine còn sống đóng socket của process chết, nên RST là thật. Cổng listen của process chết được giải phóng. |
| **Crash machine / mất AZ / mất điện** | **Im lặng tuyệt đối**: không FIN, không RST. `recv` chỉ kết thúc nhờ timeout của tầng trên (`select2` + `sleep`). `send` vẫn Ok cho tới khi buffer đầy rồi kẹt vì tín dụng không bao giờ về. `connect` tới machine đó không bao giờ xong. |

Quy tắc phát hiện lỗi: tầng trên PHẢI có timeout cho mọi `recv`/`connect`; hợp đồng không bảo đảm gì hơn.

Process đang `Dying` không gửi gì từ `Drop` (`Conn::drop` bỏ qua); việc báo RST do hook `on_process_killed` của
backend làm khi kill, để quy tắc "Drop không có hiệu ứng ra ngoài" của phase 02 vẫn đúng.

## RPC trên Net (`vanta-kv::rpc`, ADR-0011)
Tầng trên `Conn`; hiện thực: `crates/vanta-kv/src/rpc.rs`. Frame: `vanta_io::frame` (golden fixture khoá từng byte).
- **Outcome.** `call(req, timeout)` trả `Ok(resp)`, `Err(NotSent)` hoặc `Err(Unknown)`. `NotSent` CHỈ khi chưa byte nào
  của request được giao cho `Conn::send` (hết hạn khi chờ chỗ, chờ kết nối, hoặc còn xếp hàng sau một `send` đang kẹt):
  thử lại luôn an toàn. Mọi trường hợp còn lại sau khi đã bắt đầu `send` là `Unknown`, kể cả timeout khi `send` còn chờ
  tín dụng (mục 4), reset, hay reply không giải mã được. Ánh xạ sang outcome của client: ADR-0015 V5.
- **Một kết nối mỗi cặp process**, do task quản lý của `RpcClient` giữ; tái kết nối khi `Reset`/`Closed`/`Refused`. Mọi
  vòng retry `sleep(backoff)`: luỹ thừa từ `BACKOFF_BASE` tới `BACKOFF_CAP`, jitter đều trong `[d/2, d]` từ RNG app;
  timeout của mọi `call` PHẢI > `BACKOFF_CAP + CONNECT_TIMEOUT` (`call` assert; chu kỳ tái kết nối xấu nhất là một
  `connect` treo `CONNECT_TIMEOUT` rồi ngủ `BACKOFF_CAP`). `connect` quá `CONNECT_TIMEOUT` bị bỏ rồi thử lại (đích mất
  điện hay partition không bao giờ xong). Backoff chỉ về `BACKOFF_BASE` sau khi kết nối nhận được ít nhất một frame
  hợp lệ: peer nhận rồi đóng ngay không kéo client về nhịp 1 ms. Drop `RpcClient` khi `connect` còn bay thì kết nối
  vừa xong bị đóng ngay.
- **Kết nối chết im lặng: watchdog mỗi kết nối** (task riêng, độc lập với mọi `call`, nên `call` bị huỷ không để lại
  kết nối kẹt). Kết nối bị bỏ khi một `send` kẹt `STALL` (200 ms; peer không đọc), hoặc khi client đang nợ reply mà
  không nhận frame nào trong `STALL`. Client im `PING_AFTER` (50 ms) thì gửi ping (frame kind `u16::MAX`, `corr_id`
  0, payload rỗng; kind này dành riêng, `Message::decode` không thấy) và server trả lại từ reader, nên một call chờ
  lâu (long-poll, reply giữ hàng giây) sống bình thường dù nhiều call ngắn hết hạn trên cùng client. Nhịp kiểm
  `WATCH_TICK` 25 ms. Ngưỡng độc lập với timeout của `call`. Server cũng chạy watchdog (chỉ phần `send` kẹt, không
  ping). Trade-off: một server bão hoà (reader chờ chỗ `MAX_INFLIGHT`) không trả được ping, client coi nó chết sau
  `STALL`; một frame lớn hơn tốc độ mạng·`STALL` bị coi là kẹt. Xét lại khi M1 truyền frame cỡ MiB qua link chậm.
- **Không deadlock tín dụng.** Mỗi kết nối có reader và writer là hai task; server spawn một handler mỗi request, không
  dispatch inline; trần `MAX_INFLIGHT` request đang bay mỗi kết nối và `SERVE_MAX_INFLIGHT` (256) cho cả `serve` (handler của kết nối đã chết vẫn chạy, nên chỉ trần mỗi kết nối thì tổng không bị chặn khi client tái kết nối liên tục). Reader không bao giờ chờ writer (trừ khi hết chỗ ở hai trần).
- **Thế hệ.** `corr_id` đơn điệu cho cả `RpcClient`, không reset khi tái kết nối. Bảng `corr_id -> oneshot` gắn thế hệ
  kết nối; frame mang `corr_id` của thế hệ khác bị bỏ và đếm (`stale_generation_frames`), reply tới sau khi `call` đã
  timeout bị bỏ và đếm (`late_replies`). Kết nối chết thì mọi `call` còn chờ trên nó nhận kết quả ngay.
- Server không gỡ kết nối của peer chết im lặng khi peer đó không nợ gì (trade-off: không có ping từ server; xét lại khi client crash machine nhiều lần trong một run dài): reader treo tới khi process server chết. Peer không đọc reply thì watchdog server bỏ kết nối.

## Topology, độ trễ, partition
- `Cluster → Az → Machine → Process`; mỗi machine một đĩa. Điều khiển (task-side, `vanta_rt::sim`): `create_az`,
  `create_machine`, `spawn_process_on`, `crash_process`, `crash_machine`, `restart_machine`, `lose_az`.
  Machine 0 (az 0) có sẵn, chứa ROOT và mọi process tạo bằng `spawn_process()`; không crash được.
- Đặc tính `Link {base, jitter, partitioned}` theo **cặp miền, từng chiều**: tra theo `(Machine a, Machine b)`, rồi
  `(Az a, Az b)`, rồi `DEFAULT_LINK` (200us + [0, 100us), không partition). Trễ một chiều rút từ `Stream::Net`.
- **Loopback** (cùng machine) luôn là `LOOPBACK` (10us, không jitter, không bao giờ partition); bảng link bị bỏ qua.
- `partitioned = true`: gói **tới nơi** khi đường đang cắt bị **giữ lại theo thứ tự** (cùng mọi gói tới sau nó trên cùng
  endpoint gửi), và được **giao ngay, đúng thứ tự gửi, lúc heal** (`sim::heal` hoặc `set_link` bỏ cờ). Không bỏ gói, không kẹt
  vĩnh viễn. Cắt một chiều (`Cut::AtoB`/`BtoA`) cho partition bất đối xứng. `connect` cần cả hai chiều thông: đang cắt thì
  chờ, heal thì xong. Quy tắc đầy đủ và lý do: `docs/fault-model.md`. Điều khiển: `sim::partition`, `sim::heal`; xếp lịch
  theo thời gian ảo: `sim::Driver`. Mặc định: không partition.
- Fault theo kết nối (khi `FaultConfig::enabled`): trễ đuôi dài (`tail_ppm`, giữ nguyên thứ tự), rớt kết nối
  (`conn_drop_ppm`: hai đầu thấy `Reset`) và chia/gộp khúc (`rechunk_ppm`, mục 5; quyết định lúc gói tới nơi, kể cả gói
  được giao lúc heal). Mọi khúc của một gói chia ra được giao cùng một thời điểm (không có khoảng trễ giữa các khúc),
  nên code nhận không bị ép phải xử lý timeout giữa chừng một frame; TCP thật thì có thể.

## Sim KHÔNG mô hình
Băng thông giới hạn; gói mất/lặp/đảo trong kết nối sống (TCP che giấu); TCP bỏ cuộc sau partition rất dài (kết nối không
tự reset, tầng trên phải timeout); SYN mất; half-open
sau khi peer đóng rồi nhận tiếp dữ liệu (gói tới endpoint đã đóng bị bỏ im lặng thay vì RST); keepalive, nagle, MTU;
UDP; DNS; TLS.

## Backend real (phase 04): khác sim ở đâu
- Mọi `MachineId` ánh xạ về `127.0.0.1` (một host); `listen(port)` bind `127.0.0.1:port`. Topology/địa chỉ thật là việc của M1.
- `recv` trả tối đa 64 KiB mỗi lần, chia/gộp theo TCP (mục 5 của hợp đồng áp dụng nguyên vẹn). `send` hoàn tất khi kernel đã nhận
  TOÀN BỘ buffer (lặp qua send một phần). FIN ⇒ `Closed`; RST/EPIPE/ECONNRESET ⇒ `Reset`; ECONNREFUSED ⇒ `Refused`.
- Drop future `accept` sau khi kernel đã nhận kết nối (CQE về, chưa ai poll lại): real ĐÃ tiêu thụ kết nối nên đóng socket
  đó (peer thấy EOF, `Reactor::discard`); sim chưa lấy kết nối khỏi hàng đợi (chỉ lấy lúc poll) nên kết nối còn đó cho
  `accept` sau. Code không được dựa vào cả hai (test `drop_accept_future_after_completion_closes_the_accepted_socket`, chỉ real).
- Không mô hình partition/crash machine (không có gì để mô hình: là mạng thật).
