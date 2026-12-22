# Mô hình fault của sim

Nguồn: plan M0 phase 05, red-team F1/F4/F7/F10/F11/F15. Hiện thực: `crates/vanta-rt/src/sim/faults.rs` (cấu hình, bộ đếm,
chính sách crash, buggify, driver) cùng các điểm cắm trong `sim/{mod,disk,net,store}.rs`. Hợp đồng nền: `disk-contract.md`,
`net-contract.md`. Luật: **mỗi fault M0 phải có một bug trong catalog (phase 07) chứng minh nó** (cột cuối; các bug được
viết ở phase 07, chưa có ở thời điểm phase 05 xong).

## Bảng fault M0

| Fault | Cơ chế (nơi cắm) | Tham số `FaultConfig` | `FaultKind` | Bug |
|---|---|---|---|---|
| Crash máy, mất tập con sector pending | `Disk::crash` + `DataPolicy` | `survive_ppm` | `MachineCrash`, `SubsetLoss` | B1, C1 |
| Xé ở ranh giới `unit` (512B) | `DataPolicy`, mảnh theo offset tuyệt đối | `torn_ppm` (+ `survive_ppm`) | `TornWrite` | B3, C1 |
| Metadata chưa `sync_dir` thì mất | `Disk::crash` closure thư mục | `dir_survive_ppm` | `MetaLost` | B2 |
| `sync` trả lỗi | `disk::complete`, `Disk::discard` | `sync_error_ppm` | `SyncError` | B5 (B4 cần thêm process crash) |
| Bit flip lúc lưu | `flip_at_rest` (lúc crash máy) | `bitflip_ppm` | `BitFlip` | B3 |
| Zombie write | `disk::zombie_delay` | `zombie_ppm`, `zombie_delay_max` | `ZombieWrite` | B11 |
| Crash process (đĩa nguyên) | `sim::crash_process` | `crash_process_every` (driver) | `ProcessCrash` | B4, B10 |
| Trễ đuôi dài | `faults::tail_latency` (đĩa và gói tin) | `tail_ppm` | `LatencyTail` | B6 |
| Rớt kết nối | `net::reset_connection` | `conn_drop_ppm` | `ConnDrop` | B6 |
| Partition đối xứng / bất đối xứng, có heal | `sim::partition`/`heal`, `net::deliver` | `partition_every`, `partition_len_*`, `partition_asym_ppm` (driver) | `PartitionSym`, `PartitionAsym`, `Heal`, `PartitionBlocked` | B7, B9 |
| Peer chết im lặng | `crash_machine` bỏ socket không báo | `crash_machine_every` (driver) | `SilentPeerDeath`, `MachineCrash` | B8 |
| Mất cả AZ (M2a) | `sim::lose_az` (crash mọi máy của AZ1-3; AZ0 chứa ROOT bị assert) | `az_loss_every` (harness, không phải driver) | `AzLoss` (+ `MachineCrash` mỗi máy) | D8 (ablation) |
| Partition giữa hai AZ (M2a) | `sim::partition(Domain::Az, Domain::Az)` | `az_partition_every`, `az_partition_len` (harness) | `AzPartition` | D8, D12 |
| Latent sector error (M3a, chỉ `eng-`) | tập sector hỏng còn sống theo file; `read_at` chạm sector hỏng trả EIO tới khi được ghi lại | phase 01 của plan M3a | (kế hoạch) | E6 |
| Misdirected write (M3a, chỉ `eng-`) | write đáp xuống offset lệch, căn theo sector, trong cùng file | phase 01 | (kế hoạch) | E2, E3 |
| Đĩa đầy (M3a, chỉ `eng-`) | dung lượng theo machine; `write_at`/`set_len` vượt trần trả `NoSpace` đồng bộ | phase 01 | (kế hoạch) | E4, E7 |
| Chia/gộp khúc `recv` | `net::apply` -> `net::rechunk` (lúc gói tới nơi) | `rechunk_ppm` | `Rechunk` | workload M0 cũ (coi một `recv` là một tin): smoke 470/1000, durablelog 484/1000 seed fail |

Nguồn của cột Bug: ablation trong `bug-catalog.md` (nguyên nhân THẬT, đo bằng `--disable-fault`), không phải dự đoán lúc thiết kế: B4 cần process crash (để recovery đọc đuôi pending) cộng machine crash hoặc `sync` lỗi của incarnation cũ, không cần `SubsetLoss`/`TornWrite`; B7 do partition (crash không cần); B8 do mọi cái chết im lặng; C1 cần `TornWrite` + `SubsetLoss` + crash.

**M3a (kế hoạch, `plans/261222-m3a-engine-ben/`, phase 01):** latent sector error, misdirected write, đĩa đầy, **chỉ áp cho file có tiền tố `eng-`** (ADR-0012, ADR-0018). Ba dòng tương ứng ở bảng trên; tên `FaultKind`/tham số `FaultConfig` chốt ở phase 01, chưa có trong code. Phạm vi hẹp vì log và coordinator chưa chịu được chúng (nợ 1 và 3 của plan M3a). Mỗi fault có bug chứng minh ở catalog M3a (`bug-catalog.md`).

**Hoãn (không hiện thực, không có chỗ trong `FaultConfig`)**: băng thông giới hạn (-> M3b); fault đĩa trên file log/coordinator (-> M3b, nợ 1 và 3).
Pause process: **M3a phase 01b, đã hiện thực** (đổi từ "dời M3"); không có mutant riêng, bằng chứng là D12 đo dưới pause. Spec bên dưới.

## Hai loại fault, một công tắc

- **Ngẫu nhiên theo op** chỉ chạy khi `FaultConfig::enabled` (cài bằng `sim::set_faults`, thường đầu `main`). Mỗi quyết định
  rút từ stream của chính subsystem (`Disk`, `Net`, `Buggify`), nên **tắt = không rút gì = digest giữ nguyên từng byte**
  (test `faults_off_leaves_the_digest_untouched`; `golden.rs` không đổi, `SEED_EPOCH` lúc đó vẫn 1; nay 3: 2 từ "Sửa lỗi bản đúng" của bug-catalog, 3 từ `Rechunk`). `Stream::Buggify` thêm ở
  CUỐI enum nên không đổi luồng nào đã có.
- **Điều khiển tường minh** (`crash_machine`, `crash_process`, `lose_az`, `partition`, `heal`, `set_link`) luôn dùng được.
  `Driver` chỉ là thứ xếp lịch chúng.
- `*_ppm = 0` hoặc chu kỳ `Duration::ZERO` = tắt fault đó. `FaultConfig::none()` = mọi thứ tắt (và là `Default`).
- Xác suất là **phần triệu, số nguyên**. Không có `f32`/`f64` (xem "Lấy mẫu").
- Digest: mọi lần rút RNG đã vào digest (qua `Draw`). Khi `enabled`, mỗi sự kiện fault còn được băm thêm
  (`TAG_FAULT`, loại, hai tham số). Khi tắt, bộ đếm vẫn tăng nhưng KHÔNG băm (sự kiện nào đã có nhãn digest cũ thì dùng nhãn đó).

## Ngữ nghĩa từng fault

### Crash máy: tập con sector, xé, metadata
Áp ở `crash_machines` cho mọi thứ chưa bền vững. Khi `enabled`:
1. Mỗi **write pending** (theo `seq`) rút một lần `keep_op` (sống với xác suất `survive_ppm`) và một lần `tear` (xác suất
   `torn_ppm`). Mảnh = sector `unit` theo ranh giới TUYỆT ĐỐI của offset file (đã có sẵn trong `fold_durable`).
   - Write không `tear`: mọi mảnh sống hoặc mất cùng nhau (write **nguyên tử**, mạnh hơn hợp đồng; swarm tắt `torn_ppm` để thử mô hình này).
   - Write `tear`: từng mảnh sống độc lập với `survive_ppm`. Chỉ xé ở ranh giới sector, không bao giờ trong một sector.
   - Đơn vị nguyên tử là tham số `Config::disk_atomic_unit`; policy dùng đúng giá trị đó.
2. `SetLen` pending là một mảnh, theo `keep_op`. Dữ liệu sống nằm quá size bền vững bị cắt (đã có từ phase 03).
3. Mỗi **thay đổi thư mục** chưa `sync_dir` sống độc lập với `dir_survive_ppm`. Thay đổi phụ thuộc cái đã mất thì thành
   no-op (rename một tên không tồn tại).
4. Phiên bản cũ của một sector có thể sống khi phiên bản mới mất (hợp đồng đĩa), nên "tiền tố bền vững" không được giả định.
Khi `survive_ppm = torn_ppm = dir_survive_ppm = 0`, mọi thứ chưa bền vững mất hết (như sim không lỗi). `SubsetLoss` = một lần
crash có cả mảnh sống lẫn mất; `TornWrite` = một write nhiều sector có cả mảnh sống lẫn mất.

### Bit flip: lật lúc crash máy, không phải lúc đọc
Sau khi chính sách crash đã chạy, mỗi file có dữ liệu bền vững bị lật **một bit** của ảnh bền vững với xác suất `bitflip_ppm`
(byte và bit rút đều). Lý do chọn thời điểm này:
- Mô hình bit rot được phát hiện khi khởi động lại: đúng chỗ recovery đọc đĩa và phải kiểm checksum (B3).
- Lật lúc đọc làm hai lần đọc liên tiếp cho kết quả khác nhau (hoặc phải lưu thêm trạng thái), và thêm một nhánh vào
  đường đọc nóng. Lật ở chỗ có sẵn một điểm cắm thì rẻ hơn.
- Hệ quả (trade-off): máy không bao giờ mất điện thì không bao giờ có bit flip; rot trên máy đang chạy không mô hình.

### `sync` lỗi
`complete` của op `Sync`, với xác suất `sync_error_ppm`: trả `Err(IoError::Io(5))` (EIO) và **mọi op pending của file có
`seq < upto` bị mất hẳn** (`Disk::discard`): `read` không còn thấy, không bao giờ bền vững, size tính lại. Retry `sync` sau đó
trả `Ok` mà không chốt gì (bẫy fsyncgate, B5). Hợp đồng: process phải crash sau lỗi; sim không tự crash.

### Zombie write (F1)
Cơ chế: op đĩa nằm trong bảng backend và hoàn tất độc lập với process (phase 03), kèm thẻ `who = (process, incarnation)`.
Khi op `Write` tới hạn mà incarnation phát ra nó đã chết hoặc đã bị thay (`!alive || incarnation hiện tại != who.1`), với
xác suất `zombie_ppm` nó bị hoãn thêm `[1, zombie_delay_max]` ns (mỗi op rút đúng một lần, `OpKind::Disk::zombied`) để có
thể đáp xuống SAU khi process restart và sau khi recovery của incarnation mới đã ghi/sync. Quan sát: `FaultKind::ZombieWrite`
tăng mỗi khi một write đáp xuống mà incarnation hiện tại của process khác `who.1` (kể cả khi không bị hoãn), dữ liệu của nó
nhìn thấy qua `read_at`, và thẻ cũ nằm trên extent pending (`sim::disk_pending_writers`). Crash máy vẫn xoá mọi op đang bay
(không có zombie qua mất điện: kỷ nguyên đĩa đổi).

### Crash process
`sim::crash_process` = `kill` + đếm `ProcessCrash`. Đĩa nguyên, write đang bay vẫn đáp xuống, socket bị đóng kèm RST cho peer.

### Trễ đuôi dài, rớt kết nối
- Với xác suất `tail_ppm`, trễ của một op đĩa hoặc một gói tin nhân với một hệ số lấy từ bảng `TAIL_Q8` (32 phân vị
  Pareto alpha=1, 2.03x .. 128x, fixed-point Q8, `i` rút đều). Gói tin vẫn giữ thứ tự theo kết nối (`last_deliver`).
- Với xác suất `conn_drop_ppm` mỗi `send`: kết nối bị reset ngay. Đầu gửi thấy `Err(Reset)` (và về sau mọi thao tác), đầu
  kia nhận `Rst` sau trễ link, xếp sau dữ liệu đã gửi; tin đang gửi và byte chưa đọc ở đầu gửi mất.

### Chia/gộp khúc (`Rechunk`, trả nợ Net của M0)
Với xác suất `rechunk_ppm` mỗi gói dữ liệu **tới nơi** (`net::apply`, nên cả gói được giao lúc heal), một lần rút từ `Stream::Net`
chọn chế độ:
- **gộp**: nối mọi khúc đang chờ trong `recv_q` với gói mới thành MỘT khúc (chỉ khi `recv_q` không rỗng; không thì rơi sang chia);
- **chia**: cắt gói thành 2..=4 khúc, mỗi khúc >= 1 byte, điểm cắt ngẫu nhiên (gói 1 byte không chia được: đẩy nguyên, không đếm).
Thứ tự và nội dung byte luôn giữ. Tín dụng gửi tính theo byte nên tổng không đổi. Các khúc của một gói chia ra nằm sẵn trong
`recv_q` cùng lúc: sim không tạo khoảng trễ giữa các khúc (trade-off: tầng trên không bị ép xử lý timeout giữa chừng một frame
chỉ nhờ fault này; trễ đuôi và partition vẫn tạo timeout giữa các frame). `enabled = false` hoặc `rechunk_ppm = 0` không rút gì.
Đếm `FaultKind::Rechunk` mỗi lần thật sự đổi ranh giới. Swarm: nhóm 12 (cuối, không đổi tham số nhóm cũ), bật 50% seed,
`rechunk_ppm` 50 000..=800 000. Ablation: `--disable-fault rechunk`.

### Partition: quy tắc heal (sửa nợ phase 03)
- `sim::partition(a, b, Cut::{Both, AtoB, BtoA})` bật cờ `partitioned` của `Link` một hoặc hai chiều (giữ `base`/`jitter`);
  `sim::heal(a, b)` tắt cả hai. `set_link` trực tiếp cũng được. Cặp theo `Domain` (machine hoặc AZ). Loopback không bao giờ bị cắt.
- Partition xét lúc gói **tới nơi**. Gói tới nơi khi đường đang cắt, hoặc khi endpoint gửi đã có gói đang bị giữ, bị
  **giữ lại theo thứ tự** (`Net::parked`, theo endpoint gửi, sống cả khi endpoint đã đóng). Không còn "kẹt vĩnh viễn", không
  còn cờ `wire_dead`.
- **Heal giao ngay, đúng thứ tự gửi, mọi gói đang giữ của đường đã thông** (và hẹn lại các `connect` đang chờ). Giao ngay
  là cố ý: mọi gói bị giữ có thời điểm tới nằm TRƯỚC lúc heal, nên giao ở lúc heal không bao giờ vượt mặt gói tới sau heal.
  Dữ liệu bị giữ vẫn tính vào `used`, nên buffer gửi đầy thì backpressure chặn sender như thường.
- Machine gửi mất điện: gói nó đang bị giữ mất theo. Machine nhận mất điện trước/trong lúc heal: gói bị bỏ im lặng.
- `connect` cần cả hai chiều thông (SYN và SYN-ACK). Đang cắt thì op nằm chờ (không bao giờ xong nếu không heal), heal thì
  hoàn tất sau một RTT mới. Partition bắt đầu giữa lúc bắt tay thì bắt tay bị giữ lại.
- Không mô hình: TCP bỏ cuộc (reset) sau một partition rất dài. Tầng trên vẫn phải có timeout cho mọi `recv`/`connect`.

### Peer chết im lặng
Chính là `crash_machine`: socket và listener biến mất không báo ai. `SilentPeerDeath` đếm mỗi socket mất mà peer vẫn nằm
trên một machine còn sống.

## Lấy mẫu
Chỉ số nguyên. Trễ đuôi dài lấy bằng bảng tra fixed-point (`TAIL_Q8`, sinh một lần bằng script ngoài rồi dán thành hằng).
`Draw::chance(num, den)` và `below` là số nguyên (Lemire). Lưu ý lỗ hổng lint đã biết (`docs/guardrails.md`): float literal
suy luận không bị bắt; không viết cái nào.

## Buggify
`vanta_rt::buggify!()` đặt ở callsite, trả `bool`. Trạng thái nằm trong ctx của executor (`BTreeMap` khoá `(file, line, column)` của
chính lời gọi), không static.
- Chỉ hoạt động khi `enabled` **và** `buggify_site_ppm > 0` **và** `buggify_fire_ppm > 0`; ngược lại trả `false`, không rút
  gì, không đụng ctx (đường không-lỗi không đổi).
- Hoạt động (kiểu FoundationDB): lần chạm ĐẦU TIÊN một điểm rút từ `Stream::Buggify` để quyết định điểm đó bật hay tắt cho cả
  seed (xác suất `buggify_site_ppm`); điểm bật nổ với xác suất `buggify_fire_ppm` mỗi lần chạm; điểm tắt không bao giờ nổ.
  Mỗi lần chạm tăng `hits`, mỗi lần nổ tăng `fired` (và băm vào digest).
- Bản không-sim: `buggify_at` là `const fn` trả `false`, `#[inline(always)]`, không cần executor. `cfg(vanta_sim)` chỉ nằm
  trong `vanta-rt`; macro gọi một hàm của `vanta-rt`, nên không rò cfg ra crate gọi.
- Ngoài executor ở bản sim: `false`.
- Đọc: `Runtime::buggify_sites()` (sau `run`, kể cả khi liveness lỗi) trả `((file, line, col), BuggifySite{enabled, hits, fired})`
  theo thứ tự khoá. Phase 06 dùng cho coverage.

## Bộ đếm (cho coverage phase 06)
`FaultCounts` (mảng theo `FaultKind`, `get`, `iter`), lưu trong ctx. Đọc bằng `sim::fault_counts()` (trong task) hoặc
`Runtime::fault_counts()` (sau `run`). Quy ước đếm: `MachineCrash`, `ProcessCrash` đếm cả khi gọi tường minh; sự kiện chỉ
sinh ra khi fault bật (`MetaLost`, `ZombieWrite`, `SubsetLoss`, `TornWrite`...) chỉ đếm khi `enabled`.

## Driver
`sim::Driver::new(cfg, Targets{machines, processes})` rồi `driver.next().await -> Result<FaultEvent, Dead>` trong một task của
ROOT. Lịch rút từ `Stream::Fault` (chỉ driver rút ở đó, nên lịch **không dịch theo workload**; có test). Khoảng cách hai lần
đều trong `(0, 2 * chu kỳ]`. Fault không áp dụng được (máy đã tắt, process đã chết, cặp đang bị cắt) bị bỏ qua và lịch vẫn
tiến. Driver **không restart gì**: phục hồi cần code workload, harness làm theo `FaultEvent`. Partition tự heal sau
`[partition_len_min, partition_len_max]`. Machine 0 (harness) không được làm mục tiêu. Chỉ partition theo cặp machine; cặp AZ
dùng `sim::partition(Domain::Az(..), ..)` trực tiếp.

## M1: mô hình lỗi của đường transaction
Công bố cho M1 (ADR-0015, `docs/roadmap.md`). Mỗi vai trò là một process sim; ranh giới lỗi là ranh giới process.

**Có (mọi seed của workload gate bật chúng):**
- trễ và trễ đuôi dài (`LatencyTail`);
- rớt kết nối (`ConnDrop`);
- partition đối xứng/bất đối xứng rồi heal;
- chia và gộp khúc `send` theo seed (trả nợ Net, `net-contract.md`);
- crash process client (giữa `get`, giữa `commit`: kết quả là `Unknown`);
- crash process storage rồi restart, dựng lại trạng thái bằng cách kéo log từ version 0 (log RAM không cắt);
- buggify.

**Cách `kv-random` áp dụng (phase 05, `crates/vanta-workload/src/kv_random.rs`):**
- `swarm::disable(MachineCrash)`; mọi machine trừ 0 là đích partition; chỉ process client và storage là đích crash. `Driver` không đổi.
- Crash process restart NGAY (storage về rỗng, kéo lại từ log; client thay thế dùng `cid` mới, transaction dở của client chết là `Unknown`).
- `Driver` chọn cặp partition đều trên mọi machine nên phần lớn vô nghĩa; task `chaos` thêm partition tường minh proxy-log,
  proxy-resolver, storage-log và, khi `crash_process_every > 0`, một nửa số lần cắt là proxy-log kèm crash storage tại điểm ngẫu
  nhiên của khoảng cắt (tổ hợp C1). Dùng cùng núm với `Driver` nên `--faults off` và `--disable-fault` tắt chúng theo.
- Điểm crash có nhãn (`vanta-kv::crash_point`) tốn `STEP` = 200 us giả lập (20 us chỉ cho 2-5 hit/10^4 seed ở các điểm storage): process chỉ được tính vào một nhãn khi đang treo đúng ở
  đó, nên điểm treo 1 ns không bao giờ trúng. Không có điểm quanh `store.apply` (đồng bộ, state ở RAM).
- Heal: mỗi slot client commit một transaction mới, rồi barrier + kéo log, rồi storage đuổi kịp `committed_version`; quá ngân sách
  là `LivenessViolation` kèm bước kẹt.

**M2a phase 05a (`kv_fleet.rs`, `kv_harness.rs`) thay phần trên cho cụm có recovery:**
- Vai trò lõi do master recovery R3 dựng theo `Recruit`; đích crash lấy từ `CoreState` đã chốt (master, proxy, resolver, log) cộng
  coordinator, storage và client. Tối đa một crash vai trò lõi treo cùng lúc (tạm; luật fault budget đầy đủ ở phase 06b). `Driver`
  không còn đích process (vai trò đổi máy theo gen), chỉ còn partition trên mọi machine trừ machine 0; crash process do task `crasher`
  theo cùng cadence `crash_process_every`.
- Crash có chủ đích "master chết khi vào bước k" (k = 1..8, nhãn `crash_step_k`) và đếm zombie master (`zombie_master`): in qua `Workload::stats`.
- `SyncError` bật: coordinator và log tự crash khi `sync` lỗi. Coordinator được dựng lại ngay; log của `CoreState` chốt được dựng lại tại
  chỗ từ đĩa sau một độ trễ ngẫu nhiên; log của gen chưa chốt do master tuyển lại. Crash máy và mất AZ bật ở phase 06b (mục dưới).
- `--faults off` thay lịch kích ngẫu nhiên bằng đúng một lần kích master giữa cửa sổ fault (hiệu chỉnh `T`).

**M2a phase 06b: crash máy, mất AZ, partition AZ và fault budget (`kv_harness::domain_loop`, `kv_fleet::Fleet`):**
`FaultKind::AzLoss`/`AzPartition` ở CUỐI enum; `FaultConfig` thêm `az_loss_every`, `az_partition_every`, `az_partition_len`
(swarm nhóm 13, 14, cuối danh sách nên tham số các nhóm cũ không đổi; `SEED_EPOCH` 18). `Driver` không xếp lịch hai loại mới và không còn
crash máy của kv (harness đưa cho nó cấu hình `crash_machine_every = 0`); harness tự chạy ba vòng (máy, AZ, cặp AZ) trên máy của AZ1-3.
Máy/AZ tắt 200..2000 ms rồi bật lại: `restart_machine`, dựng lại worker (kèm candidate), storage và coordinator của máy đó.

*Fault budget (một seed của workload gate không bao giờ vượt):*
1. **Một miền lỗi (máy, AZ, process) hỏng tại một thời điểm.** `Fleet::domain_busy` loại trừ nhau giữa máy, mất AZ và partition AZ; crash
   process lõi/coordinator do `crasher` chỉ chạy khi không có miền nào mở (`may_crash_core`).
2. **Không fault mới tới khi `write(g+1)` thành công hoặc recovery bị bỏ.** Miền nào làm chết một vai trò lõi của gen chốt `g` thì treo
   (`core_down_since = g`) cho tới khi có gen lớn hơn `Opened` và mọi vai trò lõi sống; miền chỉ đụng coordinator/worker/storage thì chỉ
   giữ 200 ms (quiesce coordinator). Recovery bị bỏ = seed hết cửa sổ fault.
3. **≤ 1 coordinator `Corrupt` mỗi seed.** Bit flip là nguồn duy nhất làm hỏng file coordinator; harness đếm `Boot::Corrupt` (stats
   `coord_corrupt`) và tắt `bitflip_ppm` (`set_faults`) ngay sau cái đầu tiên, trong phần còn lại của cửa sổ fault. (Một bit lật mỗi
   file mỗi lần crash chỉ hỏng một slot trong hai nên `Corrupt` gần như không xảy ra; ngân sách chỉ là chặn cho bản sau.)
4. **Máy/AZ đã mất được dựng lại TRƯỚC heal**: mọi vòng của `domain_loop` kết thúc (đã bật máy lại) trước khi `fault_phase` tắt fault.
5. **Placement**: không đặt hai log của cùng gen trên một máy (luật của 05a: worker giữ một log sống mỗi máy, master xếp vai trò vào
   AZ chưa dùng trước). Hai log cùng AZ vẫn có thể xảy ra khi AZ khác đang tắt, nên mất một AZ có thể mất hai log; recovery chịu bằng
   `Lock` và cờ nghi ngờ.

*Hệ quả hạ tầng đã sửa cùng phase (lộ ra khi máy mất điện thật):*
- `link()`/`set_partitioned`: bản ghi cặp máy đã heal không che partition AZ; test cho từng thứ tự heal.
- `FileData` được giải phóng khi `Remove` bền (đếm handle mở): `Retire` không làm RAM đĩa sim phình.
- `rpc`: một `call` hết hạn giữ kết nối ở trạng thái "đang nợ reply" tới khi có frame về. Trước đó `call` (120 ms) hết hạn sớm hơn `STALL`
  (200 ms) nên watchdog không bao giờ thấy đủ im lặng, và kết nối tới máy đã mất điện sống mãi (client kẹt `peek` hàng giây sau khi AZ về).
- `worker`: proxy nhận `Gap` từ log (log dựng lại từ đĩa mất batch đã ack vì bit rot cắt đuôi) chết như bị fence thay vì panic, để master
  phát hiện qua `Hb` và recovery khoá các log (log đó nghi ngờ).

**Không (M1, đã đổi một phần ở trên):**
- crash sequencer, commit proxy, resolver, log;
- crash máy (`crash_machine`, `SilentPeerDeath`) và mất AZ (bật ở 06b);
- fault đĩa (cụm M1 không dùng `Disk`).

**Lý do:** log và resolver chỉ nằm trong RAM, nên crash chúng làm mất commit đã ack, kết quả đó là hiển nhiên chứ không phải bug. Sequencer và proxy chết giữa batch để lại lỗ hổng trong chuỗi version `(prev, v)` (ADR-0015 V1); lấp lỗ hổng cần khoá thế hệ cũ và chọn điểm phục hồi, tức recovery theo epoch. Không có recovery, cụm dừng hẳn và phần lớn seed chết sớm, nên gate sẽ vô nghĩa. Giữ vùng "Không" hẹp và công bố rõ để một seed sạch có nghĩa xác định.

**Xét lại ở M2 (đã làm, cổng ra M2a đạt 2026-12-13):** log replicate, coordinator và recovery theo epoch đã cho phép crash sequencer/proxy/resolver/log, crash máy và mất AZ (các mục M2a ở trên). Pause process **không làm ở M2a, dời M3** (spec bên dưới giữ nguyên). Mỗi fault mới vẫn cần một bug chứng minh.

## Pause process: đã hiện thực (M3a phase 01b)
`FaultKind::Pause`, `FaultConfig::{pause_every, pause_len_max}` (cuối struct, `Duration::ZERO` = tắt), `sim::pause_process`/`resume_process`
(tường minh, luôn dùng được), `Driver` xếp lịch trên `Targets.processes` (bỏ qua process của máy 0, tự resume, `stop_scheduling` resume hết).
Tắt = không rút RNG, không thêm task: digest giữ nguyên. Núm swarm là nhóm 18 `swarm::with_pause`, KHÔNG nằm trong `swarm()`: chỉ bật
bằng `vsim run|repro --with-pause` hoặc workload đặt `Workload::PAUSE`. Từ `SEED_EPOCH` 20 (phase 04a) bốn workload `kv-*` bật nó mặc định (`--disable-fault pause` tắt lại; đĩa đầy của chúng cũng dày hơn: `Workload::DISK_FULL_DENSE`, để một cửa sổ đầy trùng được một `commit` của storage). `kv-*` không có đích process cho
`Driver` nên tự xếp lịch bằng `pauser` (`kv_harness.rs`): mỗi lần một process (cùng tập đích với crash), resume trước khi sang heal. Ngữ nghĩa:
- **Đồng hồ vẫn chạy**: đồng hồ toàn cục và đồng hồ cục bộ của process (offset/trôi phase 03) tiếp tục; pause không dừng thời gian.
- **Task không được poll**: mọi task của process bị loại khỏi hàng đợi sẵn sàng; wake trong lúc pause chỉ đặt cờ `queued`.
- **Timer dồn lại, kích hoạt hàng loạt khi resume**: timer đến hạn trong lúc pause không bị bỏ, không bị dời; ngay khi resume
  chúng nổ hết (theo thứ tự khoá `(hạn, nguồn, seq)`) trước khi task chạy lại, nên lease/timeout hết hạn trong lúc pause thấy
  nhau "cùng lúc".
- I/O đang bay vẫn hoàn tất (đĩa, mạng không biết process bị pause); kết quả chờ trong bảng op tới khi resume.
- Socket giữ nguyên (không RST); peer thấy một process im lặng nhưng còn sống. Khác crash process và khác chết im lặng.
- Gate/`Dying`: pause không đổi `ProcState`; kill một process đang pause hợp lệ.
