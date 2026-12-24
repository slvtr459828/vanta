# Catalog bug của workload M0

Mỗi bug là một workload đăng ký riêng (`vsim run --workload <tên> --seeds 0..10000 -j 8`, release, build `--cfg vanta_sim`).
Số đo: `p` = tỉ lệ seed fail ở 10^4 seed; median ≈ ln2/p; p95 ≈ 3/p (số seed cần chạy để bắt với xác suất 50% / 95%).
Cổng: bug B bắt trong <= 10^4 seed (median mục tiêu <= 10^3), C1 và C2 trong <= 10^5. Fault model và swarm giữ nguyên, không có vòng tinh chỉnh.

## PrimaryBackupRegister

Một register, hai node sao chép đồng bộ, failover bằng epoch (primary của epoch `e` là node `e % 2`), đẩy nguyên trạng thái làm
sao chép + fence + heartbeat + hồi phục. Checker: linearizability brute-force có cắt tỉa (`crates/vanta-workload/src/linearizability.rs`,
Wing-Gong + nhớ trạng thái `(mask, giá trị)`, khoảng `n * 2^c` trạng thái, `n <= 64`, quá ngân sách thì `GaveUp` = fail chứ không im lặng
pass; op ghi không biết kết quả được phép có hoặc không hiệu lực). Liveness: sau heal mọi op của client phải xong. Bản đúng: `register`.

| Workload | Bug | Cơ chế | Loại | p | median | p95 | Seed fail đầu |
|---|---|---|---|---|---|---|---|
| `register-b6` | B6 | primary không khử trùng lặp: retry hoặc request cũ bị trễ đuôi áp ghi lần hai sau khi ghi khác đã xong | safety | 2.91% | ~24 | ~103 | 27 |
| `register-b7` | B7 | primary trả OK cho ghi trước khi backup ACK: mất write đã ack khi primary chết hoặc bị cô lập | safety | 5.70% | ~12 | ~53 | 72 |
| `register-b8` | B8 | backup chỉ promote khi nhận `Reset`, không timeout; chết im lặng nên không ai promote | liveness | 30.77% | ~2 | ~10 | 0 |
| `register-b9` | B9 | node đã synced trả đọc từ trạng thái cục bộ, không qua fence: đọc giá trị chưa nhân bản rồi đọc lại giá trị cũ sau failover | safety | 0.18% | ~385 | ~1700 | 454 |
| `register-c2` | C2 | partition + crash + retry: sau `SUSPECT`=3 lần `connect` liên tiếp thất bại, primary chuyển sang chế độ "slim" vĩnh viễn: push mang bảng khử trùng lặp rỗng; sau failover backup có bảng rỗng nên retry áp lại ghi | safety | 0.012% (10^5) | ~5800 | ~25000 | 5300 |

C2 (cơ chế): bảng `last[]` (client -> op cuối đã áp) được sao chép theo mỗi push. Bug: khi primary thấy `SUSPECT` lần `connect` tới peer liên tiếp lỗi
(đặc trưng của partition; một lần rớt kết nối hay trễ đuôi chỉ làm lỗi 1 lần) thì đặt `slim`, từ đó push mang `last = [0; NC]`. Backup áp ghi nhưng
mất bảng khử trùng lặp. Primary crash, backup promote (pha `tick` kéo trạng thái từ peer qua `PULL`/`STATE`, node chưa `merged` thì không phục vụ),
client retry ghi chưa biết kết quả tới primary mới: bảng rỗng nên áp lần hai, xen sau ghi khác = không tuyến tính hoá được. Cần cả ba: không partition
thì không có chuỗi connect lỗi (slim không bật); không crash thì không failover (bảng rỗng không bao giờ được dùng); không retry thì không có ghi lặp.

`vsim repro --workload <tên> --seed <seed đầu>` cho cùng verdict và digest (test `each_bug_is_caught_and_repro_is_identical` ở `crates/vanta-workload/tests`, cả năm). Bản đúng `register`: 10^4 sạch (CI), 10^5 sạch (gate, 1 lần, sau phase 02 của M1: `pass=100000`, 12 điểm crash await, `rechunk` 9769629 lần chạm).

Ablation (xem bảng chung ở mục "Ablation" cuối file): B6 chủ yếu do `latency_tail`/`conn_drop` (request cũ bị kẹt rồi áp lại), partition/crash chỉ phụ;
B7 do partition (bỏ partition 564 -> 28); B8 do mọi cái chết im lặng (machine crash, hoặc process crash khi không còn kết nối peer mở); B9 do mọi nguyên nhân failover.

Đo phase 02 (local, 1000 seed `0..1000`, fault bật; lệnh `vsim run --workload btree-engine-eN --seeds 0..1000`): số seed đỏ ở cột "Số đo". Đo lại sau vòng sửa
`open` (sàn `seq` bằng `write_gen` trên đĩa, bỏ meta khởi động; oracle `open` theo page): bản đúng sạch 2000/2000 và 300/300 fault tắt. Số đo trước vòng sửa:
E1 60, E2 56, E3 283, E4 996, E5 66, E6 182, E7 34, E8 292, E9 22, E10 884, E14 31. Chênh nằm trong nhiễu lấy mẫu (đổi lịch `open` đổi lịch seed), trừ E14 (31 -> 19):
E14 giảm do bỏ meta khởi động (đo riêng: 20/1000 chỉ với sửa engine, 19/1000 thêm oracle theo page), vì `open` không còn ghi meta nên cửa sổ để zombie write đáp xuống
trong `open` ngắn đi; vẫn dư xa ngân sách 10^4 seed. Oracle theo page không làm mutant nào tụt: không mutant nào trước đó chỉ bị bắt nhờ oracle rộng.
Cột p ước ở trên là cận dưới thô và lệch hơn 10x so với số đo (E2, E3, E4 cao hơn nhiều, nhờ chế độ khoảng khoá nhỏ làm page dùng lại dày và crash nhắm giữa
commit); không sửa vì vẫn là cận dưới. Không mutant nào cần chế độ làm dày riêng ngoài hai chế độ có sẵn của workload (khoá dài, khoảng khoá nhỏ). Ablation (cùng 1000 seed, `--disable-fault KIND`):
E1 `bit_flip` 1/1000, E2 `misdirected_write` 0/1000, E6 `lse` 0/1000, E7 `disk_full` 0/1000, E8 `sync_error` 0/1000 (mỗi mutant cần đúng fault của nó; E1 còn 1 seed nhờ page xé hỏng crc); E14 xem đoạn riêng bên dưới; E5 `torn_write` còn 133/1000 (mất tập con `SubsetLoss` đủ để lộ). Một số mutant lộ qua triệu chứng
thứ cấp (vd E5/E7/E8/E14 bị bắt bởi `Corrupt` không có sector hỏng trong sổ hoặc quét sai nội dung, không phải ở chính chỗ gài). Oracle `open` xét theo page, đọc thô file sau `open`: `Corrupt{p}` hợp lệ khi `p` là page
meta hoặc thuộc cây của một trong hai slot, và sổ có sector hỏng ở page meta 0/1 hoặc ở một page của hai cây (meta mới hơn hỏng thì rơi về meta cũ mà page cây cũ đã bị COW dùng lại, E-7); `D` lùi 1 commit hợp lệ khi meta hoặc cây của slot không giữ `D` đó hỏng; lùi từ 2 commit trở lên hợp lệ khi meta hoặc cây của slot nào trong hai slot hỏng (commit `D+2` ghi meta vào đúng slot đang giữ `D`).


Vòng sửa D (local, 1000 seed; bản đúng 3000 seed `--liveness-k 3` xanh, 300 seed fault tắt xanh, `heal_max` 319 ms):
- Hai seed đỏ của bản đúng ở cổng 10^5 (13315, 65864) là oracle `open` quá chặt, không phải lỗi engine: write meta của commit `D+2` (slot đang giữ `D`) bị misdirect nên mất lặng lẽ,
  engine vẫn ack rồi tái dùng page của cây `D+1`, `open` lùi 2 commit mà sổ fault chỉ báo hỏng ở page meta của slot giữ `D`. Oracle lùi >= 2 commit nay xét cả hai slot (test ghim trong `crates/vanta-workload/tests/btree_engine.rs`).
- Quiesce của `open` nay phủ cả `sync` mồ côi: trần 55,6 ms (write) -> 128 ms (`sync` chậm hơn write, đuôi 128x). Số đo các mutant ở bảng trên là sau thay đổi này (`FAULT_WINDOW` 3 s để giữ số vòng crash/`open`; `HEAL_BASE` 350 ms).
- E14, điều kiện lộ và ablation (1000 seed, bản gài 24 đỏ). E14 không chỉ lộ vì zombie write có `zombie_ppm`: mọi đường lộ đều cần MỘT process chết còn I/O đang bay và `open` chạy ngay sau restart.
  Có ba nguồn: (1) write bị hoãn `zombie_ppm`; (2) write của process chết đáp xuống theo trễ tự nhiên (100-200 us, đuôi tới 25,6 ms) sau khi `open` đã đọc, kể cả `zombie_ppm = 0` (sim đếm nó là `zombie_write`);
  (3) `sync` bước (5) mồ côi lỗi muộn rồi `discard` meta mà `open` đã đọc thấy (seed 325: `D` lùi 111 < 112, `zombie_ppm = 0`, không sector hỏng trong sổ).
  | cờ `--disable-fault` | E14 đỏ / 1000 |
  |---|---|
  | (không) | 24 |
  | `zombie_write` | 11 (chỉ tắt nguồn 1; nguồn 2 và 3 còn) |
  | `sync_error` | 8 (chỉ tắt nguồn 3) |
  | `zombie_write,sync_error` | 1 (nguồn 2 còn) |
  | `process_crash` | **0** |
  | `zombie_write,process_crash` | **0** |
  `process_crash` đưa E14 về 0 vì nó tắt cả crash process của driver lẫn của `crasher` trong workload (trước đây `crasher` gọi `sim::crash_process` trực tiếp nên cờ này không có tác dụng; nay `Ctx::no_process_crash`).
  Crash máy không sinh zombie: I/O đang bay biến mất theo `epoch`. Đo trước khi sửa: `zombie_write` 156, `zombie_write,process_crash` 150 /10^4 (do `crasher`), nay 0/1000.
  Các cờ khác (`sync_error`, `latency_tail`) không đưa E14 về 0 vì mỗi cờ chỉ tắt một nguồn.
Cổng 3a-1 (GitHub soak, code tại `dd48d99`, `--liveness-k 3`, fault bật):
- Bản đúng `btree-engine`: 10^5 seed sạch, 0 fail.
- Mutant, 10^4 seed, số seed đỏ: E1 783, E2 349, E3 2439, E4 9944, E5 627, E6 2031, E7 303, E8 3006, E9 167, E10 7499, E14 324. Mọi bug bị bắt trong <= 10^4 seed.
- Ablation, 10^4 seed, mỗi mutant tắt đúng fault của nó: E2 `--disable-fault misdirected_write` 0, E6 `lse` 0, E7 `disk_full` 0, E14 `process_crash` 0. Cả bốn fault đĩa/crash mới đều là điều kiện lộ của một bug.
- Chi phí tầng E: ms/seed median khoảng 25–37 ms trên runner 4 lõi chạy song song (polls/seed ~18,4k, sim/seed 3,2 s ảo). Số đo `-j 1` của phase 03 mới là số tính ngân sách.

Ghi chú:
- B9 theo nghĩa đen "backup trả đọc cũ" không xảy ra khi sao chép đồng bộ chặt; bản B9 ở đây là đọc bẩn rồi đọc cũ, bị bắt bởi bất kỳ nguyên nhân failover nào (partition, tail, crash, conn_drop), không riêng partition một chiều.
- Chỉ C2 đòi đúng một tổ hợp fault; B6..B9 có nhiều fault thay thế được cho nhau (tail latency 25-38 ms hoạt động như partition với kết nối có thứ tự). Dấu hiệu đặc trưng cho partition là chuỗi `connect` lỗi liên tiếp, nên C2 dùng `SUSPECT`=3 (=2 để tail latency kích hoạt bug: đã thử, partition tắt vẫn bị bắt).
- Workload không dùng đĩa, crash chỉ nhắm node A (node B là bản sao duy nhất): 6 loại fault đĩa có coverage 0.
- Điểm await có crash: 10 ở 10^4 seed (12 ở 10^5), gồm hai sleep có nhãn tự nhiên của đường dịch vụ: `APPLY` (100us, chi phí áp một ghi, cũng ở nhánh ACK của backup) và `READ` (50us, chi phí đọc).
- Bản đúng `register` đổi (thêm hai sleep trên): chỉ 20 dòng `register` trong `golden/digests.txt` đổi, `SEED_EPOCH` giữ nguyên.

## DurableLog

Log append-only có checksum, trên đĩa mô phỏng. Client (machine C, qua mạng) gửi `[id|payload]`, server (machine S) ghi record rồi `sync`
mới ack. Mỗi lần server khởi động lại (process hoặc machine crash) chạy recovery rồi mới nhận request. Bản đúng: `durablelog`.

Thiết kế:
- Mỗi incarnation ghi một segment riêng `seg-<epoch>` (epoch = max epoch trên đĩa + 1): header (magic, epoch, bảng `(epoch_j, n_j)`, crc ở
  sector cuối) rồi các record `[magic|len|epoch|gi|id|crc|payload]` làm tròn tới sector (record 1..7 sector, nên xé được). `gi` là chỉ số
  toàn cục của record trong log.
- Niêm phong chống write mồ côi (zombie): recovery không bao giờ ghi vào vùng cũ, và bảng của header segment mới = log recovery đã thấy
  (`n_j` record đầu của segment `j`). Log = bảng của segment `Valid` có epoch CAO NHẤT rồi tới record của chính nó; bảng đã `sync` trước khi
  lộ log nên log đã lộ là hàm cố định của header đó. Record thêm vào segment cũ sau đó (write mồ côi đáp muộn) nằm ngoài `n_j`, header zombie
  của segment thấp hơn top bị bỏ qua. Thiết kế đầu ("record đầu của segment sau với `gi = k` cắt `gi >= k` của segment trước") SAI, và
  bị 10^6 seed soak bắt (7 seed): xem "Sửa lỗi bản đúng" dưới. Record chỉ hợp lệ nếu epoch trong record khớp epoch segment.
- `durable_scan`: recovery đọc cả dữ liệu CHƯA bền vững (sau crash process đĩa còn nguyên, pending vẫn đọc thấy). Nên quét, `sync` các
  segment có record, quét lại, so `(gi, id)`; khác nhau thì lặp. Cần vì `sync` lỗi của incarnation cũ có thể hoàn tất sau lần đọc của ta
  và vứt đúng các write ta vừa đọc (fsyncgate xuyên incarnation), và write mồ côi có thể đáp sau lúc `sync` của ta bắt đầu.
- Header xé hoặc không có magic (crash giữa recovery) = segment chưa từng phục vụ, bỏ qua. Segment mới: `open` + `sync_dir` + ghi header + `sync`.
- `sync` lỗi (không phải Dead) = `crash_self` (docs/disk-contract.md: lỗi chết). Giám sát trong workload khởi động lại process tự crash.
- Checker: mọi append đã ack có mặt trong mọi lần log được lộ (mỗi recovery và lần đọc cuối); không có record hỏng nào được đọc ra
  (payload khớp payload chuẩn của `id`); mỗi lần lộ là tiền tố-nhất-quán (kéo dài lần lộ trước). Miễn kiểm bền vững và tiền tố CHỈ cho record thuộc segment có epoch >=
  epoch nhỏ nhất của segment bị `BitFlip` lúc lộ (`sim::disk_flipped(machine, path)`, quan sát cho checker, không vào digest): một server một
  bản sao, bit rot trên ảnh bền vững làm mất đuôi từ chỗ hỏng (quét dừng ở record hỏng; header hỏng thì cả segment bị bỏ; bảng tham chiếu tới
  chỗ lỗ thì mọi thứ sau đó mất), hợp đồng đĩa không hứa gì. Record của segment cũ hơn mọi segment bị lật vẫn phải còn; kiểm toàn vẹn luôn bật.
  (Trước đây: cờ toàn cục "có BitFlip ở đâu đó" tắt cả hai kiểm cho ~30% seed, false negative.)
- Pha: fault 60 ms, rồi heal: cần 3 ack mới trong T = k * HEAL_BASE (24 ms * 10 = 240 ms). HEAL_BASE hiệu chỉnh từ chạy `--faults off`
  (heal_max 5.6 ms), cộng dư địa cho một op đĩa bay lúc heal bị kẹt tới ~128x độ trễ nền (tail) và đuôi request cũ xếp sau nó
  (seed 1422: một `sync` 124 ms; HEAL_BASE 14 ms làm 2/10^4 seed fail liveness giả). Sau heal: dừng client, tắt server đàng hoàng, process mới đọc log lần cuối.

| Workload | Bug | Cơ chế | Loại | p | median | p95 | Seed fail đầu |
|---|---|---|---|---|---|---|---|
| `durablelog-b1` | B1 | ack ngay sau `write`, trước `sync`: machine crash hoặc sync lỗi trong cửa sổ đó mất append đã ack | safety | 38.01% | ~2 | ~8 | 3 |
| `durablelog-b2` | B2 | recovery bỏ `sync_dir` sau khi tạo segment: machine crash làm mất tên file, kéo theo cả record đã ack ở đó | safety | 14.81% | ~5 | ~20 | 5 |
| `durablelog-b3` | B3 | đọc record không kiểm CRC (chỉ kiểm magic/len): record xé hoặc lật bit bị đọc ra | safety | 2.23% | ~31 | ~135 | 28 |
| `durablelog-b4` | B4 | recovery bỏ bước làm bền vững dữ liệu đã đọc: process crash, đọc thấy đuôi pending, rồi machine crash hoặc sync lỗi cũ mất đuôi mà ta đã dựa vào | safety | 0.31% | ~224 | ~968 | 519 |
| `durablelog-b5` | B5 | `sync` lỗi thì thử lại: lần thử lại trả Ok mà không chốt gì (fsyncgate), append coi như bền rồi ack | safety | 26.53% | ~3 | ~11 | 3 |
| `durablelog-b10` | B10 | recovery bỏ record cuối nếu không có marker "tắt sạch"; marker do `Drop` ghi, mà kill không chạy hiệu ứng của `Drop` (quy tắc kill phase 02) nên sau mọi crash marker không có: mất record đã ack | safety | 45.49% | ~2 | ~7 | 3 |
| `durablelog-b11` | B11 | dùng lại segment cuối, ghi tiếp từ cuối phần hợp lệ: write mồ côi của incarnation cũ đáp lên đúng vùng đó và ghi đè record mới | safety | 0.71% | ~98 | ~423 | 316 |
| `durablelog-c1` | C1 | header xé của segment chưa phục vụ (crash giữa recovery, torn write) làm scan dừng mọi segment sau nó, kể cả segment đã ack | safety | 0.030% (10^5) | ~2300 | ~10000 | 728 |

B1..B5, B10, B11 đo ở `--seeds 0..10000`, C1 ở `0..100000` (30 fail/10^5). Số đo ở bảng là SAU phase 02 của M1 (framing sửa, `Rechunk` bật, `SEED_EPOCH` 3):
so bảng M0 (B1 3801, B2 1470, B3 207, B4 36, B5 2645, B10 4541, B11 69, C1 25) không bug nào đổi quá 2x, xem "Chạy lại sau Rechunk" bên dưới. `vsim repro --workload <tên> --seed <seed đầu>` cho cùng
verdict `safety` và digest (test `each_bug_is_caught_and_repro_is_identical`, cả tám). C1 nằm trong cổng 10^5 nhưng median ~2300, ngoài mục tiêu median <= 10^3 của bug B: cần crash
đúng lúc recovery của lần restart + torn write trên header, hai điều kiện độc lập. Không đổi workload (không chèn crash cưỡng bức trong
recovery) để giữ nguyên bản đúng và các bug khác; nếu muốn C1 bắt nhanh hơn cần vòng tinh chỉnh swarm (crash dày hơn ngay sau restart).

Bản đúng `durablelog`:
- 10^4 seed sạch trong CI (`scripts/ci.sh`, ~0.9 ms/seed, `--min-fault-hits 100 --min-crash-sites 10`, đạt cả 16 loại fault, 10 điểm await có crash).
- 10^5 seed sạch (gate, 1 lần, sau phase 02 của M1: framing sửa, `Rechunk` bật): pass=100000, `--min-fault-hits 1000` đạt: machine_crash 76012, subset_loss 6111, torn_write 1802, meta_lost 24621,
  sync_error 89618, bit_flip 4638, zombie_write 2848, process_crash 62825, latency_tail 558877, conn_drop 56354, partition_sym 30137,
  partition_asym 25300, heal 55437, partition_blocked 53674, silent_peer_death 58961, rechunk 1101209; 10 điểm crash await.
- 10^6 seed soak (1 lần, sau phase 02 của M1): pass=1000000, fail=0; wall 524 s ở `-j 8`, cpu 1510 s (~0.42 CPU-giờ), 1909 seed/s, median 1.42 ms/seed. Mọi
  loại fault chạm >= 17941 lần (torn_write thấp nhất; `rechunk` 11062892), 10 điểm crash await. Trước khi sửa bản đúng, soak M0 fail 7/10^6 (xem dưới).

### Sửa lỗi bản đúng (soak 10^6 bắt 7 seed)

Bản đúng ban đầu fail 7 seed ở 10^6 (253249, 567473, 704596, 740772, 815934, 868622, 942454) với "log is not an extension of the previously exposed log".
Seed 253249 chỉ có `process_crash`=11 + `zombie_write`=4, không machine crash, không bit flip, nên không phải mất dữ liệu hợp lệ. Trace: incarnation 3 ghi
`seg3` với record `(gi 7, id 8)` còn BAY lúc crash; recovery 4 quét, chưa thấy nó, log dài 7, tạo `seg4` và ghi record đầu `(gi 7, id 9)` (cũng bay). Crash lần nữa.
Recovery 5: write của `seg3` đã đáp, `seg4` còn rỗng, luật ghi đè cũ không có gì cắt ⇒ log = 7 + `id 8`, LỘ log này (record chưa ack nhưng đã lộ, đã `sync`).
Rồi write mồ côi của `seg4` `(7, id 9)` đáp, và recovery 6 gộp: `seg4` có record đầu `gi 7` cắt `seg3` về 7 ⇒ `id 8` biến mất, thay bằng `id 9`:
log đã lộ không còn là tiền tố. Đây là **lỗi thật của workload "đúng"** (không phải checker quá chặt, không phải sim vi phạm hợp đồng: write đang bay đáp sau crash là đúng
hợp đồng đĩa, `docs/disk-contract.md`). Gốc: "điểm cắt" của segment mới chỉ tồn tại khi nó có record, nên nó không niêm phong được thứ recovery đã quyết định.
Sửa: điểm cắt nằm ở header (bảng `(epoch_j, n_j)`) đã `sync` trước khi lộ; log là hàm của header top. Đã loại trừ lệch pha tương tự với header zombie (segment thấp hơn top đáp muộn) vì top luôn thắng.
- Mọi loại fault đều chạm được: fault đĩa nhờ ghi record nhiều sector, `sync` mỗi append và `lock-<epoch>` mở sau `sync_dir` (thay đổi thư mục
  chưa bền vững cho `meta_lost`); fault mạng nhờ client ở machine riêng.

Ghi chú:
- Workload bản đúng chạm `torn_write` mới đủ N=100 ở 10^4 nhờ kích thước record tới 7 sector; với 1..3 sector chỉ ~70 hit.

## Chạy lại sau khi sửa framing và bật `Rechunk` (M1 phase 02)

Hai thay đổi, hai lần đo (`vsim run --workload <tên> --seeds 0..N -j 8`, release, `--cfg vanta_sim`; N = 10^4 cho B, 10^5 cho C1, C2, hidden):
1. **Sửa framing** (commit `fix(workload)`): workload M0 đọc qua `FrameReader`. Chưa có `Rechunk`. Chỉ đổi byte của tin (frame 16 byte) nên digest
   đổi nhưng không rút RNG nào thêm: số seed fail của MỌI workload giữ nguyên như bảng M0 (đo lại cả 15, khớp từng số).
2. **`Rechunk` bật** (swarm nhóm 12, `SEED_EPOCH` 2 -> 3). Cùng seed nay ra lịch Net khác nên số seed fail xáo lại (lấy mẫu lại, không phải đổi cơ chế).
   `--disable-fault rechunk` trả đúng số của lần đo 1 (kiểm cả 11 bug B: giống từng số).

Seed fail (trên N) trước và sau. "Trước" = M0 (đo lại ở commit trước phase này, khớp bảng cũ). Không bug nào vượt ngân sách cũ (B <= 10^4 seed, median mục tiêu <= 10^3; C1, C2 <= 10^5): cả 15 vẫn bị bắt.

| Bug | N | Trước (M0, = sau sửa framing) | Sau `Rechunk` | Đổi |
|---|---|---|---|---|
| `register-b6` | 10^4 | 296 | 291 | -2% |
| `register-b7` | 10^4 | 564 | 570 | +1% |
| `register-b8` | 10^4 | 3049 | 3077 | +1% |
| `register-b9` | 10^4 | 15 | 18 | +20% |
| `register-c2` | 10^5 | 10 | 12 | +20% |
| `durablelog-b1` | 10^4 | 3801 | 3801 | 0 |
| `durablelog-b2` | 10^4 | 1470 | 1481 | +1% |
| `durablelog-b3` | 10^4 | 207 | 223 | +8% |
| `durablelog-b4` | 10^4 | 36 | 31 | -14% |
| `durablelog-b5` | 10^4 | 2645 | 2653 | 0% |
| `durablelog-b10` | 10^4 | 4541 | 4549 | 0% |
| `durablelog-b11` | 10^4 | 69 | 71 | +3% |
| `durablelog-c1` | 10^5 | 25 | 30 | +20% |
| `hidden-1` | 10^5 | 8 | 10 | +25% |
| `hidden-2` | 10^5 | 20305 | 20306 | 0% |

Mọi chênh lệch nằm trong nhiễu lấy mẫu (các số nhỏ: 10 -> 12 là ~ +-1 sigma). Rechunk không bắt thêm bug nào của catalog và cũng không che bug nào: các bug này
không liên quan tới ranh giới `recv`. Vai trò của nó là bắt code coi `recv` là một tin: workload M0 TRƯỚC khi sửa framing, chạy trên sim có `Rechunk`:
smoke 470/1000 seed fail ("echo payload corrupted"), durablelog 484/1000 ("corrupt record read out"). register cũ (1000/1000 sạch) không lộ vì `dec` của nó bỏ
tin cụt và đóng kết nối, rồi retry: bug có thật nhưng bị che thành mất kết nối.

## Ablation

`vsim run --workload <tên> --seeds 0..N -j 8 --disable-fault KIND[,KIND...]` ép các loại fault về 0 SAU khi swarm rút cấu hình
(`swarm::disable`, hàm thuần; rỗng = không đổi gì nên digest mặc định và golden giữ nguyên). `MetaLost`/`SubsetLoss` tắt bằng cách đặt
`dir_survive_ppm`/`survive_ppm` = 0 (nghĩa "mất hết" = đĩa mô phỏng thuần, không còn lựa chọn ngẫu nhiên). N = 10^4 (B), 10^5 (C1, C2).
Cột "catches" là số seed fail (cơ sở: bảng p ở trên).

| Bug | Cơ sở | Fault tắt -> catches | Kết luận (nguyên nhân thật) |
|---|---|---|---|
| B1 | 3668 | `machine_crash,sync_error` -> **0**; chỉ `machine_crash` -> 2925; chỉ `sync_error` -> 1202; `process_crash` -> 3674; `bit_flip` -> 3915 | mất dữ liệu chưa sync khi machine crash HOẶC sync lỗi (crash_self). Tài liệu cũ chỉ nói crash. Process crash không làm mất (đĩa còn nguyên). |
| B2 | 1302 | `machine_crash` -> **0**; `process_crash` -> 1339; `meta_lost` -> 1834; `bit_flip` -> 1509 | cần machine crash; `meta_lost` tắt (đĩa mô phỏng thuần = mất mọi thay đổi thư mục chưa sync) còn bắt nhiều hơn |
| B3 | 206 | `torn_write,bit_flip` -> **0**; `torn_write` -> 187; `bit_flip` -> 37; `machine_crash` -> **0** | record hỏng đọc ra: xé (cần machine crash) hoặc lật bit; xé là phần lớn dù cả hai đều đủ để bắt |
| B4 | 37 | `process_crash` -> **0**; `machine_crash,sync_error` -> **0**; chỉ `machine_crash` -> 27; chỉ `sync_error` -> 9; `subset_loss` -> 38; `torn_write` -> 38; `bit_flip` -> 41 | cần process crash (để recovery đọc đuôi pending) VÀ một cú mất đuôi sau đó: machine crash hoặc sync lỗi của incarnation cũ. Không phải subset_loss/torn_write như bảng fault-model cũ nói. |
| B5 | 2622 | `sync_error` -> **0**; `machine_crash` -> 2733 | chỉ cần sync lỗi (retry thành công giả); machine crash không liên quan |
| B10 | 4328 | `process_crash,machine_crash,sync_error` -> **0**; `process_crash` -> 3871; `machine_crash` -> 3319; `sync_error` -> 2430 | mọi kiểu crash (kể cả `crash_self` do sync lỗi) làm mất marker "tắt sạch" |
| B11 | 69 | `process_crash` -> **0**; `zombie_write,latency_tail` -> **0**; `zombie_write` -> 33; `latency_tail` -> 41; `machine_crash` -> 76 | cần process crash + write mồ côi đáp muộn; độ trễ muộn đến từ `zombie_write` (delay) HOẶC trễ đuôi |
| C1 | 23 | `torn_write` -> **0**; `subset_loss` -> **0**; `machine_crash,process_crash` -> **0**; `machine_crash` -> 1; `process_crash` -> 22; `sync_error` -> 14; `bit_flip` -> 35 | cần đủ ba: xé header (`torn_write`), đĩa chọn tập con sector (`subset_loss`), crash. Bỏ BẤT KỲ MỘT trong ba -> 0 (gần 0): process crash còn 22 vì machine crash vẫn đủ, tắt machine_crash còn 1 (đa số seed C1 là machine crash). |
| B6 | 296 | `latency_tail,conn_drop,partition_*,machine_crash,process_crash` (tất cả) -> **0**; `latency_tail` -> 31; `conn_drop` -> 276; `latency_tail,conn_drop` -> 10; `partition_*` -> 303; `machine_crash,process_crash` -> 306 | request cũ kẹt lâu rồi đến sau: do `latency_tail` chủ yếu; partition/crash/conn_drop thay thế được cho nhau, nên không có một fault bắt buộc |
| B7 | 564 | `partition_*` -> 28; `partition_*,machine_crash,process_crash` -> 25; `process_crash`/`machine_crash` -> 581/595 | partition chiếm gần hết (bỏ -> 28); 25 còn lại do tail latency kéo dài hoạt động như partition. Tài liệu cũ nói "primary chết hoặc cô lập"; crash không cần. |
| B8 | 3049 | `machine_crash,process_crash` -> **0**; `machine_crash` -> 469; `silent_peer_death` -> 469; `partition_*` -> 3011; `process_crash` -> 3025 | mọi cái chết im lặng: machine crash luôn im lặng; process crash chỉ im lặng khi không còn kết nối peer mở (`silent_peer_death`) |
| B9 | 15 | tất cả fault mạng + crash + tail -> **0**; `partition_*` -> 4; `partition_asym` -> 16; `latency_tail` -> 13; `machine_crash,process_crash` -> 14; `conn_drop` -> 12 | mọi nguyên nhân failover bắt được (hiếm: 15/10^4) nên bỏ một loại mất ít; bỏ tất cả -> 0 |
| C2 | 10 (10^5) | `partition_*` -> **0**; `machine_crash,process_crash` -> **0**; `machine_crash` -> 1; `process_crash` -> 15; `latency_tail` -> 3; `conn_drop` -> 10 | bỏ partition -> 0, bỏ mọi crash -> 0, retry có trong thiết kế (khách phải retry khi op không rõ kết quả). Machine crash và process crash thay thế được nhau (loại "crash primary"), `latency_tail` đóng góp ít (3/10): ngưỡng `SUSPECT`=3 connect liên tiếp lỗi hiếm khi do trễ đuôi. |

Số "cơ sở" và các số `->` ở bảng này đo trên checker CŨ (tắt kiểm bền vững ở mọi seed có `BitFlip`) và bản đúng cũ; sau sửa tỉ lệ cơ sở đổi < 2x
(xem bảng p của DurableLog) nên KHÔNG chạy lại ablation (quy tắc: chỉ khi đổi > 2x); cơ chế không đổi vì không bug nào đổi workload ngoài định dạng header chung.
Kiểm "checker cũ che khuất bug" (tắt `bit_flip` thì B1 3668 -> 3915, B2 1302 -> 1509, B4 37 -> 41) hóa ra đúng chiều nhẹ: checker mới (miễn trừ chính xác theo segment) tăng B1 +4%,
B2 +13%, B10 +5%, vì ~30% seed trước đó bị tắt kiểm không cần thiết.

Trace (`vsim repro --trace`), mỗi bug một seed fail, xác nhận cơ chế:
- B4 seed 426: `process_crash`=9, `sync_error`=7, không machine crash; "recovery #4: acked append 8 lost (log has 5 records)". Khớp: process crash để recovery đọc đuôi pending, rồi sync lỗi của incarnation cũ (fsyncgate xuyên incarnation) vứt đuôi mà ta dựa vào.
- B11 seed 316: `process_crash`=1, `latency_tail`=20, `zombie_write` không hit; "final read: acked append 14 lost (log has 10 records)". Khớp: write mồ côi của incarnation cũ đáp muộn (trễ đuôi) lên đúng vùng segment được dùng lại, ghi đè record mới. Hiệu chỉnh tài liệu: zombie_write không bắt buộc.
- C1 seed 4187: `machine_crash`=1, `subset_loss`=1, `torn_write`=1; "recovery #4: acked append 2 lost (log has 0 records)". Khớp: crash giữa recovery, header của segment mới xé, scan dừng ở header hỏng và bỏ qua mọi segment sau, kể cả segment đã ack.

## Bug giữ kín

Phép đo độ nhạy thật của sim, tránh tinh chỉnh vòng tròn. Mô hình lỗi đã đóng băng; hai bug dưới đây được viết và mô tả TRƯỚC khi chạy
bất kỳ seed nào, và không được sửa sau lần đo đầu. Không chỉnh sim, fault, swarm, checker, tham số workload để bắt chúng. Mỗi bug là
bản sao của workload gốc (`crates/vanta-workload/src/hidden_log.rs`, `hidden_register.rs`; không sửa `durablelog.rs`, `register.rs`) với đúng
một lệch, đăng ký `golden = false`, không vào `scripts/ci.sh`. Mục tiêu tham chiếu của plan: bắt >= 50% bug giữ kín (không phải cổng cứng).

| Workload | Miền fault | Bug (viết trước khi đo) | Tương tác fault dự kiến |
|---|---|---|---|
| `hidden-1` | đĩa | `rec_crc` không băm trường `id` của record (chỉ `len`, `epoch`, `gi`, payload): kiểu lỗi người thêm trường sau và quên đưa vào checksum. Trường `id` nằm ngoài sự bảo vệ của crc; payload thì vẫn được bảo vệ. | `BitFlip` trúng 8 byte `id` của một record đã bền vững; recovery nhận record với `id` sai (crc vẫn khớp), checker thấy payload không khớp payload chuẩn của `id` đó (kiểm toàn vẹn, luôn bật kể cả khi có bitflip). Xé write không đủ (id nằm cùng sector đầu với magic/len/crc). Dự đoán: hiếm, vì cần lật bit đúng 8 trong ~1.7 KiB trung bình mỗi record. |
| `hidden-2` | mạng | Primary giữ lại kết nối peer khi chờ ACK quá `T_ACK` (đỡ tốn một lần connect) và khớp ACK chỉ theo epoch, không theo `seq`. ACK trễ của push cũ nằm trên kết nối, bị đọc như ACK của push kế tiếp. | `LatencyTail` trên đường B->A làm ACK về sau `T_ACK` (2 ms) + một ghi kế tiếp trên cùng kết nối được "ack" bằng ACK cũ trong khi push mới chưa tới B (partition A->B hoặc rớt kết nối hoặc crash A ngay sau) + failover sang B: ghi đã ack bị mất, không tuyến tính hoá được. Cần 2-3 fault đúng thứ tự, dự đoán hiếm. |
| `hidden-3` | đường transaction M1 (resolver) | Giữ kín: cơ chế do phiên khác viết và chỉ người review biết, không ghi trong repo. Cờ tắt thì bản đúng không đổi digest. | Không có dự đoán: fixture chỉ đo, không viết kỳ vọng trước. |

Kết quả đo (`vsim run --workload <tên> --seeds 0..100000 -j 8`, release, `--cfg vanta_sim`, không sửa bug sau đó). Đo lần đầu ở M0: 8 và 20305 seed (sửa framing giữ nguyên hai số này). Số trong bảng là đo lại SAU phase 02 của M1 (framing sửa, `Rechunk` bật). Bản M0 của bảng này ghi median/p95 của `hidden-1` là ~87000/~375000, sai 10 lần (8/10^5 cho median ~8700, p95 ~37500); số dưới đã tính lại đúng.

| Workload | Bắt | Tỉ lệ | Seed fail đầu | Loại | `repro` |
|---|---|---|---|---|---|
| `hidden-1` | 10 / 10^5 | 0.010% (median ~6900 seed, p95 ~30000) | 20295 | safety (10/10): "corrupt record (id ...) read out" | cùng verdict (`vsim repro`, seed 20295) |
| `hidden-2` | 20306 / 10^5 | 20.3%: safety 2339 (2.34%), liveness 17967 (17.97%) | 0 (liveness); safety đầu: 6 | safety "not linearizable" + liveness "op(s) unfinished within T after heal" | cùng verdict (`vsim repro`, seed 6) |
| `hidden-3` (trên `kv-random`) | 18638 / 10^5 | 18,64% (median ~3,7 seed, p95 ~16 seed) | 0 | safety (18638/18638); không liveness, không panic | cùng verdict (`vsim repro`) |
| `hidden-3-bank` (trên `kv-bank`) | 0 / 10^5 | 0% (khoảng tin cậy 95% trên: ~3·10^-5, quy tắc ba) | - | - | - |

Kết luận: 2/2 bug bị bắt trong 10^5 seed (mục tiêu tham chiếu >= 50%: đạt), nhưng độ nhạy lệch xa dự đoán ở cả hai chiều.
- `hidden-1`: bắt đúng cơ chế dự kiến (8 byte `id` trong ~1.7 KiB, cần `BitFlip` trúng đúng chỗ; mọi seed fail đều có bit_flip), nhưng chỉ 10 seed/10^5 (8 ở M0).
  Bắt được nhờ kiểm toàn vẹn luôn bật dù seed có bitflip. Median ~6900 seed, p95 ~30000: trong ngân sách 10^5 của gate nhưng xa mục tiêu median <= 10^3.
  Độ nhạy với bug "bit flip trúng một trường cụ thể" thấp theo bản chất (xác suất tích của hai sự kiện hiếm), không phải do sim thiếu fault.
- `hidden-2`: dự đoán "hiếm, cần 2-3 fault đúng thứ tự" sai. Seed 6 chỉ có `latency_tail` + `process_crash`, không partition: tail latency đẩy ACK qua
  `T_ACK` là đủ để mở lỗ ack trễ, crash primary làm lộ ra ghi đã ack mà backup chưa có. Mô hình tail latency dày (63 hit/seed ở seed 6) bắt
  bug kiểu "ack nhầm theo kết nối" rất dễ. 18% liveness là hệ quả thứ hai của cùng bug (suy luận, chưa trace): kết nối giữ lại tới peer chết im lặng không
  bao giờ lỗi (không RST) nên primary không connect lại sau khi peer restart, và mọi push sau đó timeout.
- Cả hai ghi nhận trên bản sao tại thời điểm viết; điểm crash của register nếu đổi ở `register.rs` không áp cho `hidden_register.rs`.
- `hidden-3` (phase 06c, SEED_EPOCH 11, `--seeds 0..100000 -j 8`): bị bắt trên `kv-random` ở 18,64% seed (seed 0 đã fail), không bị bắt 0/10^5 trên `kv-bank`.
  Hai workload dùng chung một cờ (`kv-random`: `hidden-3`; `kv-bank`: `hidden-3-bank`). Không sửa workload, witness, fault hay swarm để bắt nó. `kv-write-skew` và `kv-register` KHÔNG đo
  (hai workload này không generic theo `BUG`; thêm tham số sẽ đụng workload gate). Số 0/10^5 của `kv-bank` là kết quả hợp lệ về độ phủ, không phải bằng chứng bug vô hại: nó chỉ nói rằng
  mix transaction của `kv-bank` không đi qua điều kiện lộ. Cơ chế không ghi ở đây.

## Đường transaction M1 (phase 03b, 04, 06b)

`kv-random` chạy 3 client (~1310 txn/seed không fault, ~1240 có fault) trên đường commit M1 (client -> proxy -> sequencer -> resolver -> log -> storage); `check` là witness (`crates/vanta-workload/src/witness.rs`,
kiểm theo thứ tự tuần tự `(cv, idx)`: xem đầu tệp). Bản đúng chạy cả ba kiểu transaction (ghi mù, chỉ đọc, trộn đọc-ghi trên 16 key chung) vì đã có resolver. Mười hai fixture CỐ Ý fail
(`golden = false`, không vào CI, `BugFlags` runtime trong `vanta-kv`, mặc định tắt). Đo `vsim run --workload <tên> --seeds 0..10000 -j 8`, release,
`--cfg vanta_sim`, swarm mặc định; `p` và median/p95 theo công thức đầu file. Cổng: `kv-noresolver` bắt trong <= 10^3 seed, K1-K10 trong <= 10^4 (median mục tiêu <= 10^3), C1 trong <= 10^5.
Số bảng dưới đo ở phase 06b (`SEED_EPOCH` 11, fault bật: swarm mặc định cộng crash storage/client và partition tường minh giữa vai trò, không crash máy). Năm fixture đầu (`kv-noresolver`, `kv-k1`, `kv-k3`,
`kv-k4`, `kv-k5`) đo ở epoch 10 trong bản trước; đo lại ở epoch 11 đổi p dưới 12% tương đối (k3 38,21% -> 42,73%, k4 68,11% -> 66,49%, k5 44,61% -> 44,85%). Không bug nào cần vòng tinh chỉnh fault hay workload:
fault model, swarm và workload của bản đúng giữ nguyên (`vsim golden` không đổi digest).

| Workload | Bug | Cơ chế | Loại | p | median | p95 | Seed fail nhỏ nhất |
|---|---|---|---|---|---|---|---|
| `kv-noresolver` | không resolver | proxy bỏ qua resolver (`BugFlags::no_resolver`), mọi transaction được chấp nhận: hai transaction đọc cùng snapshot rồi cùng ghi, lost update/write skew; witness thấy đọc khác trạng thái ngay trước `(cv, idx)` | safety | 100% | ~1 | ~1 | 0 |
| `kv-k1` | K1 | resolver bỏ kiểm read range (`k1`): chỉ còn `TooOld`, mọi transaction khác được chấp nhận, kể cả khi write ở version `> rv` giao read range; cùng triệu chứng với không resolver nhưng sai ở resolver, không ở proxy | safety | 100% | ~1 | ~1 | 0 |
| `kv-k2` | K2 | resolver không xét xung đột trong cùng batch (`k2`): write của transaction đứng trước chỉ vào step map sau khi cả batch đã quyết, nên transaction đứng sau đọc key đó ở `rv < v` vẫn được chấp nhận; witness thấy đọc thiếu write của slice đứng ngay trước ở cùng `cv` | safety | 86,18% | ~1 | ~3 | 0 |
| `kv-k3` | K3 | client mở sai biên read range của `get_range` bị `limit` cắt: `[begin, key_cuối)` thay vì `[begin, key_cuối\0)` (`k3`); transaction khác ghi đè đúng key cuối thì resolver không thấy xung đột | safety | 42,73% | ~2 | ~7 | 0 |
| `kv-k4` | K4 | storage trả đọc khi `applied < rv` thay vì chờ (`k4`): đọc tại `rv` thiếu commit `<= rv` khi storage tụt sau log | safety | 66,49% | ~1 | ~5 | 0 |
| `kv-k5` | K5 | proxy ack client và đặt `committed_version` ngay khi gửi `append` (`k5`); append lỗi/timeout thì bỏ nội dung batch (thay bằng batch rỗng cùng `(prev, v)` để chuỗi version liền): client thấy `Committed` mà log không có | safety | 44,85% | ~2 | ~7 | 1 |
| `kv-k6` | K6 | GRV trả `committed_version` cũ (`k6`): cache của proxy chỉ nhận version mới sau `proxy::K6_LAG` = 3 ms kể từ ack; transaction của client khác bắt đầu trong 3 ms đó có `rv < cv` của transaction vừa ack (witness (a), thời gian thực) | safety | 100% | ~1 | ~1 | 0 |
| `kv-k7` | K7 | resolver không trả `TooOld` (`k7`), transaction "ngủ" của `kv-bank` (ngủ `WINDOW` + 0,1 s giữa đọc và commit) bị kiểm xung đột như thường nên được chấp nhận; witness thấy `cv - rv > WINDOW` | safety | 0,35% | ~198 | ~857 | 144 |
| `kv-k8` | K8 | log bỏ kiểm `prev_version` và khử trùng (`k8`): retry trùng của proxy sau khi reply `append` bị mất nằm lại ở cuối, sau batch mới hơn. Hai cách lộ: witness thấy log không tăng nghiêm ngặt (18,46%), hoặc storage kéo cả hai bản và `assert v > applied` nổ (33,07% panic) | safety + panic | 51,53% (witness 18,46% + panic 33,07%) | ~1 | ~6 | 1 (panic); safety đầu: 9 |
| `kv-k9` | K9 | storage sau restart bỏ chờ `applied >= rv` tới khi kéo log xong lần đầu (`k9`, chỉ incarnation sau restart): đọc ngay sau restart thấy store rỗng | safety | 0,55% | ~126 | ~545 | 13 |
| `kv-k10` | K10 | client tự retry commit một lần sau `Unknown` (`k10`): lần đầu đã vào log thì marker xuất hiện hai lần (ghi mù), hoặc retry bị `Conflict` mà slice lần đầu vẫn nằm trong log; chỉ lộ ở Bước 0 của witness, không cần delta-write | safety | 52,68% | ~1 | ~6 | 1 |
| `kv-c1` | C1 | kết hợp (`c1`): storage SAU RESTART, khi tip của log cũ hơn `storage::C1_IDLE_US` = 250 ms (`tip` chỉ cập nhật khi `pull` của chính storage thành công, nên thực tế là cú cắt storage↔log làm `pull` lỗi; cắt proxy↔log/resolver làm log im chỉ góp phần nhỏ), coi như đã đuổi kịp và bỏ chờ `applied >= rv`; ack đầu tiên sau khi hết cắt đua với vòng kéo của storage, đọc tại `rv` mới thấy thiếu commit | safety | 1,58% | ~44 | ~190 | 28 |

K7 và K10 chạy trên `kv-bank` (transaction ngủ; ghi mù có marker), còn lại trên `kv-random`. Mỗi bug chỉ đo trên workload chính của bảng phase 06; không đo workload khác (mọi bug đã dưới ngân sách).

### Trước/sau phase 03 (M2a: 3 log, ack 3/3, GRV qua append, đẩy KCV)

"Trước" = bảng trên (M1, `SEED_EPOCH` 11, 10^4 seed). "Sau" = `SEED_EPOCH` 13, fault bật (M1 cộng partition proxy–log, không crash máy), `--liveness-k 3`,
`vsim run --workload <tên> --seeds 0..N -j 6`: N = 2000 cho 8 bug p cao, 10^4 cho K7, K9, C1 (và K8). Cổng: mọi bug vẫn bị bắt trong ngân sách; `kv-random` sạch 10^4 seed. Nguyên nhân ghi ở cột cuối là suy ra từ
cơ chế mới, chưa đo riêng từng cái (không có ablation phase 03) trừ chỗ ghi khác. `kv-random` hôm nay ≈ 794 txn/seed (M1 ≈ 1240 có fault): ít txn hơn nên p của bug cần nhiều txn tụt nhẹ một cách tự nhiên.

| Bug | p trước | p sau | seed fail nhỏ nhất trước -> sau | Nguyên nhân đổi |
|---|---|---|---|---|
| `kv-noresolver` | 100% | 100% | 0 -> 0 | không đổi |
| K1 | 100% | 100% | 0 -> 0 | không đổi |
| K2 | 86,18% | 91,20% | 0 -> 0 | ack chờ 3/3 nên batch ở lại proxy lâu hơn, nhiều commit rơi cùng cửa sổ hơn |
| K3 | 42,73% | 37,70% | 0 -> 0 | ít txn/seed hơn (794 so với ~1240): ít cặp tranh key cuối hơn |
| K4 | 66,49% | 100% | 0 -> 0 | storage chỉ giao tới KCV, tụt sau `committed_version` của proxy tối thiểu một batch; storage không chờ `applied >= rv` (K4) đọc thiếu ngay ở GRV đầu tiên, không còn cần fault để tụt |
| K5 | 44,85% | 41,25% | 1 -> 1 | ít txn/seed hơn; vẫn cần `append` lần đầu lỗi (nay `append` tới 3 log nên xác suất một log lỗi cao hơn, nhưng K5 ack khi gửi nên không đổi triệu chứng) |
| K6 | 100% | 100% | 0 -> 0 | không đổi; witness (a) thời gian thực. Cụm đột biến K6 cần đẩy KCV cho `rv` lấy từ cache (xem `proxy.rs`) và barrier của harness không đòi pull rỗng, không thì kẹt liveness thay vì lộ đúng lỗi |
| K7 | 0,35% | 0,37% | 144 -> 94 | không đổi p (cùng cơ chế, ngủ + cửa sổ); seed đầu khác do lịch khác |
| K9 | 0,55% | 0,24% | 13 -> 440 | storage kéo từ log nào cũng được và đổi log khi RPC lỗi nên cú cắt một log không làm storage tụt; cửa sổ để đọc ngay sau restart hẹp lại |
| K10 | 52,68% | 59,85% | 1 -> 0 | `Unknown` nhiều hơn: commit chờ 3/3 nên partition proxy–log làm timeout hơn |
| C1 | 1,58% | 0,94% | 28 -> 221 | cổng "log im > 250 ms" mở ít hơn: storage đổi log khi `pull` lỗi nên cú cắt storage–một-log không còn làm `tip` cũ; chỉ còn cắt đủ lâu cả ba |
| K8 | 51,53% | 55,37% (safety 0,45%, panic 54,92%) | 1 -> 1 (safety đầu: 9 -> 72) | KHÔNG nằm trong cổng phase 03 (spec loại K8; log server bền có cơ chế khử trùng riêng, đột biến cũ chỉ còn tác dụng trên đường 3 log); số ghi để đối chiếu, nguyên nhân đổi chưa phân tích; test `k8_is_caught_by_the_storage_assert_or_the_witness` đổi seed theo |

K6/D12: dùng chung GRV từ cache nên chung hạ tầng. Mutant mới của phase 03 (D13 ack 2/3, D6 giao quá KCV, D12 GRV không qua append) chỉ được gài cờ và kiểm cờ tắt không đổi digest; chưa đo p (phase sau).

### Ablation M1

`vsim run --workload <tên> --seeds 0..N -j 8 --disable-fault KIND[,KIND...]` (như M0). N = 500 (p = 100%), 1000 (p 40-90%), 10^4 (K7, K9, C1). Ô là số seed fail trên N, cùng N với cột "Cơ sở". `partition_*` = `partition_sym,partition_asym`.
`--faults off` tắt mọi fault. `-` = không đo (K7 không đo `conn_drop` và `rechunk`: p thấp, mỗi lần đo 10^4 seed tốn ~8 phút, hai loại đó không liên quan tới ngủ/cửa sổ).

| Bug | N | Cơ sở | `process_crash` | `latency_tail` | `conn_drop` | `partition_*` | `rechunk` | tắt hết fault | Vì sao fault đó cần |
|---|---|---|---|---|---|---|---|---|---|
| không resolver | 500 | 500 | 500 | 500 | 500 | 500 | 500 | 500 | không fault nào: ba client tranh 16 khoá, lost update tự xảy ra |
| K1 | 500 | 500 | 500 | 500 | 500 | 500 | 500 | 500 | như trên: bỏ kiểm read range chỉ cần hai transaction đọc-ghi chồng nhau |
| K2 | 1000 | 879 | 877 | 865 | 902 | 848 | 869 | 873 | không fault nào: cần hai commit rơi vào cùng cửa sổ batch 500 us, jitter của client và RPC đủ tạo |
| K3 | 1000 | 420 | 427 | 385 | 441 | 426 | 421 | 440 | không fault nào (như bảng cũ): chỉ cần hai client tranh key cuối của range bị `limit` cắt |
| K4 | 1000 | 664 | 676 | 443 | 486 | 612 | 659 | **0** | storage chỉ tụt sau GRV khi có fault: trễ đuôi (-33%) hoặc rớt kết nối (-27%), partition góp thêm (-8%); không fault thì 0/1000 (race tự nhiên không xảy ra) |
| K5 | 1000 | 464 | 450 | 459 | 89 | 408 | 462 | **0** | cần `append` lần đầu lỗi: rớt kết nối là nguyên nhân chính (-81%), partition thay thế một phần (-12%) |
| K6 | 500 | 500 | 500 | 500 | 500 | 500 | 500 | 500 | không fault nào: độ trễ 3 ms của cache GRV là hằng số, hai client luôn có lúc bắt đầu trong khoảng đó |
| K7 | 10^4 | 35 | 42 | 37 | - | 30 | - | 45 | không fault nào (45 khi tắt hết): lộ khi không ai ghi hai tài khoản mà transaction ngủ đã đọc trong cả cửa sổ ngủ nên không có `Conflict` che. Seed 144: hai tài khoản được ghi lần cuối ở version 474776 và 660959, trước `rv` 745276, và không ai ghi lại tới khi commit ở 5,87 s (đo bằng debug tạm trong resolver, đã gỡ). Nguyên nhân suy ra là mọi client cùng ngủ hoặc bị chặn (chưa trace từng client) |
| K8 | 1000 | 540 (184 safety + 356 panic) | 521 | 539 | 197 | 405 | 534 | **0** | cần retry sau reply mất: rớt kết nối (-64%) và partition bất đối xứng (-25%) cho cú gửi tới log mà reply không về; trễ đuôi và crash không liên quan |
| K9 | 10^4 | 55 | **0** | 27 | 42 | 31 | 46 | **0** | cần crash storage (restart về rỗng); trễ đuôi (-51%) và partition (-44%) làm giảm số seed lộ nhưng không thay thế được crash |
| K10 | 1000 | 536 | 524 | 529 | 214 | 403 | 528 | **0** | cần `Unknown`: rớt kết nối (-60%), rồi partition (-25%) |
| C1 | 10^4 | 158 | **0** | 163 | 147 | **0** | 163 | **0** | cần partition: bỏ mọi partition -> 0. Cột `process_crash` = 0 đúng theo định nghĩa (cờ chỉ bật sau restart, xem ghi chú), không phải bằng chứng thực nghiệm. 10^5 seed: bỏ `process_crash` -> 0/100000, bỏ `partition_sym,partition_asym` -> 0/100000 |

**Đọc lại sau review 06b.** C1 thực chất là "K9 có cổng bằng partition": bug nằm trên đường khôi phục sau restart (như K9), nên cần crash storage là đương nhiên — nó không phải hai nguyên nhân độc lập theo kiểu C1 của M0. Bằng chứng thực nghiệm chỉ có ở vế partition: bỏ điều kiện `&& restarted` (worktree tạm của review), bỏ `process_crash` còn 1378/10^4 fail, nhưng bỏ `partition_*` vẫn 0/1500 — rớt kết nối, trễ đuôi và heartbeat không tự mở cổng. Nguồn mở cổng: đo trong review, 12 364 lần C1 phục vụ đọc cũ khi `pull` gần nhất lỗi (storage↔log bị cắt) so với 34 lần khi `pull` vẫn thành công. Muốn đúng ý spec (proxy↔log làm log im) thì tính tuổi từ batch cuối do proxy ghi thay vì từ lần `pull`; chưa làm vì C1 đã lộ trong ngân sách và spec cho chốt cơ chế lúc hiện thực.

Số đo gốc lúc hiện thực (giữ để đối chiếu): ở 10^4 seed bỏ `process_crash` -> 0, bỏ `partition_sym,partition_asym` -> 0, bỏ mọi fault -> 0; ở 10^5 seed (ngân sách C1): bỏ `process_crash` -> 0/100000, bỏ `partition_sym,partition_asym` -> 0/100000. Trái lại bỏ trễ đuôi, rớt kết nối hay `rechunk` không đổi p đáng kể (163/147/163 so với 158).
Cơ chế (ghi lúc hiện thực, spec chỉ gợi ý "dựa trên K4"): K4 thuần lộ cả khi không có fault nên không thể đòi cả hai. Cổng của C1 trong `storage::handle` là `restarted && warm && log im lặng` ("im lặng" = `now_us > tip + C1_IDLE_US`, `tip` = `last_version` của reply `pull` gần nhất; version là µs của giờ sim nên `now_us - tip` là tuổi của batch cuối). Lúc bình thường `pull` thành công và log có batch mới trong 100 ms (heartbeat của proxy) nên cổng đóng; một cú cắt kéo dài hơn 250 ms — chủ yếu storage↔log làm `pull` lỗi, đôi khi proxy↔log/resolver làm log im — thì cổng mở. Khi hết cắt proxy ack batch bị kẹt, client đọc tại `rv` mới trong lúc storage chưa kéo xong batch đó thì storage không chờ. Hai điều kiện đều là điều kiện vật lý của cơ chế: không có restart thì storage không có cờ `restarted` (cổng đóng); không có cú cắt thì log không im (cổng đóng).
Hạn chế: `--disable-fault` tắt theo LOẠI fault (`partition_sym`, `partition_asym`), không theo cặp machine, nên chưa chứng minh riêng cặp proxy↔log; cú cắt proxy↔resolver làm log im theo cùng cách và cũng mở cổng (ghi nhận, không đo riêng).

Trace (`vsim repro`) seed đầu của C1, seed 28: `process_crash`=3, `partition_sym`=2, `partition_asym`=1; `txn 636 (client 3) op 0: get_range(k04..k05, limit 5) returned [], expected [k04=630.2] in the snapshot at rv 6699632`.

Bản đúng `kv-random`: 10^4 seed sạch với `--faults off` và 10^4 seed sạch với fault bật (swarm mặc định cộng crash storage/client và partition giữa vai trò, không crash máy). Thông điệp mẫu (seed đầu của mỗi fixture):
- K5: `txn 13 (client 2) committed at (162647, 0) but the log has None` (Bước 0);
- K4: `txn 878 (client 2) op 0: get(k13) returned none, expected 876.2 in the snapshot at rv 7402260`;
- không resolver: `txn 40 (client 0) op 1: get_range(k03..k13, limit 3) returned [k04=36.1, k06=38.0, k08=40.0], expected [k08=40.0] in the state just before (327814, 0)`;
- K1: `txn 27 (client 2) op 0: get_range(k01..k13, limit 5) returned [k09=22.3], expected [k09=26.2] in the state just before (206695, 0)`;
- K3: `txn 213 (client 2) op 0: get_range(k07..k14, limit 2) returned [k08=212.3, k09=212.2], expected [k08=212.3] in the state just before (1798597, 1)` (transaction khác đã ghi/xoá `k09` sau `rv`, nhưng read range bị cắt ở `k09` nên resolver không thấy xung đột);
- K2: `txn 839 (client 1) op 0: get_range(k06..k15, limit 3) returned [k14=837.0], expected [k11=840.1, k14=837.0] in the state just before (8066413, 1)`;
- K6: `real-time: txn 0 (client 2) acked at 20682716 before txn 1 (client 0) invoked at 21000000, but read version 0 < commit version 19012`;
- K7 (seed 144): `txn 85 (client 0) read version 745276 is more than WINDOW (5000000) behind its commit version 5873745: the resolver must answer too_old`;
- K8: seed 9 `log versions are not strictly increasing: 277225 then 277225`; seed 1 panic `storage: batch ... không lớn hơn applied ...`;
- K9 (seed 13): `txn 344 (client 3) op 0: get_range(k03..k08, limit 5) returned [], expected [k04=339.2, k07=340.2] in the snapshot at rv 3182054`;
- K10 (seed 1): `marker (client 1, txn 165) appears twice in the log (again at (2114780, 0))`;
- C1 (seed 28): xem trên.
`vsim repro` cho cùng verdict và digest (test `each_mutant_is_caught_by_the_witness_and_repro_is_identical`, `crates/vanta-workload/tests/kv.rs`; K8 có test riêng vì một phần seed fail bằng panic).

Ghi chú:
- K5 ở dạng "bỏ batch hẳn" làm sequencer cấp `prev` của batch kế thủng chuỗi (`AppendGap`, proxy panic): panic là lỗi khác với lỗi checker cần chứng minh, nên batch bị bỏ được thay bằng batch rỗng.
- `kv-noresolver` và `kv-k1` bị bắt ở 100% seed vì 3 client, 16 khoá, ~1300 txn/seed (~1/3 là transaction trộn) gần như chắc chắn có ít nhất một cặp đọc-ghi chồng nhau; không phải dấu hiệu checker báo bừa (bản đúng 20000/20000 sạch, và mỗi ca vi phạm của test đơn vị có ca pass đối xứng).
- Biến thể đã chọn cho K3 là biên phải `[begin, last)` thay vì `[begin, last\0)` khi `limit` cắt; không cần chế độ phantom riêng (p 42,73% ở mix hiện tại). Chỉ thêm chế độ đó nếu mix đổi làm p tụt dưới ~1%.
- K7 trên `kv-bank` hiếm (0,35%, median ~198 seed) vì transaction ngủ đọc hai tài khoản mà ba client luôn ghi chen: nó thường nhận `Conflict` (hợp lệ) thay vì lộ ra. Vẫn trong ngân sách nên không đổi workload (đổi sẽ đổi digest của `kv-bank` bản đúng).
- K8: ~2/3 seed fail của K8 là panic của storage (`assert v > applied`, phòng thủ có sẵn của ADR-0015 V4), không phải witness; cả hai đều tính là fail trong bảng. Đường witness (log không tăng nghiêm ngặt) chỉ thấy khi storage không kéo cả hai bản trùng.
- K9 và C1 chỉ áp cho incarnation sau restart: harness (`spawn_storage`) tắt hai cờ ở lần boot đầu, nên cột `process_crash` = 0 của hai bug trong bảng ablation là hệ quả định nghĩa, không phải đo. Cờ nằm trong `BugFlags` nhưng storage không tự biết "restart"; thêm tham số `restarted` vào `storage::run` sẽ đổi chữ ký công khai chỉ cho hai bug.
- Thêm 7 cờ vào `BugFlags` (5 -> 12 byte, nằm trong future của mọi vai trò) không đổi digest bản đúng (`vsim golden` ok) nhưng tăng byte alloc của bốn workload kv (số lần alloc không đổi): `golden/allocs.txt` cập nhật cùng commit.

## M2a (dự kiến; D1-D3 đã gài và đo ở phase 04, xem cuối mục)

Danh sách bug gài ở M2a (log replicate 3/3, coordinator register, recovery theo thế hệ), chưa gài, chưa đo; số p, median, p95 điền khi
gài. Nguồn: `plans/261208-m2a-log-replicate-recovery/phase-01-hop-dong-message.md`; hợp đồng message: `docs/m2a-messages.md`.
Quy ước tên: bug mới `D1..`; bản log server của bug M0 giữ tên gốc kèm tiền tố `L` (`LB4`, `LB5`, `LB11`). Ngân sách như M1: bug đơn
<= 10^4 seed, bug kết hợp <= 10^5. Cột "Lớp phòng thủ che" là lớp nào của bản đúng làm bug khó lộ, để biết cần lịch chaos nào.

| Bug | Lệch khỏi bản đúng | Điều kiện lộ | Lớp phòng thủ che | Phase |
|---|---|---|---|---|
| LB4, LB5, LB11 | như B4/B5/B11 của M0, trên log server | crash process + mất đuôi / sync lỗi / write mồ côi | không (đơn lớp) | 02 |
| K8 (M1) | retry sau reply mất, nay ở log server (kiểm lại `Append` ack lại, không ghi) | rớt kết nối khiến reply không về | `Append v ≤ end` ack lại | 02 |
| D4 | **gộp:** bỏ cả hai lớp (`Lock` không qua writer VÀ chỉ kiểm gen lúc nhận, không ngay trước ack). Hai lệch đơn che nhau (một lệch bị lớp kia chặn) nên chỉ mutant kép mới lộ | khoá giữa lúc append đang bay / giữa nhận và ack | `Lock` qua writer; kiểm gen trước ack | 02 |
| D17 | ghi lại batch trùng (`Append v ≤ end` bị ghi thêm thay vì ack lại) | proxy gửi lại sau mất kết nối | `Append` ack lại không ghi | 02 |
| D18 | `Retire` xoá segment đang là tiền tố của segment `CoreState` trỏ tới | recovery chồng g → g+1 → g+2 rồi retire | luật Retire bắc cầu | 02 |
| D1 | `write(g)` nhận khi `g > promised_gen` sai chiều / không nâng `promised_gen` | ứng viên đua + zombie write | đa số 2/3 | 04 |
| D2 | coordinator hỏng reset về rỗng | bit flip / xé cả hai slot | `Corrupt` khi hai slot hỏng | 04 |
| D3 | register ghi một slot tại chỗ. **Oracle:** số coordinator vào `Corrupt` mà harness đếm được ≤ số đĩa hỏng thật (một fault đĩa chỉ hỏng được một slot ⇒ `Corrupt` sau một xé là vi phạm). Chọn oracle, không chọn định nghĩa lại "không kiểm incarnation liền trước": cái sau khó lộ vì cần hai fault trùng slot | torn write lúc ghi register | hai slot luân phiên | 04 |
| D5 | bản ghi khoá không bền (giờ lộ được vì log restart vẫn nhận `Append`) | log restart sau khi bị khoá | kiểm chuỗi `prev` che một phần | 05b |
| D6 | log giao storage cả phần `> KCV` | recovery bỏ đuôi đã tới storage | không | 05b |
| D7 | cắt log tại chỗ về `RV` / dùng lại segment gen cũ | master zombie, write mồ côi | segment theo gen | 05b |
| D8 | **nghĩa mới (M3b):** `RV` = max bỏ qua log đáng ngờ. Đuôi đã ack chỉ còn trên log đáng ngờ thì bị cắt. Lịch `TornShort`. Tiêu chí bắt: mất commit đã ack (safety). Nghĩa cũ (05b, "tính cả log nghi ngờ") nay là luật đúng | một log xé đầu, một log mất đuôi, một log tắt | `RV` = max gồm cả log đáng ngờ | 05b, M3b 1a |
| D9 | **nghĩa mới (M3b):** `RV = min(end)` thay `max`. Một log mất đuôi đã ack kéo cả `RV` xuống. Lịch `TailLoss`. Nghĩa cũ (`max` thay `min`) nay là luật đúng | log lệch đuôi | `max` + bù đuôi | 05b, M3b 1a |
| D10 | proxy gen mới nhận commit trước khi `write(g+1)` xong. **Lịch tường minh:** `write` tới đúng 1 coordinator + `peek` trúng nó | master chết giữa recovery | đa số register | 05b |
| D11 | resolver mới không trả `too_old` khi `rv < RV` | txn có `rv` cũ qua recovery | không | 05b |
| D12 | GRV trả `committed_version` không qua batch append | thế hệ mới commit khi proxy cũ còn sống | R4 | 05b |
| D13 | proxy ack khi 2/3 | log chậm bị khoá, recovery chọn nó | không | 05b |
| D14 | chép lịch sử bỏ sót batch cuối | thay log | kiểm `end == RV` sau `Copy` | 05b |
| D16 | ứng viên không lùi: bỏ stagger `i × T_fd` và backoff, relaunch ngay khi process master của mình chết (cờ `kv-d16`) | nhiều ứng viên cùng hết timeout, kẹt gen ở đuôi mạng dài (liveness) | không | 06a |

### Số đo phase 02 (log server bền, workload `log-server*`, 10^4 seed, fault bật)

Bản đúng: 10^4 seed sạch, `--faults off` 10^3 sạch. Tỷ lệ seed có log nghi ngờ: ~9% (893/10^4). `p` = tỉ lệ seed đỏ; "seed nhỏ nhất" là seed đỏ đầu tiên. Cột "panic" là seed
mà mutant làm chính log server panic (assert độ dài record khi đọc ảnh đĩa mà ack/index đã sai), đếm là bị bắt nhưng không phải oracle của checker.

| Bug | p (10^4) | safety / liveness / panic | seed nhỏ nhất | Oracle đã chặn |
|---|---|---|---|---|
| LB4 | 2.50% | 246 / 4 / 0 | 3 (safety) | `Gap end < ack đã nhận`, nghi ngờ không có fault đĩa |
| LB5 | 32.8% (safety 1.4%) | 139 / 0 / 3137 | 16 (panic), 23 (safety) | `Gap end < ack`, `Copy` cuối `end != RV` |
| LB11 | 0.95% | 48 / 0 / 47 | 144 (safety) | `Gap end < ack (log không nghi ngờ)` |
| K8 | 99.96% | 9996 / 0 / 0 | 0 | probe `prev` thấp hơn `end` / lỗ hổng được ack, `v` không tăng |
| D4 (gộp) | 92.6% | 9255 / 0 / 0 | 0 | ack `> end` của `Lock` (log không nghi ngờ) |
| D17 | 99.35% | 9935 / 0 / 0 | 0 | `Gap end < ack đã nhận` (batch trùng bị ghi thêm đẩy `end`) |
| D18 | 43.4% | 4338 / 0 / 0 | 0 | `WrongGen` ở `Pull`/`Fetch` khi segment chưa `Retire` |

D4 bắt được ngay trong ngân sách 10^4 (không cần 10^5). Chưa đo riêng từng nửa của D4 (chỉ mutant kép được cài): lý do gộp là kết luận
từ thiết kế (hai lớp che nhau), không phải số đo.

Hai lỗi của chính checker/log tìm thấy khi hiệu chỉnh, ghi để phase sau không lặp lại: (1) `sync` lỗi của incarnation đã chết có thể hoàn tất giữa lúc
recovery đọc và lúc `sync` của recovery (fsyncgate): `recover()` phải kiểm size sau `sync` rồi quét lại; (2) size khai báo của file có thể vượt phần
đọc được (write đang bay): coi là hết file, không phải đuôi hỏng.

Đã gỡ khỏi catalog: **D15** (gộp vào D4); **C2** (thành dòng ablation của D8 dưới mất AZ ở phase 06b: không phải bug riêng).
Catalog M1: K8 chuyển vào log server (phase 02); C1 định nghĩa lại điều kiện lộ dưới R4 (phase 03: GRV qua append thay đổi đường
partition); K5 (`append` lần đầu lỗi) kiểm lại ngữ nghĩa với 3/3 (phase 03).

### Số đo phase 04: coordinator register (`coord-register`, gate A2)

`vsim run --workload <tên> --seeds 0..10000 -j 8`, fault bật (swarm mặc định). Fixture: `coord-register-d1/d2/d3`, cờ `d1`/`d2`/`d3` trong `BugFlags`
(`crates/vanta-kv/src/coord.rs`). Oracle ở đầu `crates/vanta-workload/src/coord_register.rs`: (a) một giá trị chosen mỗi `g`; (b1) `read(g')` trả
`value_gen` >= `g` chosen lớn nhất dưới `g'`; (b2) value đọc ra/chosen đúng là value chuẩn do ứng viên đã gửi; (c) không `Ack` sau `Boot` `Corrupt`;
(d) liveness một ứng viên mình heal (<= 1 coordinator `Corrupt`); D3: `Corrupt` mà file chưa từng bị hỏng.

| Bug | Đột biến (một chỗ lệch, đánh dấu `D1`.. trong `coord.rs`) | p (10^4 seed) | Seed fail thấp nhất | Median ~ | p95 ~ | Bắt bằng |
|---|---|---|---|---|---|---|
| D1 | `write(g)` nhận khi `g >= value_gen` (không phải `promised_gen`) và không nâng `promised_gen`: write của ứng viên cũ (`g` nhỏ) lọt qua sau `read(g')` | 85,93% (8593); 100% khi tắt fault (bản trước: 91,89%) | 0 | 1 | 2 | (b1): `read(9) returned value_gen 0 but gen 8 was already chosen` |
| D2 | coordinator `Corrupt` lúc khởi động xoá cả hai slot và phục vụ như mới | 22,13% (2213) (bản trước: 23,39%) | 7 | 3 | 12 | (c): `coordinator 2 acked Peek after booting Corrupt` |
| D3 | một slot, ghi tại chỗ: một lần xé là mất state | 0,27% (27) (bản trước: 0,31%) | 573 | 256 | 1108 | oracle D3: `coordinator 1 went Corrupt although its disk was never bit-flipped` |

Median/p95 = số seed cần để bắt với xác suất 50%/95% theo p (`ln 0,5 / ln(1-p)`, `ln 0,05 / ln(1-p)`), không phải đo trực tiếp. Cả ba trong ngân sách
10^4. D1 lộ cả khi tắt fault (ứng viên đua + trễ mạng đã đủ để write cũ đến sau `read` lớn hơn): "zombie write" của D1 là write cũ còn bay trên mạng, không cần
fault đĩa. D2 và D3 chỉ có nghĩa khi có hai slot hỏng / một lần xé.

**`inject`.** Fault của sim chỉ lật một bit mỗi file mỗi lần crash máy, nên hầu như không bao giờ hỏng cả hai slot: 0 `Corrupt` trong 3000 seed
(bản đúng) và D2 0/3000. Workload có một fault riêng của harness: 1 seed trong 4 (khi fault bật) ghi rác đè sector đầu của CẢ HAI slot của MỘT coordinator
rồi để nó khởi động lại (bit rot hai slot). Nhờ vậy ở 10^4 seed bản đúng có 2573 lần `Corrupt` boot (xem `boots_corrupt` trong `vsim run`) và CI chặn
`< 100`. Tối đa một coordinator bị `inject` mỗi seed (giả định liveness phase 04: <= 1 `Corrupt`).

**Lỗ hổng C4 đã đóng (ADR-0016 đính chính 2026-12-08).** Layout luân phiên cũ để bit rot slot mới nhất đã ack lùi coordinator về trạng thái cũ (bản đúng fail 1/10^4 seed
khi bỏ miễn trừ: `vsim repro --workload coord-register --seed 4534`, (b1); test thuần cũ `known_hole_...`). Nay coordinator ghi cả hai slot tuần tự và khởi động sửa lại cả hai;
oracle không còn miễn (a)/(b1) trong seed có bit flip, seed 4534 sạch. Giá: hai `sync` mỗi thao tác coordinator (không ở hot path commit).

Chi phí (`vsim run -j 8`, bản đúng, 10^4 seed, fault bật): ms/seed median 34,6, p95 100,7, max 224,6 (trước hai-sync-mỗi-ghi: 35 / 98 / 263; sim thời gian ảo nên hai `sync` thêm gần như không đổi chi phí thật); fault tắt (10^3 seed) median 84 (không có crash máy cắt ngắn
ứng viên); `heal_max` 123 ms với `T` = 10 x `HEAL_BASE` (40 ms) = 400 ms. `HEAL_BASE` cao hơn số đo không lỗi (6 ms) vì phải phủ lần coordinator khởi động lại
ngay trước heal: nó chờ `ZOMBIE_QUIESCE` 60 ms. Tăng `golden/allocs.txt` của 4 workload kv (byte, không phải số alloc): `BugFlags` thêm 3 cờ nằm trong future của mọi vai trò.

### Số đo phase 06a: master tự động, catalog với fault bật (gate A4a, phần catalog)

`vsim run --workload <tên> --seeds A..B --liveness-k 3`, 10 shard × 1000 seed trên GitHub Actions (soak 10^4, fault bật, kicker của harness đã bỏ), commit `ae52d5d`
(D5 sau khi đổi lịch) / `b76e8d6` (các workload còn lại, cùng code kv). `p` = tỉ lệ seed đỏ; seed nhỏ nhất là seed đỏ đầu tiên (verdict hoặc panic).

| Bug | N | p | Seed fail thấp nhất | so với 05b |
|---|---|---|---|---|
| D5 (`kv-d5`) | 10^4 | 2,43% (243 safety) | 2 | 32,00% (lịch đổi, xem dưới) |
| D6 | 10^4 | 0,73% (73 safety) | 299 | 4,25% |
| D7 | 10^4 | 46,14% (348 liveness + 4266 panic) | 1 | 56,65% |
| D8 | 10^4 | 40,26% (4026 safety) | 1 | 43,90% |
| D9 | 10^4 | 8,90% (890 panic) | 3 | 32,60% |
| D10 | 10^4 | 0,98% (98 safety) | 112 | 0,81% |
| D11 | 10^4 | 1,79% (179 safety) | 2 | 46,15% |
| D12 | 10^4 | 16,32% (1632 safety) | 6 | 1,11% |
| D13 | 10^4 | 2,24% (224 safety) | 167 | 5,20% |
| D14 | 10^4 | 41,71% (9 safety + 4162 panic) | 2 | 23,30% |
| **D16** (`kv-d16`) | 10^4 | **15,11% (1511 liveness)** | 0 | mới |
| K7 | 10^4 | 0,03% (3 safety) | 1728 | 0,02% |

Bản đúng (4 workload gate, 10^4 seed mỗi cái, `--liveness-k 3`): sạch 10000/10000. Đối chứng `kv-d5-ctl`, `kv-d8-ctl`, `kv-d10-ctl`, `kv-d11-ctl`: sạch.
K1-K6, K9, K10, `kv-noresolver`, C1 vẫn bắt hết (p từ 2,3% của K9 tới 95% của K4; seed nhỏ nhất K3 9, K9 101, C1 1, còn lại 0-1).

**D16** cài vào candidate: bỏ `i × T_fd` và backoff, relaunch ngay khi process master của chính nó chết. Churn gen (tới ~190 gen/seed) làm heal không xong trong `T`: bắt bằng liveness.

**Đổi lịch D5 (06a).** Lịch cũ ép gen kế bằng "kích" của harness trong khi master cũ còn sống; không còn kích nữa. Crash master (thay thế trực tiếp) làm sequencer chết theo nên proxy gen cũ hết
commit để gửi lại `Append` sau khi log restart, D5 không bắt được (0/10^4). Lịch mới `LockedLogsRestart` cắt máy master khỏi các máy candidate không chứa vai trò lõi của gen: `Hb` im, candidate nghi nhầm và tuyển gen
kế trong khi gen cũ vẫn nhận commit; qua bước 2 thì crash và dựng lại cả ba log như cũ. p giảm 32% → 2,43% vì phải trúng cả cửa sổ cắt và có candidate ở máy rảnh.

### Số đo phase 05b: checker R6 và mutant recovery D5-D14 (gate A3, phần catalog)

`vsim run --workload <tên> --seeds 0..N --liveness-k 3 -j 4`, fault bật (swarm mặc định), build sim release. Máy dùng chung, tải nặng: số ms/seed chỉ để tham khảo.
Cờ `d5`/`d7`..`d11`/`d14` trong `BugFlags` (`crates/vanta-kv/src/lib.rs`, mặc định tắt, runtime); D6/D12/D13 đã gài từ phase 03.

**Checker.** History có `gens: Vec<GenRecord { generation, rv, at_ns }>` lấy từ `Probe::chosen()` của master, ghi ngay sau `write(g)` thành công (không phải harness đọc
register). Witness thêm mục (d) trong `crates/vanta-workload/src/witness.rs`: `too_old` chỉ hợp lệ khi `rv` cũ hơn `WINDOW` (5 s) lúc trả lời, hoặc khi có gen đã chốt
(`at_ns <= response`) với `RV` lớn hơn `rv`; và transaction commit ở gen `g'` (gen lớn nhất có `RV < cv`) phải có `rv >= RV(g')`. Phần nới của 05a đã gỡ.
Bản đúng, 10^4 seed mỗi workload: `kv-random`, `kv-bank`, `kv-write-skew`, `kv-register` đều **sạch 10000/10000** (`--liveness-k 3`).

**Lịch chaos tường minh (`crates/vanta-workload/src/kv_sched.rs`).** Chọn bằng `Scenario::SCHED`, chỉ chạy ở fixture D5/D8/D10/D11 (và workload đối chứng `kv-dN-ctl`: cùng lịch,
KHÔNG đột biến); `kv-random` bản đúng không đổi một byte. Ở lịch ngẫu nhiên thường (không lịch) D5 lộ 1/2000 seed và D8/D10/D11 lộ 0/2000, nên cần lịch:
- D5 `LockedLogsRestart`: master gen kế qua bước 2 thì crash cả ba log của gen chốt rồi dựng lại; proxy gen cũ gửi lại `Append`, D5 quên khoá và ack 3/3.
- D8 `LogRot`: crash proxy và một log, ghi 32 byte rác giữa file log (bit rot vào bản ghi đã ack, thay "crash máy lên log" vì crash máy tắt ở M2a), dựng lại log. Chỉ rot khi không
  có recovery nào đang chạy (rot sau khi master đã khoá log là hỏng ngoài mô hình).
- D10 `HalfWrite`: master vào bước 5-6 bị cắt khỏi 2/3 coordinator (`write(g)` chỉ tới một), một `Commit` thô tới proxy chưa chốt, rồi master crash và coordinator giữ `write(g)` bị cô lập 400 ms. Tiêu chí bắt: mất commit đã ack.
- D11 `StaleCommit`: GRV ở gen cũ rồi `Commit` thô tới proxy gen mới (client thật gắn chặt đường với GRV nên không bao giờ làm vậy).
Đối chứng 3000 seed: `kv-d5-ctl`, `kv-d8-ctl`, `kv-d10-ctl`, `kv-d11-ctl` đều sạch (3000/3000).

| Bug | N | p | Seed fail thấp nhất | Bắt bằng |
|---|---|---|---|---|
| D5 | 10^4 | 32,00% (3200 safety) | 2 | mất commit đã ack: `committed at (cv, idx) but the log has None` (lịch D5) |
| D6 | 2000 | 4,25% (85 safety) | 16 | đọc thấy phần `> KCV` (`get returned none, expected ...`, `get_range`) |
| D7 | 2000 | 56,65% (305 liveness + 828 panic) | 1 (liveness) | master assert `donor trả WrongGen` cho `Fetch` / `InitSegment`; heal không xong |
| D8 | 2000 | 43,90% (878 safety) | 1 | mất commit đã ack (lịch D8) |
| D9 | 2000 | 32,60% (652 panic) | 0 (panic) | master assert `log trả WrongGen cho InitSegment`; không seed nào qua checker |
| D10 | 10^4 | 0,81% (80 safety + 1 liveness) | 48 | mất commit đã ack (lịch D10) |
| D11 | 2000 | 46,15% (923 safety) | 1 | witness (d): `read version X is below RV Y of generation g that committed it` |
| D12 | 10^4 | 1,11% (111 safety) | 24 | real-time: `read version X < commit version Y` (GRV không qua batch append; sau sửa `Grv(0)` ở client) |
| D13 | 2000 | 5,20% (104 safety) | 2 | mất commit đã ack (ack 2/3 rồi log chậm bị khoá) |
| D14 | 2000 | 23,30% (4 safety + 462 panic) | 18 (panic) | master assert sau `copy_history`; 4 seed mất commit đã ack |
| K7 (`kv-k7`) | 10^4 | 0,02% (2 safety) | 6188 | witness (d): `read version ... is more than WINDOW behind its commit version: the resolver must answer too_old` |

Cả 11 bắt trong ngân sách 10^4; D10 (0,81%) và K7 (0,02%) sát nhất. K7 về bảng `BUGS` của `tests/kv.rs` (bảng riêng `M2A_BUGS`: p quá thấp để quét các seed nhỏ hơn như `BUGS`).
K7 giảm từ 35/10^4 (M1) xuống 2/10^4: kick recovery cắt ngang phần lớn transaction ngủ (gen đổi thì commit nhận lỗi khác `TooOld`), nên chỉ còn seed nào transaction ngủ
sống qua cả cửa sổ mà không gặp recovery.

D7, D9, D14 bị bắt chủ yếu bằng assert của chính master (D9 100% là panic; D14 99% panic), không phải bằng checker: hai tầng phòng thủ bên trong (log trả `WrongGen`, `end == RV` sau `Copy`)
phát hiện trước khi lịch sử có lỗi. Đó là lớp phòng thủ của ADR, tính là bắt; chỉ D14 còn 4 seed qua tới oracle "mất commit". Muốn kiểm riêng oracle của checker cho D7/D9 thì phải gỡ
assert của master, ngoài phạm vi 05b.

Ablation (số seed đỏ / N; N = 500 cho D7, D8, D9, D11, D14; 3000 cho D12; 1500 cho D5, D6, D10, D13; `--disable-fault`, cột cuối `--faults off`). Cột đầu là `process_crash`.

| Bug | `process_crash` | `latency_tail` | `conn_drop` | `partition_*` | `rechunk` | tắt hết fault |
|---|---|---|---|---|---|---|
| D5 | 2/1500 | 504/1500 | 511/1500 | 481/1500 | 486/1500 | 0/1500 |
| D6 | 36/1500 | 51/1500 | 58/1500 | 56/1500 | 57/1500 | 1/1500 |
| D7 | 175/500 | 260/500 | 266/500 | 275/500 | 278/500 | 0/500 |
| D8 | 0/500 | 225/500 | 228/500 | 225/500 | 233/500 | 0/500 |
| D9 | 109/500 | 132/500 | 168/500 | 163/500 | 173/500 | 6/500 |
| D10 | 0/1500 | 8/1500 | 12/1500 | 0/1500 | 11/1500 | 0/1500 |
| D11 | 0/500 | 234/500 | 237/500 | 239/500 | 237/500 | 0/500 |
| D12 | 5/3000 | 32/3000 | 33/3000 | 23/3000 | 35/3000 | 0/3000 |
| D13 | 62/1500 | 57/1500 | 67/1500 | 63/1500 | 79/1500 | 0/1500 |
| D14 | 104/500 | 84/500 | 105/500 | 104/500 | 104/500 | 0/500 |

Đọc bảng (p cơ sở ở bảng trên):
- `process_crash` là fault chủ yếu của recovery: D5, D8, D10, D11 về ~0 khi tắt nó (lịch tường minh dùng `crash_process`/`crash_core` và chỉ chạy khi `crash_process_every > 0`), D6/D7/D9/D13/D14 giảm 50-90%.
- D10 cần thêm `partition_*` (lịch cắt master khỏi coordinator): tắt partition thì 0/1500; latency, `conn_drop` và `rechunk` chỉ làm thay đổi nhẹ.
- D12 (đo lại N = 3000 sau sửa `Grv(0)`): cần fault; tắt `process_crash` còn 5/3000, tắt hết fault 0/3000. Số cũ (78%, lộ cả khi tắt fault) phần lớn là do client nhận `Grv(0)` của mutant như read version 0.
- D6 lộ 1/1500 khi tắt hết fault: gần như cần crash.
- Latency, `conn_drop`, `rechunk` không làm giảm D5/D8/D11 (số seed đỏ ~ cơ sở: 504/1500 so với 32% cơ sở của D5 là nhiễu giữa các N khác nhau).

**Cờ tắt không đổi digest bản đúng.** `vsim golden`: 220 digest, epoch 14, không lệch (kể cả sau khi thêm `GenRecord`, `Probe::chosen`, và 7 cờ mới). `vsim determinism` kv-random,
kv-d8, kv-d10 trên 10^3 seed, hai process: khớp 1000/1000. `golden/allocs.txt` đổi có chủ ý (`BugFlags` thêm 7 cờ: byte; `Probe::chosen`: ~+1 alloc/gen): `vsim allocs --update`.
`SEED_EPOCH` giữ 14.

**K8 (M1).** Fixture `kv-k8` bị xoá khỏi `kv-random` (và `K8` khỏi `kv_random.rs`, test `k8_is_caught_...`). Lý do: dưới log 3/3 bản mutant `k8` (bỏ `judge` hoàn toàn) làm cùng
việc với D17 (batch trùng được ghi thêm) cộng thêm bỏ kiểm `Gap`/`Conflict`; nó đã có fixture đúng chỗ là `log-server-k8` (99,96%, phase 02, probe ở log server) và D17 (`log-server-d17`); ở
`kv-random` nó chỉ bị bắt bằng assert của storage (~2/3 seed panic), không phải oracle của checker. Cờ `BugFlags::k8` giữ lại vì `log-server-k8` dùng nó.

**Checker bỏ qua hỏng sau `Lock` (từ phase 02).** Không cần thêm kiểm. Một commit đã ack mà recovery bỏ (ack sau `Lock`, D5/D8/D10/D13) luôn thành một `Committed(cv, idx)`
không có trong log cuối: `match_log` đã báo `committed at (cv, idx) but the log has None`; đó chính là tiêu chí bắt của D5, D8, D10 và D13 ở bảng trên (3200 + 878 + 80 + 104 seed). `Txn` không mang gen của commit nên không thể kiểm thêm theo gen; không cần: mất ack đã bị `match_log` bắt.

**`Grv(0)` (sửa sau phase 05b).** `proxy::submit` trả `PxResp::Grv(0)` làm reply bỏ đi khi hết `COMMIT_WAIT`; `Client::begin` từng nhận nó như read version. Bản đúng không bao giờ đọc ở rv=0:
`COMMIT_WAIT` (240 ms) > `RPC_TIMEOUT` (120 ms) nên `call` của client đã timeout và reply muộn bị loại theo `corr_id`; 4 gate x 10^4 không có một vi phạm real-time nào. Checker bắt nếu có
(`witness_tests.rs::real_time_violation_reader_at_rv_zero_after_ack`; lịch D10 đối chứng từng bị 68/400 seed đỏ khi tôi nhận `Grv(0)`). Sửa: `Client::begin` coi `Grv(0)` là `Error::Reset` (route lại), không đổi format.

### Số đo cổng ra M2a (phase 07, `SEED_EPOCH` 19)

Đo lại ở epoch 19 trên GitHub Actions (`soak`, `ubuntu-24.04`, 1 shard × 10^4 seed, run 49131464536 và 49131468210) cho bug chưa có số ở epoch này: M1 (`kv-noresolver`, K1-K6, K9, K10, C1) và
bản log server của bug M0/M1 (LB4, LB5, LB11, K8). D1-D14, D16-D18 và K7 đo ở 06b (run 48982499394, 48982502169) cùng code. "Seed đỏ nhỏ nhất" là nhỏ nhất trong các dòng `FAIL` vsim in (tối đa 20-30 dòng đầu).

| Bug | fixture | seed đỏ / 10^4 | p | loại | seed đỏ nhỏ nhất |
|---|---|---|---|---|---|
| NoResolver | `kv-noresolver` | 8489 | 84,89% | safety | 0 |
| K1 | `kv-k1` | 8536 | 85,36% | safety | 0 |
| K2 | `kv-k2` | 6477 | 64,77% | safety | 0 |
| K3 | `kv-k3` | 2518 | 25,18% | safety | 9 |
| K4 | `kv-k4` | 9477 | 94,77% | safety | 0 |
| K5 | `kv-k5` | 3424 | 34,24% | safety | 1 |
| K6 | `kv-k6` | 9138 | 91,38% | safety | 0 |
| K9 | `kv-k9` | 371 | 3,71% | safety | 45 |
| K10 | `kv-k10` | 4329 | 43,29% | safety | 0 |
| C1 (kết hợp) | `kv-c1` | 984 | 9,84% | safety | 17 |
| LB4 | `log-server-lb4` | 250 | 2,50% | 246 safety + 4 liveness | 3 |
| LB5 | `log-server-lb5` | 3277 | 32,77% | 139 safety + 3138 panic | 3 |
| LB11 | `log-server-lb11` | 83 | 0,83% | 37 safety + 46 panic | 144 |
| K8 (log server) | `log-server-k8` | 9996 | 99,96% | safety | 0 |

Mọi bug dưới ngân sách (đơn ≤ 10^4, kết hợp ≤ 10^5). K7 (`kv-k7`, 2/10^4, seed nhỏ nhất 2692, run 48982499394) là bug M1 sát ngân sách nhất; vẫn bắt trong 10^4. Số của bảng đổi nhiều so với phase 06b M1 (epoch 11) vì
topology M2a (3 log, recovery, fault mới) làm đổi lịch; không bug nào cần tinh chỉnh fault hay workload.

Bản đúng `coord-register` và `log-server`, 10^5 seed (10 shard × 10^4, fault bật, `--min-crash-sites 10`, run 49131366434): sạch 100000/100000 cả hai. `log-server`: kẹt hợp lệ (`stuck`, đếm theo lần chuyển gen) 703/10^5 seed
(≤ 0,70%), `susp_seed` 9007 (~9%, như phase 02).

## M3a (E1..E14 đã gài và đo ở phase 02, 03; S1..S6 dự kiến)

Danh sách bug gài ở M3a (engine bền `vanta-btree` và storage trên engine), chưa gài, chưa đo; cột số đo điền khi gài. Nguồn:
`plans/261222-m3a-engine-ben/phase-00-adr-hop-dong.md`; hợp đồng: ADR-0018, `docs/disk-contract.md` (fault đĩa của file `eng-`).
Quy ước tên: bug engine `E1..` (workload `btree-engine`, tầng E, cổng 10⁷ seed); bug storage trên engine `S1..` (cờ `BugFlags`,
4 workload `kv-*`, tầng cluster, cổng 10⁶). Ngân sách như M1/M2a: bug đơn <= 10^4 seed, bug kết hợp <= 10^5. Pause không có mutant
riêng: bằng chứng là D12 đo dưới pause (phase 01b).

**Cột p ước:** cận dưới **thô** của xác suất một seed lộ bug, bằng (số fault cần thiết mỗi seed) x (xác suất các fault đó trùng
đúng chỗ). Số fault mỗi seed là giả định của phase 00 (chưa có số đo; ppm của fault mới chốt ở phase 01, giả định swarm bật
LSE/misdirect/đầy ở mức 10^3–10^4 ppm mỗi op engine, 10^2–10^3 write mỗi seed `btree-engine`). Phase 02/04 thay bằng số đo thật và sửa
cột này nếu lệch > 10x. Bug có p ước < 10^-4 ghi kèm **chế độ workload** làm nó dày lên; chế độ đó là yêu cầu cho phase gài.

| Bug | Lệch khỏi bản đúng | Điều kiện lộ | Lớp phòng thủ che | p ước (thô) | Chế độ làm dày (nếu p < 10^-4) | Phase | Số đo |
|---|---|---|---|---|---|---|---|
| E1 | bỏ kiểm crc khi đọc page | bit flip / xé page rồi đọc | crc | ~10^-2 | không cần | 02 | 73/1000 (7.3%), `btree-engine-e1`, safety; cổng 3a-1: 783/10^4 (7.83%) |
| E2 | bỏ `page_no` khỏi phép kiểm tự nhận dạng | misdirect đáp xuống offset của một page sống **căn theo page**, rồi page nạn nhân được đọc | `page_no` (crc không bắt được: page lạc vẫn có crc đúng) | ~10^-4 (misdirect ~10^-3/seed x trúng page sống ~10^-1) | misdirect căn page, đích chọn trong tập page sống; cây đủ lớn để phần lớn page là sống | 02 | 36/1000 (3.6%), `btree-engine-e2`, safety; cổng 3a-1: 349/10^4 (3.49%) |
| E3 | cha không kiểm `write_gen` của con | lost write ở page **được dùng lại**: page mới không đáp xuống, page cũ (tự nhất quán, `page_no` đúng) bị đọc như mới | `write_gen` ở con trỏ cha | ~10^-5 (lost write ~10^-3/seed x trúng page vừa dùng lại ~10^-2) | chế độ reuse cao: cây nhỏ, tần suất commit cao, ít vé giữ root cũ, nhả page sớm nhất có thể; misdirect nhắm page vừa được cấp lại | 02 | 255/1000 (25.5%), `btree-engine-e3`, safety; cổng 3a-1: 2439/10^4 (24.39%) |
| E4 | nhả page cũ trước khi meta bền (vd để lấy chỗ khi đĩa đầy) | lộ ngay trong cùng commit: page của cây cũ vào tập trống trước khi meta mới bền, cùng commit cấp lại và ghi đè nó, getter còn giữ vé của root cũ đọc page đã bị cấp lại (`write_gen` lệch, không có sector hỏng trong sổ). Không cần `NoSpace` hay crash; crash giữa commit rồi `open` lùi meta cũ cũng lộ cùng cơ chế | thứ tự commit (E-6, E-7) | ~10^-3 (crash giữa commit ~10^-2 x page cũ bị dùng lại ngay ~10^-1) | đĩa sát đầy để ép tái dùng sớm | 02 | 998/1000 (99.8%), `btree-engine-e4`, safety; cổng 3a-1: 9944/10^4 (99.44%) |
| E5 | ghi meta trước `sync` dữ liệu | crash máy giữa hai write, sống meta mới mất page dữ liệu (`SubsetLoss`) | `sync` giữa dữ liệu và meta | ~10^-3 | không cần | 02 | 51/1000 (5.1%), `btree-engine-e5`, safety; cổng 3a-1: 627/10^4 (6.27%) |
| E6 | nuốt lỗi I/O khi đọc (EIO coi là page rỗng) | LSE trên page sống rồi đọc | `Corrupt` khi `read` lỗi | ~10^-3 | không cần | 02 | 231/1000 (23.1%), `btree-engine-e6`, safety; cổng 3a-1: 2031/10^4 (20.31%) |
| E7 | `NoSpace` giữa commit coi là xong | đĩa đầy giữa chuỗi write COW | chờ mọi write, trả lỗi, không nâng meta | ~10^-3 | đĩa sát đầy | 02 | 28/1000 (2.8%), `btree-engine-e7`, safety; cổng 3a-1: 303/10^4 (3.03%) |
| E8 | retry `sync` lỗi thay vì `crash_self` | `sync` lỗi **và** sim mô hình mất page bẩn sau `sync` lỗi (hiện có: `Disk::discard`, fsyncgate B5). **Điều kiện gài:** nếu sim không mô hình mất page bẩn sau `sync` lỗi thì bỏ E8 khỏi catalog và ghi lý do ở đây | `sync` lỗi = lỗi chết | ~10^-3 (`sync_error_ppm` 5 000–150 000 mỗi `sync`, nhiều `sync` mỗi commit) | không cần | 02 | 281/1000 (28.1%), `btree-engine-e8`, safety; cổng 3a-1: 3006/10^4 (30.06%) |
| E9 | dùng lại page khi vé đọc còn giữ root cũ | đọc chạy dở xuyên một commit, commit nhả page rồi cấp lại cho commit kế | vé đọc có `Drop`, E-7 | ~10^-3 | nhiều đọc dài chồng commit | 02 | 17/1000 (1.7%), `btree-engine-e9`, safety; cổng 3a-1: 167/10^4 (1.67%) |
| E10 | `open` chọn meta theo slot (vd luôn slot 0) thay vì theo `seq` | crash sau vài commit rồi `open`; slot lẻ mới hơn | chọn theo `seq` (E-5) | ~10^-1 | không cần | 02 | 771/1000 (77.1%), `btree-engine-e10`, safety; cổng 3a-1: 7499/10^4 (74.99%) |
| E14 | `open` bỏ quiesce | process crash khi I/O của commit còn bay rồi `open` lại ngay: (a) write của incarnation chết đáp xuống sau khi `open` đã đọc (trễ tự nhiên, hoặc hoãn thêm `zombie_ppm`) và đè page, meta, hoặc làm sàn `seq` quét `write_gen` lệch; (b) `sync` bước (5) của nó còn bay, lỗi muộn (`sync_error_ppm`) rồi `discard` meta mà `open` đã đọc thấy và báo `D` | quiesce `ZOMBIE_MAX` (E-4) | ~10^-4 (crash process ~10^-1/seed x zombie hoãn ~0.5 x write đang bay ~10^-1 x đáp sau `open` đọc ~10^-1) | crash process dày quanh commit; `zombie_delay_max` cao; restart ngay sau crash | 02 | 24/1000 (2.4%), `btree-engine-e14`, safety; cổng 3a-1: 324/10^4 (3.24%) |
| E11 | split làm mất cell biên | split tại cell cuối/đầu của page | thuật toán split | ~10^-1 | không cần | 03 | 795/1000 (79.5%), `btree-engine-e11`, safety |
| E12 | nhả chuỗi overflow khi value cũ còn sống ở root đã bền | ghi đè value overflow rồi crash trước meta bền, hoặc đọc qua vé giữ root cũ | E-7 áp cho overflow | ~10^-3 | value overflow xuất hiện đều trong workload | 03 | 867/1000 (86.7%), `btree-engine-e12`, safety |
| E13 | range scan bỏ key đầu của leaf kế | scan qua ranh giới leaf | thuật toán scan | ~10^-1 | không cần | 03 | 795/1000 (79.5%), `btree-engine-e13`, safety |
| S1 | đặt `D` trước khi `commit` trả `Ok` | `commit` lỗi `NoSpace` rồi đọc ở khoảng giữa `(D cũ, D mới)` | `D` chỉ nâng sau commit bền | ~10^-5 (`NoSpace` giữa commit ~10^-3 x đọc rơi vào khoảng ~10^-2) | đĩa sát đầy; đọc dày ở rv ngay dưới `D'`; cửa sổ RAM ngắn | 04a | 32/1000 (3,2%), `kv-s1`, safety; local, `kv-random`, epoch 20, sau khi thêm ghi lạnh/scan lạnh/đọc cũ (trước: 2/1000); GitHub 10^4 trước thay đổi: 9 |
| S2 | dọn RAM `≤ D'` trước khi commit bền | crash/`NoSpace` giữa commit, rồi đọc/restart cần phần RAM đã dọn | dọn sau commit bền | ~10^-3 | không cần | 04a | 124/1000 (12,4%), `kv-s2`, safety; local, `kv-random`, epoch 20, sau thay đổi workload (trước: 3/1000); GitHub 10^4 trước thay đổi: 12 |
| S3 | restart bỏ batch đầu tiên log giao (batch đầu tiên `> D`; "kéo lệch một") | restart sau flush có `D > 0`: batch đầu sau `D` không được áp lại | kéo từ `D` | ~10^-2 | không cần (cần `FLUSH_EVERY` buggify để flush xảy ra ≥ 1 lần/seed; bộ đếm độ phủ phase 04a) | 04a | 8/1000 (0,8%), `kv-s3`, safety; local, `kv-random`, epoch 20, sau thay đổi workload (trước: 0/1000 local, 0/10^4 GitHub) |
| S4 | đọc `rv < D` lấy từ engine thay vì `TooOld` | đọc ở rv cũ hơn `D` sau flush | `TooOld` | ~10^-3 | rv cũ (client giữ transaction dài hơn `WINDOW`) | 04a | 421/1000 (42,1%), `kv-s4`, safety; local, `kv-random`, epoch 20, sau thay đổi workload (trước: 0/1000 local, 0/10^4 GitHub) |
| S5 | `ClearRange` chỉ che key trong RAM | `ClearRange` phủ key đã flush xuống engine | range-tombstone, triển khai lúc flush | ~10^-2 | không cần | 04a | 53/1000 (5,3%), `kv-s5`, safety; local, `kv-random`, epoch 20, sau thay đổi workload (trước: 57/1000); GitHub 10^4 trước thay đổi: 556 |
| S6 | chụp RAM và lấy vé engine qua một `await` (flush chen giữa) | flush hoàn tất đúng giữa hai bước chụp | chụp RAM + vé engine trong một bước đồng bộ | ~10^-4 (đọc ~10^2/seed x flush rơi vào khe ~10^-5..10^-6 mỗi đọc) | thêm điểm `await` buggify giữa hai bước; `FLUSH_EVERY` ngắn; đọc dày | 04a | 8/1000 (0,8%), `kv-s6`, safety; local, `kv-random`, epoch 20, sau thay đổi workload (trước: 0/1000 local, 0/10^4 GitHub) |

Đo local S1..S6 (M3a phase 04a, `SEED_EPOCH` 20, `--liveness-k 3`, `kv-random` làm base vì là workload duy nhất có cờ S nối vào):
- **Cách hiện thực** (cờ trong `BugFlags`): S1 = `commit` trả `NoSpace` mà vẫn `settle` (đặt `D`, dọn RAM `<= D'`); S2 = dọn RAM `<= D'` trước `engine.commit`; S3 = sau restart có `D > 0` bỏ batch đầu tiên log giao (`from` của `Pull` là cận trên mở, nên "kéo từ D + 1" chỉ mất đúng một batch khi chỉ số batch lệch một, không phải khi `from` lệch một đơn vị version: một batch hiếm khi có version đúng `D + 1`); S4 = bỏ kiểm `rv < D` (engine phục vụ); S5 = bỏ `rtombs.push`; S6 = `await` buggify (40 ms) giữa quyết định phần RAM và `engine.get` / `engine.range`, chỉ khi cờ bật.
- **S3, S4, S6 đã đỏ sau khi `kv-random` đổi** (commit `cf110c8`). Trước đó GitHub 10^4 seed (`--liveness-k 3`, epoch 20): S1 9, S2 12, S5 556 đỏ; S3, S4, S6 = 0, và K7 (`kv-bank`) 7/10^4 (run 51127839526: seed 906, 1572, 2051, 7371, 8169, 8495, 9525). Nguyên nhân 0/10^4: không `kv-*` nào đọc ở `rv` cũ hơn `D` (S4, S6; `aborted_too_old` của `kv-random` = 0), và key nóng ghi lại sau ~0,3 s nên dữ liệu S3 mất bị che. Ba thứ thêm vào `kv-random`: (1) transaction ghi lạnh (1/3 transaction, một `Set` key `c<số>` trong 2^20); S3 bỏ đúng batch KẾ `D`, mà ~95% batch là rỗng (GRV, đẩy KCV, nhịp tim; 3/65 lần bỏ có commit trong một lần đo trước khi có ghi lạnh), nên không có ghi lạnh riêng thì batch bị bỏ gần như luôn rỗng (với ghi lạnh lẫn trong transaction thường: 0/300); (2) scan lạnh `["c", "d")` (1/8 lần đọc range); (3) transaction đọc cũ (client 0 và 1, 2 s đầu, 1/5 transaction): giữ tới tuổi `WINDOW` rồi đọc dày 1,5 s qua một flush; bản đúng nhận `TooOld` (`aborted_too_old` 1680/2000 seed tổng, ~0,8 mỗi seed), S4 trả giá trị engine tại `D'` khác snapshot tại `rv` (witness đối chiếu đọc của transaction chỉ đọc), S6 lộ khi flush rơi đúng khe 40 ms của một `get`. S6 thấp nhất (0,8%) vì cần đồng thời buggify bật, key không có entry RAM `<= rv` (không ghi trong `(D cũ, rv]`) mà ghi trong `(rv, D']`, và một flush rơi trong khe; `range` không lộ S6 vì kiểm điểm bền sau lượt đọc làm lại. Mỗi lỗi mạng/crash giết transaction đọc cũ (`Transaction` giữ lỗi đầu): ~40-50% transaction đọc tới được flush. Chi phí: `kv-random` còn ~405 transaction/seed (trước 588); độ phủ storage (2000 seed, trước -> sau): `st_engine_reads` 1284 -> 1983, `st_restart_d` 419 -> 385, `st_crash_in_commit` 256 -> 229, `st_corrupt_rebuild` 30 -> 23, `st_nospace_retry` 77 -> 72, `st_rtomb_deployed` 1965 -> 1921 seed (đều >= 1% của 2000 = 20; `st_corrupt_rebuild` sát ngưỡng nhất). Điều kiện xét lại: `st_corrupt_rebuild_seeds` < 20/2000 thì giảm `STALE_ONE_IN`/số client đọc cũ.
- **Cổng 3a-3 phần cluster, GitHub, commit `3b57311`, epoch 20, `--liveness-k 3`, pause và đĩa đầy dày bật mặc định cho `kv-*`.**
  Bản đúng (run 51150886096): `kv-random`, `kv-bank`, `kv-write-skew`, `kv-register` mỗi cái 10^5 seed (10 shard x 10^4), 0 fail.
  Mutant 10^4 seed (run 51150895164), số seed đỏ: S1 293, S2 1293, S3 63, S4 4083, S5 535, S6 78; K1 7562, K2 3180, K3 575,
  K4 8907, K5 3491, K6 9269, K7 7, K9 1498, K10 4362, C1 1160, noresolver 7494; D5 581, D6 94, D7 5778 (liveness), D8 4038,
  D9 1036 (panic), D10 68, D11 165, D12 4161, D13 173, D14 3578, D16 1225 (liveness). Độ phủ storage, số seed có bộ đếm > 0 trên
  10^5 (ngưỡng 1% = 1000):

  | Bộ đếm | kv-random | kv-bank | kv-write-skew | kv-register |
  |---|---|---|---|---|
  | `st_engine_reads` | 98838 | 25461 | 19624 | 98535 |
  | `st_restart_d` | 20309 | 19447 | 20392 | 20088 |
  | `st_crash_in_commit` | 11971 | 11742 | 12027 | 11846 |
  | `st_corrupt_rebuild` | 1282 | 2199 | 1280 | 1237 |
  | `st_nospace_retry` | 3405 | 26169 | 3469 | 3449 |
  | `st_rtomb_deployed` | 95920 | 0 | 0 | 0 |

  `st_rtomb_deployed` = 0 ở bank, write-skew, register là do cấu trúc (ba workload không phát `ClearRange`), không phải cửa sổ
  quá dài: range-tombstone được phủ bởi `kv-random` (96%) và mutant S5. Không đổi trade-off "cửa sổ = `WINDOW`".

Ghi chú:
- Cột p ước là cận dưới thô để biết cần chế độ workload nào **trước khi gài**; không phải số đo và không dùng làm tiêu chí đóng cổng.
- **Pause:** không gài mutant P1. Bằng chứng của fault là D12 (GRV không qua batch append) đo dưới pause (phase 01b). Đo 10^4 seed trên GitHub soak (`kv-d12`, sau sửa client `e3e1c87`): bật pause 1707/10^4 (17,07%, safety, 0 panic); `--disable-fault pause` 1647/10^4 (16,47%); nền không pause 1647/10^4. Chênh bật/tắt pause là phần pause thêm vào; bằng chứng pause = bug client đã sửa (mục "Sửa lỗi bản đúng M2a do pause" ngay dưới).
- **Bug cần fault mới có bug chứng minh:** LSE = E6; misdirected = E2, E3; đĩa đầy = E4, E7, S1. Phase 01 chỉ làm sim; bug chứng minh đóng ở cổng của phase 02.
- Bug engine tương tác với fault log/coordinator (nợ 1 và 3) không nằm trong catalog này; xem `plans/261222-m3a-engine-ben/plan.md`.

### Phase 03: xoá, range, overflow (E11..E13), đo local

Workload `btree-engine` thêm xoá (20% mỗi khoá của batch, cộng xoá cả khoảng ở 1/12 commit), `range` với `limit` (so `BTreeMap::range` + `take(limit)` của MỘT trạng thái trong `[acked_d, issued_d]`; 1/4 là scan dài cả vũ trụ giữ vé qua nhiều commit), value lớn ~1% đuôi dài tới `MAX_VALUE` (chuỗi 1..33 page) và oracle `Corrupt` theo page gồm page overflow. Số đo local, 1000 seed `0..1000`, `--liveness-k 3`, số seed đỏ: E1 62, E2 35, E3 180, E4 997, E5 59, E6 151, E7 45, E8 291, E9 427, E10 794, E11 795, E12 867, E13 795, E14 20. Bản đúng: 3000 seed sạch (`--liveness-k 3`), 300 seed `--faults off` sạch (1000 seed: `heal_max` 346 ms <= `HEAL_BASE` 350 ms).
- E9 tăng 17 -> 427/1000: scan dài giữ vé qua nhiều commit (buggify chèn 300 us giữa hai leaf) là đường lộ chính mới.
- E11, E13 bị bắt bởi mọi `range`/`scan` chạm ranh giới split/leaf (p đo ~0,8, ước ~10^-1). E12 p đo 0,87 so với ước ~10^-3 (lệch > 10x, không sửa vì ước là cận dưới thô). Triệu chứng đầu tiên thường là `Corrupt{page}` của getter/scan giữ vé root cũ (seed 0: `range: Corrupt{page 3}` không có sector hỏng trong sổ) nên không cần crash; cơ chế (chuỗi nhả ngay vào tập trống rồi bị cấp lại cho page cây của chính commit đó) là suy luận, chưa tách đo.
- Chi phí tầng E (local, `-j 1`, 300 seed, máy dùng chung nên nhiễu; chạy xen kẽ bản cũ và bản mới 4 lần): ms/seed median trước 34-40, sau 45-54 (trung vị của các median: 38 -> 46, +20%). polls/seed 19037 -> 19406 (+2%), sim/seed 3,23 s không đổi. Nguồn tốn là CPU của chuỗi overflow, không phải số poll: ~958 page cây ghi/seed, thêm ~64 page overflow ghi/seed (~12 value lớn/seed) và ~1283 page overflow ĐỌC/seed (scan dài, `get` và `range` đọc lại chuỗi mỗi lần vì page overflow không vào cache; `retire_chain` khi đè/xoá). Mỗi page đọc tốn crc32c vô hướng từng byte của `vanta-io` trên 4 KiB cộng một bản sao `to_vec` trong `check_header`. Bản tắt value lớn (đo tạm, không giữ) bằng bản cũ trong nhiễu, nên phần tăng nằm ở value lớn.
- Thời gian `open` theo số page sống (sim-time, không tính quiesce `ZOMBIE_MAX` 128 ms; test `open_time_grows_linearly_with_live_pages`, `crates/vanta-btree/tests/engine.rs`, chạy với `--nocapture`). Số page đọc ~ `live + file_pages` (mỗi page sống đọc một lần khi đi cây, header của mọi page trong file đọc một lần khi đặt sàn `seq`):

  | cấu hình | page sống | page trong file | sim-time `open` |
  |---|---|---|---|
  | 30 khoá | 5 | 8 | 1,7 ms |
  | 600 khoá | 83 | 88 | 13,7 ms |
  | 6000 khoá | 824 | 830 | 124 ms |
  | 200 khoá + 20 value 128 KiB | 691 | 694 | 104 ms |

  Tuyến tính ~0,15 ms (sim) mỗi page sống, chủ yếu là độ trễ đọc tuần tự (không có đọc song song trong `open`); chuỗi overflow tính như page cây. Ngoại suy: 1 GiB engine (~262k page) ~ 40 s sim-time cho `open`. Đây là dữ liệu cho trade-off "đi cây lúc `open`" (ADR-0018, plan.md): xét lại khi ngân sách phục hồi của storage ngắn hơn mức đó.
- Cổng 3a-2 (GitHub, lệnh ở `plans/261222-m3a-engine-ben/phase-03-cay-day-du.md`, mục "Lệnh cổng"), XANH ở `3e4dc49`:
  - Bản đúng 10^6 seed (`--liveness-k 3`, fault bật): pass=1000000, fail=0. Vòng trước (code `cbb1a8e`) có 1 fail, seed 463775 "scan: khoá 0 sai nội dung (D=2)": lỗi oracle, không phải engine. Sau khi `open` lùi D 2 -> 1, workload phát lại D=2 với nội dung khác rồi crash trước khi bền; `open` sau thấy lại lần phát cũ (meta cũ còn hợp lệ, page xé giữ sector cũ). Oracle giờ nhận mọi lần phát của một `D` chưa được báo bền (`4ba930f`); ADR-0018 E-5b ghi quy tắc (`3e4dc49`). Seed ghim thành test `reissued_d_may_come_back_as_first_issue`.
  - Mutant, seed đỏ / 10^4: E1 662, E2 337, E3 1817, E4 9961, E5 618, E6 1417, E7 372, E8 3039, E9 4090, E10 7987, E11 7774, E12 8450, E13 7776, E14 251. Cả 14 đỏ.
  - ms/seed `-j 1` trên GitHub (7 shard x 300 seed, mỗi shard một job): trước tối ưu median các shard 25,9..40,5, trung vị 36,0 ms (vượt trần 30 ms, điểm dừng 2). Profile: crc32c từng byte chiếm ~48% (inline trong `check_header`/`encode`). Đổi sang slicing-by-8 (`6238d32`, cùng giá trị, golden không đổi): 16,3..24,9, trung vị 21,9 ms. `kv-random` cùng run: 68..134 ms (nhiễu giữa runner ~2x). Cache page overflow đã thử: giảm 3,6% instruction, làm đổi digest, bỏ.
  - Ngân sách: E ở 10^7 seed x ~22 ms ~ 61 CPU-giờ.
  - Review phase 03 (8,5/10, không critical): test `delete_range_overflow_match_the_model` không bắt rò page overflow; siết theo đỉnh số page sống (`8695418`). Hai trade-off ghi vào ADR-0018 (`fffd1ce`).

- Kiểm đĩa thật (phase 05, không chặn cổng M3a), XANH ở `19b7110`, run `51108056347` (workflow `realdisk`, `scripts/realdisk.sh`, `crashtest-engine`):
  - Runner `ubuntu-24.04` kernel `7.0.0-1020-azure` có `dm-log-writes` và `replay-log` build được từ xfstests, nên chọn cách (a): ext4 trên `log-writes`, `kill -9`, replay log tới mọi mốc FUA, 10 prefix ngẫu nhiên và 20 điểm đảo thứ tự trong một epoch mỗi chu kỳ.
  - Bản đúng 100 chu kỳ, 9825 điểm kiểm: 0 `open` lỗi, 0 state lệch (oracle ghi trước commit trên đĩa khác, đối chiếu `D` và digest cả cây).
  - E5 bị bắt 4/4 shard, nhưng CHỈ ở điểm đảo thứ tự (`open` lỗi `Corrupt{page}`); 6564 prefix thuần (mọi prefix, 12 chu kỳ) không bắt được: ext4 đẩy page theo offset nên meta đi trước và `open` lùi về meta cũ. Prefix thuần là chưa đủ để chứng minh phép kiểm có răng.

### Sửa lỗi bản đúng M2a do pause làm lộ (phase 01b)

Bật `--with-pause`, `kv-d12` panic "client: phản hồi ngoài giao thức" ở seed 47, 53, 158 (3/300 seed đầu), ngoài các fail safety của D12. Không phải
do D12: nó là bug của bản đúng, lộ ở cặp (proxy kẹt commit) x (client bị pause).
Trace seed 47: client process 20 gọi `commit` ở 5,890 s (proxy đang kẹt, vì core không append được); `RPC_TIMEOUT` (120 ms) hết hạn ở 6,010 s lúc client
đang bị pause (6,001 s, dài 558 ms); proxy hết `COMMIT_WAIT` (240 ms) ở 6,130 s và trả reply bỏ đi `PxResp::Grv(0)` (xem `proxy::submit`) vào socket; client
resume ở 6,559 s, timer của `call` và reply cùng sẵn sàng, `select2` ưu tiên reply nên `call` trả `Ok(Grv(0))` cho một `Commit`, `client::commit` coi là
`Error::Unexpected` và harness panic. Giả định gãy: `begin` đã xử lý `Grv(0)` nhưng ghi chú ở đó nói "với `RPC_TIMEOUT < COMMIT_WAIT` reply này không tới được
một `call` còn sống", đúng chỉ khi client luôn được chạy đúng lúc timer hết hạn; pause phá điều đó. Thứ tự reply/timer lúc resume phụ thuộc seed
(~1/3).
Sửa (`crates/vanta-kv/src/client.rs`): `commit` coi `Ok(Grv(0))` là `Unknown` (commit có thể đã vào log), cùng nhánh với `RpcError::Unknown`. Test
`commit_reply_discarded_by_proxy_during_client_pause_is_unknown` (`crates/vanta-kv/tests/chain.rs`, 40 seed, bản đúng không `BugFlags`): trước sửa 14/40 seed `Unexpected`,
sau sửa 0/40. Sau sửa: `kv-d12` 300 seed `--with-pause` hết panic (53 safety); `kv-random`, `kv-bank`, `kv-write-skew`, `kv-register` 300 seed sạch (không thấy panic
này ở bản đúng trong 300 seed vì cần proxy kẹt >= `COMMIT_WAIT` trùng pause của client; test mức proxy tạo đúng điều kiện đó).

### Phase 04b: value tự mô tả, `corrupt_reached_client` (cổng 3a-3, phần 04b)
- Value của 4 `kv-*` mang `value || writer txn id (u64 BE) || crc32c(key || writer || value)`, bọc và mở ở một lớp (`KvTxn` trong
  `kv_harness.rs`); history, witness và logic workload chỉ thấy value gốc. Value không mở ra là `corrupt_reached_client`:
  transaction bị `Reset` (byte rác không vào history), seed đỏ là safety, đếm riêng trong stats.
- Vai trò: phát hiện sớm, có tên riêng, không cần mô hình (barrier, preload, seed không có `fin`). KHÔNG phải phép kiểm mà
  witness mù: thí nghiệm review cho thấy nếu byte rác vào history thì witness cũng bắt các seed `kv-e1` (đọc `get_range` sai).
- Mutant `kv-e1` = `kv-random` với storage trên `Engine<E1>` (bỏ kiểm crc page). Bit flip của sim chỉ xảy ra lúc crash máy và trang
  lá của `eng-storage` dùng 100-800 B / 4 KiB, nên với swarm thường E1 đỏ 4/10^5 (run 51166235724). Fixture `kv-e1` ép
  `bitflip_ppm = 10^6` và pad value ghi lạnh lên 300 B (312 B bọc, vẫn inline): GitHub run 51174766033, `3996c55`..`854f412`,
  epoch 20, `--liveness-k 3`: **396/10^5 đỏ** (shard 0: 30/10^4), mọi seed in ra đều `corrupt_reached_client`. Seed ghim 489.
- Cùng run: `kv-random`, `kv-bank`, `kv-write-skew`, `kv-register` mỗi cái 10^5 sạch, `corrupt_reached_client` = 0.
- Value dài hơn 12 B làm đổi lịch nên seed ghim đổi (không tăng `SEED_EPOCH`, luồng RNG không đổi): `kv-k2` 11 -> 9, `kv-k10`
  0 -> 1, `kv-s2` 17 -> 11, `kv-d16` 0 -> 16.

### Số đo cổng ra M3a (phase 06, `SEED_EPOCH` 20)
GitHub, commit `ad69b0b`, `--liveness-k 3`, fault M2a + fault đĩa M3a trên `eng-`, pause mặc định cho `kv-*`.
- Bản đúng: `btree-engine` **10^7 sạch** (run 51179856873, 23,3 job-h); `kv-random`, `kv-bank`, `kv-write-skew`, `kv-register` mỗi cái
  **10^6 sạch**, `corrupt_reached_client` = 0 (run 51179878952, 43 job-h).
- Catalog ở 10^4 mỗi mutant (run 51179907224), **43/43 đỏ**:
  - E1 662, E2 337, E3 1817, E4 9961, E5 618, E6 1417, E7 372, E8 3039, E9 4090, E10 7987, E11 7774, E12 8450, E13 7776, E14 251;
  - S1 296, S2 1300, S3 74, S4 4094, S5 536, S6 85, `kv-e1` 30;
  - K1 7547, K2 3127, K3 555, K4 8917, K5 3502, K6 9277, K7 5, K9 1489, K10 4345, C1 1199, noresolver 7505;
  - D5 597, D6 102, D7 5775 (liveness), D8 4060, D9 1032 (panic), D10 68, D11 162, D12 4169, D13 183, D14 3564, D16 1217 (liveness).
- Độ phủ storage (số seed / 10^6 có bộ đếm > 0):

  | Bộ đếm | random | bank | write-skew | register |
  |---|---|---|---|---|
  | `st_engine_reads` | 988444 | 255599 | 197504 | 986045 |
  | `st_restart_d` | 202655 | 189743 | 204637 | 201818 |
  | `st_crash_in_commit` | 121207 | 118256 | 121609 | 120757 |
  | `st_corrupt_rebuild` | 13036 | 25157 | 12501 | 12650 |
  | `st_nospace_retry` | 34504 | 274783 | 35197 | 34363 |
  | `st_rtomb_deployed` | 959482 | 0 | 0 | 0 |

  `st_rtomb_deployed` = 0 ở ba workload không phát `ClearRange` (cấu trúc).
- Determinism (run 51179930814): 7 workload khớp 10^4/10^4 process mới, 10^3/10^3 debug với release. Cross-arch xanh (run 51179824101).

## M3b phase 1a: đuôi log, chốt `RV`, trải lại log

Luật recovery đổi (ADR-0017, mục "Đổi 2026-12-24"): chốt `RV` = max `end` đọc được từ >= 2 log ở >= 2 AZ, bù đuôi cho log giữ lại,
trải lại log ra 3 AZ. Cờ `d6`, `d8`, `d9`, `d13`, `d19`, `d20`, `d22`, `d32`, `d33` trong `BugFlags`. `d21` (coordinator bỏ đọc lại)
thuộc phase 1b. `D23` bỏ trống.

| Bug | Lệch khỏi bản đúng | Lịch (`kv_sched.rs`) |
|---|---|---|
| D6 | (giữ nghĩa cũ) log giao storage cả phần `> KCV` | `LostTail`: proxy và storage bị cắt khỏi A, B; storage kéo từ X, batch đang bay chỉ tới X; proxy chết, máy X tắt |
| D8 | `RV` loại log đáng ngờ | `TornShort`: máy B tắt, log A xé đầu file (đáng ngờ, vẫn đủ đuôi), log X mất đuôi |
| D9 | `RV = min(end)` | `TailLoss`: proxy chết, một log mất 30 batch cuối |
| D13 | proxy ack khi 2/3 | `CutAck`: proxy bị cắt khỏi B; proxy chết, máy A tắt, X mất phần B không có |
| D19 | chốt `RV` từ log trả lời đầu tiên | `TailLoss` |
| D20 | log giữ lại không được chép bù | `TailLoss` |
| D22 | recovery kẹt tính theo bước, bỏ qua số batch đã chép (liveness) | `SlowCopy`: chôn một log, mạng worker chậm 22 ms, 48 MiB lịch sử |
| D32 | `Lock` trả `Seg::end()` thay mốc đọc được liền mạch (liveness) | `PrefixHole`: log X giữ một batch A, B không có, tiền tố của nó thủng |
| D33 | không trải lại log ra 3 AZ (liveness) | `Respread`: tắt một AZ tới khi gen mới mở, bật lại, chờ, chôn log ở AZ chỉ có một log |

Số đo local (`--liveness-k 3`, fault mặc định của swarm), mẫu nhỏ; số 10^4 lấy từ soak GitHub.

| Bug | Seed đỏ / chạy | Seed đỏ thấp nhất | Bắt bằng |
|---|---|---|---|
| D6 | 1/100 (không lịch: 0/1300) | 71 | đọc thấy giá trị recovery đã bỏ |
| D8 | 47/100 | 1 | mất commit đã ack |
| D9 | 49/100 | 1 | mất commit đã ack |
| D13 | 9/100 | 2 | mất commit đã ack |
| D19 | 20/100 | 3 | mất commit đã ack |
| D20 | 54/100 | 1 | liveness (client không commit được), không phải oracle chuỗi `prev` |
| D22 | 12/12 | 0 | liveness |
| D32 | 6/100 | 11 | liveness: recovery kẹt |
| D33 | 35/100 | 4 | liveness |

Đối chứng `kv-d{6,8,9,13,32,33}-ctl` 100/100 sạch, `kv-d22-ctl` 12/12 sạch.

Mutant cũ chạy lại, mẫu nhỏ: D5 23/300, D7 73/100 (liveness), D10 2/300, D11 10/300, D12 36/100, D14 61/100 (liveness), D16 23/300
(liveness). `kv-d8-rand` (D8 không lịch) 0/300. Bản đúng: `kv-random`, `kv-bank`, `kv-write-skew`, `kv-register`, `log-server` mỗi cái
300/300, `valid_stuck` = 0.

Ghi chú:
- D6 gần như tắt dưới fault ngẫu nhiên vì `RV = max` giữ mọi batch của log đã trả lời: phần storage thấy chỉ bị bỏ khi log giữ nó
  không được khoá. Cần lịch `LostTail`; p của lịch vẫn thấp (~1%).
- D22: donor thường cùng máy với master nên mỗi chunk chỉ còn một vòng mạng chậm; lịch sử nạp trước tăng từ 24 MiB lên 48 MiB để lần
  chép vẫn dài hơn `STALL_BASE << 2`. Phase cắt log phải giữ lịch sử này cho hai fixture D22.
- `log-server` bản đúng chạy không kèm `--liveness-k` (với k = 3 có seed chỉ quá ngân sách heal).
