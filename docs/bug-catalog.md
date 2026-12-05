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
| `register-b6` | B6 | primary không khử trùng lặp: retry hoặc request cũ bị trễ đuôi áp ghi lần hai sau khi ghi khác đã xong | safety | 2.96% | ~23 | ~101 | 27 |
| `register-b7` | B7 | primary trả OK cho ghi trước khi backup ACK: mất write đã ack khi primary chết hoặc bị cô lập | safety | 5.64% | ~12 | ~53 | 32 |
| `register-b8` | B8 | backup chỉ promote khi nhận `Reset`, không timeout; chết im lặng nên không ai promote | liveness | 30.49% | ~2 | ~10 | 0 |
| `register-b9` | B9 | node đã synced trả đọc từ trạng thái cục bộ, không qua fence: đọc giá trị chưa nhân bản rồi đọc lại giá trị cũ sau failover | safety | 0.15% | ~462 | ~2000 | 794 |
| `register-c2` | C2 | partition + crash + retry: sau `SUSPECT`=3 lần `connect` liên tiếp thất bại, primary chuyển sang chế độ "slim" vĩnh viễn: push mang bảng khử trùng lặp rỗng; sau failover backup có bảng rỗng nên retry áp lại ghi | safety | 0.010% (10^5) | ~6900 | ~30000 | 7186 |

C2 (cơ chế): bảng `last[]` (client -> op cuối đã áp) được sao chép theo mỗi push. Bug: khi primary thấy `SUSPECT` lần `connect` tới peer liên tiếp lỗi
(đặc trưng của partition; một lần rớt kết nối hay trễ đuôi chỉ làm lỗi 1 lần) thì đặt `slim`, từ đó push mang `last = [0; NC]`. Backup áp ghi nhưng
mất bảng khử trùng lặp. Primary crash, backup promote (pha `tick` kéo trạng thái từ peer qua `PULL`/`STATE`, node chưa `merged` thì không phục vụ),
client retry ghi chưa biết kết quả tới primary mới: bảng rỗng nên áp lần hai, xen sau ghi khác = không tuyến tính hoá được. Cần cả ba: không partition
thì không có chuỗi connect lỗi (slim không bật); không crash thì không failover (bảng rỗng không bao giờ được dùng); không retry thì không có ghi lặp.

`vsim repro --workload <tên> --seed <seed đầu>` cho cùng verdict và digest (đã kiểm cả năm). Bản đúng `register`: 10^4 sạch (CI), 10^5 sạch (gate, 1 lần, `pass=100000`, 12 điểm crash await).

Ablation (xem bảng chung ở mục "Ablation" cuối file): B6 chủ yếu do `latency_tail`/`conn_drop` (request cũ bị kẹt rồi áp lại), partition/crash chỉ phụ;
B7 do partition (bỏ partition 564 -> 28); B8 do mọi cái chết im lặng (machine crash, hoặc process crash khi không còn kết nối peer mở); B9 do mọi nguyên nhân failover.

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
| `durablelog-b2` | B2 | recovery bỏ `sync_dir` sau khi tạo segment: machine crash làm mất tên file, kéo theo cả record đã ack ở đó | safety | 14.70% | ~5 | ~20 | 22 |
| `durablelog-b3` | B3 | đọc record không kiểm CRC (chỉ kiểm magic/len): record xé hoặc lật bit bị đọc ra | safety | 2.07% | ~33 | ~145 | 54 |
| `durablelog-b4` | B4 | recovery bỏ bước làm bền vững dữ liệu đã đọc: process crash, đọc thấy đuôi pending, rồi machine crash hoặc sync lỗi cũ mất đuôi mà ta đã dựa vào | safety | 0.36% | ~193 | ~833 | 426 |
| `durablelog-b5` | B5 | `sync` lỗi thì thử lại: lần thử lại trả Ok mà không chốt gì (fsyncgate), append coi như bền rồi ack | safety | 26.45% | ~3 | ~11 | 5 |
| `durablelog-b10` | B10 | recovery bỏ record cuối nếu không có marker "tắt sạch"; marker do `Drop` ghi, mà kill không chạy hiệu ứng của `Drop` (quy tắc kill phase 02) nên sau mọi crash marker không có: mất record đã ack | safety | 45.41% | ~2 | ~7 | 3 |
| `durablelog-b11` | B11 | dùng lại segment cuối, ghi tiếp từ cuối phần hợp lệ: write mồ côi của incarnation cũ đáp lên đúng vùng đó và ghi đè record mới | safety | 0.69% | ~100 | ~435 | 316 |
| `durablelog-c1` | C1 | header xé của segment chưa phục vụ (crash giữa recovery, torn write) làm scan dừng mọi segment sau nó, kể cả segment đã ack | safety | 0.025% (10^5) | ~2800 | ~12000 | 4187 |

B1..B5, B10, B11 đo ở `--seeds 0..10000`, C1 ở `0..100000` (25 fail/10^5). Số đo lại sau khi sửa bản đúng và checker (bảng cũ: B1 3668, B2 1302, B3 206, B4 37, B5 2622, B10 4328, B11 69, C1 23): không bug nào đổi quá 2x, +0..+16%; B1/B2/B10 tăng nhờ checker không còn tắt kiểm ở seed có bit flip, B4/B11 không đổi trong sai số. `vsim repro --workload <tên> --seed <seed đầu>` cho cùng
verdict `safety` và digest (đã kiểm cả tám). C1 nằm trong cổng 10^5 nhưng median ~3000, ngoài mục tiêu median <= 10^3 của bug B: cần crash
đúng lúc recovery của lần restart + torn write trên header, hai điều kiện độc lập. Không đổi workload (không chèn crash cưỡng bức trong
recovery) để giữ nguyên bản đúng và các bug khác; nếu muốn C1 bắt nhanh hơn cần vòng tinh chỉnh swarm (crash dày hơn ngay sau restart).

Bản đúng `durablelog`:
- 10^4 seed sạch trong CI (`scripts/ci.sh`, ~0.9 ms/seed, `--min-fault-hits 100 --min-crash-sites 10`, đạt cả 15 loại fault, 10 điểm await có crash).
- 10^5 seed sạch (gate, 1 lần, sau sửa): pass=100000, `--min-fault-hits 1000` đạt: machine_crash 76012, subset_loss 6083, torn_write 1776, meta_lost 24642,
  sync_error 89647, bit_flip 4651, zombie_write 2828, process_crash 62824, latency_tail 558896, conn_drop 56529, partition_sym 30137,
  partition_asym 25300, heal 55437, partition_blocked 53597, silent_peer_death 58951; 10 điểm crash await.
- 10^6 seed soak (1 lần, sau sửa): pass=1000000, fail=0; wall 184 s ở `-j 8`, cpu 1087 s (~0.30 CPU-giờ), 5441 seed/s, median 0.93 ms/seed. Mọi
  loại fault chạm >= 17821 lần (torn_write thấp nhất), 10 điểm crash await. Trước khi sửa, cùng soak fail 7/10^6 (xem dưới).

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

Kết quả đo (một lần, `vsim run --workload <tên> --seeds 0..100000 -j 8`, release, `--cfg vanta_sim`, không sửa bug sau đó):

| Workload | Bắt | Tỉ lệ | Seed fail đầu | Loại | `repro` |
|---|---|---|---|---|---|
| `hidden-1` | 8 / 10^5 | 0.008% (median ~87000 seed, p95 ~375000) | 20295 | safety (8/8): "corrupt record (id ...) read out" | cùng verdict + digest (seed 20295) |
| `hidden-2` | 20305 / 10^5 | 20.3%: safety 2383 (2.38%), liveness 17922 (17.9%) | 6 (safety) | safety "not linearizable" + liveness "op(s) unfinished within T after heal" | cùng verdict + digest (seed 6) |

Kết luận: 2/2 bug bị bắt trong 10^5 seed (mục tiêu tham chiếu >= 50%: đạt), nhưng độ nhạy lệch xa dự đoán ở cả hai chiều.
- `hidden-1`: bắt đúng cơ chế dự kiến (8 byte `id` trong ~1.7 KiB, cần `BitFlip` trúng đúng chỗ; mọi seed fail đều có bit_flip), nhưng chỉ 8 seed/10^5.
  Bắt được nhờ kiểm toàn vẹn luôn bật dù seed có bitflip. Đây là mức p95 ~375000 seed: ngoài ngân sách 10^5 của gate, vào được chỉ nhờ may.
  Độ nhạy với bug "bit flip trúng một trường cụ thể" thấp theo bản chất (xác suất tích của hai sự kiện hiếm), không phải do sim thiếu fault.
- `hidden-2`: dự đoán "hiếm, cần 2-3 fault đúng thứ tự" sai. Seed 6 chỉ có `latency_tail` + `process_crash`, không partition: tail latency đẩy ACK qua
  `T_ACK` là đủ để mở lỗ ack trễ, crash primary làm lộ ra ghi đã ack mà backup chưa có. Mô hình tail latency dày (63 hit/seed ở seed 6) bắt
  bug kiểu "ack nhầm theo kết nối" rất dễ. 17.9% liveness là hệ quả thứ hai của cùng bug (suy luận, chưa trace): kết nối giữ lại tới peer chết im lặng không
  bao giờ lỗi (không RST) nên primary không connect lại sau khi peer restart, và mọi push sau đó timeout.
- Cả hai ghi nhận trên bản sao tại thời điểm viết; điểm crash của register nếu đổi ở `register.rs` không áp cho `hidden_register.rs`.
