# Brainstorm M3 — storage engine bền + phân phối dữ liệu

Ngày: 2026-12-22. Ngữ cảnh đã đọc: `docs/roadmap.md` (M2b, M3, M4), `why.md`, ADR-0008/0012/0013/0014/0017,
`docs/api-stubs/m3-btree-pager.md`, `docs/{disk-contract,fault-model,guardrails,bug-catalog}.md`,
`plans/261208-m2a-log-replicate-recovery/plan.md` (Trade-off và nợ, Kết quả exit gate), `crates/vanta-kv/src/storage.rs`,
`crates/vanta-kv/src/log/recover.rs`, `crates/vanta-rt/src/sim/`.

Quyết định đã chốt với người dùng (AskUserQuestion, 2026-12-22):
1. Tách M3 thành **3 phần** M3a / M3b / M3c, mỗi phần một cổng ra.
2. Engine theo mô hình **cửa sổ MVCC trong RAM + B+tree COW một version trên đĩa**. Snapshot chỉ đọc kéo dài lùi lại tới khi có người dùng thật. Cần ADR mới sửa một phần ADR-0008.
3. Cổng 10⁷ **phân tầng theo lớp**: 10⁷ seed cho workload engine-only, workload cluster giữ 10⁶.
4. Đo lại ms/seed của M1 và M2a trong cùng một job runner (kết quả ở mục 3).

---

## 1. Câu cổng 1: có tách M3 không

**Có, tách 3 phần.** Bản 2 phần được đề xuất (M3a gồm engine trên một replica và cắt log) có một hỏng hóc cụ thể:

> Cắt log chỉ an toàn khi mọi version bị cắt đã bền trên **≥ 2 replica ở hai AZ khác nhau**. Khi chỉ có một replica, log lại đã cắt qua version `v`, thì một bit flip, một LSE hay một misdirected write trên page chứa `v` làm mất commit đã ack, vì không còn bản nào khác để đọc. Như vậy "engine 1 replica + cắt log" vi phạm `why.md` §1 ngay trong mô hình lỗi M3.

Vì thế cắt log phải đi cùng team replica và cơ chế thay replica bằng fetch từ peer. Cơ chế này cũng chính là giao thức move shard cho trường hợp chỉ có một shard. Hệ quả là ranh giới tự nhiên rơi vào ba chỗ:

| Phần | Nội dung | Vì sao là một đơn vị |
|---|---|---|
| **M3a** | Engine bền thay `Store` RAM; log vẫn giữ toàn bộ lịch sử; page hỏng thì xoá file và dựng lại từ log version 0 | Rủi ro mất dữ liệu số một (ADR-0008) nằm gọn trong một process, kiểm được bằng workload engine-only. Không đổi giao thức phân tán nào |
| **M3b** | Team 3 replica (một shard, cả keyspace), storage báo `D`, cắt log theo `min D`, recovery chỉ chép phần đuôi, thay replica bằng fetch từ peer, scrub cục bộ | Đổi bất biến độ bền: log không còn chứa mọi thứ. Fetch từ peer là primitive dùng chung cho thay replica, sửa replica hỏng, và move |
| **M3c** | Nhiều shard, bản đồ shard, split/move, DD đặt team theo AZ, workload move dưới fault | Chính sách phân phối. Dùng lại primitive của M3b |

**Hỏng hóc nếu không tách gì cả:** một cổng cuối sau 20–30 tuần. Bug engine (torn page, lost write) và bug phân phối (move sai version) lộ ra cùng lúc trong seed cluster 13+ process, nên triage một seed đỏ phải phân biệt page hỏng với giao thức sai. M2a đã cho thấy mỗi vòng sửa ở N tốn khoảng 170 CPU-h. Ngoài ra, M4 không có nền nào ổn định để bắt đầu trong suốt thời gian đó.

**Câu hỏi mở về thứ tự:** M4 chạy đúng trên một shard. Sau M3b dữ liệu đã bền và log đã được cắt, nên có thể làm M4 trước M3c. Lợi ích là M3c có thể dùng mã hoá key của M4 để split đúng ranh giới tenant (ADR-0014 T1). Chưa chốt; người dùng quyết khi đóng M3b.

## 2. Câu cổng 2: engine tối thiểu mà M4 cần

| Tính năng | Quyết định | Lý do |
|---|---|---|
| COW + hai meta page luân phiên + checksum từng page | **Có ngay (M3a)** | Không có WAL. Ghi tại chỗ thì một page bị xé ở 512B mất luôn nội dung cũ, và log từ `D` không dựng lại được. COW là cách duy nhất để commit nguyên tử |
| Page tự nhận dạng (`page_no`, `write_gen` trong vùng checksum) + con trỏ cha mang `write_gen` của con | **Có ngay** | Checksum thường không bắt được misdirected write: page rơi sai chỗ vẫn có checksum đúng. `page_no` bắt chỗ bị ghi đè nhầm; `write_gen` ở cha bắt lost write (chỗ đáng lẽ được ghi vẫn giữ page cũ hợp lệ) |
| Overflow page cho value lớn, hoặc trần kích thước key/value ở API | **Có ngay** (plan chọn một trong hai) | Workload lịch sử dài của M2a dùng value 128 KiB. Value lớn hơn page 4K buộc phải có một trong hai |
| MVCC trên đĩa, GC version | **Không** (chốt) | Cửa sổ `(D, applied]` nằm trong RAM, dùng lại `Store` hiện có; đĩa giữ trạng thái tại `D ≤ applied − WINDOW`. Giống storage server của FDB |
| Snapshot chỉ đọc kéo dài | **Lùi** (chốt) | Không có người dùng: backfill F1 ở M4 chạy theo khúc bằng transaction mới; backup ở M5 làm theo kiểu FDB (range snapshot ở nhiều version + log). Fetch của move đọc theo khúc, khúc nào gặp `too_old` thì đọc lại ở version mới hơn, phần đệm mutation phủ khoảng hở |
| Prefix compression | **Lùi** | Chỉ tối ưu chỗ chứa. Trước 1.0 chưa có dữ liệu triển khai, nên đổi format page sau này chỉ tốn một lần tăng `FORMAT_EPOCH` và sinh lại fixture. Xét lại khi đo được page fill thấp vì tiền tố tenant (M4) |
| Scrub | **Lùi sang M3b** (scrub cục bộ); so chéo replica lùi M5 | Ở M3a log vẫn giữ mọi thứ, page hỏng thì dựng lại từ log. Scrub chỉ bảo vệ dữ liệu từ khi log được cắt |
| Danh sách trang trống bền | **Không**: tính lại bằng cách đi cây lúc `open` | Không có format free-list, nên không có bug free-list hỏng; lần đi cây lúc boot cũng là một lần scrub. Trade-off: thời gian restart O(số page) |

**Durable point:** `D` = version ghi trong meta page hợp lệ mới nhất. Commit đĩa = (1) chờ mọi page COW hoàn tất (cần `join_all` N ngôi, stub M3 đã ghi), (2) `sync`, (3) ghi meta có `D` mới, (4) `sync`. Page bị cây cũ bỏ chỉ được dùng lại sau bước (4). Storage restart thì mở engine tại `D` rồi kéo log từ `D`. **Log được phép cắt `≤ v` khi mọi bên đọc đã đăng ký báo `D ≥ v`** (ADR-0014 L1). Từ M3b, mỗi team có 3 replica ở 3 AZ, nên điều kiện này kéo theo việc mỗi version đã cắt nằm bền trên ≥ 2 AZ.

## 3. Câu cổng 3: cổng 10⁷ seed và CPU-h

**Số đo cùng phiên runner** (job GitHub `ubuntu-24.04`, xen kẽ 7 vòng × 300 seed, `-j 1 --liveness-k 3`, CPU = user+sys, trung vị; M1 = `6d757fa`, M2a = `main`): xem bảng dưới (run [50856590013](https://github.com/slvtr459828/vanta/actions/runs/50856590013)).

Runner: AMD EPYC 9V45, 4 vCPU.

| Workload | M1 ms/seed (min–max) | M2a ms/seed (min–max) | M2a/M1 |
|---|---|---|---|
| kv-random | 27,6 (26,9–28,1) | 72,0 (70,9–72,4) | ×2,61 |
| kv-bank | 38,7 (37,9–39,8) | 81,7 (80,1–82,2) | ×2,11 |

Đọc số đo:
- **Độ lệch giữa 7 vòng < 3%**, nên so sánh M1/M2a trong cùng job là tin được.
- **Số tuyệt đối thấp hơn khoảng 2× so với ms/seed ghi ở cổng 10⁶ M2a** (kv-random 165,6, kv-bank 179,8). Lý do khả dĩ: cổng chạy `-j 4` trên 4 vCPU (tranh cache và băng thông nhớ), dải seed khác, và CPU runner khác giữa các job. Chưa tách được lý do nào là chính. **Ước ngân sách vẫn lấy số của cổng 10⁶**, vì đó là số đã thật sự tính tiền (1.039 CPU-h); số `-j 1` chỉ dùng cho tỉ lệ.
- **M2a đắt hơn M1 2,1–2,6×**, cao hơn mức 1,73× mà spike M2a dự báo. Nghĩa là hệ số "×1,5–2 cho storage trên `Disk` + team 3 replica" dưới đây có thể thấp. Vì thế phase 3a-3 phải đo tỉ lệ M3a/M2a trong cùng job theo đúng cách này trước khi chạy vòng N nào, và sửa lại bảng dưới nếu tỉ lệ vượt 2.
- Kể cả lấy số `-j 1` lạc quan (≈ 80 ms × 1,5–2 = 120–160 ms), 10⁷ × 4 workload vẫn tốn ≈ 1.900–2.500 CPU-h **mỗi vòng**, gấp 2 lần cả M2a. Kết luận "10⁷ cluster không khả thi" không phụ thuộc vào việc tin số nào.

Công thức như plan M2a: `CPU-h = seed × workload × vòng × ms/seed × 1,4 / 3,6×10⁶`.

**10⁷ seed cluster là không khả thi.** Lấy ms/seed M2a đo ở cổng 10⁶ (145–180), nhân 1,5–2× cho storage trên `Disk` và team 3 replica, được khoảng 250–330 ms. Khi đó 10⁷ × 4 workload ≈ 3.900–5.100 CPU-h **mỗi vòng**. M2a cần trung bình 2,3 vòng N cho mỗi cổng đóng, nên tổng là 9.000–12.000 CPU-h, tức 9–12 lần cả M2a (1.039). Tính theo wall: free tier public có 20 job × 4 vCPU, mỗi vòng mất khoảng 2–3 ngày.

**Cổng mới, phân tầng theo lớp nơi fault tác động:**

| Tầng | Workload | Seed | Fault | ms/seed ước | CPU-h mỗi vòng |
|---|---|---|---|---|---|
| E (engine) | `btree-engine`: 1 process, chuỗi batch ngẫu nhiên, crash máy ở điểm ngẫu nhiên, `open` lại, so với mô hình + sổ fault | **10⁷** | torn, bit flip, misdirected, `sync` lỗi, LSE, đĩa đầy, zombie write | 5–20 (đo ở phase 3a-2) | 19–78 |
| S (storage + log) | `storage-log`: 1 team, crash/restart, cắt log, fetch (từ M3b) | 10⁶ | như E + crash process/máy | ước 40–80 | 16–31 |
| C (cluster) | 4 workload `kv-*` (+ move chaos ở M3c) | 10⁶ | mọi fault M2a + đĩa M3 trên storage | 215 (M3a) … 330 (M3c) | 335–515 |

Lý do giữ được sức bắt lỗi: torn write, bit flip, misdirected write và lỗi fsync chỉ tác động lên code đọc/ghi đĩa của engine. Tầng E chạy đúng code đó với mật độ fault cao hơn nhiều so với trong seed cluster: mỗi seed có hàng chục lần crash-`open`, trong khi một seed cluster có vài lần crash storage. Bug cần tương tác (storage × recovery × move) có xác suất ~10⁻⁵–10⁻⁶ và được tầng C ở 10⁶ phủ, như M2a.

Luật vòng chạy (bài học M2a vượt bảng 5%): **vòng sửa chạy 10⁵, chỉ vòng đóng cổng chạy N**. Ước cả M3: M3a ≈ 780, M3b ≈ 750, M3c ≈ 930, **tổng ≈ 2.450 CPU-h** (đề xuất trần 3.000). Chạy cluster 10⁷ thẳng thì tốn ≈ 11.700.

Phương án cổng đã loại:
- **Seed có trọng số:** khó lập luận về độ phủ, lệch so với số đo của M1/M2a, và swarm đã tự ngẫu nhiên tham số fault.
- **Giảm workload mỗi seed:** đòn bẩy yếu. Số đo M2a cho thấy giảm một nửa số txn chỉ bớt 21–25% CPU, vì phần nền cố định là 40–50 ms/seed.

## 4. Engine

- **Crate mới `vanta-btree`** (lớp 2, khai báo trên `vanta-kv`). Đủ hai người dùng thật theo K1: storage server (`vanta-kv`), workload `btree-engine` (`vanta-workload`), và binary kiểm đĩa thật (`vanta-sim-run`). Engine không biết khái niệm version: nó lưu `key → value` cộng một số `u64` mờ trong meta, storage dùng số đó làm `D`. Ranh giới này giữ engine ngoài ngữ nghĩa MVCC.
- **Page** 4096 B (hằng số Vanta, A2). Header gồm magic, kind, `FORMAT_EPOCH`, `page_no`, `write_gen`, crc32c phủ cả page. Cell nằm trong page có slot, key và value inline, phần dư sang overflow. Mã hoá tường minh, little-endian (A1). Có golden fixture cho page và meta (D2).
- **Đọc:** checksum sai, `page_no` lệch, `write_gen` lệch với cha, hoặc `read` trả EIO, đều cho `Err(Corrupt(page))`. Không đoán, không retry trên cùng page.
- **Storage server:** `Store` RAM hiện có giữ cửa sổ `(D, applied]`. Đọc tại `rv` = lấy RAM tại `rv`, phủ lên engine tại `D`; `rv < D` thì trả `too_old`. Chu kỳ flush đưa `D` lên `applied − WINDOW`. Ở M3a, gặp `Corrupt` thì storage xoá file engine và kéo log lại từ 0 (log còn đủ lịch sử).
- **Page cache** có trần nhỏ trong sim (buggify về vài page) để ép các đường đọc từ đĩa.
- `join_all`: thêm primitive N ngôi vào executor, hoặc dùng `spawn` cộng đếm. Quyết ở phase 3a-1.

## 5. Cắt log và đọc xuyên thế hệ (M3b, sửa ADR-0017)

- **Đăng ký bên đọc:** mỗi storage gửi `D` kèm `pull`. Log giữ `min D` của các bên đọc đã đăng ký. Bên đọc chỉ bị huỷ đăng ký qua thay đổi bản đồ: DD đã commit việc thay replica đó. Không có hết hạn theo thời gian, vì hết hạn theo đồng hồ hỏng khi bị pause.
- **Xoay file trong một gen:** segment `(gen, seq)` đóng khi đạt kích thước S. Cắt = xoá cả file có version cuối `≤ min D`. R1 "không bao giờ cắt hay ghi lại tại chỗ" vẫn đứng.
- **Recovery R3 bước 4:** log thay thế chỉ nhận `(min D, RV]` thay vì `≤ RV`. Thời gian chép không còn phụ thuộc độ dài lịch sử, chỉ phụ thuộc độ trễ của replica chậm nhất. Độ trễ đó có trần, vì DD thay replica nào trễ quá `T_lag`. Cổng thời gian phục hồi đo bằng workload có lịch sử ≫ 64 MiB.
- **Đọc xuyên thế hệ: loại.** Nó có giá trị khi chép đắt. Sau khi cắt, phần chép chỉ còn vài giây dữ liệu, nên thêm đường đọc nhiều thế hệ (phần phức tạp nhất của log FDB) không mua được gì. Xét lại khi đo được chép đuôi chiếm > 50% ngân sách thời gian phục hồi.

## 6. Phân phối dữ liệu (M3b primitive, M3c chính sách)

- **Bản đồ shard nằm trong key hệ thống** (tiền tố riêng theo T1) và đổi bằng transaction thường. Thay đổi bản đồ vì thế có thứ tự với mọi commit khác, tức strict serializable mà không cần giao thức mới.
  - Loại *CoreState / coordinator*: `MAX_VALUE` chỉ 2.008 B, và mỗi lần đổi phải ghi register nằm ngoài thứ tự version.
  - Loại *RAM của master*: mất khi recovery và không có thứ tự so với commit.
- **Mọi storage kéo toàn bộ log và tự lọc theo range mình giữ; không tag mutation theo team.** Storage học thay đổi bản đồ bằng cách thấy mutation hệ thống trong log, theo đúng thứ tự version, nên biết chính xác từ version nào mình nhận hay mất một range. Proxy không cần bản đồ. Client cache bản đồ, storage trả `WrongShard` khi không giữ range tại `rv`. Trade-off: băng thông đọc log nhân theo số storage (mục 9).
- **DD là một task trong process master.** Recovery giết nó; master mới đọc bản đồ và chạy tiếp. Loại vai trò riêng vì chưa có người dùng thứ hai.
- **Move (cũng dùng để thay và sửa replica):** (1) commit `v1`: range chuyển trạng thái `moving{src, dest}`. (2) Dest thấy `v1` trong log thì bắt đầu đệm mutation của range từ `v1`, rồi fetch snapshot theo khúc từ một replica src ở version `vf ≥ v1` (khúc nào `too_old` thì fetch lại ở version mới hơn), áp phần đệm có version `> vf`, flush cho tới khi `D` phủ hết, rồi báo sẵn sàng. (3) Commit `v2`: `team = dest`. Đọc tại `rv < v2` do src phục vụ, tại `rv ≥ v2` do dest. Src chỉ dọn range sau `v2 + WINDOW`. DD chết giữa chừng thì đọc trạng thái `moving` rồi làm tiếp hoặc huỷ bằng một transaction. Hai transaction của DD xung đột nhau qua resolver như mọi transaction khác.
- **Split** chỉ đổi metadata (hai range, cùng team). Dữ liệu di chuyển do move đảm nhận.
- **Team** gồm 3 replica ở 3 AZ khác nhau. Không đủ AZ thì đặt như R3 bước 4: vẫn 3 bản, chỉ availability giảm.
- **Sửa replica hỏng:** đọc gặp `Corrupt` thì client thử replica khác; storage báo DD; DD move range đó sang một replica mới (fetch lại). Không có đường sửa riêng theo từng page.
- **Split theo tải: lùi.** Chính sách dùng cùng primitive với split theo kích thước, nhưng sim không có số đo tải thật để chỉnh. Làm khi benchmark chỉ ra range nóng.

## 7. Fault mới

Mọi thay đổi ở sim gom vào **một phase (3a-0) và tăng `SEED_EPOCH` một lần**. Trường mới thêm ở cuối `FaultConfig`, nhóm swarm thêm ở cuối, nên tắt fault thì digest giữ nguyên từng byte. Mỗi fault có một bug chứng minh, viết ở phase có người dùng đầu tiên.

| Fault | Ngữ nghĩa sim | Đụng | Bug chứng minh (dự kiến) |
|---|---|---|---|
| Misdirected write | Write đáp xuống một offset lệch, căn theo sector trong cùng file. Chỗ đích giữ dữ liệu cũ, chỗ nạn nhân bị đè. **Chỉ áp lên file engine** (cờ theo loại file) | `sim/disk.rs`, `store.rs` | Engine bỏ `page_no` khỏi vùng checksum; engine bỏ kiểm `write_gen` ở con trỏ cha (lost write trả dữ liệu cũ) |
| Latent sector error | Sector bền bị đánh dấu hỏng (lúc crash, hoặc theo lịch khi máy đang chạy); `read` chạm sector đó trả EIO tới khi ghi lại. `disk-contract` thêm lỗi `read` | `disk.rs`, hợp đồng | Engine coi EIO là page rỗng; scrub (M3b, bug kết hợp): LSE ở page ít đọc + mất AZ của replica khác |
| Đĩa đầy | Dung lượng theo machine; `write_at`/`set_len` vượt trần trả ENOSPC đồng bộ (ENOSPC trễ ở ext4 vẫn đi qua `sync` lỗi = lỗi chết) | `store.rs` | Engine giải phóng page cũ trước khi meta bền để lấy chỗ; log/engine coi write ENOSPC một phần là thành công |
| Băng thông giới hạn | Trễ theo byte cho link và đĩa (thay `THROUGHPUT` riêng của log server). Mặc định tắt | `net.rs`, `disk.rs` | Fetch/chép có timeout cố định, không tính theo byte, nên không bao giờ xong khi chunk lớn (liveness) |
| Pause (dời từ M2a) | Theo spec đã chốt ở `fault-model.md` | **executor** (loại task khỏi hàng đợi, timer dồn), **digest** (`FaultKind` mới) | Mutant "GRV theo lease" (phương án đã loại ở ADR-0017): proxy trả GRV từ cache khi lease còn hạn, bị pause giữa lúc kiểm lease và lúc trả lời. Đo lại D12 dưới pause |

**Rủi ro red-team (lý do misdirected write chỉ áp cho engine):** một lost write ở **đuôi** segment log để lại vùng toàn số 0 tại offset đáng lẽ được ghi. `recover()` coi đó là kết thúc sạch, không nghi ngờ, nên `end` ngắn đi. Khi đó `RV = min(end)` có thể bỏ một commit đã ack 3/3. Slot của coordinator cũng có lỗ hổng cùng loại (mất một lần ghi `promised`). Hướng phòng thủ cần phân tích: kiểm `RV ≥ max KCV thấy được trên mọi log đã trả lời`; dùng `RV = max(end)` khi ≥ 2 log trả lời; hoặc đọc lại sau `sync`. Ghi ở mục Nợ.

## 8. Kiểm trên đĩa thật

- **Đối tượng:** engine trên backend real (io_uring, O_DIRECT, ext4), dùng binary engine-only trong `vanta-sim-run` (crate miễn trừ). Không cần launcher cụm thật.
- **Cách ưu tiên: dm-log-writes.** Engine ghi lên ext4 trên `log-writes` (loop device). Replay tới từng mốc FLUSH/FUA, mount, chạy `open` của engine, rồi so với oracle (log thao tác do binary ghi ra file riêng). Cách này phủ phần sim không mô hình được: metadata ext4, kích thước file, O_DIRECT. Thứ tự hoàn tất bất kỳ giữa hai flush đã do sim phủ.
- **Chạy trên GitHub Actions: chưa biết.** Runner có `sudo`, nhưng chưa rõ kernel `linux-azure` có `dm_log_writes` không (tra cứu không ra). Phase 3a-3 mở đầu bằng **spike một job**: `modprobe dm-log-writes`, `dm-flakey`, `losetup`, kiểm `/dev/kvm`. Phương án dự phòng: (b) dm-flakey `drop_writes` rồi remount; (c) VM qemu/KVM bị kill (cắt điện VM). Theo nếp, không chạy ở local.

## 9. Checker và oracle

- **Tầng E:** mô hình `BTreeMap` cùng **sổ fault** do sim ghi (file, sector, loại). Read trả `Ok(v)` thì `v` phải khớp mô hình tại `D`. `Err(Corrupt(p))` chỉ hợp lệ khi sổ có fault chạm sector của `p`, hoặc `p` là đích của lost write. Chạy với fault tắt thì không được có `Corrupt` nào. Sau `open`, `D` phải ≥ `D` của lần commit đã trả `Ok` cuối cùng.
- **Tầng C, "không page hỏng nào lọt tới client":** value của workload tự mô tả, gồm `(key, txn id người ghi, crc)`. Client kiểm mọi value nhận được; sai thì là vi phạm `corrupt_reached_client`, đếm riêng với vi phạm serializable. Dữ liệu cũ do lost write để witness bắt (đọc tại `rv` thiếu commit). `Corrupt` trả về client thì client phải thử replica khác, đo bằng liveness.
- **Workload mới:** `btree-engine` (E), `storage-log` (S, từ M3b), núm swarm "DD chaos" trong 4 workload `kv-*` (move/split ngẫu nhiên dày ở M3c). Dùng `kv-bank` để kiểm bảo toàn tổng qua transaction xuyên shard trong lúc move. Snapshot dài không có workload, vì đã lùi.
- **Benchmark cho M2b:** M3c thêm đếm CPU theo process trong executor sim, cùng workload `kv-throughput` không fault, nhiều shard. Báo phần CPU của proxy và resolver trên mỗi txn. Đây là tín hiệu kích M2b; xác nhận trên phần cứng thật ở M5 (chưa có launcher cụm thật).

## 10. Ngân sách

- **Trần dòng:** `vanta-kv` đang 8.636/10.000. Engine (≈ 3–4,5 nghìn dòng) sang `vanta-btree`. Storage server, log truncation, fetch và DD cộng ≈ 2,5–4 nghìn dòng, nên `vanta-kv` vượt trần ở khoảng M3b. Đề xuất nâng trần khi chạm (như M2a), không tách `vanta-storage`, vì nó chỉ có một người dùng. `vanta-workload` đang 11.472/12.000 và M3a đã chạm (workload engine + oracle): đề xuất nâng lên 16.000 ngay ở 3a-1 (K1 cấm tách crate theo số dòng).
- **RAM mỗi seed:** ảnh đĩa sim của engine nhỏ trong 10 s giả lập; cửa sổ RAM 5 s. Ước 15–30 MiB/seed cluster, < 5 MiB/seed engine. Lịch sử dài chỉ dùng ở cổng thời gian.
- **`FORMAT_EPOCH`:** tăng **một lần mỗi phần**: 3 ở M3a (format page/meta mới, header page mang epoch), 4 ở M3b (`pull` mang `D`, fetch, `WrongShard`, huỷ đăng ký). Chưa có dữ liệu triển khai nên không cần chuyển đổi format, chỉ sinh lại fixture. Không "mở lại" epoch 2.

## 11. Các phương án đã cân nhắc và lý do loại

| Phương án | Lý do loại |
|---|---|
| Tách 2 phần (engine 1 replica + cắt log) | Mất commit đã ack khi page hỏng sau khi đã cắt log (mục 1) |
| Không tách | Triage trộn bug engine và bug phân phối; M4 không có nền ổn định |
| MVCC trên đĩa `(key, version)` + GC | Thêm format, GC và một lớp bug cho tính năng chưa có người dùng |
| Snapshot bằng root COW cũ | `D_i` khác nhau giữa các replica, nên snapshot xuyên shard không nhất quán nếu không thêm giao thức |
| Ghi tại chỗ + redo từ log | Page bị xé mất nội dung cũ mà log từ `D` không dựng lại được |
| Free-list bền | Thêm format và bug free-list hỏng; đi cây lúc `open` đủ dùng |
| Đọc xuyên thế hệ (FDB) | Sau khi cắt, phần chép chỉ còn phần đuôi nhỏ |
| Hết hạn bên đọc theo thời gian | Hỏng dưới pause; huỷ qua thay đổi bản đồ thì có thứ tự |
| Bản đồ shard trong CoreState / RAM của master | Trần 2.008 B, ngoài thứ tự version / mất khi recovery |
| Tag mutation theo team ở proxy (FDB) | Proxy phải giữ bản đồ và đổi nó theo thứ tự commit, và recovery phải dựng lại bản đồ. Kéo toàn bộ log loại bỏ cả hai |
| DD là vai trò riêng | Thêm một vai trò và một lần tuyển, chưa có người dùng thứ hai |
| Split theo tải ở M3 | Không có số đo tải thật để chỉnh chính sách |
| Misdirected write trên mọi file ngay | Mở ra đường mất commit ở log/coordinator chưa có phòng thủ (mục 7); cần phân tích riêng |
| Cổng cluster 10⁷, seed có trọng số, giảm workload | Mục 3 |
| Crate `vanta-storage` | Một người dùng (K1) |

## 12. Trade-off

| Quyết định | Cái giá | Xét lại khi |
|---|---|---|
| Cửa sổ MVCC trong RAM, đĩa một version, không snapshot dài | Không có đọc ở `rv < D`; mỗi storage giữ 5 s mutation trong RAM | Có người dùng thật của snapshot dài, hoặc RAM của cửa sổ đo được là nút thắt |
| Mọi storage kéo toàn bộ log | Băng thông đọc log × số storage | Đo được băng thông log là nút thắt ở benchmark M3c |
| Tính lại trang trống bằng cách đi cây lúc `open` | Restart O(số page) | Thời gian restart đo được vượt ngân sách phục hồi |
| Recovery vẫn chép (phần đuôi) | Thời gian chép theo độ trễ của replica chậm nhất, có trần nhờ `T_lag` | Chép đuôi > 50% ngân sách thời gian phục hồi |
| Cổng phân tầng: cluster 10⁶, engine 10⁷ | Bug tương tác với xác suất ~10⁻⁷ ở tầng cluster có thể lọt | Một bug cluster lọt ra mà có p trong khoảng 10⁻⁶–10⁻⁷ |
| Prefix compression, split theo tải, so chéo replica lùi | Đĩa lớn hơn, không cân bằng range nóng, lỗi logic lệch replica chỉ lộ khi đọc | Page fill thấp (M4); benchmark chỉ ra range nóng; M5 |
| DD trong master | Recovery ngắt move đang chạy | Move bị ngắt quá thường làm cân bằng không hội tụ |

## 13. Nợ

1. **Misdirected write chỉ tiêm vào file engine.** Kịch bản lỗi: controller đánh rơi lần ghi bản ghi đuôi của segment log đã `sync` và ack. `recover()` thấy vùng số 0 nên coi là kết thúc sạch, và `RV = min(end)` bỏ commit đã ack. Coordinator có kịch bản tương tự với `promised`. Điều kiện xoá: ADR phòng thủ cho log và coordinator (kiểm `RV ≥ max KCV`, hoặc `RV = max(end)` khi ≥ 2 log trả lời, hoặc đọc lại sau `sync`), bật fault cho mọi file, và có bug chứng minh. Đặt mục tiêu ở M3b. Phạm vi: cờ theo loại file trong sim cộng một dòng ở `fault-model.md` và ADR-0012. Không lan sang API hay data model.

Không có nợ nào khác trong đề xuất này. Mọi thứ lùi ở mục 2 và 12 đều là trade-off: hệ thống vẫn đúng, chỉ hẹp hơn.

## 14. ADR mới cần viết

| ADR | Nội dung | Thay/sửa |
|---|---|---|
| 0018 Engine: format page, COW, durable point | Page 4K, header tự nhận dạng, con trỏ cha mang `write_gen`, meta luân phiên, `D`, đi cây lúc `open`, overflow/trần value; cửa sổ MVCC trong RAM, đĩa một version, snapshot dài lùi | Sửa một phần ADR-0008 (MVCC lưu bền, snapshot) |
| 0019 Cắt log và đăng ký bên đọc | `D` qua `pull`, xoay file trong gen, cắt theo `min D`, huỷ đăng ký qua thay đổi bản đồ, recovery chép `(min D, RV]`, loại đọc xuyên thế hệ | Sửa ADR-0017 R3 bước 4, mục "xét lại khi M3"; bổ sung ADR-0014 L1 (huỷ đăng ký) |
| 0020 Bản đồ shard, team, move | Bản đồ trong key hệ thống, storage kéo toàn bộ log, DD trong master, giao thức move `v1/v2`, split chỉ đổi metadata, sửa replica = move | Mới |
| Sửa ADR-0012 | Misdirected write (phạm vi), LSE, đĩa đầy vào mô hình; phần còn ngoài mô hình | Sửa mục "Ngoài mô hình" |

Pause không cần ADR: spec đã có ở `fault-model.md`.

## 15. Phase sơ bộ và cổng ra

**M3a — engine bền (ước 9–12 tuần)**

| Phase | Nội dung | Cổng ra |
|---|---|---|
| 3a-0 | Hạ tầng sim: LSE, misdirected (cờ theo file), đĩa đầy, băng thông, pause; `SEED_EPOCH` tăng một lần; `join_all`; cập nhật `disk-contract`/`fault-model`. Bug pause (GRV lease) trên cụm M2a; đo D12 dưới pause | Test semantics cả hai backend; tắt fault thì digest không đổi; bug lease bị bắt ≤ 10⁴; 4 `kv-*` 10⁵ sạch khi bật pause |
| 3a-1 | `vanta-btree`: page, meta, pager COW, golden fixture page; workload `btree-engine` + sổ fault (chỉ put/get, chưa split page) | Catalog E bắt ≤ 10⁴ mỗi bug: thiếu checksum, thiếu `page_no`, thiếu `write_gen` cha, dùng lại page trước meta bền, meta trước barrier dữ liệu, EIO coi là rỗng, ENOSPC một phần coi là xong, retry `sync` lỗi; 10⁵ sạch |
| 3a-2 | Cây đầy đủ: split/merge page, range scan, overflow; đo ms/seed tầng E | 10⁶ sạch; ms/seed tầng E đo được thì chốt ngân sách 10⁷ (dừng và báo nếu > 30 ms) |
| 3a-3 | Storage server trên engine (cửa sổ RAM, flush `D`, restart từ `D`, `Corrupt` thì dựng lại từ log 0). Spike dm-log-writes trên GitHub, rồi kiểm đĩa thật | 4 `kv-*` 10⁵ sạch với fault đĩa trên storage; replay đĩa thật đạt mọi mốc flush; đo ms/seed M3a so với M2a trong cùng job (như mục 3), vượt ×2 thì tính lại ngân sách trước vòng N |
| Cổng M3a | | **E 10⁷ sạch** (torn, bit flip, misdirected, `sync` lỗi, LSE, đĩa đầy); **4 `kv-*` 10⁶ sạch**, `corrupt_reached_client` = 0; kiểm đĩa thật đạt; `FORMAT_EPOCH` 3 + fixture; determinism (process mới, debug/release, aarch64); catalog M1/M2a vẫn bắt |

**M3b — team 3 replica, cắt log (ước 7–9 tuần)**

| Phase | Nội dung | Cổng ra |
|---|---|---|
| 3b-1 | Team 3 storage (cả keyspace) ở 3 AZ, client đọc bất kỳ replica, `Corrupt` thì thử replica khác | 4 `kv-*` 10⁵ sạch |
| 3b-2 | `D` qua `pull`, xoay file, cắt theo `min D`, recovery chép `(min D, RV]` (ADR-0019); workload `storage-log` | Catalog: cắt qua `D` của một bên đọc, cắt trước khi `D` bền, chép thiếu đuôi, `D` báo trước meta `sync`; 10⁶ `storage-log` |
| 3b-3 | Fetch từ peer, bản đồ một shard trong key hệ thống, DD tối thiểu thay replica chết/trễ/hỏng, scrub cục bộ | Catalog: fetch không đệm mutation, dest phục vụ trước `v2`, src dọn trước `v2 + WINDOW`, scrub bỏ sót LSE (kết hợp) |
| Cổng M3b | | 4 `kv-*` + `storage-log` 10⁶ sạch; **cổng thời gian phục hồi p99 < 5 s với lịch sử ≫ 64 MiB** (ví dụ 1 GiB) nhờ cắt log; mất 1 AZ không mất commit khi log đã cắt; `FORMAT_EPOCH` 4; nợ misdirected-log được trả hoặc ghi lại rõ ràng |

**M3c — nhiều shard, split/move (ước 7–10 tuần)**

| Phase | Nội dung | Cổng ra |
|---|---|---|
| 3c-1 | Bản đồ nhiều range, client cache + `WrongShard`, split chỉ đổi metadata | 10⁵ sạch, catalog: đọc theo bản đồ cũ không bị từ chối |
| 3c-2 | Move giữa team, DD cân bằng theo kích thước, đặt team theo AZ, núm DD chaos | Catalog move (DD chết giữa `v1`/`v2`, dest crash giữa fetch, hai DD đua); `kv-bank` xuyên shard 10⁵ |
| 3c-3 | Đếm CPU theo process + `kv-throughput` (số đo cho M2b) | Báo cáo phần CPU theo vai trò |
| Cổng M3c = cổng M3 | | Mọi workload 10⁶ sạch có DD chaos; E 10⁷ chạy lại nếu engine đổi; determinism; báo cáo nút thắt cho M2b |

Tổng ước 23–31 tuần (đã cộng dự phòng), khớp khoảng 20–30 tuần của roadmap. Thứ tự M3c và M4 để ngỏ (mục 1).

## 16. Bước tiếp

1. Viết ADR-0018 (engine) và sửa ADR-0012 trước 3a-0; ADR-0019 và 0020 trước M3b.
2. Cập nhật `docs/roadmap.md`: M3 thành M3a/b/c, cổng phân tầng, snapshot dài lùi.
3. Lập plan chi tiết M3a (`/plan`).
4. Kịch bản nợ ở mục 13, phần log, **đã xác nhận trong mã**: `scan` trả `Stop::Clean` khi phần còn lại của file toàn số 0 (`crates/vanta-kv/src/log/format.rs:100`, `:195`). Lỗ ở giữa có bản ghi khác 0 phía sau thì trả `Bad` (nghi ngờ), nên chỉ lost write ở đuôi mới lọt. Phần coordinator chưa kiểm; làm khi viết ADR phòng thủ.

**Nguồn tra cứu ngoài:** tài liệu dm-log-writes của kernel ([kernel.org](https://docs.kernel.org/admin-guide/device-mapper/log-writes.html)). Không có nguồn nói kernel runner `linux-azure` có module này, nên cần spike.
