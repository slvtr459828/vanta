# Brainstorm M3b — team 3 replica, cắt log, sửa replica

Ngày: 2026-12-23. Nền: `1683d8d` (M3a đóng). Thay §5, §6, §7 và phần M3b của §14–15 trong
`brainstorm-261222-m3-storage-phan-phoi.md`.

**Đính chính khi lập plan (2026-12-23):** §3.1, §3.2 và §3.5 có bốn lỗ hổng và một ước sai; xem bảng "Chỗ plan sửa report" trong
`../261223-m3b-replica-cat-log/plan.md`. Khi hai bên khác nhau thì theo plan.

Nhãn: **[đo]** = số đo; **[code]** = đọc từ code; **[suy]** = suy ra, chưa kiểm; **[ước]** = ước lượng.

## 0. Kết luận

- M3b đáng làm. Hỏng hóc nếu không làm: storage chỉ có một bản; log không bao giờ được cắt; recovery chép cả lịch sử.
- Phạm vi nhỏ hơn report cũ: **bỏ bản đồ shard, DD, scrub, fault băng thông**. Giữ team 3, fetch, cắt log, thay replica.
- Thứ tự đổi: phòng thủ đuôi log → team → fetch → cắt log → thay replica.
- Ngân sách khoảng **720–970 CPU-h**. Tổng M3 khoảng 2.200–2.400, dưới trần 3.000.

Người dùng đã chốt (2026-12-23):

1. Thay replica qua **thế hệ mới**; danh sách team nằm trong `CoreState`.
2. **`RV = max(end)`**, recovery chờ ít nhất 2 log trả lời.
3. Fault đĩa âm thầm chỉ đánh **một AZ mỗi seed**.
4. **Bỏ scrub và fault băng thông** khỏi M3b.

## 1. Số đo

Run GitHub 51349372376. Branch tạm đã xoá. Bản đo thêm 2 storage ở 2 AZ khác, mỗi storage tự kéo log; client vẫn đọc một
storage.

**ms/seed [đo]**: cùng job, 7 vòng xen kẽ × 150 seed, `-j1`, user+sys, trung vị. 0 seed đỏ.

| Workload | 1 storage | 3 storage | Tỉ lệ (min–max các vòng) |
|---|---|---|---|
| `kv-random` | 78,6 | 98,1 | 1,26 (1,24–1,26) |
| `kv-bank` | 103,8 | 133,6 | 1,29 (1,28–1,32) |
| `kv-write-skew` | 131,1 | 158,6 | 1,21 (1,19–1,25) |
| `kv-register` | 113,1 | 142,9 | 1,26 (1,25–1,28) |

Số này là **cận dưới** của M3b: chưa có fetch, message báo `D`, xoay file.

**Lịch sử dài [đo]** (`kv-random`, một fault, `-j1`; 24 seed ở 64 MiB, 8 seed ở 256 MiB)

| Lịch sử | Fault | Phục hồi p50 / p99 (1 storage) | CPU/seed 1 → 3 storage | RSS 1 → 3 storage |
|---|---|---|---|---|
| 64 MiB | mất 1 log | 1,74 / 1,84 s | 1,9 → 2,7 s | 0,7 → 1,2 GiB |
| 64 MiB | mất 1 AZ | 2,03 / 2,13 s | 1,4 → 2,0 s | 0,7 → 1,1 GiB |
| 256 MiB | mất 1 log | 2,27 / 2,30 s | 7,5 → 10,4 s | 1,9 → 3,8 GiB |
| 256 MiB | mất 1 AZ | **12,2 / 12,4 s, trượt cổng 5 s** | 10,7 → 14,0 s | 2,6 → 4,2 GiB |

### Phát hiện: recovery bị chính nó đè khi bước chép dài

- **[đo]** Ở 256 MiB, bước chép của thế hệ được chốt chỉ còn 5 ms, còn thời gian trước đó là 2,2 s (log) và 12,1 s (AZ). Tức là
  thế hệ được chốt không phải chép: log cũ đã quay lại.
- **[code]** Candidate coi recovery là kẹt nếu ở một bước quá `STALL_BASE << min(fails, 3)`: 2, 4, 8, tối đa 16 s (`fd.rs:48-50`).
  Thế hệ kế tạo segment mới và chép lại từ 0.
- **[suy]** Tốc độ chép hiệu dụng khoảng 39 MiB/s (64 MiB trong 1,64 s). Vậy trên khoảng **620 MiB** không lần nào chép xong trong
  16 s. Mất hẳn một máy log ở mức đó thì cụm **không bao giờ phục hồi**.
- Đây là nợ sẵn có của M2a/M3a mà chưa ai ghi. Cắt log làm nó hiếm đi nhưng không xoá: replica chết giữ log lại, đuôi vẫn dài.
- **Sửa:** `Hb` mang tiến độ chép; đồng hồ kẹt đặt lại khi tiến độ nhúc nhích. Làm ở phase 1.

## 2. Ba câu cổng

### Câu 1. Phạm vi

**Chỉ cần thay replica, chưa cần bản đồ hay DD.**

- M3b có đúng một shard là cả keyspace, nên không có ranh giới nào để bản đồ ghi.
- Danh sách team là 3 địa chỉ. `CoreState` đang 58 byte, thêm 12 byte, trần 2.008 byte [code].
- `CoreState` chỉ ghi được bởi master của thế hệ mới, nên đổi team đã được fence sẵn. Không cần giao thức mới.

Dời bản đồ sang M3c thì hỏng gì: **không gì ở M3b**. Hỏng hóc đầu tiên xuất hiện khi có shard thứ hai: ranh giới phải đổi nguyên tử với
dữ liệu theo thứ tự version, điều `CoreState` không làm được. Phần làm ở M3b không bị vứt: khi bản đồ nằm trong key hệ thống, shard chứa
bản đồ vẫn cần một con trỏ khởi động, và đó là danh sách trong `CoreState`.

Không thể bỏ cả việc thay replica: máy storage chết hẳn → `min D` đứng yên → 3 log phình → đầy đĩa → **cụm dừng ghi**. ADR-0014 L1 cũng
đòi cơ chế huỷ đăng ký đi cùng bên đọc thứ hai.

### Câu 2. Thứ tự

| Việc | Điều kiện tiên quyết | Vì sao |
|---|---|---|
| Fault đĩa cho log/coordinator | `RV = max(end)`, ≥ 2 log, coordinator đọc lại | Không có thì commit đã ack bị bỏ (nợ 1), seed đỏ ngay |
| Fetch từ peer | Team 3 | Cần peer |
| Cắt log | Fetch | `Corrupt` hết đường dựng lại từ log 0 |
| Cắt log | Oracle giữ phần đã cắt | Barrier hiện kéo log từ version 0 (`kv_harness.rs`) |
| Thay replica | Fetch, cắt log | Replica mới rỗng, vào bằng đúng đường fetch |

**Nợ 2 (`D` lùi) không phải điều kiện tiên quyết riêng.** `D` lùi dưới điểm cắt thì log trả `Cut`, storage xoá file và fetch. Có fetch là đủ.

Phase thừa của report cũ: bản đồ, DD, giao thức move `v1/v2`, scrub. Report cũ cắt log (3b-2) trước fetch (3b-3) là **sai thứ tự**.

### Câu 3. Ngân sách

Vòng 4×10⁶ của M3a tốn 172 CPU-h [đo]. Nhân 1,25 cho 3 storage là 215; thêm 15% cho fetch và cắt log [ước] là **khoảng 250 CPU-h**.

| Khoản | CPU-h [ước] |
|---|---|
| Vòng 10⁵ trong các phase: ~14 vòng × 25 | 350 |
| Vòng đóng 4 `kv-*` × 10⁶: 1–2 vòng × 250 | 250–500 |
| `log-server` 10⁶ | 20 |
| Catalog M3b 10⁴ và chạy lại catalog cũ | 40 |
| Cổng phục hồi 256 MiB: 3 loại fault × 1.000 seed × ≤ 14 s × 1,4 | ≤ 16 |
| Cổng phục hồi 1 GiB: 3 × 50 seed × ~56 s × 1,4 | 3–4 |
| Determinism, đĩa thật, đo | 40 |
| **Tổng** | **720–970** |

Tổng M3: 512 (M3a) + 720–970 + 930 (M3c, ước cũ) ≈ 2.160–2.410. **Khả thi**: `kv-*` giữ 10⁶, engine 10⁷ chỉ chạy lại nếu `vanta-btree` đổi.

- **Dừng và tính lại** nếu sau phase 4 ms/seed vượt 1,5 × M3a trong cùng job.
- **Cổng 1 GiB:** lịch sử dài khác dữ liệu sống lớn. `preload` phải ghi đè một tập key nhỏ. Nếu không, 3 ảnh đĩa trong RAM theo đà
  4,2 GiB ở 256 MiB sẽ là khoảng 17 GiB ở 1 GiB [suy], vượt runner 16 GB.
- 1.000 seed ở 1 GiB là thừa: p50 và p99 lệch dưới 5% ở mọi hàng của bảng mục 1, trừ mất 1 log ở 64 MiB lệch 6%.

## 3. Thiết kế

### 3.1 Cắt log (ADR-0019)

- **Báo `D`:** message riêng `Pop{reader, D}` gửi **cả 3 log**, mỗi nhịp flush (1 s). Không gửi kèm `Pull`: storage chỉ kéo từ một log nên
  hai log kia không bao giờ biết `D` [code].
- **Đăng ký:** `InitSegment` mang danh sách team của thế hệ. **Không có message đăng ký hay huỷ**: rời team là không có tên trong danh sách
  thế hệ kế.
- **Điểm cắt `base`:** `min D` của mọi bên đọc trong danh sách. `D` đã báo chỉ nằm trong RAM của log. Log khởi động lại hay thế hệ mới thì
  chưa cắt gì tới khi cả 3 báo lại. Luôn an toàn, không cần ghi bền thêm.
- **`Pull` với `from < base`:** trả `Cut{base}`. Không bao giờ im lặng giao từ giữa.
- **Xoay file trong một thế hệ:** dùng lại cơ chế file theo incarnation. File vượt cỡ `S` thì đóng, mở file có `inc` kế. Header thêm
  `start` = version ngay trước bản ghi đầu của file. Chỉ xoá nguyên file, từ đầu. Mất file ở đầu = đã cắt; mất file ở giữa = log đáng ngờ.
- **`S`:** đề xuất 8 MiB; trong sim ép nhỏ bằng `buggify!` để cắt xảy ra thật. Chốt khi đo ở phase 4.

### 3.2 Recovery (sửa ADR-0017)

- **`RV = max(end)`** trên các log không đáng ngờ, chờ ít nhất **2** log trả lời. Ack là 3/3 và tối đa một log nói sai, nên trong 2 log luôn có
  một log chứa mọi commit đã ack.
- **Bước 4 thành một công thức:** mỗi log có tiền tố `p_i` rồi chép `(p_i, RV]`. Log đủ: `p_i = RV`. Log thiếu đuôi: `p_i = end_i`. Log thay thế:
  `p_i = base`. Bỏ nhánh riêng cho log thay thế.
- `base` của log thay thế = `max(base)` của các nguồn. An toàn vì mọi `base` đều ≤ `D` mà mọi bên đọc từng báo.
- Lý do cũ loại `max` (phải bù đuôi) nay không còn nặng: bù đuôi dùng chung đường chép.
- **Đọc xuyên thế hệ: vẫn loại.** Đuôi sau khi cắt ≈ `S` + khoảng 1–2 s ghi. Ghi 20 MiB/s thì khoảng 30–50 MiB, tức 0,8–1,3 s ở 39 MiB/s [suy].
  Xét lại khi bước chép quá 50% ngân sách 5 s (đuôi khoảng 95 MiB). Trước đó nên thử chép thẳng nguồn → đích thay vì qua master.

### 3.3 Team 3 và client

- 3 storage ở 3 AZ, tránh máy log. Mỗi storage tự kéo log, không biết nhau.
- Client chọn một replica; gặp `FutureVersion`, `TooOld`, `Reset` thì thử replica kế, hết cả 3 mới trả lỗi. Đúng đắn không đổi vì mỗi replica
  vẫn chờ `applied ≥ rv`.
- **Không có ngưỡng `T_lag`.** Replica trễ mà còn tiến thì client tự tránh. Chỉ replica **im** quá `T_DEAD` mới bị thay.

### 3.4 Fetch từ peer

Vòng tuần tự, không cần bộ đệm mutation:

1. Xoá file engine, mở rỗng. Pull nhận `Cut{base}`: đặt `applied = base`, kéo và áp log như thường, từ chối mọi đọc.
2. Đuổi kịp đuôi log thì lặp: **ngừng áp**, xin peer `GetRange` tại đúng `rv = applied`, chèn key chưa có trong RAM ở version đó, áp tiếp.
3. Hết keyspace: flush một lần với `D = applied`, mở phục vụ, bắt đầu gửi `Pop`.

- Mỗi khúc có `rv` riêng, nên tổng thời gian fetch **không bị `WINDOW` 5 s giới hạn**. `TooOld` ở một khúc thì kéo log thêm rồi xin lại khúc đó.
- Trong lúc fetch, commit engine giữ `D = 0`. Boot thấy `D = 0` thì xoá file. Không cần trạng thái "đang fetch" trên đĩa. (`commit` không
  assert `D` tăng [code]; phase 3 phải có test cho điều này.)
- `Cut` giữa chừng (hiếm) thì làm lại từ đầu.
- **Engine không cần thêm gì**: peer phục vụ từ RAM cộng root đã bền. Không cần đọc root cũ qua vé.
- Vì sao phải ngừng áp khi chờ khúc: `ClearRange` ở version > `rv` chen vào thì key vừa chèn thắng range-tombstone khi đọc, tức **key đã xoá
  sống lại** [code].

### 3.5 Thay replica

- Master gửi `Hb` tới 3 storage. Im quá `T_DEAD` thì tuyển thế hệ kế kèm lệnh thay; bước 5 tuyển storage mới, tránh AZ đang có.
- `Hb` trả lời ở mức process, nên storage đang `open` lâu (1 GiB ≈ 40 s sim) không bị thay nhầm.
- Storage `NoSpace` quá `T_DEAD` thì ngừng ack `Hb`: nó còn sống nhưng `D` không tiến, tác hại như đã chết.
- `T_DEAD` trong sim phải lớn hơn thời gian máy tắt (200–2.000 ms); đề xuất 3 s. Thay nhầm chỉ tốn công, không sai dữ liệu.
- Storage bị thay thấy `CoreState` không còn tên mình thì dừng.

### 3.6 Nợ 1 và 3: log, coordinator

- **Log:** xử lý bằng 3.2, không thêm đọc lại trên đường commit.
- **Coordinator:** hai slot đã che được **một** lần ghi chuyển hướng. Nhưng xác suất là theo từng write (0,1–3%), hai slot liên tiếp cùng hỏng tới
  0,09%, sẽ gặp ở 10⁶ seed. Thêm: ghi, sync, **đọc lại, khác thì ghi lại**. Ghi hiếm nên rẻ.
- **EIO/NoSpace ở log:** `writer` đang thoát im lặng trong khi process còn sống. Đổi thành `crash_self`. Kiểm trước xem hành vi hiện tại có đỏ
  không; không đỏ thì không gọi là phòng thủ.
- **NoSpace ở coordinator:** file cố định 4 KiB, cấp một lần, nên chỉ có thể xảy ra lúc tạo.
- Bỏ tiền tố `eng-`: mọi file chịu đủ loại fault.

### 3.7 Oracle

Có 3 bản sao thì **redundancy che bug**: báo `D` sớm hay cắt quá tay chỉ gây thêm một lần fetch, không mất dữ liệu. Oracle "không mất dữ liệu"
sẽ không thấy. Vì vậy cần kiểm bất biến trực tiếp:

| Oracle | Bắt gì |
|---|---|
| Phần log sắp xoá được đưa cho harness; sự thật = phần đã cắt + phần kéo từ `base` | Mất dữ liệu khi log đã cắt. Thay cho barrier kéo từ 0 |
| Mỗi lần cắt: `base ≤ D` bền của mọi bên đọc ở AZ đĩa lành | Cắt quá tay |
| Mỗi lần boot ở AZ đĩa lành: `D` mở ra ≥ `D` đã báo | Báo `D` trước khi bền |
| Cuối seed: đọc hết **cả 3** replica, so với sự thật | Fetch sai, replica hỏng bị che |
| `corrupt_reached_client = 0` | Page hỏng lọt tới client |

- **Witness không đổi phần lõi**: nó kiểm đọc theo snapshot tại `rv`, không quan tâm replica nào trả lời.
- **Không làm workload `storage-log`.** Mở rộng `log-server` cho phần cắt; phần fetch chạy trong `kv-*`. Chỉ tạo workload mới nếu một bug cần
  hơn 10⁴ seed mới bắt được.
- **`ClearRange`:** không thêm vào 3 workload kia. `kv-random` đã phủ range-tombstone ở 96% seed. Thêm bộ đếm "ClearRange trong lúc fetch".

## 4. Bug chứng minh

| Phòng thủ | Bug (mutant) | Oracle |
|---|---|---|
| `max(end)` | `RV = min(end)` | mất commit đã ack |
| ≥ 2 log | chốt RV từ 1 log | mất commit đã ack |
| Bù đuôi | giữ log thiếu đuôi mà không chép | lỗ trong chuỗi |
| Coordinator đọc lại | bỏ đọc lại | `promised` lùi, hai thế hệ cùng ghi |
| Kẹt theo tiến độ | kẹt theo bước (hành vi hiện tại) | cổng thời gian, 256 MiB, mất AZ |
| `Cut` | log im lặng giao từ `base` | cuối seed so 3 replica |
| `D` bền trước khi báo | gửi `Pop` trước meta sync | `D` lúc boot |
| Chờ đủ bên đọc | cắt khi mới một bên đọc báo | `base ≤ D` |
| Chép từ `base` | chép thiếu đuôi | lỗ trong chuỗi |
| Khúc đúng version | đọc khúc trong lúc vẫn áp log | cuối seed so 3 replica |
| Không phục vụ sớm | phục vụ khi fetch chưa xong | witness |
| `D = 0` khi fetch | đặt `D` thật ở khúc đầu, crash giữa chừng | cuối seed so 3 replica |
| Fetch không có hạn chót tổng | hạn chót cố định | liveness, dữ liệu lớn |
| Thay replica | không bao giờ thay | log vượt trần khi mất hẳn máy |

- `D9` hiện là "`RV = max(end)`" [code]: nay thành thiết kế đúng, phải **đảo** `D9`, không giữ nguyên.
- Client thử replica khác **không có bug an toàn chứng minh**: thiếu nó chỉ làm abort nhiều hơn. Theo dõi bằng bộ đếm, không ghi catalog.

## 5. Phương án đã loại

| Phương án | Lý do loại |
|---|---|
| Bản đồ shard + DD ở M3b | Chưa có người dùng: chỉ một shard |
| Chỉ sửa tại chỗ | Mất máy vĩnh viễn làm log đầy, cụm dừng |
| `D` gửi kèm `Pull` | Hai log không được kéo không biết `D` |
| Huỷ đăng ký bằng message hoặc hết hạn | Danh sách theo thế hệ đã đủ và đã fence |
| `RV = min` + kiểm `max KCV` | Hở batch cuối đã ack khi KCV của nó chưa tới log nào |
| Đọc lại sau mỗi sync ở log | Thêm một lần đọc trên đường commit nóng |
| Đọc lại meta trước khi báo `D` (nợ 2) | Fetch đã xử lý; thêm đọc mà không thêm an toàn |
| Fetch một snapshot tại `vf` cố định, đệm mutation | Bị `WINDOW` 5 s giới hạn kích thước, bộ đệm lớn theo thời gian |
| Fault âm thầm ở mọi AZ, chờ team lành | Harness phải biết cả lỗi còn ẩn chưa ai đọc |
| Scrub | Không bug nào trong ngân sách một AZ chứng minh được |
| Fault băng thông | Trễ theo byte ở handler đã đủ để bắt bug hạn chót cố định |
| Đọc xuyên thế hệ | Đuôi sau khi cắt đủ ngắn |
| Kiểm `ZOMBIE_MAX` trên đĩa thật ở M3b | Đĩa cục bộ chưa vi phạm; ở storage, vi phạm nay thành `Corrupt` rồi fetch. Xem nợ C |

## 6. Trade-off

| Quyết định | Giá | Xét lại khi |
|---|---|---|
| Team trong `CoreState`, thay replica = một recovery | Mỗi lần thay ngừng ghi một nhịp recovery | M3c có nhiều team |
| Chờ ≥ 2 log | Chỉ còn 1 log thì không phục hồi. Coordinator cũng cần 2/3 nên hiếm khi mất thêm gì | Đổi cách đặt coordinator |
| Một bên đọc chậm giữ log của cả cụm | Đĩa log và đuôi chép lớn theo replica chậm nhất | Có điều tiết tốc độ ghi (M2b) |
| Fetch ngừng áp log khi chờ khúc | Fetch chậm hơn làm song song | Fetch quá chậm khi đo với dữ liệu lớn |
| Mỗi storage kéo toàn bộ log | Log gửi gấp 3 | M3c có nhiều shard |
| Một AZ đĩa xấu mỗi seed | Không phủ chuỗi "hỏng AZ1, sửa xong, hỏng AZ2" | Có sự cố thật, hoặc fault model mở rộng |

## 7. Nợ

**Nợ M3a**

| Nợ | Quyết định | Lý do |
|---|---|---|
| 1. Ghi chuyển hướng ở đuôi log, `promised` | **Trả, phase 1** | Cắt log mà RV vẫn có thể tụt thì mất dữ liệu |
| 2. `D` lùi khi mất ghi meta | **Trả, phase 3–4** | `Cut` + fetch biến nó thành một lần sửa. Không thêm đọc lại meta |
| 3. EIO/NoSpace ở log, coordinator | **Trả, phase 1** | Cùng thay đổi với bỏ tiền tố `eng-` |
| 4. Trần key/value có kiểu | Mang tiếp tới M4 | Ngoài phạm vi |

**Nợ phát hiện lần này:** recovery bị đè khi chép dài (mục 1). **Trả ở phase 1.**

**Nợ mới để lại**

| Nợ | Kịch bản lỗi | Điều kiện xoá |
|---|---|---|
| A. Không có scrub | LSE ẩn tích tụ nhiều tuần trên replica không khởi động lại; cả 3 hỏng cùng một vùng page thì mất dữ liệu | Có scrub, trước khi chạy dữ liệu thật |
| B. Replica chậm kéo dài | Còn ack `Hb` nhưng áp log chậm hơn tốc độ ghi: `D` tụt dần, log đầy đĩa, cụm dừng | Có điều tiết tốc độ ghi, hoặc thay theo số byte log bị giữ |
| C. `ZOMBIE_MAX` là giả định | Đĩa mạng hoàn tất write cũ sau 60 ms. Storage thì sửa được, **coordinator thì `promised` có thể lùi** | Đo hoặc fence ở backend trước khi hỗ trợ đĩa mạng |

## 8. ADR và tài liệu

| Tài liệu | Thay đổi |
|---|---|
| **ADR-0019 (mới)** | Cắt log: `Pop`, danh sách bên đọc theo thế hệ, `base`, `Cut`, xoay file; fetch từ peer; thay replica |
| ADR-0014 L1 | Huỷ đăng ký = thế hệ mới không có tên |
| ADR-0017 R3 | Bước 2–4: ≥ 2 log, `max(end)`, chép `(p_i, RV]`; kẹt theo tiến độ. Đóng "xét lại khi M3" |
| ADR-0018 | Đóng nợ `D` lùi; `D = 0` nghĩa là file chưa dùng được |
| ADR-0012 | Fault âm thầm cho mọi file, một AZ mỗi seed; băng thông và scrub ngoài mô hình |
| ADR-0020 | Dành cho bản đồ và move ở M3c |
| `roadmap.md` | M3b bỏ "scrub cục bộ"; cổng ra ghi rõ "mọi lỗi đĩa trong **một AZ** mỗi seed" |
| `fault-model.md`, `bug-catalog.md` | Theo mục 3.6 và 4; đảo `D9` |

**Epoch:** `FORMAT_EPOCH` 2 → 3 một lần cho cả milestone. `SEED_EPOCH` 20 → 21 một lần ở phase 1, gồm luôn fault mất máy vĩnh viễn. `PAGE_EPOCH`
giữ 1.

**Trần dòng:** `vanta-kv` đang 9.758/10.000. Ước thêm 1.100–1.300 dòng kể cả test. Nâng trần lên **11.500**, kèm lý do trong script; không tách
crate vì K1 cấm tách theo số dòng. Fetch và cắt log vào file riêng (`storage/fetch.rs`, `log/cut.rs`).

## 9. Phase sơ bộ

| Phase | Nội dung | Cổng ra |
|---|---|---|
| **1. Đuôi log và fault** | Kẹt theo tiến độ; một AZ đĩa xấu; bỏ `eng-`; `max(end)`, ≥ 2 log, bù đuôi; coordinator đọc lại; `writer` lỗi thì crash; `SEED_EPOCH` 21 | 5 bug đầu của mục 4 bắt ≤ 10⁴; 4 `kv-*` 10⁵ sạch; 256 MiB mất AZ chép xong **ngay thế hệ đầu** |
| **2. Team 3** | `CoreState` 3 storage; client thử replica khác; harness dựng lại cả 3; cuối seed so 3 replica | 4 `kv-*` 10⁵ sạch; ms/seed ≈ 1,25 × M3a trong cùng job |
| **3. Cắt logic + fetch** | `Pop`, danh sách bên đọc, `base` chỉ trong RAM (**chưa xoá file**), `Cut`, vòng fetch, oracle phần đã cắt; bỏ đường dựng lại từ log 0 | Bug `Cut`, `Pop`, bên đọc, fetch bắt ≤ 10⁴; 10⁵ sạch; ≥ 1% seed có fetch xong |
| **4. Cắt vật lý** | Xoay file, `start`, xoá file, recovery chép từ `base` | Bug chép thiếu đuôi ≤ 10⁴; `log-server` và `kv-*` 10⁵ sạch; ms/seed ≤ 1,5 × M3a; 1 GiB lịch sử: thời gian chép không tăng theo lịch sử |
| **5. Thay replica** | `Hb` tới storage, `T_DEAD`, tuyển storage qua thế hệ mới, bật fault mất máy vĩnh viễn | Bug "không bao giờ thay" ≤ 10⁴; 10⁵ sạch; đếm số lần thay nhầm |
| **6. Cổng M3b** | Như dưới | |

Phase 3 tách khỏi 4 để kiểm toàn bộ giao thức khi file log còn nguyên. Xoá file sau đó chỉ là thu hồi chỗ.

**Cổng M3b**

- 4 `kv-*` 10⁶ và `log-server` 10⁶: 0 đỏ, `corrupt_reached_client = 0`.
- Không mất dữ liệu khi log đã cắt, qua mọi fault đĩa của mô hình trong một AZ mỗi seed, cộng crash, partition và mất AZ.
- Phục hồi p99 < 5 s: 256 MiB × 1.000 seed và 1 GiB × 50 seed, cho cả mất master, log, AZ.
- Toàn bộ catalog cũ và mới bắt ≤ 10⁴; determinism (process mới, debug/release, aarch64); format có fixture mới.
- Engine 10⁷ chỉ chạy lại nếu `vanta-btree` đổi.

## 10. Rủi ro và điểm chưa kiểm

- **Phase 1 lớn nhất về rủi ro**: vừa đổi luật RV vừa mở fault cho log. Làm luật RV trước, mở fault sau, hai commit.
- Ngưỡng 620 MiB là suy ra, chưa chạy. Phase 1 kiểm trực tiếp.
- Chưa biết `kv-*` có đủ seed gặp fetch dưới crash không. Cổng 1% ở phase 3 là để biết sớm.
- `T_DEAD` 3 s và `S` 8 MiB là giá trị khởi đầu, chưa đo.
- Khúc fetch theo số dòng có thể tới 32 MiB (256 dòng × 128 KiB). Plan phải chọn giới hạn theo byte hoặc số dòng nhỏ hơn.
