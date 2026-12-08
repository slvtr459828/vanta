# 0017 — Log replicate 3/3, sequencer kiêm master, recovery chép lịch sử

- Trạng thái: Accepted
- Ngày: 2026-12-08

## Bối cảnh
M2a (`plans/reports/brainstorm-261208-m2-phan-tan-recovery.md`) phải giữ commit đã ack và strict serializable qua crash mọi vai trò, crash máy và mất 1 AZ. ADR-0015 giả định không có recovery. V1 ("version đã cấp không bao giờ bị bỏ") và V3 ("GRV = `committed_version` của một proxy") không còn đúng khi có thế hệ mới. Storage vẫn nằm trong RAM tới M3 và dựng lại bằng cách kéo log từ version 0, nên log của thế hệ hiện tại phải đọc được toàn bộ lịch sử. Red team (mục "Red Team Review" của báo cáo trên) tìm ra 5 đường mất commit đã ack trong bản đầu của ADR này. Bản dưới đây đã vá cả năm.

**Thuật ngữ.** `end` của một log là version lớn nhất mà chuỗi `(prev, v)` từ đầu segment tới nó liền mạch và đúng CRC. `KCV` (known committed version) là version lớn nhất mà proxy đã biết là đủ 3/3 ack.

## Quyết định
**R1 Log bền, ack khi đủ 3/3.** Mỗi thế hệ có 3 log server, đặt ưu tiên trên 3 AZ khác nhau. Log ghi bản ghi xuống `Disk` và sync trước khi trả ack (`docs/api-stubs/m2-log-server.md`). Proxy chỉ ack commit khi **cả 3** log đã ack.
- Mọi message mang `gen`. Danh tính batch là `(gen, prev, v)`.
- Mỗi batch mang `KCV` của proxy lúc gửi. **Log chỉ giao cho storage phần `≤ KCV` lớn nhất nó đã nhận.** Vì `RV ≥ KCV` (R3), storage không bao giờ thấy version mà recovery sau đó bỏ đi, nên không cần rollback. Ở thế hệ mới, cả tiền tố `≤ RV` được giao sau khi bước 6 của R3 xong. `assert!(v > applied)` của storage vẫn đúng qua thế hệ, vì chuỗi mới bắt đầu sau `RV ≥ applied`.
- **Mỗi gen một segment riêng** (file đặt tên theo gen). Log không bao giờ cắt hay ghi lại tại chỗ. Mọi RPC làm thay đổi log (append, lock, chép, khởi tạo segment) mang `gen` và bị từ chối khi `gen < locked_gen`.

**R2 Sequencer kiêm master.** Ứng viên nào `read(g+1)` thành công trên register (ADR-0016) thì là master của thế hệ `g+1`, và cũng là sequencer của thế hệ đó. Không dùng lease. Cách phát hiện lỗi và chọn ứng viên ở R5.

**R3 Recovery:**
1. `read(g+1)` trên register, lấy `CoreState` của thế hệ đã chốt gần nhất.
2. **Khoá** các log của `CoreState` đó bằng `lock(g+1)`. Lệnh khoá:
   - đi qua **chính writer task** của log, nên tuần tự với append: nhóm đang chờ sync thì sync xong và ack trước, rồi mới tới khoá;
   - writer kiểm `gen ≥ locked_gen` **ngay trước khi gửi ack**, không chỉ lúc nhận;
   - ghi một bản ghi khoá rồi sync, sau đó mới trả `(end, nghi_ngờ)`. `recover()` đọc lại bản ghi này khi khởi động, nên log restart vẫn bị khoá.

   Chỉ cần **≥ 1** log không nghi ngờ trả lời: commit cần đủ 3/3, nên một log bị khoá là thế hệ cũ không ack thêm được gì.
3. `RV = min(end)` của các log **không nghi ngờ** đã trả lời. Mọi commit đã ack đều nằm trên mọi log và đã sync, nên `RV` ≥ mọi commit đã ack. Version lớn hơn `RV` bị bỏ: client của chúng thấy `Unknown` hoặc không có ack.
   - **Log nghi ngờ:** log nào gặp CRC sai khi `recover()` quét segment thì tự đánh dấu nghi ngờ và không cắt gì. Nó không phân biệt được bản ghi bị xé (chưa sync, chưa ack) với bản ghi bị lật bit (đã sync, có thể đã ack), nên `end` của nó không được tính vào `RV`, nó không làm nguồn chép, và không được giữ lại trong thế hệ mới. Nếu chỉ có log nghi ngờ trả lời thì master chờ log khác.
4. Tuyển 3 log cho thế hệ mới:
   - Log cũ không nghi ngờ còn sống thì giữ segment cũ làm **tiền tố chỉ đọc tới `RV`** (ghi `RV` vào metadata của segment gen mới). Phần sau `RV` trong segment cũ không bao giờ được đọc nữa.
   - Log thay thế nhận bản chép lịch sử `≤ RV` từ một log đã khoá và không nghi ngờ, vào segment của gen mới.
   - Placement ưu tiên AZ khác nhau. Không đủ AZ (vừa mất một AZ) thì đặt 3 bản trên các AZ còn lại. Vẫn 3 bản: độ bền không đổi, chỉ availability giảm. Không có "chế độ suy giảm" riêng.
5. Tuyển proxy và resolver mới. Resolver khởi động rỗng, nên transaction có `rv < RV` bị trả `too_old`.
6. `write(g+1, CoreState mới)`. **Proxy của thế hệ mới chỉ nhận commit sau khi bước 6 đã thành công.** Vì vậy một master chết giữa chừng không để lại commit nào ngoài `CoreState`, và master kế tiếp khoá lại đúng tập log đã chốt.
7. Chuỗi version của thế hệ mới bắt đầu từ `(RV, v)`, với `v > RV` (ADR-0015 V1 vẫn áp dụng bên trong một thế hệ).
8. Sau bước 6, master gửi `retire(g+1)` tới các log cũ không có trong `CoreState` mới. Log nhận được thì xoá segment của các gen `≤ g`. Mất message này chỉ tốn đĩa, không sai. Log không bao giờ tự xoá segment dựa trên `peek`, vì `peek` có thể trả giá trị chưa chốt.

**R4 GRV đi qua append.** Proxy gom request GRV theo batch. Mỗi batch GRV đi kèm batch commit kế tiếp, hoặc một **batch rỗng** `(prev, v)` nếu không có commit nào đang chờ. Batch đó đi qua đường commit bình thường (sequencer, resolver, 3 log). Khi đủ 3/3 ack, proxy trả `rv = v` cho cả batch GRV. Request đến sau khi batch đã gửi đi thì chờ batch kế.
- Đúng vì: thế hệ mới phải khoá ≥ 1 log trước khi commit được gì. Log đã khoá từ chối append gen cũ, và khoá đi qua writer nên tuần tự với ack. Vậy nếu batch GRV đủ 3/3 thì lúc đó chưa có commit nào của thế hệ sau, và `rv` không bỏ sót commit nào có trước nó theo thời gian thực.
- Không cần RPC mới hay nonce: danh tính `(gen, prev, v)` của batch đã phân biệt mọi lần hỏi. Batch rỗng cũng mang `KCV`, nên storage luôn nhận được tới `rv` mà client sắp đọc.

**R5 Phát hiện lỗi và chọn ứng viên.**
- **Heartbeat:** master gửi heartbeat tới mọi vai trò của thế hệ mình. Mỗi vai trò trả lời. Ứng viên theo dõi master qua heartbeat, và dùng `peek` để biết gen hiện tại.
- **Timeout:** `T_fd = k × p99.9` của trễ mạng đã khai báo trong profile mô phỏng. Không dùng hằng số tự do.
- **Một ứng viên tại một thời điểm:** ứng viên xếp ưu tiên theo id. Ứng viên thứ `i` chờ thêm `i × T_fd` rồi mới `read(g+1)`. Bị từ chối ở `read` thì lùi theo luỹ thừa, có jitter lấy từ `Rng` của sim, để không livelock.
- **Không ngắt master đang tiến triển:** trong lúc recovery, master gửi heartbeat "đang chạy bước n". Ứng viên chỉ ngắt khi không thấy tiến triển trong timeout recovery. Timeout này tăng dần sau mỗi lần recovery thất bại, để lịch sử dài vẫn chép xong được.
- **Log kẹt:** proxy báo master khi một log không ack trong `T_fd`. Master tự chạy recovery `g+1` để thay log đó. Không có bên nào khác kích.
- **Timer dồn sau pause:** khi process tỉnh dậy với nhiều timer đã hết hạn, nó gộp thành một lần kiểm (`peek` + heartbeat) rồi mới hành động. An toàn không phụ thuộc điều này (gen đã chặn mọi zombie). Đây chỉ là để tránh bão recovery.

**R6 Checker.** History ghi danh sách `(gen, RV)` của mọi thế hệ đã chốt. `too_old` hợp lệ khi vượt WINDOW (như M1), **hoặc** khi `rv < RV` của một thế hệ đã chốt trước lúc response.

**Thay ADR-0015:** V1 chỉ còn đúng trong một thế hệ; giữa các thế hệ, version lớn hơn `RV` bị bỏ (R3). V3 được thay bằng R4. V2, V4, V5, V6 giữ nguyên. V6 vẫn đứng vì log của thế hệ hiện tại có đủ lịch sử nhờ bước 4.

## Trade-off
- Giá phải trả:
  - Một log chết là phải chạy recovery, dừng ghi trong thời gian phục hồi (ADR-0004 đã chấp nhận). Cổng thời gian đo theo định nghĩa trong roadmap M2a.
  - Log thay thế tốn O(lịch sử) để chép. M2a giới hạn kích thước lịch sử để cổng thời gian còn ý nghĩa, tới M3 thì cắt log.
  - Dữ liệu tới storage trễ thêm khoảng 1 batch (chờ `KCV`).
  - Mỗi batch GRV tốn một vòng append, tức một lần sync trên cả 3 log, khi không có commit nào để đi chung.
  - Một log có bản ghi bị xé (crash giữa lúc ghi) thành nghi ngờ và phải bị thay. Nếu cùng lúc mất 1 AZ và log còn lại đều nghi ngờ, recovery chờ.
  - Log cũ không được thông báo `retire` giữ segment trên đĩa.
  - Format đổi: `FORMAT_EPOCH` tăng, golden fixture sinh lại.
- Xét lại khi: availability đo được không đủ (cân nhắc ack 2/3); M3 có storage bền và cắt log (bỏ chép lịch sử, cân nhắc đọc xuyên thế hệ); GRV là nút thắt đo được; fault model mở rộng ra ngoài 1 AZ.

## Phương án đã loại
- **Ack 2/3:** recovery phải đọc quorum, fence phải khoá quorum, phải xử lý bản sao thiếu. Thêm protocol chỉ để đổi lấy availability, thứ mà ADR-0004 đã chấp nhận bỏ.
- **Storage đọc xuyên thế hệ (FDB):** thế hệ cũ không bao giờ bỏ được cho tới M3, và đây là phần phức tạp nhất của log system.
- **Cluster controller riêng:** thêm một vai trò và một lần bầu chọn, chưa có người dùng thứ hai.
- **`RV = max(end)`:** cũng an toàn, nhưng nguồn chép bắt buộc phải là đúng log có `end` lớn nhất, và các log cũ được giữ phải được bù phần đuôi thiếu. Với `min`, log nào đã trả lời cũng làm nguồn được.
- **Lease cho GRV:** phụ thuộc đồng hồ, và hỏng khi process bị pause.
- **RPC "đã khoá chưa" cho GRV (bản đầu của R4):** cần nonce và quy tắc gom batch riêng, là một đường ngữ nghĩa song song với append. Batch rỗng dùng lại đúng cơ chế khoá của append.
- **Storage rollback về `RV`, hoặc xoá hết khi đổi gen:** rollback thêm một đường code MVCC M2a chưa cần. Xoá hết thì mỗi recovery storage mất O(lịch sử). Giao theo `KCV` loại bỏ cả hai.
- **Ghi dấu "đã sync" riêng để phân biệt bản ghi xé với lật bit:** mỗi batch tốn hai lần sync.
- **Cắt log tại chỗ về `RV`:** lệnh cắt từ master zombie có thể xoá commit của thế hệ sau, và zombie write có thể ghi đè đúng offset vừa ghi lại. Segment theo gen loại bỏ cả hai.

## Đính chính 2026-12-08
Không đổi quyết định nào. R4 viết "Batch rỗng cũng mang `KCV`, nên storage luôn nhận được tới `rv` mà client sắp đọc". Câu này không chính xác: một batch mang `KCV` của proxy **lúc gửi**, nên `KCV < v` của chính batch đó. Batch GRV `v` chỉ đưa storage tới một version `< v`; khi cụm rảnh không có batch kế, storage không bao giờ tới `rv` và lần đọc tại `rv` gặp `FutureVersion` mãi.

Bổ sung cho R1/R4 (**đẩy KCV**): sau khi batch `v` đủ 3/3 mà trong khoảng Δ không có batch kế, proxy gửi một batch rỗng mang `kcv = v`, Δ ≪ thời gian chờ `FutureVersion` của storage. Proxy chỉ đẩy khi đã trả một `rv` lớn hơn `kcv` đã gửi, nên không đẩy lặp. Cơ chế vẫn đi qua đường append, đúng tinh thần R4. Phát hiện ở red team plan M2a (`plans/261208-m2a-log-replicate-recovery/plan.md`).
