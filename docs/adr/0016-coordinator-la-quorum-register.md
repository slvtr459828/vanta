# 0016 — Coordinator là quorum register theo generation, không Raft

- Trạng thái: Accepted
- Ngày: 2026-12-08

## Bối cảnh
ADR-0004 đặt coordinator là "một nhóm Raft nhỏ giữ cấu hình và epoch". Thứ coordinator phải giữ thật ra chỉ là **một giá trị**: `CoreState` của thế hệ hiện tại (generation, tập log, recovery version, miền lỗi). Giá trị này đổi mỗi lần recovery, và người đổi phải là master duy nhất của thế hệ mới. Như vậy là compare-and-swap trên một register, không phải một log trạng thái được replicate. Raft (election, log matching, snapshot, membership change) sẽ là protocol lớn nhất hệ thống, chỉ để giữ một giá trị. Điều đó trái `why.md` §3. Nguồn: `plans/reports/brainstorm-261208-m2-phan-tan-recovery.md` Q1 và mục Red Team.

## Quyết định
Coordinator là một **quorum register theo generation**, kiểu coordinated state của FDB, về bản chất là Paxos một giá trị (single-decree) cho mỗi generation. Có một tập coordinator tĩnh (3, mỗi AZ một). Mỗi coordinator lưu bền trên `Disk` bộ `(promised_gen, value_gen, value)`, ghi và sync trước khi trả lời.

**C1 Ba thao tác.**
- **`read(g)`** (Paxos phase 1): coordinator nhận nếu `g > promised_gen`, ghi bền `promised_gen = g` rồi trả `(value_gen, value)`. Bên đọc cần đa số nhận, và lấy `value` có `value_gen` lớn nhất.
- **`write(g, v)`** (Paxos phase 2): coordinator nhận nếu `g ≥ promised_gen`, và ghi bền **nguyên tử** cả ba trường `promised_gen = g, value_gen = g, value = v` trước khi trả lời. Thành công khi đa số nhận. Điều kiện `≥` cùng việc nâng `promised_gen` là bắt buộc: thiếu nó thì một master zombie `write(5)` có thể đè giá trị gen 6 đã chốt.
- **`peek()`**: đọc `(value_gen, value)` từ đa số, lấy `value_gen` lớn nhất, **không** nâng `promised_gen`. Dùng cho client, storage và các vai trò đi tìm thế hệ hiện tại. Kết quả có thể cũ hoặc là giá trị chưa chốt. Điều đó vô hại, vì proxy và log từ chối gen cũ, và bên gọi chỉ dùng kết quả để tìm địa chỉ. Không quyết định gì về an toàn dựa trên `peek`.

**C2 Quy tắc master.** Master của generation `g` phải `read(g)` thành công trước rồi mới `write(g, ·)`. Giá trị nó ghi phải dựng từ `value` mà `read(g)` trả. Master có generation cũ hơn bị từ chối ở bước write. Ứng viên bị từ chối ở `read` thì lùi theo ADR-0017 R5, không thử lại ngay.

**C3 Layout đĩa.** Hai slot cố định ghi luân phiên. Mỗi slot gồm `incarnation` (tăng mỗi lần ghi), ba trường trên, và CRC. Mỗi lần ghi đè slot cũ hơn rồi sync. Khi khởi động, slot hợp lệ có `incarnation` lớn nhất là trạng thái hiện tại. Ghi bị xé chỉ làm hỏng slot đang ghi, và lần ghi đó chưa được trả lời nên không ai dựa vào nó.

**C4 Coordinator hỏng thì không tham gia.** Nếu cả hai slot đều sai CRC, hoặc slot mới nhất hỏng mà slot kia có `incarnation` không liền trước, coordinator **từ chối mọi thao tác**, không reset về rỗng. Reset về rỗng là quên một lời hứa, và phá Paxos. Hệ chịu được 1 coordinator hỏng trong 3, vì vẫn còn đa số. Khôi phục coordinator hỏng là việc vận hành (M5), ngoài phạm vi M2a.

**C5 Miền lỗi.** Miền lỗi trong `value` lưu dạng cây (ADR-0014), không hard-code số tầng hay "3 AZ".

Tập coordinator không đổi lúc chạy. Không có membership change.

## Trade-off
- Giá phải trả:
  - Muốn đổi tập coordinator (thay máy, thêm AZ) thì phải dừng cụm và cấu hình lại.
  - Mỗi lần recovery tốn hai vòng RTT tới đa số coordinator, cộng sync đĩa.
  - Coordinator có đĩa hỏng sẽ đứng ngoài cho tới khi có người vận hành can thiệp. Thêm một coordinator hỏng nữa là không recovery được.
  - `peek` có thể trả giá trị cũ: bên gọi phải thử lại khi bị proxy hoặc log từ chối vì gen.
- Xét lại khi: vận hành (M5) cần thay coordinator khi cụm đang chạy, hoặc có giá trị thứ hai cần thứ tự toàn phần mà không gói được vào `CoreState`.

## Phương án đã loại
- **Raft nhỏ (ADR-0004 cũ):** cả một replicated log chỉ để giữ một giá trị.
- **Lưu `CoreState` trên log tier:** vòng tròn, vì muốn tìm log tier thì phải đọc `CoreState`.
- **Lease cho master:** phụ thuộc đồng hồ. Fence bằng khoá log (ADR-0017) đã đủ.
- **Đọc bằng `read(g)` cho mọi bên:** mỗi lần client đi tìm proxy lại nâng `promised_gen`, chặn master đang ghi. Vì vậy mới có `peek`.
- **Coordinator hỏng thì reset về rỗng:** đơn giản, nhưng quên lời hứa và có thể để hai giá trị khác nhau cùng được chốt.

## Đính chính 2026-12-08
Quyết định C1, C2, C5 và giá trị lưu không đổi; C3 và C4 được thay cách ghi và cách khởi động. Thân C3/C4 ở trên giữ nguyên làm lịch sử.

**Lỗ hổng.** C3 ghi luân phiên (mỗi lần ghi đè slot cũ hơn) và C4 chỉ có hai ca `Corrupt`: cả hai slot sai CRC, hoặc slot mới nhất hỏng mà slot kia không liền trước. Slot mới nhất đã trả lời bị bit rot, trong khi slot kia là lần ghi liền trước, thì không phân biệt được với một lần ghi bị xé chưa trả lời. Coordinator khởi động ở trạng thái cũ, lùi một lời hứa (`promised_gen`) đã trả lời, thay vì `Corrupt`; một `read` kế tiếp có thể bỏ lỡ giá trị đã chốt. Bằng chứng: `vsim repro --workload coord-register --seed 4534` (`bit_flip=1`), `read(59) returned value_gen 11 but gen 49 was already chosen`; test thuần `coord::tests::known_hole_rot_of_the_newest_acked_slot_reverts_silently` (ghi trong `docs/bug-catalog.md`, mục "Số đo phase 04").

**Quyết định (thay C3/C4).** Hai slot cố định, cùng chứa MỘT trạng thái, ghi tuần tự: slot A, `sync`, slot B, `sync`, rồi mới trả lời. `incarnation` giữ lại chỉ để chọn khi hai slot lệch. Khởi động: hai slot hợp lệ thì lấy `incarnation` lớn hơn (hai slot lệch chỉ khi crash giữa hai lần ghi, tức lần ghi chưa trả lời, nên bản mới hay cũ đều an toàn); đúng một slot hợp lệ thì dùng nó; cả hai không hợp lệ thì `Corrupt` (từ chối mọi thao tác, không reset về rỗng, như C4); cả hai trống thì chưa từng ghi gì. Sau khi chọn, ghi lại cả hai slot từ trạng thái đã chọn rồi mới nhận kết nối, để fault kế tiếp trên slot còn lại không làm mất trạng thái. Luật "incarnation liền trước" bỏ. Với một fault đĩa mỗi lần, ít nhất một slot luôn mang trạng thái đã trả lời.

**Giá.** Hai `sync` mỗi `read`/`write` của coordinator (trước là một), cộng hai lần ghi lại lúc khởi động. Coordinator không nằm trên đường commit (ADR-0015), chỉ ở đường recovery, nên không đụng hot path. Số đo: `docs/bug-catalog.md`, "Số đo phase 04".
