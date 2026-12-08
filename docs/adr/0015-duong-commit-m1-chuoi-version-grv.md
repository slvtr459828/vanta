# 0015 — Đường commit M1: chuỗi version, GRV trong proxy, thứ tự tuần tự

- Trạng thái: Accepted (V1 giữa các thế hệ, V3: Superseded by 0017)
- Ngày: 2026-12-05

## Bối cảnh
M1 dựng đường commit unbundled (ADR-0004/0005/0006/0007): client → proxy → sequencer, resolver, log → storage, mỗi vai trò một process sim qua `Net` và RPC. Net có thể rớt kết nối, chia/gộp khúc và partition, nên một message `get_version`, `resolve` hay `append` có thể mất hoặc đến hai lần. Nếu protocol không mang đủ thông tin để phát hiện thủng hay trùng lặp, log, resolver và storage sẽ áp lệch mà không biết. Các điểm dưới đây quyết định hình dạng message và bất biến mà phase 02/03 khoá bằng golden fixture (ADR-0013 D2), nên phải chốt trước khi viết code.

Ràng buộc: ADR-0014 L1. Bản ghi log là `(version, mutation theo key)` tự đủ nghĩa, bên đọc kéo từ version bất kỳ còn được giữ, log không giả định có đúng một bên đọc. Mọi điều dưới đây giữ hình dạng đó; storage ở M1 chỉ là bên đọc duy nhất, không phải hằng số của format.

## Quyết định
**V1 Chuỗi version.** Protocol mang `(prev, v)`. Sequencer cấp `v = max(prev + 1, now_µs)` theo đồng hồ của chính nó (1 version = 1 µs giả lập, như FDB), nên cửa sổ `too_old` của resolver có nghĩa thời gian. Điều này làm rõ ADR-0007 chứ không trái nó: thứ tự vẫn chỉ do sequencer quyết (đơn điệu nhờ `max`), đồng hồ chỉ chọn độ lớn của `v`. Đồng hồ cục bộ có thể lệch hay trôi (fault-model); thang đo chỉ cần đơn điệu, không cần khớp đồng hồ của ai khác. `get_version(req_id)` idempotent: sequencer nhớ cấp phát gần nhất `req_id → (prev, v)` và trả lại đúng cặp đó cho retry. **Version đã cấp không bao giờ bị bỏ:** proxy giữ batch cùng `(prev, v)` và retry resolver/log mãi tới khi log ack. Resolver và log từ chối batch có `prev` không khớp version cuối của mình thay vì áp lệch, storage áp theo chuỗi `(prev, v)` khi kéo log; retry cùng `(prev, v)` là trùng lặp hợp lệ và được trả lại kết quả cũ.

**V2 Một batch đang bay.** Proxy chỉ có tối đa một batch chưa được log ack. Đây là bất biến mà cache dedupe của resolver và log dựa vào: mỗi bên chỉ cần nhớ kết quả của batch gần nhất, vì mọi retry đến từ batch đang bay duy nhất.

**V3 GRV.** GRV bằng `committed_version` của proxy (một proxy, không recovery). Khi rảnh, proxy phát **batch rỗng định kỳ** (heartbeat, chu kỳ ≪ WINDOW) để `committed_version` luôn nằm trong cửa sổ resolver; nếu không, transaction mới nhận read version đã quá cũ và bị `too_old` oan. Batch abort hết vẫn đi qua log như batch rỗng, nên chuỗi version không thủng.

**V4 Thứ tự tuần tự.** Một batch trong log là `Vec<TxnSlice>`: mutation của từng transaction được chấp nhận, theo thứ tự trong batch. Thứ tự tuần tự toàn cục là `(cv, idx)`. Resolver xét xung đột trong batch theo đúng thứ tự này; storage áp đúng thứ tự này; checker kiểm theo đúng thứ tự này. Ba bên cùng một thứ tự nên không có chỗ cho bất đồng về "ai trước ai".

**V5 Outcome phía client.** Mọi lỗi RPC (timeout, reset, decode) sau khi đã bắt đầu gửi `commit` cho kết quả `Unknown`. `Aborted` chỉ khi client chưa gọi `commit`, hoặc nhận lý do tường minh: verdict `Conflict` hay `TooOld` của resolver cho `commit`, hoặc `FutureVersion` của storage cho một lần đọc (storage chờ `applied ≥ rv` quá timeout). `FutureVersion` là lỗi đọc, không phải verdict commit: client abort cả transaction trước khi gọi `commit`. Client không tự retry commit sau `Unknown` (`commit_unknown_result`): retry có thể áp transaction hai lần, và chỉ tầng trên, biết transaction idempotent hay không, mới quyết được.

**V6 Ground truth cho checker.** Sau heal, checker chạy một **commit barrier** (một commit nhỏ qua proxy) rồi mới `pull` log bằng đúng RPC mà storage dùng. Vì proxy append theo chuỗi (V2), mọi batch cũ đã vào log trước barrier, nên log lúc đó chứa mọi transaction đã được chấp nhận, kể cả loại client thấy `Unknown`. Không cần RPC debug hay `cfg(vanta_sim)` trong crate domain. Điều kiện: workload dừng mọi client của history trước barrier. Một `commit` cũ còn bị giữ trên Net có thể tới proxy sau barrier và được append với `cv > cv(barrier)`; nó nằm ngoài log đã kéo. Checker coi nó là chưa commit, và điều đó đúng: outcome của nó trong history chỉ có thể là `Unknown` (hoặc chưa có response), và không lần đọc nào trong history xảy ra sau barrier để thấy nó.

## Trade-off
- **Giá phải trả:**
  - Log không bao giờ cắt ở M1, bộ nhớ tăng theo độ dài một run (bị chặn bởi thời gian giả lập của seed). Storage restart kéo lại từ version 0.
  - Một batch đang bay làm throughput commit bị chặn bởi một vòng RTT resolver + log mỗi batch; bù bằng batching nhiều transaction vào một batch.
  - Retry vô hạn trên `(prev, v)` nghĩa là proxy bị kẹt khi log hay resolver không về nữa. Ở M1 điều này đúng: các vai trò đó không crash (fault-model, mục M1), và partition có heal.
  - Heartbeat sinh batch rỗng khi rảnh: tốn một ít tải đều đặn.
  - GRV bằng một proxy là điểm đơn; không có chỗ cho nhiều proxy cho tới M2.
- **Xét lại khi:** M2 có nhiều proxy (GRV phải xác nhận thế hệ còn sống), có recovery theo epoch (chuỗi `(prev, v)` cần cắt và mở thế hệ mới), hoặc storage bền (log cắt theo bên đọc chậm nhất, ADR-0014 L1).

## Phương án đã loại
- **GRV là vai trò riêng:** thêm một process và một đường đồng bộ `committed_version`; GRV cũ phá tính strict serializable. Chưa có người dùng thứ hai.
- **Retry commit tự động trong client:** áp transaction hai lần sau timeout khi lần đầu thật ra đã thành công.
- **Version không chuỗi (chỉ `v`):** sau khi Net reset, message mất, log/resolver/storage không có cách phát hiện thủng hay trùng, và áp lệch.
- **Version bước cố định (+1 mỗi batch):** cửa sổ `too_old` đo bằng số batch, không có nghĩa thời gian; WINDOW 5 s giả lập vô nghĩa.
- **Proxy bỏ version khi lỗi:** thủng chuỗi; chỉ recovery theo epoch (M2) mới lấp được.
- **RPC `drain` hoặc debug riêng cho checker:** thêm endpoint chỉ để test, trái guardrails; commit barrier và pull sẵn có đã đủ.
