# Vì sao có Vanta

Vanta là một relational database phân tán, OLTP-first, viết bằng Rust, do một người xây, không áp lực thương mại. Nó tồn tại để làm nền cho các dự án khác: một nơi đặt dữ liệu mà ta hiểu đến từng byte và tin được khi node chết, mạng đứt, đĩa hỏng.

Tài liệu này nói **cách nghĩ**, không nói chi tiết. Chi tiết nằm trong `docs/adr/` và `docs/roadmap.md`.

## 1. Đúng là bất biến, mọi thứ khác là biến số

Một DB trả lời sai thì không còn là DB. Hiệu năng, tính năng, độ tương thích đều được tối ưu **bên trong** ràng buộc đúng, không bao giờ đổi lấy nó.

"Đúng" ở Vanta có nghĩa cụ thể:

- **Strict serializability**: mọi transaction trông như chạy tuần tự theo đúng thứ tự thời gian thật.
- **Commit đã ack thì không mất**, trong mô hình lỗi đã công bố (mất tối đa một AZ trong ba).
- **Lỗi phải lộ ra, không được lặng im**: dữ liệu hỏng được phát hiện bằng checksum, không bao giờ trả về cho client như thể là dữ liệu tốt.

## 2. Simulation là xương sống, không phải phụ kiện

Ta không tin một hệ phân tán chỉ vì đã đọc kỹ code. Ta tin nó vì đã thấy nó sống sót qua hàng triệu lịch sử lỗi có chủ đích, và **tái hiện được từng lịch sử bằng một con số seed**.

Vì vậy, thứ đầu tiên Vanta xây (M0) chưa phải là database. Đó là runtime tất định cùng bộ giả lập mạng, đĩa, đồng hồ và tiến trình. Mọi dòng code lõi về sau đều chạy được trong simulator. Một tính năng chưa chạy qua simulator thì chưa được coi là tồn tại.

Hệ quả: ta tự viết runtime, không dùng Tokio hay gRPC ở lõi. Đây không phải vì thích tự làm, mà vì không có cách nào khác để giữ tính tất định.

## 3. Loại bỏ protocol trước khi làm cho protocol đúng

Mỗi protocol phân tán là một không gian trạng thái phải chứng minh. Ít protocol thì ít trạng thái. Ít trạng thái thì mới có thể đúng, nhất là khi chỉ có một người.

Vì thế Vanta theo mô hình **unbundled** của FoundationDB: sequencer, resolver, log, storage. Không dùng Multi-Raft theo từng range. Commit trên nhiều shard là **một lần append nguyên tử**, nên không có 2PC, không có intent, không phải phân xử khoá.

Câu hỏi mạnh không phải "làm 2PC nhanh hơn thế nào", mà là "tại sao lại cần 2PC".

## 4. Tự sở hữu phần lõi, dùng lại phần không tạo đòn bẩy

Phần lõi ta tự viết: runtime, simulator, đường commit, storage engine, tầng relational. Đây là nơi correctness và hiệu năng được quyết định.

Phần không tạo đòn bẩy ta dùng lại: parser SQL (`sqlparser-rs`), các primitive mã hoá. Tự viết lại những thứ này không làm Vanta đúng hơn hay nhanh hơn.

## 5. SQL hẹp là kỷ luật, không phải thiếu sót

Vanta chọn **distributed-first**:

- Dữ liệu colocate theo tenant.
- Join đi qua key colocate.
- Transaction đọc-ghi ngắn.
- Không có optimizer kiểu Cascades, không chạy được mọi truy vấn PostgreSQL.

Bù lại là độ trễ dự đoán được và khả năng scale thật. Một truy vấn chạy chậm vì phải đi qua mạng mười lần thì tốt hơn là đừng cho phép viết nó.

## 6. Thành thật về giới hạn

- **Một region, ba AZ.** Multi-region là một kiến trúc khác, không phải một tham số.
- **Tầng transaction gặp lỗi thì cả cụm dừng ghi vài giây để phục hồi.** Đây là cái giá đã biết của mô hình unbundled.
- **Replication không thay thế backup.**

Mọi trade-off được ghi trong ADR, kèm điều kiện khiến phải xét lại.

## 7. Vanta không phải là

- Một bản thay thế PostgreSQL.
- Một hệ OLAP.
- Một sản phẩm cạnh tranh với CockroachDB hay TiDB.
- Một nơi thử nghiệm protocol mới. Ta chép những gì đã được chứng minh, và sáng tạo ở cách ghép chúng với nhau.

## Cô đọng

```
Đúng trước, nhanh sau.
Simulator trước, database sau.
Bớt protocol trước khi tối ưu protocol.
Bớt bước trước khi tối ưu bước.
Hẹp mà chắc hơn rộng mà mờ.
```
