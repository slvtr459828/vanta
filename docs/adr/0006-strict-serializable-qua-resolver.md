# 0006 — Strict serializable qua resolver kiểm tra range conflict

- Trạng thái: Accepted
- Ngày: 2026-12-05

## Bối cảnh
Chỉ có MVCC thì mới được Snapshot Isolation, vẫn dính write skew. Còn serializable dựa trên khoá thì cần khoá theo predicate và phát hiện deadlock.

## Quyết định
Mỗi transaction khai báo **read conflict range** (tự sinh từ các lần đọc, kể cả range scan, nên chặn được phantom) và **write conflict range**. Resolver abort transaction T nếu một transaction đã commit với version nằm trong khoảng (read_version của T, commit_version của T] có write range giao với read range của T. Resolver được phân vùng theo key range; nếu bất kỳ resolver nào báo xung đột thì transaction bị abort. Ta chấp nhận false conflict: resolver có thể đã ghi nhận write của một transaction mà resolver khác abort. Read version được lấy qua GRV, và GRV phải xác nhận thế hệ hiện tại còn sống, để giữ được tính "strict" qua các lần recovery.

## Trade-off
- Giá phải trả: false conflict khi có nhiều resolver. Khi tải tranh chấp cao, transaction bị abort và phải retry (OCC). Cửa sổ write gần đây phải nằm trong RAM của resolver.
- Xét lại khi: đo được tỷ lệ abort cao trên workload thật. Khi đó cân nhắc giảm tranh chấp ở tầng schema, hoặc thêm phần chỉ báo trước ý định ghi (hint), chứ không quay về dùng khoá.

## Phương án đã loại
- SSI kiểu PostgreSQL: cần theo dõi rw-dependency phân tán.
- Khoá 2 pha (2PL): cần phát hiện deadlock phân tán.
