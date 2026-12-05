# 0014 — Tenant là một khoảng key liền, log cho nhiều bên đọc

- Trạng thái: Accepted
- Ngày: 2026-12-05

## Bối cảnh
Multi-region không có trong roadmap. Nhưng có hai hình thức multi-region không đụng tới ADR-0004/0005/0007:
- **DR:** mỗi lúc chỉ một region nhận ghi, log được đẩy sang region khác.
- **Tenant có region nhà:** mỗi region chạy một cụm độc lập, một lớp điều phối ánh xạ `tenant_id` sang region.

Cả hai chỉ rẻ nếu format log (M1) và cách mã hoá key (M4) không chặn đường. Hai format này đều chưa tồn tại. Nếu chúng ra đời sai hình dạng thì về sau phải sửa data model, và đó là phần đắt nhất để sửa.

ADR-0007 ghi "multi-region cần HLC". Câu đó chỉ đúng với multi-region mà mọi region đều nhận ghi. Hai hình thức trên vẫn chỉ có một sequencer cấp version cho mỗi khoảng key, nên không cần HLC.

## Quyết định
**T1 Tenant là một khoảng key liền.** Mọi byte thuộc về một tenant đều nằm dưới tiền tố mã hoá `tenant_id`: hàng, index phụ, catalog của tenant, và metadata của tenant (counter, sequence…). Dữ liệu của một tenant vì vậy là đúng một khoảng `[prefix(t), prefix(t+1))`. Key hệ thống, tức thứ không thuộc tenant nào, nằm trong một tiền tố riêng, không trùng với bất kỳ tenant nào. Mã hoá `tenant_id` có độ rộng cố định và giữ thứ tự (ADR-0013 A1). Độ rộng cụ thể chốt ở M4. Tầng KV (M1–M3) vẫn coi key là byte mờ: T1 ràng buộc tầng relational, không ràng buộc KV.

**L1 Log là chuỗi mutation logic, đánh địa chỉ theo version, cho nhiều bên đọc.**
- Mỗi bản ghi log là `(version, mutation theo key)`. Bản ghi tự đủ nghĩa, không tham chiếu trạng thái cục bộ của storage nào (page id, offset).
- Bên đọc kéo log từ một version bất kỳ còn được giữ. Log không giả định có đúng một bên đọc.
- Phần đầu log chỉ được cắt khi mọi bên đọc đã đăng ký đều báo đã bền tới version đó.

Ở M1, log là một bản trong RAM với đúng một bên đọc, nhưng API và format vẫn theo hình dạng này.

**Phạm vi của ADR-0007.** Sequencer làm nguồn version vẫn đứng vững với DR một-region-ghi và với tenant có region nhà. HLC chỉ cần khi một khoảng key nhận ghi ở nhiều region. Trường hợp đó đã bị loại (xem bên dưới).

## Trade-off
- **Giá phải trả:**
  - Mọi key của tenant dài thêm phần tiền tố. Prefix compression (M3) bù phần lớn chi phí này.
  - Catalog bị chia theo tenant, nên truy vấn metadata xuyên tenant, ví dụ liệt kê bảng của mọi tenant, phải quét nhiều khoảng.
  - Log logic không cho phép gửi page vật lý sang region khác. Bên đọc ở xa phải tự áp mutation.
  - Cắt log phụ thuộc bên đọc chậm nhất: một bên đọc chết mà không huỷ đăng ký sẽ giữ log phình ra. Vì vậy phải có cơ chế huỷ đăng ký khi bên đọc hết hạn, làm cùng lúc với bên đọc thứ hai.
- **Xét lại khi:** cần transaction xuyên tenant như một tính năng chính thức (T1 không chặn việc này, nhưng tenant có region nhà sẽ mất tác dụng), hoặc đo được rằng log logic là nút thắt so với replicate theo page.

## Không quyết ở đây
- Lên lịch multi-region, log router, satellite log, failover giữa các region. Đây vẫn là mục "không thuộc roadmap", và cần một ADR riêng khi được lên lịch.
- Cấu hình topology của coordinator (M2) chỉ được ghi một lưu ý: lưu miền lỗi dưới dạng cây, không hard-code số tầng hay "3 AZ".

## Phương án đã loại
- **Một DB toàn cầu, ghi ở mọi region, strict serializable** (kiểu Spanner hay CockroachDB): cần timestamp toàn cầu và consensus theo range với leader ở nhiều region, ngược với ADR-0004/0005/0007. Bất kể kiến trúc nào, mỗi commit chạm dữ liệu toàn cầu cũng tốn ít nhất một RTT giữa các region. Tenant có region nhà né giới hạn này bằng cách không cho dữ liệu trở thành toàn cầu.
- **Catalog toàn cục chung cho mọi tenant:** chuyển một tenant sẽ phải tách catalog ra khỏi khoảng key của nó, và mọi DDL của tenant sẽ tranh chấp trên cùng một khoảng key.
- **Log vật lý (page) làm format replicate:** buộc mọi bên đọc phải có cùng layout engine, và gắn format log vào engine M3.
