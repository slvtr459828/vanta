# Roadmap Vanta

Nguồn: `plans/reports/brainstorm-261205-vanta-distributed-db.md`, `docs/adr/`.

**Luật đóng milestone:** mỗi milestone chỉ đóng khi workload của nó chạy trong simulator sạch qua số seed mục tiêu, với fault injection bật. Ngoài ra không có lỗi bất tất định nào: cùng seed phải ra cùng trace digest.

Ước lượng tính theo tuần full-time-equivalent của 1 người. Đây là con số định hướng, không phải cam kết.

| M | Tên | Ước lượng | Phụ thuộc |
|---|---|---|---|
| M0 | Runtime tất định + simulator | 12–15 tuần | — |
| M1 | Đường transaction, không replicate, không recovery | 18–22 tuần | M0 |
| M2 | Phân tán + recovery theo epoch | 14–20 tuần | M1 |
| M3 | Storage engine + phân phối dữ liệu | 20–30 tuần | M2 |
| M4 | Tầng relational + SQL hẹp + pgwire | 16–24 tuần | M3 (lấy M2 làm nền tối thiểu) |
| M5 | Hardening vận hành | liên tục | M4 |

---

## M0 — Runtime tất định + simulator
Plan chi tiết: `plans/261205-m0-runtime-simulator/plan.md`.

- **Mục tiêu:** có executor riêng; có backend `sim` (Net, Disk, Clock, Rng, fault domain Cluster→AZ→Machine→Process, tiêm lỗi) và backend `real` tối thiểu (io_uring, TCP); có harness chạy theo seed kèm coverage; có rào chắn tất định.
- **Cổng ra:**
  - catalog lỗi (gồm cả bug kết hợp nhiều lỗi) đều bị bắt; có báo cáo tỷ lệ bắt bug giữ kín;
  - gate theo tầng: 10⁴ seed mỗi PR, 10⁵ seed mỗi workload làm gate, 10⁶ seed soak;
  - tỷ lệ seed bất tất định = 0, kiểm ở process mới;
  - bộ test semantics chung xanh trên cả hai backend.
- **Giả định phần cứng:** ADR-0012.
- **KHÔNG làm:** bất cứ gì liên quan tới DB; các fault chưa có bug chứng minh (xem M2, M3).

## M1 — Đường transaction, không replicate, không recovery
**Đã đóng 2026-12-06** — kết quả: `plans/261205-m1-duong-transaction/plan.md` mục "Kết quả exit gate M1".

Plan chi tiết: `plans/261205-m1-duong-transaction/plan.md`. Ngữ cảnh đã chốt: `plans/reports/brainstorm-261205-m1-duong-transaction.md`. Đường commit: ADR-0015.

- **Thành phần:** sequencer (cấp version), commit proxy (kiêm GRV, lấy read version), resolver (kiểm tra xung đột theo khoảng key, cửa sổ write gần đây nằm trong RAM), log (một bản, trong RAM), storage (MVCC trong RAM). Mỗi vai trò một bản và là **một process sim riêng**, giao tiếp qua `Net` bằng RPC framed tự viết (ADR-0011). Không phải task gọi qua channel trong một process: nếu vậy format (ADR-0013 D2) rỗng và nợ Net không trả được.
- **API:** KV với `get`, `get_range`, `set`, `clear_range`, `commit`, và read/write conflict range tường minh. Timeout hoặc lỗi RPC sau khi đã gửi `commit` trả `commit_unknown_result`; client không tự retry.
- **Checker:** witness theo version (thời gian thực, replay theo `commit_version`, kết quả chưa biết lấy từ log sau commit barrier), O(n log n). WGL chỉ còn kiểm chéo trên lịch sử nhỏ. Workload: random KV (gate chính), bank transfer (bảo toàn tổng), write-skew probe, register.
- **Mô hình lỗi M1:** `docs/fault-model.md`, mục "M1". Có: trễ và trễ đuôi, rớt kết nối, partition rồi heal, chia/gộp khúc, crash client, crash storage rồi restart (dựng lại từ log), buggify. Không: crash sequencer, proxy, resolver, log; crash máy; mất AZ (→ M2).
- **Cổng ra:**
  - 10⁶ seed sạch cho mỗi workload gate, fault bật. Nếu số đo cho thấy quá đắt thì giảm theo bảng của M0, kèm lý do.
  - Catalog bug M1 bắt đủ trong ngân sách (≤ 10⁴ seed cho bug đơn, ≤ 10⁵ cho bug kết hợp); báo tỷ lệ bắt bug giữ kín. Trong đó: resolver bỏ kiểm read range phải bị checker bắt.
  - ADR-0013 D2: mọi message có golden byte fixture và `FORMAT_EPOCH`; decode toàn phần, fuzz trong sim xanh; `golden/allocs.txt` có workload M1.
  - Determinism: process mới, debug và release, x86_64 và aarch64.
  - Nợ Net đã xoá khỏi `docs/net-contract.md` (chế độ chia/gộp khúc bật trong swarm).
- **Format log (ADR-0014 L1):** bản ghi `(version, mutation theo key)`, bên đọc kéo từ version bất kỳ; cắt log theo bên đọc chậm nhất (M1 không cắt, ADR-0015).
- **KHÔNG làm:** replicate, persist, recovery, SQL, nhiều proxy/resolver/storage, crash các vai trò lõi của đường commit.

## M2 — Phân tán + recovery theo epoch
- Log tier replicate đồng bộ qua 3 AZ, không trả ack trước khi đủ bản sao.
- Coordinator: một nhóm Raft nhỏ giữ cấu hình và epoch.
- Recovery: khoá (lock) thế hệ cũ, chọn điểm version phục hồi, dựng thế hệ mới.
- Nhiều commit proxy, nhiều resolver phân vùng theo key range. GRV phải xác nhận thế hệ còn sống để giữ strict serializability qua recovery.
- **Fault mới (mỗi fault đi kèm một bug chứng minh):** pause process (spec đã chốt ở M0, bug: lease hết hạn trong lúc pause), băng thông giới hạn.
- **Cổng ra:** 10⁷ seed sạch với partition, crash, mất AZ. Commit đã ack không bao giờ mất. Sau khi mất 1 AZ, ghi phục hồi trong dưới 5 giây (thời gian giả lập).
- **KHÔNG làm:** storage bền vững, split/move shard.

## M3 — Storage engine + phân phối dữ liệu
- **Engine:** versioned B+tree, page copy-on-write, checksum từng page, prefix compression, MVCC lưu bền. Engine không có WAL: log tier đóng vai WAL. Chạy trên trait `Disk`, kể cả trong sim.
- **Phân phối dữ liệu:** shard theo range, mỗi shard có một team replica trải qua các AZ. Shard tự split và move theo kích thước và tải. Replica bị corrupt thì sửa từ replica khác. Có scrub chạy nền.
- **Snapshot chỉ đọc kéo dài** dựa trên MVCC lưu bền.
- **Fault mới (mỗi fault đi kèm một bug chứng minh):** misdirected write, latent sector error, đĩa đầy.
- **Kiểm độ bền trên đĩa thật:** dm-log-writes hoặc dm-flakey (replay mọi điểm crash), hoặc cắt điện VM. Bổ sung cho sim, không thay thế sim.
- **Cổng ra:** 10⁷ seed sạch với torn write, bit flip, misdirected write, và lỗi fsync. Không có page hỏng nào lọt tới client. Kiểm trên đĩa thật đạt.
- **KHÔNG làm:** nén dữ liệu, tiering.

## M4 — Tầng relational + SQL hẹp
- Tuple encoding giữ thứ tự. Key gồm `tenant_id` → table → pk. Index được cập nhật trong cùng transaction. Mọi key của tenant, kể cả index, catalog, metadata, nằm dưới tiền tố tenant (ADR-0014 T1).
- Catalog có version. Schema change online theo protocol F1.
- SQL: dùng `sqlparser-rs` để parse, planner dựa trên luật kèm chọn index, executor theo hàng. Có danh sách cấm (deny-list) các truy vấn đi xuyên tenant nếu không khai báo tường minh.
- Gateway nói PostgreSQL wire protocol (tự viết, ADR-0010). Client retry khi gặp lỗi `40001`.
- **Cổng ra:** workload SQL chạy trong sim sạch. Driver `psql`, `sqlx`, `psycopg` chạy được tập con đã công bố.
- **KHÔNG làm:** Cascades, vectorized, stored procedure, trigger.

## M5 — Hardening
- Backup (log archive cùng snapshot) lên S3, PITR, kiểm tra restore định kỳ.
- Rolling upgrade, metrics và trace.
- Jepsen trên cụm thật để đối chiếu mô hình lỗi của sim với thực tế.
- Benchmark kiểu TPC-C, chỉ sau khi đã có tính đúng.

## Không thuộc roadmap (cố ý)
- Multi-region, HLC, OLAP, tương thích PostgreSQL rộng, Multi-Raft, 2PC.
- Đổi ý về bất kỳ mục nào ở trên thì phải có ADR mới thay thế ADR cũ.
