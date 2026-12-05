# Brainstorm: Vanta — distributed relational DB tự xây

Ngày: 2026-12-05 · Trạng thái: đã chốt hướng, chờ plan

## Bối cảnh & ràng buộc (đã xác nhận)

- Mục tiêu: nền cho dự án khác; không áp lực thương mại; tham vọng sở hữu toàn bộ lõi (kể cả storage engine).
- Nguồn lực: 1 người, dài hạn.
- SQL: hẹp, distributed-first (CRUD theo key, secondary index, join qua key colocate). Không Cascades.
- Topology: 1 region, 3 AZ. Không multi-region.
- Yêu cầu: scale ngang read+write, ACID strict serializable, chịu lỗi node/mạng/đĩa, tự phục hồi.

## Phản biện đề xuất ban đầu

| Vấn đề | Hệ quả | Xử lý |
|---|---|---|
| "MVCC+OCC+2PC+TSO" không phải một protocol | Tự ghép protocol → bug correctness ẩn nhiều năm | Chọn một kiến trúc đã kiểm chứng, chép đúng |
| Cascades + "SQL hẹp" mâu thuẫn | Nhiều năm công cho thứ không cần | Rule-based planner + chọn index |
| M1 single-node SQL trước, KV phân tán sau | MVCC single-node phải viết lại | Transactional KV phân tán trước, SQL sau |
| Jepsen ở M4 | Bug phát hiện quá muộn, kiến trúc đã cứng | Deterministic simulation từ ngày 0 |
| Tokio + gRPC | Không deterministic → không simulation được | Runtime tự viết, 2 impl: real (io_uring) + sim |
| raft-rs ≈ 10% công Multi-Raft | Split/merge/conf-change/lease là phần khó thật | Xem quyết định kiến trúc bên dưới |

## Quyết định kiến trúc lớn: unbundled (mô hình FDB) thay Multi-Raft

| | **Unbundled** (sequencer · resolver · log · storage) | Multi-Raft (TiKV/CRDB) |
|---|---|---|
| Commit đa shard | Một lần append nguyên tử vào log tier tại một version → **không có 2PC** | 2PC + intent + txn record + intent resolution + deadlock/push |
| Serializable | Resolver kiểm tra read-range vs write đã commit trong (read_v, commit_v] — đơn giản, chứng minh được | Timestamp cache + read refresh, nhiều trường hợp biên |
| Số protocol phân tán | 1 commit path + 1 recovery protocol (epoch) | N Raft group + split/merge + 2PC + lease |
| Lỗi tầng txn | Recovery toàn cụm vài giây (pause ghi) | Cục bộ theo range |
| Scale ghi | Thêm proxy/resolver/log/storage; sequencer batch (chỉ cấp version) | Thêm range |
| Khả năng 1 người làm đúng | Cao hơn rõ rệt | Thấp |

**Chọn unbundled.** Lý do: ít protocol hơn = ít trạng thái hơn = mới có thể đúng với 1 người. Raft chỉ dùng cho **một** nhóm coordinator nhỏ (lưu cấu hình/epoch) — dùng raft-rs hoặc tự viết, chạy trong sim.

Lý do thay RocksDB trở nên hợp lý trong kiến trúc này: log tier đã là WAL và điểm bền vững → storage engine **không cần WAL, không cần fsync trên đường commit**, chỉ là materialization áp dụng từ log, rebuild được từ replica. Engine đơn giản hơn RocksDB rất nhiều về yêu cầu.

## Stack chốt

| Thành phần | Chọn | Ghi chú |
|---|---|---|
| Ngôn ngữ | Rust | |
| Runtime | Tự viết, thread-per-core; trait I/O hẹp (Net, Disk, Clock, Rng) | 2 impl thật: io_uring (prod) + sim (test). Không Tokio ở lõi |
| Testing | Deterministic simulation + fault injection (buggify) + history checker kiểu Elle | Cổng ra của MỌI milestone |
| Version/TSO | Sequencer (version = timestamp), HA qua recovery epoch | Đủ cho 1 region |
| Conflict | Resolver phân vùng theo key range, cửa sổ write gần đây trong RAM | Abort nếu bất kỳ resolver nào báo xung đột; chấp nhận false conflict |
| Durability | Log server, replicate đồng bộ qua 3 AZ trước khi ack | |
| Storage engine | Versioned B+tree tự viết (kiểu Redwood): COW page, MVCC native, prefix compression, checksum mỗi page | Thay RocksDB |
| Phân phối dữ liệu | Shard theo range, team replica qua AZ, split/move do data distributor | Không Raft per shard |
| Coordinator | 1 nhóm Raft nhỏ | Chỉ metadata/epoch |
| Relational layer | Tuple encoding giữ thứ tự; key = `tenant_id` → table → pk; index cùng txn | Colocate theo tenant mặc định |
| Schema change | Protocol F1 (các trạng thái trung gian), schema versioned trong DB | |
| SQL | sqlparser-rs + rule-based planner + row executor | Không Cascades, không vectorized |
| Client | PostgreSQL wire tự viết ở gateway (protocol nhỏ) | Tránh phụ thuộc tokio của crate pgwire vào lõi |
| Internal RPC | Framed binary tự viết trên trait Net | Không gRPC (không sim được) |
| Backup/PITR | Log archive + snapshot storage → S3 | Restore test định kỳ |
| Observability | Metrics/trace export ở rìa | |

## Cải tiến so với FDB

- RW txn vẫn giới hạn cửa sổ resolver (mặc định ~5–10s, cấu hình được) — phù hợp SQL hẹp, là kỷ luật thiết kế.
- **Read-only snapshot dài**: MVCC lưu bền trong B+tree (FDB chỉ giữ 5s trong RAM) → báo cáo/backup/scan dài không bị giới hạn 5s.

## Milestone (mỗi cái chỉ đóng khi sim chạy hàng triệu seed sạch có fault injection)

- **M0 — Runtime + simulator**: executor tất định, Net/Disk/Clock/Rng sim, tiêm lỗi (mất gói, partition, torn write, bit flip, clock skew), tái hiện theo seed. Chưa có DB.
- **M1 — Txn pipeline 1 tiến trình**: sequencer, resolver, log, storage (in-RAM) ; API KV strict serializable; history checker.
- **M2 — Phân tán + recovery**: log tier replicate, coordinators (Raft), recovery epoch, nhiều proxy/resolver.
- **M3 — Storage engine**: versioned B+tree trên Disk trait; data distribution: split, move, repair replica khi corrupt.
- **M4 — Relational**: tuple encoding, schema, index, F1 schema change, SQL hẹp, pgwire.
- **M5 — Hardening**: backup/PITR, rolling upgrade, Jepsen trên cluster thật, benchmark.

## Trade-off (chấp nhận, ghi nhận)

- Lỗi ở tầng txn → recovery toàn cụm vài giây. Xét lại khi: yêu cầu p99 availability ghi không chịu được pause giây.
- RW txn bị chặn thời lượng. Xét lại khi: workload thật cần txn ghi dài (chưa thấy trong SQL hẹp).
- Không dùng hệ sinh thái Tokio/gRPC ở lõi. Xét lại khi: không bao giờ, nếu muốn giữ simulation.
- 1 region. Xét lại khi: cần multi-region — đổi sang HLC là thay đổi kiến trúc, không phải tham số.

## Nợ

Không có nợ (chưa có code).

## Rủi ro thật

- Thời gian: 1 người, nhiều năm. Dự án chính **không được chặn** chờ Vanta: viết nó trên đúng tập SQL hẹp, chạy tạm trên PostgreSQL (schema có `tenant_id` đầu PK) → chuyển sang Vanta rẻ vì cùng tập con.
- Simulator sai (không mô phỏng một loại lỗi) → cảm giác an toàn giả. Giảm thiểu: Jepsen thật ở M5, đối chiếu loại lỗi sim với lỗi quan sát thực tế.
- Storage engine tự viết là nguồn mất dữ liệu số 1. Giảm thiểu: checksum page, scrub nền, so sánh chéo giữa replica.

## Tiêu chí thành công

- Sim: ≥10⁷ seed/milestone không vi phạm strict serializability (checker), không mất commit đã ack.
- Mất 1 AZ: ghi tiếp tục sau recovery < 5s; không mất dữ liệu đã ack.
- Corrupt page: phát hiện và tự sửa từ replica, không lộ ra client.
- Scale: throughput ghi tăng gần tuyến tính khi thêm log/storage server (đến khi sequencer bão hoà).

## KHÔNG làm (đã loại, có lý do)

- Multi-Raft per range: quá nhiều protocol cho 1 người.
- Percolator/2PC: không cần khi commit là một append nguyên tử.
- Cascades, vectorized executor, tương thích Postgres rộng: mâu thuẫn SQL hẹp.
- Tokio/gRPC ở lõi: phá determinism.
- RocksDB: yêu cầu storage trong kiến trúc này đơn giản hơn RocksDB giải quyết; tự viết B+tree versioned khớp hơn.
- Multi-region, HLC.
