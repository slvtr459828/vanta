# Architecture Decision Records

Mỗi ADR ghi một quyết định đã chốt: bối cảnh, quyết định, cái giá phải trả (trade-off), điều kiện khiến phải xét lại, và các phương án đã loại.
ADR không được sửa nội dung sau khi `Accepted`. Muốn đổi thì viết ADR mới, rồi đánh dấu ADR cũ là `Superseded by NNNN`.

Template: [`0000-template.md`](0000-template.md)

| # | Quyết định | Trạng thái |
|---|---|---|
| [0001](0001-deterministic-simulation-tu-ngay-0.md) | Deterministic simulation từ ngày 0 | Accepted |
| [0002](0002-runtime-tu-viet-khong-tokio.md) | Runtime tự viết, không Tokio ở lõi; backend chọn bằng `cfg` | Accepted |
| [0003](0003-thread-per-core-moi-core-mot-process.md) | Thread-per-core: mỗi core là một process logic, giao tiếp qua Net | Accepted |
| [0004](0004-kien-truc-unbundled-thay-multi-raft.md) | Kiến trúc unbundled kiểu FDB thay Multi-Raft | Accepted (coordinator → 0016) |
| [0005](0005-commit-la-append-nguyen-tu-khong-2pc.md) | Commit = append nguyên tử vào log tier, không 2PC | Accepted |
| [0006](0006-strict-serializable-qua-resolver.md) | Strict serializable qua resolver kiểm tra range conflict | Accepted |
| [0007](0007-mot-region-sequencer-lam-tso.md) | 1 region, sequencer làm nguồn version | Accepted |
| [0008](0008-versioned-btree-thay-rocksdb.md) | Versioned B+tree tự viết thay RocksDB | Accepted (MVCC bền và snapshot → 0018) |
| [0009](0009-sql-hep-khong-cascades.md) | SQL hẹp, planner theo luật, không Cascades | Accepted |
| [0010](0010-pgwire-tu-viet-o-gateway.md) | PostgreSQL wire protocol tự viết ở gateway | Accepted |
| [0011](0011-rpc-tu-viet-khong-grpc.md) | RPC framed tự viết, không gRPC | Accepted |
| [0012](0012-gia-dinh-phan-cung-luu-tru.md) | Giả định phần cứng lưu trữ: FLUSH/FUA, nguyên tử 512B, ext4/xfs, x86_64 | Accepted (mô hình lỗi mở rộng ở 0018) |
| [0013](0013-kien-truc-trung-lap-va-duong-du-lieu.md) | Kiến trúc trung lập nền tảng và đường dữ liệu ngắn (A1–A6, D1–D3, K1) | Accepted |
| [0014](0014-tenant-lien-mach-log-nhieu-ben-doc.md) | Tenant là một khoảng key liền, log cho nhiều bên đọc (T1, L1) | Accepted |
| [0015](0015-duong-commit-m1-chuoi-version-grv.md) | Đường commit M1: chuỗi version, GRV trong proxy, thứ tự tuần tự (V1–V6) | Accepted (V1 giữa thế hệ, V3 → 0017) |
| [0016](0016-coordinator-la-quorum-register.md) | Coordinator là quorum register theo generation, không Raft | Accepted |
| [0017](0017-replicate-log-3-3-va-recovery-theo-the-he.md) | Log replicate 3/3, sequencer kiêm master, recovery chép lịch sử, phát hiện lỗi, checker (R1–R6) | Accepted |
| [0018](0018-engine-format-page-cow-durable-point.md) | Engine: format page, COW, durable point; quiesce lúc `open`, cửa sổ MVCC trong RAM (E-1..E-11) | Accepted |
