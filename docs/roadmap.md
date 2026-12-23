# Roadmap Vanta

Nguồn: `plans/reports/brainstorm-261205-vanta-distributed-db.md`, `docs/adr/`.

**Luật đóng milestone:** mỗi milestone chỉ đóng khi workload của nó chạy trong simulator sạch qua số seed mục tiêu, với fault injection bật. Ngoài ra không có lỗi bất tất định nào: cùng seed phải ra cùng trace digest.

Ước lượng tính theo tuần full-time-equivalent của 1 người. Đây là con số định hướng, không phải cam kết.

| M | Tên | Ước lượng | Phụ thuộc |
|---|---|---|---|
| M0 | Runtime tất định + simulator | 12–15 tuần | — |
| M1 | Đường transaction, không replicate, không recovery | 18–22 tuần | M0 |
| M2a | Log replicate + coordinator + recovery theo thế hệ | 19–24 tuần | M1 |
| M3a | Engine bền thay storage RAM (một replica) — **xong** (2026-12-23) | 12–13 tuần | M2a |
| M3b | Team 3 replica, cắt log theo `D`, fetch từ peer, scrub cục bộ | chưa ước | M3a |
| M3c | Nhiều shard, bản đồ shard, split/move | chưa ước | M3b |
| M2b | Nhiều proxy, nhiều resolver theo key range | 4–6 tuần | M3, và một nút thắt đo được |
| M4 | Tầng relational + SQL hẹp + pgwire | 16–24 tuần | M3b, thứ tự với M3c chưa chốt (lấy M2a làm nền tối thiểu) |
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

## M2a — Log replicate + coordinator + recovery theo thế hệ
**Trạng thái: ĐÓNG 2026-12-13, mọi mục cổng ra đạt.** Bảng kết quả: `plans/261208-m2a-log-replicate-recovery/plan.md` mục "Kết quả exit gate M2a". Pause process (`FaultKind::Pause`) không làm, dời M3.

Ngữ cảnh đã chốt: `plans/reports/brainstorm-261208-m2-phan-tan-recovery.md` (gồm Red Team Review và Validation Log). Quyết định: ADR-0016 (coordinator, C1–C5), ADR-0017 (R1–R6).

- Log tier: 3 log server, bền trên `Disk`, ack commit khi đủ 3/3, giao cho storage theo `KCV`, mỗi gen một segment (R1).
- Coordinator: quorum register theo generation, tập tĩnh 3, có `peek` (ADR-0016). Không Raft.
- Recovery: sequencer kiêm master; khoá đi qua writer và ghi bền, `RV = min(end)` trên log không nghi ngờ, chép lịch sử `≤ RV` sang log thay thế, ghi `CoreState` mới (R2, R3). Phát hiện lỗi theo R5.
- GRV đi qua append bằng batch rỗng (R4). Một proxy, một resolver.
- **Worker trên mỗi máy:** master gửi `recruit(role, gen)`, worker dựng vai trò. Harness giữ sổ vai trò theo thế hệ; chaos chọn đích từ sổ này.

**Các bước, mỗi bước một cổng riêng** (N là số seed sạch mỗi workload gate, chốt ở phase 0, sàn N ≥ 10⁶):
- **Phase 0 — vertical slice:** một log bền + replicate tĩnh tối thiểu, đo seed/s để chốt N. Quyết `SEED_EPOCH` có tăng không. `FORMAT_EPOCH` tăng thì sinh lại toàn bộ golden fixture.
- **A0 — một log bền trên `Disk`:** segment theo gen, `recover()` quét CRC, cờ nghi ngờ, bản ghi khoá bền. Cổng: catalog bug B4/B5/B11 bị bắt; N seed sạch với torn write, bit flip, crash log.
- **A1 — replicate 3/3 tĩnh, chưa recovery:** ack 3/3, `KCV`, batch rỗng cho GRV, worker và sổ vai trò, đổi panic của M1 (proxy, client) thành lỗi có kiểu, harness ở AZ riêng, port và tên file theo vai trò + gen. Bug zombie dựng bằng message trễ dài. Cổng: N seed sạch, chưa crash vai trò lõi.
- **A2 — register chạy riêng:** C1–C5 với workload register riêng (nhiều ứng viên đua, coordinator crash, đĩa hỏng). Cổng: N seed sạch, catalog gồm "write thiếu điều kiện phase 2" và "reset khi hỏng".
- **A3 — recovery do harness kích:** R3 đủ 8 bước, `Sequencer::from(last)`, `Resolver::from(last)`, checker R6 (`(gen, RV)` trong history). Cổng: N seed sạch với crash mọi vai trò lõi, catalog gồm khoá không tuần tự, khoá không bền, storage thấy version > RV, cắt log từ zombie, `RV` tính cả log nghi ngờ.
- **A4 — master tự động:** R5, crash máy, mất AZ, partition theo AZ, cổng thời gian phục hồi. Pause process thật (`FaultKind::Pause`, sửa executor và digest) là **tuỳ chọn**: không làm ở M2a, **dời M3**. Cổng: như cổng ra M2a bên dưới.

- **Fault mới (mỗi fault đi kèm một bug chứng minh):** crash sequencer/proxy/resolver/log/coordinator, crash máy, mất AZ, partition theo AZ; pause dời M3 (không làm ở M2a).
- **Cổng ra M2a:**
  - N seed sạch mỗi workload gate với partition, crash, mất AZ. Commit đã ack không bao giờ mất.
  - **Thời gian phục hồi:** đo trong sim, từ lúc tiêm fault tới commit ack đầu tiên của thế hệ mới, ở profile trễ đã khai báo, lịch sử ≤ 64 MiB. p99 < 5 s giả lập. Có workload lịch sử dài riêng để chạm giới hạn này. Ngân sách chia theo bước: phát hiện (`T_fd`), khoá, chép, ghi register; báo số đo từng bước.
  - Determinism như M1; golden fixture và fuzz codec xanh với `FORMAT_EPOCH` mới.
- **Ước lượng:** 19–24 tuần, dựng từ danh sách việc của phase 0 và A0–A4, đã cộng 25% dự phòng. Plan chi tiết chốt lại con số.
- **KHÔNG làm:** storage bền vững, split/move shard, nhiều proxy/resolver (→ M2b), băng thông giới hạn (→ M3), đọc xuyên thế hệ, đổi tập coordinator lúc chạy, khôi phục coordinator có đĩa hỏng (→ M5), chép lịch sử chạy nền.

## M2b — Nhiều proxy, nhiều resolver
Đặt sau M3, và chỉ làm khi benchmark chỉ ra một proxy hoặc một resolver là nút thắt. Không nằm trên đường găng.
- N commit proxy, chuỗi `(prev, v)` xuyên proxy; ADR-0015 V2 thành một batch đang bay mỗi proxy.
- N resolver chia theo key range; false conflict theo ADR-0006.
- GRV gom `committed_version` từ mọi proxy, cộng xác nhận thế hệ (R4).
- **Cổng ra:** như M2a, cộng workload có tranh chấp xuyên vùng resolver.
- **KHÔNG làm:** như M2a.

## M3 — Storage engine + phân phối dữ liệu (tách M3a / M3b / M3c)
Ngữ cảnh đã chốt: `plans/reports/brainstorm-261222-m3-storage-phan-phoi.md`. Tách ba phần vì cắt log chỉ an toàn khi mọi version bị cắt đã bền trên ≥ 2 replica ở hai AZ khác nhau (report mục 1); mỗi phần một cổng ra riêng, để bug engine và bug phân phối không lộ cùng lúc trong một seed cluster.

**Cổng phân tầng (chung cho M3):** workload engine-only (`btree-engine`) 10⁷ seed; workload cluster (4 `kv-*`) 10⁶ seed. Lý do: tầng engine rẻ (ms/seed thấp) và bug đĩa có p nhỏ; tầng cluster đắt. Rủi ro: bug tương tác p ~10⁻⁷ ở tầng cluster có thể lọt (xét lại khi một bug cluster lọt ra với p trong 10⁻⁶–10⁻⁷). Mỗi bug catalog khai p ước lượng và chế độ workload làm nó dày lên.

### M3a — Engine bền thay storage RAM
Plan: `plans/261222-m3a-engine-ben/plan.md`; ADR-0018 (format page, COW, durable point, quiesce lúc `open`).
- **Nội dung:** crate `vanta-btree` (B+tree COW một version, page tự nhận dạng, meta luân phiên, durable point `D`); storage giữ cửa sổ MVCC `(D, applied]` trong RAM phủ lên engine; restart từ `D`; `Corrupt` thì xoá file và dựng lại từ log (log vẫn giữ toàn bộ lịch sử, chưa có đường mất dữ liệu mới).
- **Fault mới (mỗi fault một bug chứng minh):** latent sector error, misdirected write, đĩa đầy, **chỉ trên file `eng-`**; pause process (D12 đo dưới pause, không mutant riêng).
- **Cổng ra:** `btree-engine` 10⁷ seed sạch và 4 workload `kv-*` 10⁶ seed sạch, với torn write, bit flip, misdirected write, LSE, đĩa đầy, lỗi fsync; catalog E/S bắt đủ trong ngân sách; determinism và golden. Kiểm đĩa thật (phase 05) chạy trong M3a nhưng **không chặn cổng M3a**, chặn M3b.
- **Trạng thái: xong (2026-12-23).** E 10⁷ và 4 `kv-*` 10⁶ sạch, 43 mutant đỏ ở 10⁴, determinism và cross-arch khớp, ≈ 512 CPU-h; bảng kết quả trong plan.md.
- **Nợ chuyển sang M3b:** fault đĩa cho log/coordinator (nợ 1, 3), `D` lùi khi meta lost write (nợ 2). Nợ 4 (proxy không kiểm trần key/value) chuyển sang M4 cùng lỗi có kiểu cho value quá trần.
- **KHÔNG làm:** cắt log, team replica, scrub, free-list bền, MVCC trên đĩa, snapshot dài.

### M3b — Team replica, cắt log, sửa replica
- Team 3 replica (một shard, cả keyspace); storage báo `D`; cắt log theo `min D`; recovery chép phần đuôi; thay/sửa replica bằng fetch từ peer; scrub cục bộ. ADR-0019 (cắt log, đăng ký bên đọc).
- Trả nợ 1, 2, 3 của M3a; băng thông giới hạn (dời từ M3a; tăng `SEED_EPOCH` thêm một lần). Điều kiện bắt đầu: kiểm đĩa thật M3a phase 05 đạt.
- **Cổng ra:** mất dữ liệu không xảy ra khi log đã cắt qua mọi lỗi đĩa của mô hình; không có page hỏng nào lọt tới client.

### M3c — Nhiều shard
- Bản đồ shard, team theo AZ, split/move dùng lại primitive fetch của M3b. ADR-0020.
- **Cổng ra:** workload move dưới fault sạch. Cặp M4: có thể làm M4 trước M3c nếu cần key tenant để split đúng ranh giới (chưa chốt).

### Lùi lại (không làm trong M3)
- **Snapshot chỉ đọc kéo dài** và MVCC lưu bền (ADR-0008 sửa bởi ADR-0018): chưa có người dùng. Backfill F1 (M4) chạy theo khúc; backup (M5) dùng range snapshot cộng log (report §16.2). Khi có người dùng thật thì viết ADR mới.
- Prefix compression (khi M4 cho số đo page fill); so chéo replica (M5).
- **Kiểm độ bền trên đĩa thật:** dm-log-writes hoặc dm-flakey (replay mọi điểm crash), hoặc cắt điện VM; bổ sung cho sim, không thay thế.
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
