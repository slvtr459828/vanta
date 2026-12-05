---
title: "M0 — Runtime tất định + simulator"
description: "Executor tự viết, backend sim (Net/Disk/Clock/Rng/Process + fault injection) và real tối thiểu (io_uring/TCP), harness chạy theo seed, rào chắn tất định."
status: completed
priority: P1
effort: 12-15w
branch: main
tags: [infra, critical, runtime, simulation]
created: 2026-12-05
---

# M0 — Runtime tất định + simulator

## Overview
Đây là nền móng của toàn bộ Vanta (ADR-0001, 0002, 0003, 0012). M0 chưa có gì liên quan tới DB. Kết quả của M0 gồm:
- một executor;
- một bề mặt API I/O hẹp, có hai backend;
- một harness chạy theo seed;
- một catalog lỗi đã biết. Catalog này chứng minh simulator **thật sự bắt được bug**, chứ không chỉ chạy được.

Ngữ cảnh: `../reports/brainstorm-261205-vanta-distributed-db.md`, `../../docs/roadmap.md`, `../../docs/adr/`, `../../why.md`.

## Phases

| # | Phase | Status | Effort | Link |
|---|---|---|---|---|
| 0 | Spike đo đạc (code bỏ đi) | Completed | 3d | [phase-00](./phase-00-spike-do-dac.md) |
| 1 | Workspace + rào chắn tất định | Completed | 2d | [phase-01](./phase-01-workspace-guardrails.md) |
| 2 | Executor, context, kill an toàn, primitive | Completed | 2.5w | [phase-02](./phase-02-executor.md) |
| 3 | API, hợp đồng Disk/Net, sim không lỗi | Completed | 1.5w | [phase-03](./phase-03-api-hop-dong-sim.md) |
| 4 | Backend real tối thiểu + bộ test chung | Completed | 1.5w | [phase-04](./phase-04-real-backend-toi-thieu.md) |
| 5 | Fault injection + buggify | Completed | 2w | [phase-05](./phase-05-fault-injection.md) |
| 6 | Harness: seed, swarm, digest, coverage | Completed | 1w | [phase-06](./phase-06-harness.md) |
| 7 | Workload toy + catalog lỗi | Completed | 2w | [phase-07](./phase-07-toy-workloads-bug-catalog.md) |

Tổng ≈ 11w, cộng khoảng 25% dự phòng, thành 12–15w.

## Thứ tự theo lát cắt dọc
Không làm xong toàn bộ một phase rồi mới sang phase sau. Thay vào đó, đi theo ba lát cắt:
1. **Lát A (tuần 1–6):** phase 0 → 1 → 2. Làm phase 3 và 5 **chỉ phần Clock/Net/Process**, rồi phase 6 bản tối thiểu, rồi phase 7 với Register và B6–B10. Mục tiêu: có vòng lặp "sim bắt được bug" càng sớm càng tốt.
2. **Lát B (tuần 3–4, song song):** phase 4 (real tối thiểu), để kiểm hình dạng API sớm, trước khi đóng băng nó.
3. **Lát C:** phần Disk của phase 3 và 5, cùng DurableLog với B1–B5, B11. Tiếp theo là C1, C2, bug giữ kín, coverage và các gate.

## Cổng ra M0 (tất cả phải đạt; các con số N cụ thể chốt sau phase 00)
- Mọi bug B1–B11 và C1–C2 bị bắt trong ngân sách seed. Báo cáo số seed cần để bắt (trung vị và p95), cùng tỷ lệ bắt được của 2 bug giữ kín.
- Hai bản đúng chạy sạch: 10⁴ seed mỗi PR, **10⁵ seed cho mỗi workload làm gate**, 10⁶ seed soak một lần (ghi lại CPU-giờ).
- Determinism: 10⁴ seed, lần chạy thứ hai ở process mới, khớp 100%. Debug và release cũng khớp. Golden digest có trong CI.
- Coverage: mọi fault của M0 đều kích hoạt ≥ N lần.
- Rào chắn: mọi fixture vi phạm đều làm CI đỏ, và kiểm tra symbol đạt.
- Backend real: bộ test semantics chung xanh, ASAN sạch ở các test cancel/drop. Script `kill -9` chạy qua được. Lưu ý: script này **chỉ kiểm đường crash ở mức process**, không kiểm độ bền khi mất điện.
- Tốc độ: một seed toy (10 giây thời gian giả lập) chạy < 100 ms. Đây là mục tiêu, ghi lại số đo thật.

## KHÔNG làm trong M0
- Thành phần DB.
- RPC framing (để M1).
- Shrinking seed tự động.
- Multi-core và CPU affinity trên backend real.
- macOS, Windows, aarch64.
- Async metadata I/O.
- Vectored I/O, fallocate.
- Các fault chưa có bug chứng minh: misdirected write, LSE, đĩa đầy (→ M3); băng thông giới hạn, pause process (→ M2).
- Kiểm độ bền trên đĩa thật bằng dm-log-writes hoặc cắt điện VM (→ M3).
- Workload Echo.

## Dependencies
- Rust stable, ghim bằng `rust-toolchain.toml`. Chỉ x86_64 Linux ≥ 6.1, filesystem ext4 hoặc xfs.
- Crate `io-uring`, chỉ dùng trong `vanta-rt-real`.
- Crate lõi: allowlist kèm feature (phase 01).

---

## Red Team Review

### Session — 2026-12-05
**Tổng cộng 15 phát hiện. Chấp nhận cả 15, trong đó 3 phát hiện được chấp nhận có sửa đổi. Mức độ: 6 Critical, 8 High, 1 Medium.**
Có 4 reviewer: Determinism Saboteur, Fault-Model Skeptic, API/Systems Hardliner, Scope & Estimate Auditor.

| # | Phát hiện | Mức | Xử lý | Áp vào |
|---|---|---|---|---|
| F1 | Crash bằng cách drop task: `Drop` vẫn gây hiệu ứng ra ngoài, waker cũ đánh thức nhầm task mới, I/O zombie | Critical | Chấp nhận | phase 02, 05, 07 (B10, B11) |
| F2 | Hủy future io_uring dẫn tới use-after-free buffer; waker giả `Send` | Critical | Chấp nhận | phase 02, 03, 04 |
| F3 | Hợp đồng Disk mơ hồ: đơn vị nguyên tử, thứ tự, metadata | Critical | Chấp nhận | phase 03, ADR-0012 |
| F4 | Không có fault domain; crash process và crash machine bị gộp làm một | Critical | Chấp nhận | phase 03, 05 |
| F5 | Ban list của clippy viết như cũ không triển khai được | Critical | Chấp nhận | phase 01 |
| F6 | Backend real nằm chung crate với lint; cfg rò ra ngoài | Critical | Chấp nhận | phase 01, 06 |
| F7 | Digest chưa phủ hết; libm và float; toolchain | High | Chấp nhận | phase 05, 06 |
| F8 | Context ambient và static rò rỉ giữa các seed | High | Chấp nhận | phase 02, 05 |
| F9 | Gate `kill -9` bị gọi nhầm là gate độ bền | High | Chấp nhận | phase 04, roadmap M3 |
| F10 | Pause process chưa có ngữ nghĩa | High | Chấp nhận (sửa đổi: chốt spec ngay, implement ở M2) | phase 05, roadmap M2 |
| F11 | Mô hình Net thiếu: peer chết im lặng, backpressure | High | Chấp nhận | phase 03, 05 |
| F12 | Gate 10⁶ và ước lượng 9–11w không có cơ sở | High | Chấp nhận | phase 00, plan |
| F13 | Thiếu primitive đồng bộ tất định cho M1 | High | Chấp nhận | phase 02 |
| F14 | Không đo được coverage; dễ rơi vào tinh chỉnh vòng tròn | High | Chấp nhận | phase 06, 07 |
| F15 | Phạm vi M0 phình | Medium | Chấp nhận (sửa đổi: real backend giữ lại nhưng tối thiểu và làm sớm; hoãn các fault chưa có bug) | phase 03, 04, 05, 07 |

Phương án bị loại, kèm lý do:
- **Trait `Runtime` generic thay cho cfg:** đã giải quyết bằng cách tách crate. Generic lan khắp code nghiệp vụ mà không có lợi ích gì thêm.
- **Bỏ hẳn backend real khỏi M0:** không làm, vì API sẽ đóng băng mà chưa từng chạm io_uring.
- **Thêm vectored I/O và fallocate ngay:** YAGNI. Stub M2/M3 sẽ chứng minh nếu thật sự cần.
- **Scheduler ngẫu nhiên theo seed trên backend real:** thay bằng chế độ FIFO/LIFO trong sim.
- **Hỗ trợ aarch64:** chỉ x86_64. Đây là trade-off, xem ADR-0012.

## Validation Log

### Session 1 — 2026-12-05
| Câu hỏi | Trả lời | Lan truyền |
|---|---|---|
| Áp những phát hiện red-team nào? | Cả 15 | Mọi phase |
| Backend real trong M0? | Tối thiểu, làm sớm (tuần 3–4) | phase 04, thứ tự lát cắt |
| Đơn vị ghi nguyên tử mặc định? | 512B (bảo thủ), cho đổi qua tham số | phase 03, ADR-0012 |
| Cô lập giữa các seed? | Mỗi seed chạy trên một thread mới, thread kết thúc khi xong. Lần chạy determinism thứ hai ở process mới | phase 02, 06 |

## Số đo spike
Đo ngày 2026-12-05, spike một file, `cargo build --release` (rustc 1.97.1, opt-level 3), x86_64 Linux 8 core, đo bằng `Instant`, trung vị của 7 lần chạy. Code đã xóa.

### Bảng số đo

| # | Đại lượng | Kết quả |
|---|---|---|
| 1 | Workload toy: 5 process × (3 task gửi + 1 task nhận), 10 s giả lập; mỗi seed ≈ 11.7k poll, ≈ 58k event | **0,87 ms/seed ≈ 1150 seed/s/thread** (không digest) |
| 3 | Cùng workload, digest FxHash64 (mọi quyết định lập lịch, mọi lần rút RNG, payload 4 KiB của mỗi lần "ghi đĩa") | 1,35 ms/seed, **+56%** |
| 3 | Cùng workload, digest SipHash-1-3 key cố định (`DefaultHasher::new()`) | 1,71 ms/seed, **+97%** |
| 2 | Disk (a) `BTreeMap<sector, Box<[u8;512]>>` mỗi lớp, 16 pending extent 64 KiB | ghi 22,5 µs · đọc lại 21,8 µs · sync 398 µs · crash 281 µs |
| 2 | Disk (b) `Vec<u8>` durable + list `(offset, Vec<u8>)` pending, 16 pending extent | ghi **2,2 µs** · đọc lại **4,6 µs** · sync **55 µs** · crash **54 µs** |
| 2 | Như trên, 4 pending extent: (a) / (b) | ghi 18,3 / 2,2 µs · đọc 18,7 / 4,7 µs · sync 83 / 14 µs · crash 60 / 13 µs |
| 2 | Bộ nhớ, file 16 MiB ghi đầy | (a) RSS 17,9 MiB (≈ +9%) · (b) 16 MiB + 64 KiB cho mỗi extent pending |

Đã kiểm: cùng seed ra cùng digest, khác seed ra digest khác. Executor tối giản (slab + ready `VecDeque` chọn ngẫu nhiên + timer `BTreeMap<(t, seq)>`, clock nhảy khi ready rỗng) **không phải nút cổ chai**: 0,87 ms/seed, thấp hơn mục tiêu 100 ms hơn 100 lần.

Giới hạn của số đo, cần nhớ khi dùng:
- Workload toy rất nhẹ. Seed thật (Net sim, Disk sim, fault, checker, history) sẽ nặng hơn nhiều. Phần dưới dùng hệ số ×15 (20 ms/seed) làm kế hoạch và ×75 (≈100 ms/seed) làm trường hợp xấu. Đây là giả định, chưa đo; phải đo lại sau phase 06.
- Spike dùng một waker no-op và `cur` trong thread-local, nên chưa tính chi phí clone/drop waker và `Rc`/`Arc` của task thật.
- Seed/giây khi chạy 8 thread chưa đo. Mỗi seed chạy riêng trên thread riêng, không chia sẻ gì, nên ước tính tuyến tính (×8) là hợp lý nhưng chưa kiểm.
- Digest +56% chủ yếu do hash payload 4 KiB (≈ 740 lần ghi/seed). Digest từng event nhỏ rẻ. Nếu cần giảm: hash payload bằng hàm rộng hơn (8 byte/vòng đã dùng), hoặc chỉ hash payload ở chế độ determinism, còn chế độ chạy nhiều seed chỉ hash quyết định lập lịch cộng rút RNG. Chưa đo phương án này.
- Bộ nhớ (b) trong spike còn chứa hệ quả của bước nạp ban đầu (256 extent pending trước sync), không phản ánh trạng thái ổn định.

### Quyết định: cấu trúc dữ liệu Disk sim
**Chọn (b): ảnh `durable` liền mạch + danh sách extent `pending` theo thứ tự ghi (COW overlay).**
- Nhanh hơn (a) 5–10 lần ở mọi thao tác (ghi 10×, đọc 4,7×, sync 7×, crash 5×). Lý do cấu trúc: (a) cấp phát một `Box` 512 B cho mỗi sector (128 lần cấp phát và 128 lần chèn cây cho mỗi ghi 64 KiB); (b) là một cấp phát và một `memcpy` liền mạch.
- Bộ nhớ ≈ kích thước file, không có overhead theo sector.
- Crash: duyệt từng sector của từng extent, bỏ ngẫu nhiên một tập con. Lưu ý ngữ nghĩa: khi cùng sector có nhiều bản pending, từng bản sống hay chết độc lập, nên bản cũ có thể sống sót khi bản mới mất. Mô hình này mạnh hơn (a) (chỉ giữ bản mới nhất mỗi sector). Phase 03 phải chốt ngữ nghĩa này trong hợp đồng Disk; nếu chỉ muốn "bản mới nhất", thêm bước gộp khi crash.
- Nhược điểm đã biết: đọc là O(số extent pending); `durable` đặc theo kích thước file logic. Cách xử lý nếu cần (chưa đo, không làm sớm): gộp/nén extent khi pending vượt ~64; chia `durable` thành trang 64 KiB cấp phát lười nếu cần file thưa lớn. Xét lại khi workload M1+ có file ≫ 100 MiB mỗi seed hoặc hàng trăm extent pending.

### Đề xuất giá trị N cho gate phase 06/07

Ước tính CPU-giờ (8 core, tuyến tính), theo hai giả định chi phí seed thật. Số trong ngoặc là thời gian tường:

| Số seed | Toy digest fx (1,35 ms) | Kế hoạch (20 ms/seed) | Xấu (100 ms/seed) |
|---|---|---|---|
| 10⁴ (mỗi PR) | 0,004 CPU-giờ (2 s) | 0,06 (25 s) | 0,28 (2,1 phút) |
| 10⁵ (gate mỗi workload) | 0,04 (17 s) | 0,56 (4,2 phút) | 2,8 (21 phút) |
| 10⁶ (soak một lần) | 0,38 (2,8 phút) | 5,6 (42 phút) | 27,8 (3,5 giờ) |

Đề xuất:
- **Ngân sách seed mỗi bug:** B1–B11 phải bị bắt trong ≤ 10⁴ seed (mục tiêu trung vị ≤ 10³, p95 ≤ 10⁴). C1, C2 (bug kết hợp) trong ≤ 10⁵ seed. Bug nào cần > 10⁴ seed thì ghi nhận, và chỉ được dùng 2 vòng tinh chỉnh như phase 07 đã quy định.
- **Bug giữ kín:** báo tỷ lệ bắt được trong 10⁵ seed; chỉ ghi lại, mục tiêu tham khảo ≥ 50%, không dùng làm gate cứng.
- **Coverage N:** mỗi fault và mỗi điểm buggify của M0 kích hoạt ≥ **N = 100** lần trong lần chạy PR 10⁴ seed, và ≥ **N = 1000** lần trong gate 10⁵ seed. Số điểm await khác nhau có crash xảy ra: ≥ 10 ở PR, tăng thêm khi biết số điểm await thật của workload. Fault nào không đạt thì sửa swarm, không hạ N.
- **Determinism:** 10⁴ seed × 2 process × (debug, release) = 4×10⁴ lần chạy, ≈ 0,22 CPU-giờ ở 20 ms/seed (debug chậm hơn, nhân thêm 5–10× cho phần debug).
- **Tốc độ:** giữ mục tiêu < 100 ms/seed làm trần; số kế hoạch là 20 ms/seed. Nếu sau phase 06 seed thật > 100 ms, nhóm giảm 10⁵/10⁶ theo bảng trên trước khi bỏ gate.
- Thời gian CI mỗi PR: 10⁴ seed ở 20 ms/seed ≈ 25 s trên 8 core, ≈ 3,5 phút trên 1 core. Chấp nhận được; xét lại nếu runner CI có ít hơn 4 core và seed > 50 ms.

### Bài học
- Đừng tối ưu executor. Chi phí của seed sẽ nằm ở Disk, Net, fault, checker và digest payload, không nằm ở scheduler.
- Layout dữ liệu của Disk quyết định chi phí hơn mọi thứ khác đã đo: một cấp phát liền mạch thắng 128 cấp phát nhỏ hơn 5–10 lần.
- Digest rẻ ở mức event, đắt ở mức payload. Cân nhắc hash payload bằng hàm nhanh hơn hoặc chỉ ở chế độ determinism (xem giới hạn ở trên).
- Spike không đo: ghi phân mảnh theo thread, allocator, multi-thread scaling thật. Phải đo lại trong phase 06 khi có harness thật, và cập nhật bảng này nếu lệch > 2×.

## Số đo sau phase 06
Đo ngày 2026-12-05, harness thật (`vsim run`), workload `smoke` (5 process, Net+Disk sim, fault swarm, history, digest đầy đủ), release, i7-10510U (4 core / 8 thread, không phải 8 core thật như spike).

| Đại lượng | Kết quả |
|---|---|
| Chi phí mỗi seed (1 thread) | 0,47–1,2 ms, ≈ 677 poll/seed → ≈ 1 µs/poll (spike: 0,115 µs/poll, workload toy không Net/Disk) |
| Thông lượng -j2 / -j4 / -j8 | 4332 / 4248 / 4562 seed/s (bão hòa ở ≈ 4,5k seed/s vì chỉ có 4 core vật lý; -j8 mỗi seed chậm đi ≈ 3× do SMT + tranh chấp allocator) |
| 10⁵ seed, -j8 | ≈ 21 s tường, ≈ 124 CPU-giây |
| Build debug | ≈ 21 ms/seed |
| `determinism` 10⁴ seed, process mới, env khác, -j khác | 0 lệch, 5,3 s |
| Debug vs release 10⁴ seed | 0 lệch, 64,8 s |
| Coverage ở 10⁵ seed | mọi `FaultKind` ≥ 4774 lần; 9 điểm await khác nhau có crash (smoke chỉ có ≈ 9 điểm; cổng CI dùng `--min-crash-sites 8`, ngưỡng 10 áp cho workload thật ở phase 07) |

Đối chiếu với giả định spike:
- Số đo thật 0,5–1,2 ms/seed so với giả định kế hoạch 20 ms/seed: workload smoke ≈ 20 lần nhẹ hơn giả định. Tương đương 20 ms/seed ≈ 20k poll/seed. Không lệch > 2× theo hướng xấu, nên bảng CPU-giờ ở trên vẫn đứng (là cận trên). Workload thật phase 07 (DurableLog, Register + checker) phải đo lại; nếu > 100 ms/seed thì giảm 10⁵/10⁶ trước khi bỏ gate.
- Chi phí mỗi poll cao hơn spike ≈ 9× (Net/Disk sim, fault, history, ghi vết vị trí await). Executor không phải nút cổ chai; không tối ưu (ngưỡng quy định 100 ms/seed).
- Scaling tuyến tính ×8 của spike sai trên máy này: bão hòa theo số core vật lý. CI runner nên tính theo core vật lý.
- `MALLOC_ARENA_MAX=2` làm chậm 1,6× (2769 seed/s), nên allocator hiện tại không phải vấn đề.

## Kết quả exit gate M0
Hoàn thành 2026-12-05. Chi tiết từng bug: `docs/bug-catalog.md`.
- `scripts/ci.sh`: CI OK (exit 0).
- Determinism: 10⁴ seed chạy lại ở process mới khớp 100%; debug vs release khớp 100% (smoke, durablelog, register).
- Soak 10⁶: register sạch (0,59 CPU-giờ, ~2954 seed/s); durablelog sạch sau khi sửa (pass=1000000, 184 s tường -j8, ~0,30 CPU-giờ), cả 15 loại fault đều kích hoạt.
- Soak bắt được lỗi thật ở bản durablelog "đúng": zombie write đáp sau khi crash cắt đuôi log đã lộ. Sửa bằng bảng (epoch_j, n_j) trong header segment, sync trước khi lộ log. `SEED_EPOCH` 1→2 vì 20 digest durablelog đổi; smoke/register không đổi.
- Tỷ lệ bắt (10⁴ seed nếu không ghi khác): B1 38,01%, B2 14,70%, B3 2,07%, B4 0,36%, B5 26,45%, B6 2,5%, B7 5,7%, B8 28,6% (liveness), B9 0,10–0,15% (trung vị ~693 seed), B10 45,41%, B11 0,69%, C1 0,025% @10⁵ (trung vị ~3000, trên mục tiêu 10³ nhưng trong gate ≤10⁵), C2 10/10⁵ (trung vị ~6900).
- Bug giữ kín bắt 2/2 trong 10⁵: hidden-1 8/10⁵ (trung vị ~87k; điểm yếu độ nhạy: bit flip chỉ xảy ra lúc machine crash, 1/file), hidden-2 20,3%.
- Sửa sau review: rò fd `accept` (real reactor) đã sửa + test + ASAN OK; `exec_id` là `AtomicU64` toàn cục + test; miễn trừ bitflip của checker giới hạn theo từng segment.
- Code review cuối: 9/10, 0 critical/important; 2 nit: miễn trừ bitflip rộng hơn cần (flag tích luỹ không có mốc thời gian); bảng header không compact.
