# Brainstorm: M1 — Đường transaction (không replicate, không recovery)

Ngày: 2026-12-05 · Trạng thái: đã chốt hướng, chờ plan
Ngữ cảnh: `docs/roadmap.md` (M1), ADR-0003/0004/0005/0006/0007/0011/0013, `plans/261205-m0-runtime-simulator/plan.md`,
`plans/261205-luat-kien-truc-baseline-harness/plan.md`, `docs/net-contract.md` (mục "Nợ đã biết").

## Hiện trạng sau M0 và bộ luật kiến trúc
- M0 đóng:
  - B1–B11 và C1–C2 đều bắt được, 2/2 bug giữ kín cũng bắt được;
  - soak 10⁶ seed sạch;
  - determinism khớp 100% (process mới, debug và release);
  - một seed tốn khoảng 1 ms.
- ADR-0013 có lưới bắt: A1–A6, D1 (baseline alloc), K1 (DAG lớp, lớp 2 đang trống chờ crate domain). D2 (codec,
  `FORMAT_EPOCH`, golden byte fixture, fuzz decode) **chưa làm, là cổng ra của M1**.
- Việc M0 để lại cho M1:
  - Nợ Net: sim giữ nguyên ranh giới tin gửi, TCP thì không. Điều kiện xoá: RPC framing ra đời ở M1.
  - RPC framing được dời từ M0 sang M1.
  - Checker WGL chỉ có một register, tối đa 64 op.

## Vấn đề phát hiện khi review roadmap M1
| Vấn đề | Hệ quả | Xử lý |
|---|---|---|
| Roadmap ghi "trong 1 tiến trình", nhưng ADR-0013 nói M1 sinh wire format qua `Net`, và nợ Net cũng hẹn trả ở M1 | Nếu các vai trò là task gọi qua channel: D2 rỗng, nợ Net không trả được, sim gần như không có gì để tiêm lỗi | Mỗi vai trò là một process sim, giao tiếp qua Net và RPC. Sửa câu chữ roadmap |
| "Checker phát triển từ brute-force của M0" | WGL với transaction nhiều key bùng nổ tổ hợp, trả `GaveUp` trên lịch sử thật, không đạt gate 10⁶ seed | Checker witness theo version. WGL chỉ còn dùng để kiểm chéo trên lịch sử nhỏ |
| Không persist, không recovery, nhưng chưa nói vai trò nào được crash | Log RAM chết thì commit đã ack mất là tất nhiên. Mô hình lỗi mơ hồ dẫn tới gate vô nghĩa | Công bố mô hình lỗi hẹp (xem dưới) |
| GRV được liệt kê như một thành phần riêng | Thêm một process và một đường đồng bộ `committed_version` (GRV cũ ⇒ phá tính strict), không có người dùng thứ hai | Gộp vào proxy |

## Quyết định đã chốt
1. **Topology:** mỗi vai trò là một process sim riêng, giao tiếp qua `Net` và RPC framed tự viết (ADR-0011). Mỗi loại
   chỉ một bản: sequencer, commit proxy (kiêm GRV), resolver, log, storage. Sửa tên M1 trong roadmap thành
   "Đường transaction, không replicate, không recovery".
2. **Mô hình lỗi M1:**
   - **Có:**
     - trễ và trễ đuôi dài;
     - rớt kết nối (reset);
     - partition rồi heal;
     - chia hoặc gộp khúc theo seed (trả nợ Net);
     - crash client;
     - crash storage rồi restart, dựng lại bằng cách kéo từ log;
     - buggify.
   - **Không:** crash sequencer, proxy, resolver hay log. Lý do: lỗ hổng trong chuỗi version chỉ được lấp bằng
     recovery theo epoch ở M2.
3. **Checker: witness theo version.** Đầu vào là history (invoke/response, op, kết quả, `read_version`,
   `commit_version` do hệ thống báo). Kiểm ba điều:
   - (a) **Thời gian thực:** T1 ack trước khi T2 invoke ⇒ `cv(T1) < cv(T2)`; với read: T1 ack trước khi T2 invoke ⇒
     `rv(T2) ≥ cv(T1)`.
   - (b) **Replay:** áp các transaction đã commit theo `cv` lên mô hình `BTreeMap`; mọi `get`/`get_range` của T phải
     khớp trạng thái tại `rv(T)`. Write của chính T hiển thị cho các lần đọc sau đó trong T (read-your-writes).
   - (c) **Transaction chưa biết kết quả:** cuối run, sau heal và quiesce, checker kéo nội dung log bằng **chính RPC
     mà storage dùng để pull**. Không thêm endpoint, không `cfg(vanta_sim)` trong crate domain, vì guardrails cấm điều
     đó. Ánh xạ mutation về transaction bằng giá trị ghi duy nhất. Luật workload: mọi transaction ghi đều `set` một
     key đánh dấu `__w/<client>` bằng id duy nhất.
   - Độ phức tạp O(n log n). Lý do một lời nói dối nhất quán của hệ thống không làm checker sai: nếu nó khớp mọi lần
     đọc và tôn trọng (a), thì bản thân nó đã là một thứ tự tuần tự hợp lệ.
   - Bản checker hiện tại không có bước liveness. Sau heal, mọi client phải commit được, giống kiểu B8 của M0.
4. **Crate (K1):**
   - `vanta-kv` ở lớp 2: các vai trò, client, RPC (correlation id; timeout = chưa biết).
   - Codec frame và message nằm trong `vanta-io` (D3).
   - Workload và checker witness nằm trong `vanta-toy`, đổi tên thành `vanta-workload` bằng một commit riêng.
   - Không có crate nào chỉ một người dùng.
5. **Workload làm gate** (cả bốn):
   - Random KV + witness: gate chính. Key space nhỏ, tranh chấp cao, đủ cả `get`/`get_range`/`set`/`clear_range`.
   - Bank transfer: invariant bảo toàn tổng, là lưới thứ hai độc lập với witness.
   - Write-skew probe: mẫu cố ý (đọc chéo rồi ghi), giúp bắt nhanh bug "bỏ kiểm read range".
   - Register: mỗi transaction một key, kiểm chéo witness bằng WGL theo từng key trên lịch sử ≤ 64 op/key.

## Khuyến nghị kỹ thuật (chưa có phản đối, đưa vào plan)
- **Protocol mang `(prev_version, version)` từ M1**, dù chỉ có 1 proxy. Lý do: sau khi Net reset thì message mất,
  log/resolver/storage cần chuỗi này để phát hiện lỗ hổng thay vì áp lệch. Đây không phải tổng quát hoá cho M2.
- **Sequencer cấp version theo batch của proxy.** Batch bị abort hết vẫn đi qua log như một batch rỗng, để chuỗi
  version liền mạch.
- **Resolver:** dùng hàm bậc thang `BTreeMap<biên key, version ghi cuối>`.
  - Kiểm read range `[b, e)`: max version trên khoảng > `rv` ⇒ xung đột.
  - Ghi write range: tách biên.
  - Hết cửa sổ (mặc định 5 s giả lập): gộp các biên có version < đáy cửa sổ. Transaction có `rv` < đáy thì abort với
    `too_old`.
  - Xung đột trong cùng batch được xét theo thứ tự trong batch.
  - Không dùng skip list, không cây khoảng, vì một `BTreeMap` là đủ.
- **Storage MVCC trong RAM:** `BTreeMap<Key, Vec<(Version, Option<Value>)>>`. Kéo từ log (pull, như FDB) để M2/M3
  không phải viết lại.
  - Đọc ở `rv` phải chờ `applied ≥ rv`, có timeout ⇒ `future_version`.
  - `clear_range` được mở thành tombstone cho từng key tồn tại tại version đó. Đúng về MVCC, vì key `set` sau là ở
    version sau.
- **Log trong RAM:** `Vec<(Version, batch)>` chỉ nối, không cắt đuôi ở M1. Storage restart thì kéo lại từ version 0.
- **Client:**
  - write set được buffer cho tới lúc commit (ADR-0005), có giới hạn kích thước;
  - read conflict range sinh tự động từ `get`/`get_range`, kèm API tường minh;
  - timeout commit ⇒ trả `commit_unknown_result`, **không tự retry**.
- **Codec:** little-endian, độ rộng cố định. Mỗi frame có độ dài, checksum, `FORMAT_EPOCH`. Decode là hàm toàn phần.
  Golden byte fixture cho mọi message. Fuzz decode trong sim bằng byte lấy từ `Rng`.
- **Trả nợ Net:** thêm chế độ chia/gộp khúc theo seed vào `deliver` (`sim/net.rs`), bật trong swarm. Xoá mục "Nợ đã
  biết" trong `docs/net-contract.md`.

## Catalog bug M1 (đề xuất, sẽ chốt trong plan)
Mỗi bug được bật bằng cờ, như catalog của M0. Ngân sách: ≤ 10⁴ seed cho bug đơn, ≤ 10⁵ cho bug kết hợp. Thêm 2 bug
giữ kín.
| # | Bug | Lưới dự kiến bắt |
|---|---|---|
| K1 | Resolver bỏ kiểm read range | witness (b), write-skew, bank |
| K2 | Resolver không xét xung đột trong cùng batch | witness (b) |
| K3 | Biên `get_range` sai inclusive/exclusive trong conflict range (phantom) | witness (b) |
| K4 | Storage phục vụ đọc trước khi `applied ≥ rv` | witness (b) |
| K5 | Proxy ack trước khi log append xong | witness (c) |
| K6 | GRV trả `committed_version` cũ (cache) | witness (a) |
| K7 | Hết cửa sổ resolver mà không abort `too_old` | witness (b) |
| K8 | Bỏ kiểm `prev_version`: áp batch lệch hoặc thủng sau reconnect | witness (b)/(c) |
| K9 | Storage restart phục vụ trước khi catch-up | witness (b) |
| K10 | Client tự retry commit sau timeout (áp hai lần) | bank, witness (c) |
| K11 | Framing dựa vào ranh giới `recv` | decode `Err`/treo ⇒ liveness |
| C* | Kết hợp, ví dụ K4 chỉ lộ khi storage restart và partition cùng lúc | chốt trong plan |

## Lát cắt dọc gợi ý (plan sẽ chốt)
0. **Spike:** đo chi phí seed với 6 process, RPC giả và checker giả, rồi chốt số seed cho gate.
1. **RPC + codec + D2:** frame, `FORMAT_EPOCH`, golden fixture, fuzz decode, trả nợ Net.
2. **Lát mỏng không resolver:** sequencer → proxy → log → storage, client `get`/`set`/`commit`, checker witness,
   workload random KV. **Kỳ vọng checker báo vi phạm** với transaction đọc-ghi. Đây là bằng chứng checker có răng
   trước khi resolver tồn tại.
3. **Resolver + conflict range + `get_range`/`clear_range` + `too_old`.** Witness phải xanh.
4. **Fault:** crash client, crash storage rồi catch-up, partition, transaction chưa biết kết quả, liveness sau heal.
5. **Workload bank/write-skew/register, catalog K1–K11 + C*, gate, `golden/allocs.txt` có workload M1, digest
   chéo kiến trúc.**

## Cổng ra M1 (cập nhật so với roadmap)
- 10⁶ seed sạch trên mỗi workload gate, fault bật. Nếu số đo ở spike cho thấy quá đắt thì giảm theo bảng của M0, kèm
  lý do.
- Catalog K1–K11 và C* bắt đủ trong ngân sách; báo tỷ lệ bắt bug giữ kín.
- D2: mọi message có golden fixture và `FORMAT_EPOCH`, fuzz decode xanh.
- Determinism: process mới, debug và release, x86_64 và aarch64.
- `golden/allocs.txt` có workload M1.
- Nợ Net đã xoá khỏi `docs/net-contract.md`.

## Phương án đã loại
- **Các vai trò là task trong 1 process:** D2 rỗng, nợ Net không trả được, sim không có gì để tiêm.
- **Lai (chỉ client↔proxy qua Net):** đường proxy→resolver→log, phần protocol khó nhất, chưa bao giờ gặp lỗi mạng.
- **Elle list-append:** tốn thêm 2–3 tuần. Witness cùng real-time đã đủ mạnh; Elle chỉ đáng làm nếu chỉ ra được một
  lớp bug mà witness bỏ sót.
- **Mở rộng WGL cho nhiều key:** bùng nổ tổ hợp.
- **Resolver chia vùng hoặc nhiều storage từ M1:** lấn phạm vi M2/M3.
- **GRV là vai trò riêng:** chưa có người dùng thứ hai, lại thêm một nguồn bug.
- **Crash mọi vai trò:** không có recovery thì cụm dừng hẳn, phần lớn seed chết sớm.
- **Crate `vanta-check` riêng, hoặc mỗi vai trò một crate:** trái K1.
- **Endpoint debug hoặc `cfg(vanta_sim)` để checker đọc ground truth:** guardrails cấm; RPC pull của storage đã đủ.

## Trade-off
- **Mỗi vai trò là một process qua Net:** seed nặng hơn và tốn thêm khoảng 2–4 tuần so với gọi qua channel. Đổi lại:
  RPC, format và lỗi mạng được kiểm từ M1. Xét lại khi: không bao giờ trong M1.
- **Một bản mỗi vai trò:** ngữ nghĩa false conflict của ADR-0006 chưa được kiểm. Xét lại khi: M2.
- **Witness tin version do hệ thống báo:** được bù bằng kiểm thời gian thực (a) và ground truth từ log (c). Xét lại
  khi: một bug lọt witness nhưng bị bank hoặc WGL bắt. Khi đó thêm Elle.
- **Log RAM không cắt đuôi:** bộ nhớ tăng theo thời gian giả lập của seed, nhưng seed có giới hạn nên chấp nhận được
  ở M1. Xét lại khi: M2 có cắt đuôi log sau khi storage bền.
- **Chỉ client và storage được crash:** đường "proxy chết giữa commit" chưa được kiểm. Xét lại khi: M2 (recovery).

## Nợ
Không có nợ ở mức thiết kế. Nợ Net hiện có được trả trong M1.

## Rủi ro
- **Chi phí seed:** 6 process, RPC và checker có thể đắt hơn M0 10–50 lần. Spike phải đo trước khi chốt gate.
- **Luật "transaction ghi phải có key đánh dấu":** nếu workload quên, checker không xác định được transaction chưa
  biết kết quả. Checker phải trả `Err` cho transaction ghi thiếu key đánh dấu, không được im lặng bỏ qua.
- **Ước lượng:** đội lên khoảng 12–16 tuần (từ 10–14) vì RPC/D2 và trả nợ Net nằm trong M1.

## Bước tiếp
- Sửa `docs/roadmap.md` (tên M1, GRV gộp vào proxy, mô hình lỗi, cổng ra, ước lượng) trong commit đầu của plan M1.
- Viết lại `docs/layers.txt` khi thêm `vanta-kv`, và đổi tên `vanta-toy` → `vanta-workload`.
- Lập plan chi tiết M1 theo các lát cắt ở trên.
