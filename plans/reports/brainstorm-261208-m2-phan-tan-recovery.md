# Brainstorm M2: phân tán + recovery theo epoch

Ngày: 2026-12-08. Nền: M1 đóng 2026-12-06 (`plans/261205-m1-duong-transaction/plan.md`). Roadmap: `docs/roadmap.md` mục M2.

## Vấn đề
Đường commit M1 đúng nhưng mọi vai trò lõi là điểm chết: log trong RAM, crash sequencer/proxy/resolver/log làm cụm dừng hẳn hoặc mất commit đã ack. M2 phải giữ "commit đã ack không mất" và strict serializable qua crash mọi vai trò, crash máy, mất 1 AZ; ghi phục hồi p99 < 5 s giả lập (định nghĩa ở roadmap).

## Quyết định đã chốt (so với roadmap)

| # | Quyết định | Roadmap cũ | Lý do |
|---|---|---|---|
| Q1 | Coordinator = **quorum register theo generation** (kiểu FDB), tập coordinator tĩnh, không log, không membership change | "nhóm Raft nhỏ" | Thứ cần giữ là MỘT giá trị (cấu hình thế hệ), đổi bằng CAS. Raft sẽ là protocol lớn nhất hệ thống, trái `why.md` §3 |
| Q2 | Storage RAM mất trạng thái: **recovery chép toàn bộ lịch sử (≤ RV) sang log thế hệ mới**; storage chỉ đọc một thế hệ | không nói | Bỏ được đọc xuyên thế hệ (phần phức tạp nhất log system FDB). Giữ nguyên ADR-0015 V6 (barrier + pull từ thế hệ hiện tại) |
| Q3 | **Tách M2a / M2b.** M2a: log replicate, coordinator, recovery, 1 proxy, 1 resolver. M2b: N proxy, N resolver (sau M3, xem Validation Log) | gộp một milestone | N proxy/resolver là tính năng scale, không phải đúng; resolver không giữ trạng thái qua recovery nên thêm N sau không làm lại recovery |
| Q4 | Số seed cổng ra: **phase 0 đo spike rồi quyết**, giảm theo bảng M0 kèm lý do nếu vượt ngân sách | cứng 10⁷ | 10⁷ ước 1.000–2.000 CPU-h (M1: 65 CPU-h/10⁶, M2 nhiều process + recovery) |
| Q5 | Log **ack khi đủ 3/3** bản sao bền (sync rồi mới ack) | "đồng bộ qua 3 AZ" | Khoá 1 bản sao là đủ fence; RV = min(end) của log đã khoá; không cần lease, không đếm quorum |
| Q6 | **Sequencer kiêm master**: ứng viên `read(g+1)` thành công trên register thì làm sequencer + chạy recovery | không nói | Bớt 1 vai trò (cluster controller) và 1 lần bầu chọn so với FDB |
| Q7 | Fault M2a: crash mọi vai trò, crash máy, mất AZ, pause process (tuỳ chọn ở A4, xem Validation Log). **Băng thông giới hạn → M3** | băng thông ở M2 | Không có bug đúng/sai nào ở M2a cần băng thông; M3 data movement mới cần |

## Thiết kế M2a
Bản chuẩn là ADR-0016 (C1–C5) và ADR-0017 (R1–R6), đã vá theo Red Team bên dưới. Mục này chỉ tóm tắt.

**Vai trò, mỗi cái một process sim:** coordinator ×3 (1/AZ, register bền trên `Disk`, 2 slot luân phiên + CRC), sequencer/master ×1 mỗi thế hệ, proxy ×1, resolver ×1, log ×3 (bền, mỗi gen một segment), storage ×1 (RAM). Mỗi máy một worker; master `recruit(role, gen)`.

**Register:** `read(g)` / `write(g, v)` đúng Paxos single-decree (write nhận khi `g ≥ promised_gen`, ghi nguyên tử cả promised lẫn value), `peek()` không nâng promise cho client và storage tìm thế hệ.

**Commit:** mọi message mang `gen`, danh tính batch `(gen, prev, v)`. Ack client khi 3/3 log đã sync. Batch mang `KCV`; log chỉ giao storage phần `≤ KCV`.

**GRV:** đi kèm batch commit kế tiếp hoặc batch rỗng qua append, cần 3/3 ack. Request đến muộn chờ batch sau.

**Recovery (master mới):** `read(g+1)` → `lock(g+1)` qua writer, ghi bền → `RV = min(end)` trên log không nghi ngờ → tuyển 3 log (log cũ giữ segment làm tiền tố tới RV, log thay thế nhận bản chép) → proxy, resolver mới → `write(g+1)` → chuỗi từ `(RV, v)` → `retire` log cũ. Phát hiện lỗi và chọn ứng viên theo R5.

**Client:** proxy chết hoặc đổi gen → `Unknown` cho commit đang bay (V5); tìm proxy mới qua `peek`.

**Checker:** witness M1, cộng `(gen, RV)` trong history để chấp nhận `too_old` do recovery (R6).

## M2b (phác thảo)
N proxy (chuỗi `(prev, v)` xuyên proxy), N resolver theo key range (ADR-0006), GRV gom từ mọi proxy. Đặt sau M3, chỉ làm khi đo được nút thắt.

## Phương án đã loại
- **Raft cho coordinator:** xem Q1.
- **Ack 2/3:** recovery phải đọc quorum, fence phải khoá quorum, xử lý bản sao thiếu.
- **Đọc xuyên thế hệ (FDB):** thế hệ cũ không bao giờ bỏ được tới M3.
- **Storage bền ở M2:** lấn M3.
- **Cluster controller riêng:** chưa có người dùng thứ hai.
- **Lease cho GRV/master:** fence bằng khoá log, không phụ thuộc đồng hồ.
- **Process tĩnh do sim restart thay worker:** không thay log sang máy khác được khi mất AZ.
- Các phương án bị loại trong lúc red team: xem bảng dưới và ADR-0017.

## Trade-off (chấp nhận, ghi ở ADR)
- 1 log chết = recovery, dừng ghi. Cổng đo theo roadmap M2a. Xét lại khi: availability đo được không đủ.
- Chép O(lịch sử); M2a giới hạn lịch sử ≤ 64 MiB cho cổng thời gian. Xét lại khi: M3 có storage bền + cắt log.
- Storage trễ thêm ~1 batch (`KCV`). GRV tốn một vòng append khi không có commit đi chung. Xét lại khi: GRV hoặc độ tươi của storage là nút thắt đo được.
- Log có bản ghi bị xé thành nghi ngờ, phải thay; mất AZ cùng lúc thì recovery có thể chờ.
- Coordinator hỏng đĩa đứng ngoài tới M5.

Không có nợ.

## Rủi ro
- **Chép lịch sử vỡ cổng thời gian:** đo ở phase 0, workload lịch sử dài riêng.
- **Chi phí seed** tăng mạnh (≥ 10 process + recovery): chốt N ở phase 0, sàn 10⁶.
- **Harness và sim M1 phải làm lại nhiều** (finding #11): tính vào A1.
- **Đổi format:** `FORMAT_EPOCH` tăng, golden sinh lại.

## Cổng ra M2a
Xem `docs/roadmap.md` mục M2a: phase 0 và A0–A4, mỗi bước một cổng. Catalog bug M2a gồm mọi lỗ hổng red team tìm ra (mỗi cái một bug cài sẵn phải bị bắt).

## Red Team Review (2026-12-08)
4 reviewer, 39 phát hiện thô, gộp còn 15. Cả 15 đều Accept; người dùng chọn "Áp dụng hết".

| # | Phát hiện | Mức | Xử lý |
|---|---|---|---|
| 1 | `write(g)` thiếu điều kiện Paxos phase 2: zombie đè giá trị đã chốt | Critical | ADR-0016 C1 |
| 2 | Khoá log lệch với writer và không bền | Critical | ADR-0017 R3 bước 2 |
| 3 | Storage áp version > RV (dữ liệu ma) | Critical | R1: giao theo `KCV` |
| 4 | Cắt/chép log không mang gen; zombie ghi đè offset | Critical | R1: segment theo gen; R3 bước 4, 8 |
| 5 | Bit flip kéo `min(end)` dưới commit đã ack | Critical | R3 bước 3: log nghi ngờ |
| 6 | Phát hiện lỗi chưa đặc tả (livelock, ngắt master chậm, timer dồn) | High | R5 |
| 7 | Không có đọc thuần, client chặn master | High | ADR-0016 `peek` |
| 8 | Layout đĩa register; reset khi hỏng phá Paxos | High | ADR-0016 C3, C4 |
| 9 | GRV gom batch: request muộn, trả lời cũ | High | R4: batch rỗng qua append |
| 10 | Checker báo oan `too_old` do recovery | High | R6 |
| 11 | Harness/sim M1 không chạy được kịch bản M2 | High | Roadmap A1 |
| 12 | Cổng 5 s chưa đo được | High | Roadmap: định nghĩa đo |
| 13 | M2a một khối, ước lượng thấp | High | Roadmap: phase 0 + A0–A4, 19–24 tuần |
| 14 | Pause đắt, có thể không cần cho cổng | Medium | Tuỳ chọn ở A4 |
| 15 | M2b chặn đường găng; câu chữ "chế độ suy giảm" sai | Medium | M2b sau M3; sửa câu chữ |

**Bác:** chép lịch sử chạy nền rồi mở ghi sớm (thêm protocol backfill chỉ để kịp cổng); để sẵn trường resolver map trong `CoreState` (chưa có người dùng).

## Validation Log (2026-12-08)
| Câu hỏi | Chọn |
|---|---|
| Storage không thấy version > RV | Chỉ giao bản đã ack 3/3 (`KCV`) |
| Bit flip ở log | Log nghi ngờ |
| GRV xác nhận thế hệ | Batch rỗng qua append |
| Ai khởi động vai trò | Worker trên mỗi máy |
| Pause | Tuỳ chọn ở A4 |
| Cổng thời gian | p99 < 5 s, tới commit ack đầu tiên, lịch sử ≤ 64 MiB |
| Vị trí M2b | Sau M3, khi đo được nút thắt |

## Việc tiếp theo
1. Plan M2a (`/ck:plan`): phase 0 vertical slice, rồi A0–A4.

Ước lượng: M2a 19–24 tuần (đã gồm 25% dự phòng), M2b 4–6 tuần, sau M3.
