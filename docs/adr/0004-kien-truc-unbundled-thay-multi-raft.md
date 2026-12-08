# 0004 — Kiến trúc unbundled kiểu FDB thay Multi-Raft

- Trạng thái: Accepted (phần coordinator: Superseded by 0016)
- Ngày: 2026-12-05

## Bối cảnh
Với Multi-Raft theo từng range (TiKV, CockroachDB), ta phải giữ đúng cùng lúc: N nhóm Raft, gộp heartbeat, lease read, đổi thành viên bằng joint consensus, split/merge trong lúc vẫn có ghi, 2PC, phân giải intent và phát hiện deadlock. Mỗi thứ là một protocol, và chúng tương tác chéo với nhau. Một người không giữ đúng hết được.

## Quyết định
Tách thành các vai trò riêng: **sequencer** cấp version; **commit proxy** gom batch; **resolver** phát hiện xung đột; **log server** là nơi đảm bảo độ bền và là điểm commit; **storage server** kéo dữ liệu từ log rồi áp vào; **coordinator** là một nhóm Raft nhỏ giữ cấu hình và epoch. Khi một vai trò trong tầng transaction gặp lỗi, ta chạy recovery theo epoch: khoá thế hệ cũ, chọn version phục hồi, dựng thế hệ mới. Raft chỉ xuất hiện ở coordinator.

## Trade-off
- Giá phải trả: lỗi ở tầng transaction khiến cả cụm dừng ghi vài giây, không cô lập được theo range. Sequencer là điểm tuần tự hoá toàn cục, dù chỉ cấp version theo batch.
- Xét lại khi: yêu cầu về availability không chấp nhận được việc dừng ghi vài giây, hoặc sequencer bão hoà khi đã batch hết mức.

## Phương án đã loại
- Multi-Raft kết hợp Percolator (kiểu TiKV): Percolator chỉ cho Snapshot Isolation, và có quá nhiều protocol.
- Multi-Raft kết hợp transaction kiểu CockroachDB: cho được serializable, nhưng phức tạp nhất trong các phương án.
- Calvin (deterministic): không phù hợp với SQL tương tác.
