# Phase 00 — Spike đo chi phí seed và thời gian chép (code bỏ đi)

## Overview
- Ưu tiên: P1 · Trạng thái: Done (2026-12-08) · Effort: 3d
- Có số thật trước khi chốt ngân sách CPU-h và trước khi tin cổng thời gian. M1: 46 ms CPU/seed (`-j1`), 65 CPU-h cho
  10⁶ × 4 workload. M2a có thêm ≈ 7 process, đĩa, 3× append, recovery.
- <!-- Red Team: spike thu nhỏ thành lát dọc, chép 64 MiB tính bằng công thức, không recovery giả - 2026-12-08 -->
  Spike là **lát dọc** đo ms/seed và RSS, không dựng recovery giả. Thời gian chép 64 MiB tính bằng công thức throughput.

## Requirements
- File spike trong scratch (không commit), `--cfg vanta_sim`, dựng trên đường commit M1 hiện có:
  - Topology M2a: AZ0 harness; AZ1–3 mỗi AZ một coordinator giả (chỉ ghi/sync một slot), một log bền **ghi tối giản
    tự viết cho spike** (không dùng `durablelog.rs`: log server thật là code viết mới, xem phase 02), các vai trò M1 rải đều.
  - Proxy append tới 3 log, ack khi 3/3. Mỗi batch GRV thêm một append rỗng (R4), kèm "đẩy KCV" (phase 01) để đo đúng
    số append thật.
  - Không có recovery giả.
- <!-- Red Team: lịch sử dài sinh qua đường append, đo RSS đỉnh mỗi seed - 2026-12-08 -->
  Chế độ "lịch sử dài": sinh 64 MiB lịch sử **qua đường append** (có thể đơn giản hoá: batch lớn, ít txn) để đo
  đúng chi phí đĩa sim và **RSS đỉnh mỗi seed**, không chỉ CPU.
- Thời gian chép 64 MiB = `64 MiB / THROUGHPUT`, `THROUGHPUT` (MiB/s) là hằng log server khai báo (phase 02 dùng làm trễ
  theo byte cho `Copy`/`Fetch`/`Pull`). Phase 00 chọn giá trị và ghi lý do (khớp profile đĩa/mạng đã khai báo).
- Đo (release, trung vị 7 lần, profile trễ M1): ms CPU/seed `-j1`, poll/seed, event/seed, txn/seed, alloc/seed, RSS đỉnh
  mỗi seed (thường và lịch sử dài); phần chi phí của append rỗng GRV + đẩy KCV.

## Success Criteria
- Bảng số đo ghi vào `plan.md` mục "Số đo spike".
- <!-- Red Team: bỏ nhánh 10⁷, N = 10⁶ cố định, bảng CPU-h cả M2a - 2026-12-08 -->
  N = 10⁶ cố định (sàn roadmap), không còn nhánh 10⁷. Chốt **bảng tổng CPU-h cho cả M2a** (mỗi cổng × N × số workload
  × số vòng chạy lại dự kiến, hệ số runner ~1,4× số `-j1` local) cộng RAM đỉnh khi chạy song song; điền vào mục "Ngân sách
  CPU-h" của `plan.md`. Cổng trung gian dùng 10⁵ (xem `plan.md`). So dự báo tổng với **trần 1.500 CPU-h**; vượt thì báo người dùng.
  <!-- Updated: Validation Session 1 - so dự báo với trần 1.500 CPU-h -->
- Chốt `FAULT_WINDOW`, txn/seed, số seed PR, `THROUGHPUT`.
- Chốt có tăng `SEED_EPOCH` không (gần như chắc chắn có, vì topology đổi): ghi quyết định cho phase 01.
- Ghi thời gian chép 64 MiB giả lập (công thức); nếu > 3 s thì báo ngay (cổng p99 < 5 s gồm cả phát hiện, khoá, register).
- Code spike đã xoá.

## Kết quả
Xong 2026-12-08. Số đo, bảng CPU-h tính lại, so trần 1.500 và các quyết định chốt (`FAULT_WINDOW`, txn/seed, PR, `THROUGHPUT`,
`SEED_EPOCH` 11 → 12) nằm ở `plan.md` mục "Số đo spike", "Ngân sách CPU-h" và "Quyết định chốt". Tóm tắt: 130,7 ms/seed (1,73× M1 cùng
máy), dự báo 1.536 CPU-h bảng gốc (102% trần) → 985 sau quy tắc giảm (66%), ×2 an toàn 1.970 (131%); chép 64 MiB ≈ 1,1–1,7 s ≤ 3 s.

## KHÔNG làm
- Tối ưu executor hay disk sim.
- Viết code giữ lại, protocol đúng, checker, recovery giả.
- Dùng `durablelog.rs` cho log của spike.

## Risk
- Spike nhẹ hơn thật (không khoá bền, không register thật, không recovery). Hệ số an toàn ×2; đo lại sau 05a, 06a và 06b,
  cổng dùng số 06b.
