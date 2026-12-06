# Phase 06 — Workload gate, catalog bug, cổng ra

## Context
- `docs/bug-catalog.md` (khuôn của M0), brainstorm M1 mục "Catalog bug M1", `plan.md` mục "Cổng ra".

## Overview
- Ưu tiên: P1 · Trạng thái: Done · Effort: 3w
- Thêm ba workload gate còn lại, catalog bug có cờ, bug giữ kín, chạy các gate và ghi kết quả.

## Requirements
### Workload (đều dùng topology và fault của phase 05)
- **`kv-bank`:** N tài khoản (key), transaction chuyển tiền đọc 2 key, ghi 2 key + marker; giá trị ghi là tuyệt đối
  (`cũ ± d` tính từ giá trị đã đọc). Delta-write thật (áp hai lần làm lệch tổng) cần mutation atomic add mà `Mutation`
  chỉ có `Set | ClearRange`; đã bỏ ở 06a vì K10 lộ qua witness (xem bảng catalog). Transaction kiểm toán đọc
  `get_range` mọi tài khoản. Bất biến: mọi lần kiểm toán thấy tổng bằng tổng ban đầu; cuối run tổng từ replay log
  bằng tổng ban đầu. Witness cũng chạy trên history này.
- **`kv-write-skew`:** cặp key `(x, y)` với ràng buộc `x + y ≥ 1`; transaction đọc cả hai rồi giảm một bên nếu còn thoả.
  Bất biến: không bao giờ thấy `x + y < 1`. Witness chạy kèm.
- **`kv-register`:** mỗi transaction đúng một key (đọc hoặc ghi giá trị duy nhất). Checker: witness, cộng WGL
  (`linearizability.rs`) theo từng key trên lịch sử ≤ 64 op/key; WGL `GaveUp` không được tính là pass; hai checker
  phải cùng kết luận trên mọi seed (bất đồng ⇒ fail, là bug của một trong hai checker).

### Catalog bug (mỗi bug một cờ trong `BugFlags`; fixture CỐ Ý fail, không golden)
Mỗi bug phải có **điều kiện lộ** cụ thể dưới mô hình lỗi M1; bug không lộ được là equivalent mutant và không được vào
catalog (red-team mục 8). NoResolver, K1, K3, K4, K5 đã có từ phase 03b/04; ở đây đo đủ ngân sách và ablation.

| # | Bug | Điều kiện lộ | Workload chính |
|---|---|---|---|
| K1 | Resolver bỏ kiểm read range | hai transaction đọc-ghi đồng thời | write-skew, bank, random |
| K2 | Resolver không xét xung đột trong cùng batch | T2 đọc key mà T1 đứng trước cùng batch ghi; witness kiểm tại `(cv, idx)` | random |
| K3 | Read range của `get_range` mở sai biên | `get_range` có `limit` cắt giữa + ghi chen ngay ngoài kết quả (chế độ phantom) | random |
| K4 | Storage trả đọc khi `applied < rv` | storage chậm/vừa restart | random |
| K5 | Proxy ack ngay khi gửi append, append lỗi thì bỏ batch | conn drop/partition proxy↔log | random, bank |
| K6 | GRV trả `committed_version` cũ (cache, cập nhật trễ) | T2 bắt đầu sau ack T1 | register, random |
| K7 | Hết cửa sổ mà không trả `TooOld` | loại transaction "ngủ" lâu hơn WINDOW giữa đọc và commit | random |
| K8 | Log bỏ kiểm `prev_version` | append trùng/muộn sau reset được nhận ở vị trí sai | random |
| K9 | Storage restart phục vụ trước khi kéo lại từ log | crash storage | random |
| K10 | Client tự retry commit sau `Unknown` | lần đầu đã áp ⇒ retry tự xung đột, slice `Aborted` vẫn trong log; ghi mù ⇒ marker trùng (witness Bước 0; review 06a đo 1 612/3 000 seed `kv-bank`) | bank, random, register |
| C1 | Kết hợp: K4 chỉ lộ khi storage restart **và** partition proxy↔log cùng lúc (chốt cơ chế khi implement, phải cần đủ cả hai fault; ablation chứng minh; dùng partition tường minh nếu xác suất tổ hợp thấp, phase 05) | cả hai fault | random |

- Ngân sách: K ≤ 10⁴ seed (trung vị mục tiêu ≤ 10³), C ≤ 10⁵. Tối đa 2 vòng tinh chỉnh fault/workload cho mỗi bug,
  như phase 07 của M0; bug vượt ngân sách thì ghi nhận, không hạ gate.
- **1 bug giữ kín:** viết bởi phiên khác (subagent, không lộ cơ chế cho phiên viết workload), chỉ đo tỷ lệ bắt
  trong 10⁵ seed.
- Đã bỏ (red-team): K11 "ranh giới `recv`" (test RPC sim của phase 02 và rechunk đã phủ), C2 (không có cơ chế cụ thể).
- Ablation cho từng bug: tắt từng loại fault, đo lại (như M0).

### Từ review phase 04
- Witness không bắt resolver abort oan (một resolver trả `Conflict` cho mọi txn có read vẫn pass). Thêm kiểm rẻ:
  mỗi `Aborted("conflict")` phải có một transaction đã commit ghi vào read range của nó với `rv < cv' ≤ v` của batch
  chứa nó (cần history ghi `v` của batch bị abort, hoặc kiểm cận dưới); hoặc ít nhất gate tỷ lệ abort trong
  `kv-write-skew`/`kv-bank` dưới một ngưỡng đo được. Chọn khi implement, ghi lý do.
- `kv-random` không chạm `expire` (16 key, dưới `EXPIRE_MIN`) và `TooOld` (partition < WINDOW): K7 cần loại
  transaction "ngủ" > WINDOW; một workload phải có keyspace đủ lớn hoặc ngưỡng expire hạ thấp để `expire` chạy trong sim.

### Cổng ra
- Bản đúng của 4 workload: 10⁴ seed mỗi PR (CI), 10⁶ seed soak một lần (hoặc số đã chốt ở phase 00), ghi CPU-giờ.
- `vsim determinism` 10⁴ seed process mới, debug vs release; digest chéo aarch64 (CI GitHub).
- `golden/digests.txt` và `golden/allocs.txt` thêm workload M1 (`vsim golden --update`, `vsim allocs --update`).
- `docs/bug-catalog.md` thêm mục M1: bảng p/median/p95/seed fail đầu, cơ chế, ablation.
- Cập nhật `plan.md` mục "Kết quả exit gate M1", `docs/roadmap.md` đánh dấu M1 đóng.

## Related Code Files
- Tạo: `crates/vanta-workload/src/{kv_bank,kv_write_skew,kv_register,hidden_kv}.rs`.
- Sửa: `crates/vanta-kv/src/*` (cờ bug), `crates/vanta-workload/src/lib.rs`, `docs/bug-catalog.md`, `scripts/ci.sh`,
  `golden/*`.

## Success Criteria
- Mọi mục của "Cổng ra" ở `plan.md` đạt và có số đo trong `plan.md`.

## KHÔNG làm
- Shrinking seed tự động.
- Benchmark hiệu năng (M5).
- Elle (chỉ khi một bug lọt witness mà bank/WGL bắt).

## Risk
- Cờ bug nằm trong `vanta-kv` (crate domain). Đã chốt (validation 1): struct `BugFlags` truyền lúc dựng vai trò, mặc
  định tắt, không `cfg`, không const generic (tránh tham số kiểu lan khắp mọi vai trò).
- Soak 10⁶ đắt: dùng số chốt ở phase 00.

## Tiến độ
- **06a (Done):** `kv_harness` tách từ `kv-random`; `kv-bank`, `kv-write-skew`, `kv-register` vào CI (10⁴ seed fault bật);
  witness kiểm abort oan (`conflict` cần writer đã commit/chờ trong cửa sổ, `too_old` cần `response − rv > WINDOW`) và
  `cv − rv ≤ WINDOW`. Cả hai kiểm là cận dưới — trade-off: không cần `v` của batch trên wire, đổi lại không bắt abort
  oan tinh vi sát biên; xét lại khi wire có `v`. Commit f5f2af2 … 28acc3f, vá review 8512603, 5fe22d6, 52e1291, 5e8d0d8.
- **06b (Done):** K2, K6–K10, C1 có cờ + fixture, đo lại fixture cũ ở epoch 11, ablation (e599a0f, 74a192b; sửa catalog
  theo review 3a30c3a).
- **06c (Done):** bug giữ kín `hidden-3` (fcab506, 9a4ed92).
- **06d (Done):** cổng ra M1 đạt hết (7393a4f + commit này); soak 10⁶ chạy trên GitHub Actions. Xem `plan.md` mục
  "Kết quả exit gate M1".
- Trần `vanta-workload` 8000 dòng sắp chạm: ADR-0013 K1 cấm tách crate theo số dòng ⇒ nâng trần bằng commit có lý do.
