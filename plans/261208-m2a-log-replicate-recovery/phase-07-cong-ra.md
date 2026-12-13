# Phase 07 — Soak, determinism, golden, cổng ra M2a

## Overview
- Ưu tiên: P1 · Trạng thái: Done (cổng ra M2a đạt 2026-12-13) · Effort: 1.2w
- Chạy cổng ra M2a, ghi bảng kết quả vào `plan.md` như mục "Kết quả exit gate M1".

## Requirements
| # | Mục | Cách chạy |
|---|---|---|
| 1 | N (10⁶) seed sạch × 4 workload gate, mọi fault M2a, `--liveness-k 3`; `coord-register` và `log-server` chạy **10⁵** seed <!-- Red Team: N=10⁶ cố định, coord-register và log-server 10⁵ ở phase 07 - 2026-12-08 --> | workflow `soak` GitHub Actions (đã có), chia shard |
| 2 | Catalog M2a (LB4, LB5, LB11, K8, D1–D14, D16, D17, D18, ablation D8 dưới mất AZ) trong ngân sách; catalog M1 vẫn bắt | `docs/bug-catalog.md`, chỉ đọc lại nếu code không đổi sau đo |
| 3 | Cổng thời gian phục hồi p99 < 5 s, lịch sử ≤ 64 MiB (phase 06b) | số đo phase 06b, đo lại ở commit cuối |
| 4 | D2: golden byte fixture mọi message mới, **khoá** `FORMAT_EPOCH` = 2 (pin nháp từ phase 02–06 chốt tại đây), decode toàn phần, `codec-fuzz-kv` xanh | `vsim golden`, `vsim run --workload codec-fuzz-kv` |
| 5 | Determinism: process mới 10⁴ seed release, debug vs release 10³, digest aarch64 | `vsim determinism`, `cross-arch.yml` |
| 6 | `golden/digests.txt`, `golden/allocs.txt` có workload M2a | `vsim golden`, `vsim allocs` |
| 7 | Coverage fault và nhãn crash; tỷ lệ kẹt hợp lệ ≤ ngưỡng công bố | như phase 06b |

- Cập nhật `docs/roadmap.md` (M2a đóng), `docs/fault-model.md` (mục M2a đã viết ở 06b: soát lại; pause đã làm hay dời M3).
  Ngân sách CPU-h thực tế so với bảng `plan.md` ghi vào bảng kết quả.

## Success Criteria
- Mọi mục ĐẠT, bảng kết quả trong `plan.md`, `status: done`.

## KHÔNG làm
- Benchmark hiệu năng (M5). Bắt đầu M2b.
- Chạy `coord-register`/`log-server` ở 10⁶ (10⁵ đủ cho vai trò đơn).

## Kết quả
Bảng 7 mục, CPU-h thực tế so với plan: `plan.md` mục "Kết quả exit gate M2a". Mọi mục ĐẠT. Phase 07 không đổi code sản phẩm; thêm workflow `determinism.yml` (chạy tay) và đối số cờ cho `scripts/determinism-dr.sh`.
