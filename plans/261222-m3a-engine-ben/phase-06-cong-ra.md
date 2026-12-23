# Phase 06 — Cổng ra M3a

## Context
plan.md (Ngân sách, điểm dừng), phase 01–05, `.github/workflows/{soak,determinism,cross-arch}.yml`,
`../261208-m2a-log-replicate-recovery/phase-07-cong-ra.md` (khuôn bảng kết quả).

## Overview
- Ưu tiên P1 · Done (bảng "Kết quả exit gate M3a" trong plan.md) · 1w (phần lớn là thời gian chờ GitHub).
- Chỉ vòng đóng cổng chạy N. Vòng nào đỏ thì sửa, chạy lại 10⁵, rồi mới chạy lại N.
- <!-- Red Team: ngân sách chỉ đủ ~2 vòng cluster - 2026-12-22 --> Vòng chạy lại N chỉ chạy lại **nhóm đỏ** (tầng hoặc
  workload có seed đỏ), cộng tầng nào chịu ảnh hưởng của bản sửa. Ví dụ sửa engine thì chạy lại E và cả 4 `kv-*`; sửa
  harness của một workload thì chỉ chạy lại workload đó.

## Cổng ra (mọi mục phải đạt)
| Mục | Cách chạy | Đạt khi |
|---|---|---|
| **E 10⁷** `btree-engine`, mọi fault đĩa | `soak.yml`, 10 shard × 10⁶ (hoặc 100 × 10⁵) | 0 seed đỏ |
| **4 `kv-*` 10⁶** với fault M2a + fault đĩa M3a + pause | `soak.yml` mặc định | 0 seed đỏ, `corrupt_reached_client` = 0, bộ đếm độ phủ phase 04a đạt |
| Catalog | `tests/kv.rs` (`BUGS`, `M2A_BUGS`, bảng M3a mới), `btree-engine-e*` | Mọi E*, S* và catalog cũ bị bắt trong ngân sách; pause có bằng chứng theo phase 01b |
| Đĩa thật (không chặn) <!-- Updated: Validation Session 1 - 2026-12-22 --> | `realdisk.yml` | Ghi kết quả; đỏ thì báo lại và chuyển thành điều kiện chặn M3b |
| Determinism | `determinism.yml` (đã có `btree-engine`), `cross-arch.yml` | Process mới, debug/release, aarch64 cho cùng digest, kể cả `btree-engine` |
| Golden | `vsim golden` | `SEED_EPOCH` 20 (một lần tăng), `FORMAT_EPOCH` 2, fixture page/meta (`PAGE_EPOCH` 1) và message khớp |
| Ngân sách | tổng CPU-h của M3a | ≤ 780; vượt thì ghi lý do vào bảng kết quả |

## Việc cuối
1. Bảng "Kết quả exit gate M3a" trong plan.md: run id, seed, CPU-h, ms/seed từng tầng.
2. `docs/roadmap.md`: đánh dấu M3a xong. `docs/bug-catalog.md`: số đo cuối. ADR-0018: mục "Đính chính" nếu hiện thực
   lệch khỏi ADR.
3. Xét lại các trade-off có điều kiện đo được (số flush mỗi seed, ms/seed) và ghi kết luận.
4. Nêu lại các mục nợ và điểm đến của chúng (M3b).

## KHÔNG làm
- Không chạy N trước khi 10⁵ sạch.
- Không thêm workload hay fault mới ở phase này.
