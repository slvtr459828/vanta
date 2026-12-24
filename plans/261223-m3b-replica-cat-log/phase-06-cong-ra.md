# Phase 06 — Cổng ra M3b

## Context
Report §9; plan.md (điểm dừng, epoch); `../261222-m3a-engine-ben/phase-06-cong-ra.md` (khuôn); `.github/workflows/{soak,determinism,cross-arch,ci}.yml`.

## Overview
Ưu tiên P1 · Pending · 335–585 CPU-h · chỉ phase này chạy 10⁶. Vòng nào đỏ thì sửa, chạy lại 10⁵, rồi chạy lại 10⁶ cho **nhóm đỏ và nhóm chịu ảnh hưởng của bản sửa**.

## Cổng chặn
Nếu không làm phase này: bug có p khoảng 10⁻⁵–10⁻⁶ ở tương tác cắt log, fetch và recovery lọt qua, mà từ M3b loại bug đó làm mất dữ liệu thật vì log không còn đủ lịch sử.

## Cổng ra (mọi mục phải đạt)
| Mục | Cách chạy | Đạt khi |
|---|---|---|
| 4 `kv-*` 10⁶ | `soak.yml` mặc định | 0 seed đỏ, `corrupt_reached_client` = 0, mọi bộ đếm phase 3–5 đạt ngưỡng |
| `log-server` 10⁶, `coord-register` 10⁵ | `soak.yml` | 0 seed đỏ |
| Không mất dữ liệu khi log đã cắt | oracle phase 3 trong các vòng trên | 0 vi phạm; ≥ 50% seed có ít nhất một lần cắt thật (đã đạt ở 10⁵ của phase 4) |
| Phục hồi 256 MiB | 1.000 seed × {mất master, log, AZ} | p99 < 5 s |
| Phục hồi 1 GiB lịch sử ghi đè | 50 seed × {mất master, log, AZ} | p99 < 5 s, vừa RAM runner 16 GB |
| Catalog | mọi bug cũ và mới, 10⁴ mỗi bug | tất cả đỏ |
| Đĩa thật | `realdisk.yml` với `crashtest-log`, ở commit cuối | 0 điểm hỏng |
| Determinism | `determinism.yml`, `cross-arch.yml` | process mới, debug/release, aarch64 cùng digest |
| Format | fixture mới cho message, `CoreState`, header log | khớp; `FORMAT_EPOCH` 3, `SEED_EPOCH` theo lần tăng cuối, `PAGE_EPOCH` 1 |
| Ngân sách | tổng CPU-h của M3b | ≤ 1.000 |

Engine 10⁷ chỉ chạy lại nếu `git diff` của milestone có đụng `crates/vanta-btree`.

Ngưỡng "≥ 50% seed có cắt thật" là ước ban đầu. Lấy số đo của phase 4 làm chuẩn, và ghi lại nếu phải đổi.

## Việc cuối
1. Bảng "Kết quả exit gate M3b" trong plan.md: run id, số seed, CPU-h, ms/seed.
2. `docs/roadmap.md`: đóng M3b; bỏ "scrub cục bộ"; ghi "mọi lỗi đĩa trong **một AZ** mỗi seed"; ghi ADR-0020 dành cho M3c.
3. `docs/bug-catalog.md`: số đo p cuối. ADR-0019: mục "Đính chính" nếu code lệch khỏi ADR.
4. Xét lại từng trade-off có điều kiện đo được và ghi kết luận.
5. Nêu lại nợ A–F và nơi trả.

## Ngân sách
| Khoản | CPU-h |
|---|---|
| 4 `kv-*` 10⁶, 1–2 vòng × 250 | 250–500 |
| `log-server` 10⁶ | 20 |
| Catalog | 20 |
| Cổng phục hồi | 20 |
| Determinism, cross-arch, ci | 25 |
| **Tổng** | **335–585** |

## KHÔNG làm
- Không chạy 10⁶ trước khi 10⁵ sạch ở cùng commit.
- Không thêm workload, fault hay tính năng.
- Không chạy 1.000 seed ở 1 GiB: report §1 cho thấy p50 và p99 gần như trùng nhau.
- Không nới ngưỡng cổng để qua. Trượt thì báo lại.
