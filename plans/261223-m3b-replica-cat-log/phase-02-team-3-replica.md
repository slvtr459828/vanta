# Phase 02 — Team 3 replica

## Context
Report §3.3, §1 (số đo 1 và 3 storage). Code: `core_state.rs:14-58`, `master.rs:625-652` (bước 5), `client.rs:51-120` (`Route`), `:263` (`storage`),
`kv_fleet.rs:158-169`, `:284`, `:404`, `kv_harness.rs:404`, `:494`.

## Overview
Ưu tiên P1 · Pending · 55 CPU-h · log chưa cắt, nên mỗi replica vẫn dựng lại được từ log 0.

## Cổng chặn
Nếu không làm phase này: không có peer để fetch, nên không cắt được log. Một máy storage chết cũng làm mọi lần đọc dừng.

## Việc cần làm
1. **`CoreState.storages: [Addr; 3]`** thay `storage`; sửa encode/decode và fixture. Kích thước từ 58 lên 70 byte.
2. **Genesis** tuyển 3 storage bằng `Ctx::order`, tránh máy log và ưu tiên AZ chưa dùng. Thế hệ sau giữ nguyên danh sách.
3. **Storage:** mỗi replica tự kéo log và không biết nhau. `discover` nhận ra mình qua danh sách thay vì một địa chỉ.
4. **Client:** `Route` giữ 3 `RpcClient` storage. Chọn replica đầu bằng RNG của runtime; gặp `FutureVersion`, `TooOld` hoặc lỗi RPC thì thử replica
   kế, mỗi replica nhiều nhất một lần, hết cả 3 mới trả lỗi. Một `get_range` nhiều trang được đổi replica giữa hai trang vì mọi trang cùng `rv`.
5. **Harness:** dựng lại đủ 3 dòng storage khi crash, mất máy, mất AZ. `core_pairs` và `crash_storage` chọn trong cả 3. Cờ `restarted` của K9/C1 tính
   riêng từng replica.
6. **Oracle cuối seed:** sau heal, đọc hết keyspace từ **từng** replica tại cùng một `rv` và so với sự thật dựng từ log. Lỗi ghi rõ replica nào lệch.
7. **Bộ đếm:** `cl_replica_retry` (số lần đổi replica) và `cl_all_failed`.
8. **ADR-0014 L1**: bên đọc là 3 replica của thế hệ.

## File phải sửa
`vanta-kv/src/{core_state,master,storage,client,worker,lib}.rs`; `vanta-workload/src/{kv_fleet,kv_harness,kv_random,kv_sched}.rs`; `msg/tests.rs`; ADR-0014.

## Bug chứng minh
Không thêm bug mới. Client thử replica khác chỉ giảm số abort, thiếu nó không sai dữ liệu, nên chỉ có bộ đếm. Oracle ở mục 6 phải tự chứng minh là có răng:

| Bug sẵn có | Kỳ vọng |
|---|---|
| K9, C1, S1–S6 trên **một** replica trong 3 | vẫn bắt ≤ 10⁴, dù hai replica kia đúng |
| `kv-e1` | vẫn đỏ |

## Cổng ra
- [ ] 4 `kv-*` 10⁵ sạch, `corrupt_reached_client` = 0.
- [ ] K9, C1, S1–S6 gài trên một replica bị bắt ≤ 10⁴.
- [ ] ms/seed so với M3a trong cùng job (7 vòng xen kẽ × 150 seed, `-j1`): kỳ vọng khoảng 1,25. Trên 1,4 thì tìm nguyên nhân trước khi sang phase 3.
- [ ] `cl_replica_retry` > 0 ở ≥ 1% seed.

## Ngân sách
2 vòng 10⁵ (50) + đo và catalog (5) = **55 CPU-h**.

## KHÔNG làm
- Không có ngưỡng `T_lag`, không chọn replica theo độ trễ hay theo tải.
- Không so chéo replica trên đường đọc.
- Không thay replica chết: harness vẫn dựng lại tại chỗ cho tới phase 5.
