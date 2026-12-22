# Phase 04b — Value tự mô tả, `corrupt_reached_client`

<!-- Red Team: tách khỏi phase 04 - 2026-12-22 -->

## Context
Report mục 9 (oracle "không page hỏng nào lọt tới client"), phase 04a, `crates/vanta-workload/src/{wire,history,witness,kv_bank,kv_register,kv_random,kv_write_skew,kv_harness}.rs`
(`kv_bank.rs:60` parse value là số thập phân UTF-8; `witness.rs:197-203` so `Op::Set{value}` với `Mutation::Set` từng
byte), `crates/vanta-kv/src/client.rs:23,357` (`MAX_TXN_BYTES` 16 KiB), `crates/vanta-io/src/frame.rs:25-32`
(`FRAME_MAX_LEN` 4 MiB).

## Overview
- Ưu tiên P1 · Done (xem `docs/bug-catalog.md` mục Phase 04b) · 1w · sau phase 04a (cần storage trên engine để có đường page hỏng tới client).
- Với engine, page hỏng có thể lọt tới client mà witness không thấy: giá trị sai nhưng "trông hợp lệ". Phase này thêm
  một phép kiểm độc lập với witness.

## Cổng chặn
Nếu không làm: một bug engine làm lộ byte rác (ví dụ E1 trên đường storage) chỉ bị bắt nếu giá trị rác vô tình làm vỡ
serializable. Phiên bản nhỏ nhất: bọc value ở **một** biên duy nhất, kiểm ở client.

## Yêu cầu
1. **Bọc ở một biên:** value của 4 workload `kv-*` mang `(key, txn id người ghi, crc)`. Bọc ngay trước khi gửi
   mutation và mở ngay sau khi nhận kết quả, ở cùng một lớp (harness/client của workload). Lịch sử, witness và logic
   workload (parse số dư của `kv_bank`, WGL của `kv_register`) chỉ thấy value gốc. Không đổi luồng RNG hay nội dung
   history.
2. **`corrupt_reached_client`:** value nhận được mà mở không ra (crc sai, key không khớp) là vi phạm `corrupt_reached_client`.
   Đếm riêng với vi phạm serializable, và seed tính là đỏ.
3. **Trần kích thước:** value đã bọc phải ≤ `MAX_TXN_BYTES` trong giao dịch, và ≤ `MAX_VALUE` ở preload. Phản hồi
   `StResp::Range` có `limit` sao cho tổng không vượt `FRAME_MAX_LEN`. Assert ở chỗ bọc.

## Tiêu chí xong
- Digest của 4 `kv-*` đổi (value dài hơn). Đọc luật tăng `SEED_EPOCH` trong `exec/mod.rs:36` trước khi làm. Nếu digest đổi
  mà không đổi ý nghĩa seed thì chỉ sinh lại golden. Nếu luật đòi tăng epoch thì dời lần tăng của 04a xuống cuối 04b, để
  M3a vẫn chỉ tăng một lần.
- Một mutant engine đặt trên đường storage (ví dụ `kv-e1`, E1 qua storage) bị bắt bởi `corrupt_reached_client` trong
  ≤ 10⁴ seed, chứng minh phép kiểm có răng.
- 4 `kv-*` sạch ở 10⁵ seed, `corrupt_reached_client` = 0.

## KHÔNG làm
- Bọc value ở storage hay engine (phép kiểm phải độc lập với thứ nó kiểm).
- Đổi witness hay format history.
- Trả lỗi có kiểu cho value quá trần (M4).
