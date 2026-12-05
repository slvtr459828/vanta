# Phase 04 — Resolver, range, `too_old`

## Context
- ADR-0006; brainstorm M1 mục "Khuyến nghị kỹ thuật" (resolver).

## Overview
- Ưu tiên: P1 · Trạng thái: Pending · Effort: 2w
- Thêm resolver vào đường commit. Sau phase này `kv-random` với transaction đọc-ghi tranh chấp phải pass.

## Architecture
- **Cấu trúc dữ liệu:** hàm bậc thang `BTreeMap<Key, Version>`; entry `(b, v)` nghĩa là mọi key trong `[b, b_kế)` có
  write cuối ở version `v`. Thêm biên đầu tiên là key rỗng ⇒ `oldest`.
  - `check(read [b, e), rv)`: max của `v` trên các bậc giao `[b, e)` > `rv` ⇒ xung đột. Duyệt từ bậc chứa `b`
    (`range(..=b).next_back()`) tới `< e`.
  - `insert(write [b, e), v)`: đặt bậc `[b, e)` = `v`, giữ giá trị cũ ở `e` (chèn biên `e` với giá trị bậc trước nó
    nếu chưa có), xoá các biên trong `(b, e)`.
  - `expire(oldest)`: gộp các bậc kề nhau có `v < oldest` (coi như `0`). Chạy khi số biên vượt ngưỡng hoặc theo
    chu kỳ, không trên mỗi batch.
- **Resolver nhận batch** `(prev, v, [txn: rv, read ranges, write ranges])` theo thứ tự chuỗi (chờ `prev`). Với từng
  transaction trong batch, theo thứ tự `idx` (ADR-0015 V4):
  1. `rv < oldest` ⇒ `TooOld`.
  2. read range giao write của bậc có version > rv ⇒ `Conflict`.
  3. read range giao write range của transaction **đứng trước trong cùng batch** đã được chấp nhận ⇒ `Conflict`.
  4. Chấp nhận ⇒ ghi write range với version `v`.
  Trả bitmap kết quả. **Dedupe (V2):** vì proxy chỉ có một batch đang bay, resolver cache đúng một kết quả, khoá
  `(v, hash nội dung batch)`. Retry cùng `v` cùng hash ⇒ trả kết quả cache, không chạy lại `check`/`insert`. Cùng `v`
  khác hash ⇒ lỗi tường minh. `v` cũ hơn kết quả đang cache ⇒ lỗi tường minh (không đoán).
- `oldest = v - WINDOW`, WINDOW = 5 s giả lập = 5·10⁶ version (ADR-0015 V1: 1 version = 1 µs). Heartbeat của proxy
  (V3) giữ `committed_version`, tức GRV, luôn trong cửa sổ khi hệ rảnh.
- **Proxy:** sau `get_version`, gửi batch tới resolver, chỉ đưa transaction được chấp nhận vào mutation của
  `append`; batch abort hết vẫn append (rỗng) để giữ chuỗi.
- Write range của `set(k)` là `[k, k\0)`; của `clear_range(r)` là `r`.

## Requirements
- Test thuần cho step map: so với mô hình brute-force (`Vec<(Key, Version)>` theo từng key trong không gian nhỏ),
  property test bằng `Rng` tất định trong test (không cần sim) trên 10⁵ chuỗi thao tác ngẫu nhiên.
- `kv-random` (đọc-ghi, tranh chấp cao) pass 10⁴ seed, không fault.
- Ca biên kiểm tay: range rỗng (`b >= e` ⇒ không làm gì), range chứa biên đầu, `get_range` có `limit` (read range bị
  cắt đúng), write ở version đúng bằng `rv` (không xung đột), xung đột trong cùng batch.
- Test: retry batch cùng `v` sau khi đã `insert` ⇒ cùng bitmap (không tự xung đột với write của chính nó).
- Test: rảnh lâu hơn WINDOW rồi commit ⇒ không `TooOld` (nhờ heartbeat).
- Fixture đột biến `K3` (read range của `get_range` mở sai biên) và `K1` (bỏ kiểm read range) thêm ngay ở đây, phải
  bị checker 03b bắt trong ≤ 10⁴ seed. K3 cần `kv-random` có `get_range` với `limit` cắt giữa và ghi chen vào key
  ngay ngoài kết quả: thêm chế độ "phantom" vào `kv-random` nếu tỷ lệ bắt thấp.
- Đo tỷ lệ abort trong `kv-random`; ghi vào plan (không phải gate).
- **Từ review phase 03b:**
  - Bản đúng `kv-random` của 03b chỉ ghi mù/chỉ đọc. Phase này PHẢI bật lại mix đọc-ghi cho bản đúng (đổi RNG ⇒
    tăng `SEED_EPOCH`). Nếu không, các đường replay `Before(cv, idx)` của transaction đọc-ghi, read-your-writes,
    `clear_range` rồi `get_range` với `limit`, `Aborted("conflict")`, `Unknown` đã commit có đọc chỉ được phủ bởi unit
    test, không seed nào chạy qua.
  - Test chéo `client::scan_merged` với `witness::expected_range` (property test, cùng ngữ nghĩa nhưng viết độc lập).

## Related Code Files
- Tạo: `crates/vanta-kv/src/resolver.rs` (step map + vai trò).
- Sửa: `crates/vanta-kv/src/{proxy,msg,client}.rs`, golden fixture message mới.

## Success Criteria
- Property test step map xanh; `kv-random` 10⁴ seed sạch; `NoResolver`, `K1`, `K3` đỏ.

## KHÔNG làm
- Phân vùng resolver theo key range (M2).
- Skip list, cây khoảng, cấu trúc lock-free.
- Ưu tiên transaction, hint ghi (ADR-0006 "xét lại khi").

## Risk
- Lỗi biên tách/gộp bậc là nguồn bug số 1; property test với mô hình brute-force là lưới chính.
- Cửa sổ `too_old` phụ thuộc V1/V3 đã chốt ở ADR-0015; nếu heartbeat thiếu thì liveness gãy sau partition dài —
  test "rảnh > WINDOW" là lưới.
