# Phase 01 — Tài liệu, roadmap, ADR-0015, crate và lớp

## Overview
- Ưu tiên: P1 · Trạng thái: Pending · Effort: 2d
- Đưa các quyết định của brainstorm và red-team vào tài liệu có thẩm quyền **trước** khi viết code (mọi quyết định
  chạm format message phải chốt ở đây, vì phase 02/03 sẽ khoá chúng bằng golden fixture). Dựng khung crate để lưới K1
  chạy ngay từ commit đầu.

## Requirements
1. `docs/roadmap.md`, mục M1:
   - tên: "Đường transaction, không replicate, không recovery";
   - thành phần: sequencer, commit proxy (kiêm GRV), resolver, log RAM, storage MVCC RAM; mỗi cái một process sim;
   - mô hình lỗi M1 (dưới); cổng ra theo `plan.md`; ước lượng 18–22w.
2. `docs/fault-model.md`: thêm mục "M1" công bố mô hình lỗi:
   - **Có:** trễ, trễ đuôi, rớt kết nối, partition/heal, chia/gộp khúc, crash process client,
     crash process storage (restart, dựng lại từ log), buggify.
   - **Không:** crash sequencer/proxy/resolver/log, crash machine, mất AZ. Lý do và điều kiện xét lại (M2).
3. ADR mới **0015 — Đường commit M1: chuỗi version, GRV trong proxy, thứ tự tuần tự** (số 0014 đã là ADR tenant;
   ADR-0015 phải tuân ADR-0014 L1: bản ghi log là `(version, mutation theo key)` tự đủ nghĩa, kéo từ version bất kỳ,
   không giả định một bên đọc). Nội dung quyết định:
   - **V1 Chuỗi version:** protocol mang `(prev, v)`. Sequencer cấp `v = max(prev + 1, now_µs)` theo đồng hồ của chính
     nó (1 version = 1 µs giả lập, như FDB), nên cửa sổ `too_old` có nghĩa thời gian. `get_version(req_id)` idempotent:
     sequencer nhớ cấp phát gần nhất `req_id → (prev, v)` và trả lại đúng nó cho retry. **Version đã cấp không bao giờ
     bị bỏ:** proxy giữ batch cùng `(prev, v)` và retry resolver/log mãi tới khi log ack.
   - **V2 Một batch đang bay:** proxy chỉ có tối đa một batch chưa được log ack. Đây là bất biến mà cache dedupe của
     resolver và log dựa vào.
   - **V3 GRV:** GRV = `committed_version` của proxy (một proxy, không recovery; M2 xét lại). Khi rảnh, proxy phát
     **batch rỗng định kỳ** (heartbeat, chu kỳ ≪ WINDOW) để `committed_version` luôn nằm trong cửa sổ resolver.
     Batch abort hết vẫn đi qua log như batch rỗng.
   - **V4 Thứ tự tuần tự:** một batch trong log là `Vec<TxnSlice>` (mutation của từng transaction được chấp nhận, theo
     thứ tự trong batch). Thứ tự tuần tự toàn cục là `(cv, idx)`. Resolver xét xung đột trong batch theo đúng thứ tự
     này; storage áp đúng thứ tự này; checker kiểm theo đúng thứ tự này.
   - **V5 Outcome phía client:** bảng quyết định — mọi lỗi RPC sau khi đã bắt đầu gửi `commit` ⇒ `Unknown`; `Aborted`
     chỉ khi chưa gọi `commit`, hoặc nhận verdict tường minh `Conflict`/`TooOld`/`FutureVersion`. Client không tự retry
     commit sau `Unknown` (`commit_unknown_result`).
   - **V6 Ground truth:** sau heal, checker chạy một **commit barrier** rồi mới `pull` log; vì proxy append theo chuỗi,
     mọi batch cũ đã vào log trước barrier. Không cần RPC debug.
   - Trade-off: log không bao giờ cắt ở M1 (bị chặn bởi độ dài một run); storage restart kéo lại từ 0.
   - Phương án đã loại: GRV riêng, retry tự động, version không chuỗi, version bước cố định (cửa sổ `too_old` vô nghĩa),
     proxy bỏ version khi lỗi (thủng chuỗi), RPC `drain` cho checker.
4. Đổi tên `vanta-toy` → `vanta-workload` (commit riêng, chỉ đổi tên: `Cargo.toml`, `layers.txt`, import,
   `scripts/`, CI, tài liệu). Digest không được đổi (`vsim golden` xanh).
5. Tạo crate `vanta-kv` (lớp 2) rỗng có `lib.rs`, khai báo trong `docs/layers.txt`, cùng lints workspace. Phụ thuộc
   chỉ `vanta-io`, `vanta-rt`. `vanta-workload` phụ thuộc `vanta-kv`.

## Related Code Files
- Sửa: `docs/roadmap.md`, `docs/fault-model.md`, `docs/layers.txt`, `Cargo.toml` (workspace), `scripts/ci.sh`,
  `.github/workflows/*`, mọi nơi nhắc `vanta-toy`/`vanta_toy`.
- Tạo: `docs/adr/0015-duong-commit-m1-chuoi-version-grv.md`, `crates/vanta-kv/{Cargo.toml,src/lib.rs}`.
- Đổi tên: `crates/vanta-toy/` → `crates/vanta-workload/`.

## Success Criteria
- `scripts/ci.sh` xanh; `golden/digests.txt` và `golden/allocs.txt` không đổi sau khi đổi tên.
- `check-structure` xanh với `vanta-kv` ở lớp 2 (fixture lớp hiện có vẫn đỏ đúng chỗ).
- ADR-0015 không còn câu "ghi nếu thêm": mọi điểm V1–V6 đã chốt.

## KHÔNG làm
- Code domain nào trong `vanta-kv`.
- Đổi tên bất kỳ module/kiểu bên trong crate (chỉ đổi tên crate).
