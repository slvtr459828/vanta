# Phase 05 — Baseline alloc tất định: `vsim allocs` (D1)

## Overview
- Priority: P1 · Effort: 0.75d · Status: Completed
- Harness đo đường dữ liệu: **đếm việc, không đo giờ**. Sim chạy đơn luồng và tất định, nên số alloc của một seed lặp
  lại chính xác (spike S3). Vì vậy dùng làm hard gate được, tolerance 0.

## Thiết kế
- `crates/vanta-sim-run/src/alloc_count.rs` (module của **binary** `vsim`, khai báo trong `main.rs`):
  `#[global_allocator]` bọc `System`. Hai bộ đếm `thread_local!` dạng `const { Cell::new(0u64) }`: số lần cấp phát
  và số byte yêu cầu. Đếm ở `alloc`, `alloc_zeroed`, `realloc`. Nếu không override `alloc_zeroed` thì bản mặc định gọi
  `alloc`, vẫn được đếm. Nếu override để chuyển thẳng sang `System`, phải đếm ở đó. Truy cập bằng `try_with`, để không panic lúc thread đang huỷ. `const` init
  không cấp phát và không đăng ký destructor, nên allocator không đệ quy.
  - `pub fn reset()`, `pub fn read() -> (u64, u64)`.
  - Crate miễn trừ nên `unsafe impl GlobalAlloc` được phép. Phải cập nhật `docs/unsafe-inventory.txt` (phase 03).
- `runner.rs`: `reset()` và `read()` đặt **bên trong** closure truyền cho `catch_unwind`, ôm sát `run(seed, &opts)`:
  `catch_unwind(|| { reset(); let r = run(..); (r, read()) })`. Gắn `(allocs, bytes)` vào `SeedOutcome`. Không đếm phần
  dựng thread, `catch_unwind`, hay gửi kết quả.
- Lệnh mới `vsim allocs [--update] [--file PATH]` (`src/allocs.rs`, mô phỏng `golden.rs`):
  - chạy 20 seed `0..20` cho mỗi workload `golden`, `Opts::default()` (fault bật, giống golden);
  - file `golden/allocs.txt`:
    ```
    # Số alloc/byte của run(seed). Dòng: <workload> <seed> <allocs> <bytes>. KHÔNG sửa tay: vsim allocs --update.
    # Chỉ có nghĩa ở build release x86_64. Mọi khác biệt (tăng hay giảm) đều đỏ.
    durablelog 0 807 819260
    ```
  - **tự kiểm tất định**: tính bảng hai lần, `-j1` và `-jN` (mặc định), khác nhau thì thoát 1 với thông báo "bộ đếm
    alloc không tất định" (khoá kết quả spike S3 ngay trong lệnh, không cần test riêng);
  - kiểm: lệch so với file thì in từng dòng `workload seed: allocs A→B (+d), bytes X→Y`, kèm tổng mỗi workload, thoát 1;
  - `--update`: ghi lại. Không gắn với `SEED_EPOCH`: alloc đổi thường xuyên hơn digest, và đổi alloc không làm hỏng repro.
  - Từ chối chạy nếu build là debug (`cfg!(debug_assertions)`): báo rõ rằng chỉ release mới có baseline.
- Seed/giây đã được `vsim run` in sẵn, giữ nguyên (đó là phần "wall-clock chỉ warn"). Không thêm dòng tóm tắt alloc vào
  `vsim run` (không có ai đọc).

## Vì sao tolerance 0 và "giảm cũng đỏ"
Cùng ngữ nghĩa với golden digest: một luật, không phải phân biệt hai chiều. Giảm thì `--update` mất vài giây, và diff
cho thấy cải thiện. Có ngưỡng % thì sẽ phải chọn con số tuỳ ý, và những lần tăng nhỏ cộng dồn sẽ lọt qua.

## Bước
1. `alloc_count.rs` + nối vào `runner.rs` + trường mới trong `SeedOutcome`.
2. `allocs.rs` + `golden/allocs.txt` (`--update` lần đầu).
3. `ci.sh`: bước "baseline alloc (20 seed/workload golden)" ngay sau `vsim golden` (cùng binary release sim).
   Đặt bước này **trước** `cd guardrail-fixtures` (phần sau dòng đó đổi cwd và `CARGO_TARGET_DIR`).
4. Cập nhật kiểm kê unsafe (phase 03) và `docs/guardrails.md` (mục "Baseline alloc", cách cập nhật).

Không thêm test trong `vanta-sim-run/tests/`: crate chỉ có `[[bin]]`, test chỉ gọi được binary, mà `cargo test` chạy ở
debug, nơi `allocs` từ chối chạy. Việc tự kiểm `-j1`/`-jN` trong lệnh đã thay thế test đó. Không thêm grep vào
`check-sim-run.sh`: rủi ro thật là bộ đếm chảy vào `run(seed)`, và grep tên module không thấy được điều đó. Lưới thật là
golden digest không đổi.

## Success Criteria
- `vsim allocs` xanh. Thêm một `Vec::new().push(..)` vào đường chạy của workload golden thì đỏ, và thông báo chỉ đúng seed.
- Golden digest không đổi (allocator không chạm vào sim).
- `check-symbols.sh` vẫn xanh (allocator gọi `malloc`/`realloc`/`free` của System, vốn đã có).

## Rủi ro
- Bản cập nhật `std` hay đổi toolchain có thể làm số alloc nội bộ của `std` đổi (ví dụ đổi chiến lược tăng trưởng của
  `Vec`). Hệ quả: đổi toolchain thì `--update` một lần, ghi trong commit đổi `rust-toolchain.toml`.
- Tối ưu của LLVM có thể bỏ được alloc ở release mà debug thì không: đã giới hạn gate ở release.
- Workload panic → không có số đếm hợp lệ. `allocs` coi panic là lỗi và thoát 1, giống `golden`.

## KHÔNG làm
- Không đếm copy, không đếm dealloc (không cung cấp thông tin mới về độ dài đường dữ liệu).
- Không chuẩn hoá theo commit/message (toy không có khái niệm đó; M1 có thể thêm cột nếu cần).
- Không gate dưới aarch64 hay debug.
