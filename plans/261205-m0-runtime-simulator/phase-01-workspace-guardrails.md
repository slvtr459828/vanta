# Phase 01 — Workspace + rào chắn tất định
<!-- Red Team: F5, F6 — ban list liệt kê tường minh, real backend tách crate, cfg chỉ dùng trong crate rt -->

## Overview
- Priority: P1 · Effort: 2d · Status: Completed

## Layout
```
crates/vanta-rt/        facade + executor + sim backend. Lint-clean, forbid(unsafe_code) trừ module `exec::raw` đã audit
crates/vanta-rt-real/   backend io_uring/TCP. Chỉ crate này được dùng std::fs/net/thread, libc, io-uring
crates/vanta-sim/       logic thuần: seed → FaultConfig, buggify set, checker. Lint-clean
crates/vanta-sim-run/   orchestration (thread, process, CLI `vsim`). Được miễn trừ nhưng KHÔNG sinh dữ liệu cho sim
crates/vanta-toy/       workload toy + catalog lỗi
```
- Facade `vanta_rt` re-export backend: dùng `cfg(vanta_sim)` → module sim, nếu không có cfg → `vanta-rt-real`. **Ngoài `vanta-rt` và `vanta-rt-real`, cấm xuất hiện `cfg(vanta_sim)`** (CI grep). Lý do: code nghiệp vụ không được có nhánh mà sim không biên dịch tới.
- CI build hai lần: `RUSTFLAGS=--cfg vanta_sim`, với target dir riêng, và build thường. Khai báo `check-cfg` cho `vanta_sim`.

## Rào chắn
1. `clippy.toml`: **liệt kê từng path đầy đủ**, không dùng glob. Gồm `Instant::{now,elapsed}`, `SystemTime::{now,elapsed}`, `UNIX_EPOCH`, `thread::{spawn,sleep,current}`, `thread::Builder::spawn`, `std::env::{var,vars,args,current_dir}`, `std::process::{id,exit,Command::new}`, `RandomState::new`, `rand::thread_rng`, cùng mọi hàm mở file và socket của `std::fs`/`std::net`. Kiểu bị cấm: `std::collections::{HashMap,HashSet}`, `RandomState`, `f32`/`f64` trong module sim (xem F7). Macro bị cấm: `thread_local`.
2. `#![forbid(unsafe_code)]` ở mọi crate lõi, trừ một module đã được audit. `clippy::allow_attributes_without_reason` = deny. CI grep `allow(clippy::disallowed` phải ra 0.
3. **Tự kiểm rào chắn**: thư mục `guardrail-fixtures/` có các crate nhỏ, mỗi crate vi phạm đúng một luật. CI chạy `cargo clippy` trên từng crate và **khẳng định exit ≠ 0**.
4. **Kiểm tra ở mức symbol**: binary sim không được chứa `clock_gettime`, `getrandom`, `pthread_create`, `io_uring_setup`, `socket`, `open`. Thread của harness được phép, nhưng harness nằm ở binary riêng. CI chạy `nm -D` / `objdump`.
5. `cargo-deny`: allowlist crate **kèm danh sách feature được phép bật** cho từng crate. CI có gate so `cargo tree -e features` với bản đã duyệt. Crate lõi không được có `build.rs`, không được dùng proc-macro.
6. `DetHashMap` không dựa trên `std::HashMap`: dùng `BTreeMap`, hoặc một hash map tự viết hay vendored với hasher cố định có tên cụ thể.

## Success Criteria
- `scripts/ci.sh` xanh. Mỗi fixture vi phạm đều làm CI đỏ. Kiểm tra symbol chạy được trên một binary sim rỗng.

## Risks
- Rào chắn không thể đầy đủ. Lưới cuối là digest được chạy ở process mới (phase 06).
