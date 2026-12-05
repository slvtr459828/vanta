# Phase 02 — Lint trung lập kiến trúc (A1, A3, A4)

## Overview
- Priority: P1 · Effort: 0.5d · Status: Completed
- Mở rộng hai cơ chế đã có: `clippy.toml` (cấm path) và `check-structure.sh` (grep theo TAG). Không có script mới.

## Đã được thực thi sẵn (không làm lại)
- `transmute` ở crate lõi: `unsafe_code = deny` / `forbid`.
- `bytemuck`, `zerocopy`: allowlist `deny.toml`.
- `sysconf(PAGESIZE)` (A2): crate lõi không có `libc` (check-structure EXTDEP). A2 không cần thêm thực thi.

## 1. `clippy.toml` (A1) — chỉ crate lõi
Thêm vào `disallowed-methods`, dạng path `uNN::method` (spike S4: dạng `core::primitive::...` không phân giải được).
**Mỗi dòng đúng một chuỗi**, nhóm bằng comment như file hiện tại: bước "fixture phủ" của `ci.sh` trích bằng
`grep -oE '^\s*"[^"]+"'`, nên chỉ lấy chuỗi đầu dòng. Không dùng dạng bảng `{ path, reason }` (không khớp regex đó).
```
  # endianness theo máy (ADR-0013 A1)
  "u16::to_ne_bytes",
  "u16::from_ne_bytes",
  ... (u32, u64, u128, i16, i32, i64, i128: to_ne_bytes, from_ne_bytes — 16 dòng)
  # độ rộng theo máy không vào format (A1)
  "usize::to_le_bytes",
  ... (usize, isize × {to,from}_{le,be,ne}_bytes — 12 dòng)
```
28 mục. Bỏ `u8`/`i8` (một byte, endianness không có nghĩa).

- Thêm 28 dòng `let _ = u32::to_ne_bytes;` ... vào `guardrail-fixtures/coverage/src/lib.rs`. Bước "fixture phủ"
  trong `ci.sh` đã khẳng định tập lint nổ == tập mục trong file. Gõ sai path thì mục không nổ → diff đỏ.
- Trước khi sửa: grep cả workspace tìm lời gọi hiện có. Hiện chỉ có `to_le_bytes`/`from_le_bytes` trên `u32`/`u64`
  (`digest.rs`, test, `hidden_register.rs`), không bị ảnh hưởng. Có gọi `usize::to_le_bytes` ở crate lõi thì sửa thành
  `u64::try_from(x)` + `to_le_bytes`.

## 2. `check-structure.sh` — thêm 3 TAG
| TAG | Phạm vi | Grep (bỏ comment, dùng `code_grep` có sẵn) |
|---|---|---|
| `REPR` | crate lõi | `repr\([^)]*\b(C\|packed\|transparent\|align)\b` (bắt cả `repr(u8, C)`, `repr(Rust, packed)`, `repr(C, align(..))`). `repr(u8)` và các `repr(uN)` của enum vẫn được phép (đang dùng ở `simtypes.rs`, `ctx.rs`) |
| `ARCH` | **mọi crate**, kể cả miễn trừ | `cfg(_attr\|!)?\([^)]*\b(target_arch\|target_endian\|target_pointer_width\|target_feature)\b` hoặc `#\[target_feature` hoặc `\b(core\|std)::arch\b` hoặc `is_[a-z0-9_]+_feature_detected` |

`ARCH` gồm cả `cfg!` (macro), `use std::arch;`, `target_endian`, `target_pointer_width`. Hai cfg sau chính là cách code
rẽ nhánh theo giả định A1.

`repr(transparent)` được đưa vào danh sách cấm vì nó chỉ có ý nghĩa khi đọc hay ghi bộ nhớ thô. Nếu sau này thật sự
cần, thêm ngoại lệ đúng một dòng, đúng một tệp, theo mẫu `ALLOW-UNSAFE`.

`ARCH` áp cho cả `vanta-rt-real`: intrinsic ở backend thật cũng làm hỏng port. Hiện không có hit nào. Khi một module
được kiểm toán theo A3 ra đời, thêm ngoại lệ đúng một tệp (theo mẫu ngoại lệ `exec/raw.rs`).

Vì `ARCH` áp cho crate miễn trừ, phải đặt nó **trước** dòng `case $name in vanta-rt-real | vanta-sim-run) continue`.

## 3. Fixture cấu trúc
- `guardrail-fixtures/structure/repr_c/` (crate lõi giả, có `#[repr(C)] struct`) → `FAIL[REPR]`.
- `guardrail-fixtures/structure/repr_align/` (`#[repr(align(64))]`) → `FAIL[REPR]`.
- `guardrail-fixtures/structure/arch_intrinsic/` (`use core::arch::x86_64::_mm_crc32_u64;` dưới
  `#[cfg(target_arch = "x86_64")]`) → `FAIL[ARCH]`.
- `guardrail-fixtures/structure/arch_cfg_macro/` (`if cfg!(target_endian = "little") {..}`, không có `::arch`) → `FAIL[ARCH]`.
- `guardrail-fixtures/structure/repr_c_late/` (`#[repr(u8, C)]`) → `FAIL[REPR]`.
- `guardrail-fixtures/structure/arch_in_exempt/vanta-rt-real/` (thư mục tên `vanta-rt-real` để script phân loại là
  miễn trừ, theo mẫu `dup_allow_unsafe/vanta-rt`) → `FAIL[ARCH]`.
- Thêm 6 cặp vào vòng `for pair in ...` của `ci.sh` (vòng này đã chạy trong `guardrail-fixtures/`, gọi `../scripts/`).
- Mỗi fixture cấu trúc cần `Cargo.toml` có **`[workspace]` riêng** + `Cargo.lock`, theo mẫu `structure/build_rs/`
  (workspace gần nhất của nó là `guardrail-fixtures/Cargo.toml`, chỉ gồm `clippy/*` và `coverage`).

## 4. Tài liệu
`docs/guardrails.md`, bảng "Mỗi luật do cái gì thực thi": thêm 3 dòng (A1 clippy, REPR, ARCH) kèm fixture.

## Success Criteria
- `scripts/ci.sh` xanh. Fixture phủ báo số mục tăng 28.
- 6 fixture cấu trúc mới đỏ đúng TAG.
- `cargo clippy --workspace` (cả hai cfg) xanh: cây hiện tại không vi phạm.

## Rủi ro
- `let _ = u32::to_ne_bytes;` có thể không kích lint (tham chiếu fn item thay vì gọi). Spike S4 mới thử dạng gọi.
  Nếu không nổ, đổi sang `let _ = 0u32.to_ne_bytes();`.
- Grep `REPR` bắt nhầm chuỗi trong doc comment `///`: `code_grep` chỉ bỏ dòng `//`, mà `///` cũng bắt đầu bằng `//`
  nên đã bị bỏ. Trong string literal thì có thể bắt nhầm; chấp nhận, vì chỉ là lưới thô.

## KHÔNG làm
- Không cấm `to_be_bytes` trên kiểu cố định (cần cho key giữ thứ tự, M4).
- Không cấm `as usize`/`as u64` (cast nội bộ là hợp lệ; luật áp ở biên format, do codec M1 đảm bảo).
- Không grep literal `4096`/`64` (nhiễu, test dùng 4096 làm kích thước I/O).
