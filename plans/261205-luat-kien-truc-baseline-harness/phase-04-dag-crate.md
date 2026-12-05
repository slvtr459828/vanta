# Phase 04 — DAG crate theo lớp + ngưỡng kích thước (K1)

## Overview
- Priority: P1 · Effort: 0.5d · Status: Completed
- Khoá hướng phụ thuộc trước khi M1 thêm crate domain. Kích thước là ngưỡng cứng, không phải ratchet.

## Đồ thị hiện tại (cargo metadata, 2026-12-05)
```
vanta-rt      -> vanta-io, vanta-rt-real
vanta-rt-real -> vanta-io
vanta-sim     -> vanta-rt
vanta-toy     -> vanta-rt, vanta-sim
vanta-sim-run -> vanta-rt, vanta-rt-real, vanta-sim, vanta-toy
```

## `docs/layers.txt`
```
# <crate> <lớp> [only:<crate>,...]   — crate chỉ được phụ thuộc crate ở lớp THẤP HƠN;
# cùng lớp: chỉ crate khai báo PHÍA TRÊN trong file. only: = chỉ các crate liệt kê được phụ thuộc vào crate này.
vanta-io       0
vanta-rt-real  1  only:vanta-rt,vanta-sim-run
vanta-rt       1
# 2: crate domain (M1+) — chỉ dùng vanta-io, vanta-rt và crate domain phía trên
vanta-sim      3
vanta-toy      3
vanta-sim-run  4
```
- `vanta-rt` phụ thuộc `vanta-rt-real` cùng lớp 1: hợp lệ vì `vanta-rt-real` khai báo phía trên.
- `vanta-sim` ở lớp 3 (checker dùng chung cho workload), không phải lớp 2: crate domain không được phụ thuộc
  harness/checker.
- `only:` thay cho luật riêng "domain không gọi thẳng backend thật". Dùng một cơ chế cho mọi trường hợp tương tự,
  không viết luật đặc biệt.

## `scripts/check-layers.sh [<manifest>]`
Đọc `cargo metadata --offline --no-deps --format-version 1` (mặc định là workspace gốc) bằng `jq`:
- `FAIL[LAYER-UNDECLARED]`: crate trong workspace không có trong `layers.txt`, hoặc ngược lại.
- `FAIL[LAYER-UP]`: phụ thuộc tới lớp cao hơn, hoặc cùng lớp nhưng khai báo phía dưới.
- `FAIL[LAYER-ONLY]`: phụ thuộc vào crate có `only:` mà không nằm trong danh sách.
- Xét phụ thuộc `normal` và `build`. Phụ thuộc `dev` (test) được miễn `LAYER-UP` nhưng vẫn chịu `LAYER-ONLY`.
  Lý do: test tích hợp cần dựng harness, nhưng test của domain gọi thẳng backend thật thì vẫn sai.
- Đường dẫn `layers.txt`: cùng thư mục với manifest (`<dir>/docs/layers.txt`), để fixture mang được file riêng.

## Ngưỡng kích thước (thêm vào `check-structure.sh`, TAG `SIZE`, mọi crate)
Đặt **trước** dòng `case $name in vanta-rt-real | vanta-sim-run) continue`, nếu không thì crate miễn trừ bị bỏ qua mà không báo.
- File `.rs` trong `src/` > 1500 dòng → `FAIL[SIZE]`. Hiện lớn nhất là 1180 (`exec/mod.rs`).
- Tổng `src/` của một crate > 8000 dòng → `FAIL[SIZE]`. Hiện lớn nhất là 5125 (`vanta-rt`).
- Ý nghĩa: chạm ngưỡng thì buộc phải quyết định có tách không (theo K1, phải có lý do), hoặc nâng ngưỡng bằng một commit
  có lý do. Không ratchet LOC.
- Đếm bằng `wc -l` (gồm dòng trống và comment): đơn giản, ổn định. Ngưỡng đã tính dư cho điều đó.

## Fixture
- `guardrail-fixtures/layers/up/`: workspace nhỏ gồm hai crate `a` (lớp 0) → `b` (lớp 1), kèm `docs/layers.txt` → `FAIL[LAYER-UP]`.
- `guardrail-fixtures/layers/undeclared/`: một crate không có trong file → `FAIL[LAYER-UNDECLARED]`.
- `guardrail-fixtures/layers/only/`: crate `c` phụ thuộc crate có `only:` khác → `FAIL[LAYER-ONLY]`.
- `SIZE`: `ci.sh` sinh hai crate tạm trong `target/size-selftest/` với file 1501 dòng: một tên thường (lõi), một tên
  `vanta-sim-run` (miễn trừ). Khẳng định cả hai ra `FAIL[SIZE]`. Không commit file rác 1501 dòng. Theo mẫu tự kiểm của
  `check-symbols.sh`. SIZE chỉ đọc tệp, nên crate tạm không cần `Cargo.toml` hợp lệ. Nhưng check-structure chạy
  `cargo metadata` sau SIZE, nên script tự kiểm chỉ grep `FAIL[SIZE]` và chấp nhận các FAIL khác.
- Mỗi workspace fixture `layers/*` phải có **`[workspace]` riêng** trong `Cargo.toml` (workspace gần nhất của nó là
  `guardrail-fixtures/Cargo.toml`, không phải workspace gốc), theo mẫu `structure/build_rs/`.

## Bước
1. `docs/layers.txt`, `scripts/check-layers.sh`, ba fixture.
2. TAG `SIZE` trong `check-structure.sh` + tự kiểm trong `ci.sh`.
3. `ci.sh`: bước "DAG crate" ngay sau bước "cấu trúc", **trước** `cd guardrail-fixtures`. Fixture `layers/*` và tự kiểm
   SIZE nằm cạnh vòng fixture cấu trúc (đã ở trong `guardrail-fixtures/`, gọi `../scripts/...`).
4. `docs/guardrails.md`: mục "Lớp crate", ghi luật tạo crate mới (K1).

## Success Criteria
- CI xanh trên cây hiện tại. Bốn fixture/tự kiểm đỏ đúng TAG.

## KHÔNG làm
- Không ratchet LOC, số crate, số dep (số dep đã có `approved-features.txt`).
- Không kiểm module-level layering bên trong crate.
- Không đo thời gian build.
