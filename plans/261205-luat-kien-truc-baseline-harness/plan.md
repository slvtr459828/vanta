---
title: "Luật kiến trúc, baseline, harness (trước M1)"
description: "Luật port-được (ADR-0013) có thực thi, DAG crate theo lớp, kiểm kê unsafe/atomic, baseline alloc tất định, golden digest chéo aarch64 (GitHub runner ARM native, qemu local tuỳ chọn)."
status: completed
priority: P1
effort: 3-4d
branch: main
tags: [infra, guardrails, portability, harness]
created: 2026-12-05
---

# Luật kiến trúc, baseline, harness (trước M1)

## Overview
M0 xong. M1 sẽ sinh wire format đầu tiên (giao tiếp qua `Net`, ADR-0003). Plan này đặt các luật rẻ **trước** khi
format ra đời, để "chỉ x86" (ADR-0012 mục 6) giữ được tính chất trade-off về chi phí kiểm thử, không biến thành nợ.
Đồng thời, plan khoá kiến trúc crate và độ dài đường dữ liệu bằng các gate tất định.

Ngữ cảnh: `../reports/brainstorm-261205-luat-kien-truc-baseline-harness.md`, `../../docs/guardrails.md`,
`../../docs/adr/0012-gia-dinh-phan-cung-luu-tru.md`, `../../docs/adr/0003-thread-per-core-moi-core-mot-process.md`.

## Cổng chặn (PHILOSOPHY)
1. **Không làm thì hỏng ở đâu?** Format M1 có thể dùng `to_ne_bytes`/`usize`/`repr(C)` mà không ai chặn. Đến lúc port
   sẽ phải đổi format (cụm trộn x86/ARM không so checksum được). Crate domain M1 có thể phụ thuộc ngược lớp. Đường dữ liệu
   dài thêm (thêm alloc, thêm DTO) mà không ai thấy.
2. **Chỗ nào đã làm gần giống?** `clippy.toml` + `guardrail-fixtures` (cấm path), `check-structure.sh` (grep theo tag),
   `vsim golden` + `golden/digests.txt` (baseline tất định có `--update`). Plan **mở rộng** ba cơ chế này, không sinh
   cơ chế mới, trừ `check-layers.sh`: cần `cargo metadata` của cả workspace, trong khi `check-structure.sh` chạy theo từng crate.
3. **Bản nhỏ nhất?** Các phase 1–6 bên dưới. Codec, `FORMAT_EPOCH`, golden byte fixture và fuzz decode để M1 làm cùng
   format đầu tiên (một người dùng thật). Plan này chỉ ghi luật cho chúng.

## Phases

| # | Phase | Status | Effort | Link |
|---|---|---|---|---|
| 0 | Spike khả thi (đã chạy) | Completed | 0.5d | [phase-00](./phase-00-spike.md) |
| 1 | ADR-0013 + cập nhật tài liệu | Completed | 0.5d | [phase-01](./phase-01-adr-tai-lieu.md) |
| 2 | Lint trung lập kiến trúc | Completed | 0.5d | [phase-02](./phase-02-lint-trung-lap.md) |
| 3 | Kiểm kê unsafe + atomic | Completed | 0.25d | [phase-03](./phase-03-kiem-ke-unsafe.md) |
| 4 | DAG crate + ngưỡng kích thước | Completed | 0.5d | [phase-04](./phase-04-dag-crate.md) |
| 5 | Baseline alloc tất định (`vsim allocs`) | Completed | 0.75d | [phase-05](./phase-05-baseline-alloc.md) |
| 6 | Digest chéo aarch64 (GitHub ARM + qemu tuỳ chọn) | Completed | 0.5d | [phase-06](./phase-06-aarch64-qemu.md) |

Phase 2–6 độc lập với nhau, chỉ cùng sửa `scripts/ci.sh` và `docs/guardrails.md` (sửa nối tiếp, mỗi phase một bước CI).
Phase 1 làm trước: các phase sau trích dẫn số hiệu luật của nó. Phase 05 phải chạy `check-inventory.sh --update` nếu
phase 03 đã vào trước (thêm `unsafe impl GlobalAlloc`).

**Vị trí bước trong `ci.sh`:** từ `cd guardrail-fixtures` trở đi, script đổi cwd và `export CARGO_TARGET_DIR="$FX_DIR"`
tới hết file. Mọi bước mới trên workspace gốc (inventory, DAG, `vsim allocs`, qemu tuỳ chọn) đặt **trước** dòng đó. Mọi fixture
tự kiểm đặt cạnh vòng fixture cấu trúc (sau dòng đó, gọi `../scripts/...`).

## Cổng ra
- `scripts/ci.sh` xanh trên cây hiện tại (bước aarch64: xanh nếu có qemu, `SKIP` rõ ràng nếu không).
- Mỗi luật mới có fixture tự kiểm, đỏ **đúng lint/TAG mong đợi**:
  `to_ne_bytes`/`usize::to_le_bytes` (clippy, có trong fixture phủ), `repr(C)`, `::arch::`/`target_arch`, `repr(align(`,
  site unsafe/atomic chưa kê, phụ thuộc ngược lớp, crate chưa khai báo lớp, file/crate vượt ngưỡng,
  số alloc lệch baseline, digest aarch64 lệch x86.
- Golden 60 digest + 1000 seed/workload golden khớp giữa x86_64 và aarch64: qemu local (đã chứng minh ở spike) và
  `.github/workflows/cross-arch.yml` (xanh khi người dùng push; plan không push).
- Số alloc của 20 seed golden/workload được ghi vào `golden/allocs.txt`, tất định giữa `-j1` và `-jN`.

## KHÔNG làm (đã cân nhắc, cố ý loại)
- **Codec `vanta_io::codec`, `FORMAT_EPOCH`, golden byte fixture, fuzz decode**: chưa có format nào. Viết bây giờ là
  abstraction không người dùng. Luật nằm trong ADR-0013; cơ chế ra đời cùng message đầu tiên của M1 và là cổng ra M1.
- **Ratchet LOC**: LOC đổi ở mọi commit; ratchet làm phiền mà không chặn được gì. Chỉ đặt ngưỡng cứng (phase 4).
- **Đo thời gian build / gate wall-clock / criterion**: nhiễu, không gate được, thêm dependency ngoài. Build hiện 4.2s clean.
- **Đếm copy trong `IoBuf`**: phải đụng crate lõi, mà `thread_local!` bị cấm; copy vào `Vec` đã bị đếm qua alloc.
- **Chuẩn hoá alloc theo commit**: workload toy không có khái niệm commit. Baseline theo (workload, seed), giống digest.
- **Gate alloc dưới aarch64 hay ở debug**: chỉ gate release x86_64. Digest mới là thứ cần khớp chéo kiến trúc.
- **Test backend thật (io_uring) trên ARM, Jepsen ARM**: để tới khi port thật (ADR-0012 "xét lại khi").
- **Crate `vanta-codec`, `std::simd`** (chưa stable ở 1.97).
- **Chạy toàn bộ `ci.sh` trên GitHub**: chỉ workflow kiểm chéo kiến trúc. CI đầy đủ trên GitHub là quyết định riêng.
- **Thêm target musl vào `rust-toolchain.toml`**: bắt mọi máy tải target không dùng. Kiểm qemu local là tuỳ chọn.

## Trade-off
- Kiểm chéo kiến trúc có thẩm quyền nằm trên GitHub, không phải local: commit chưa push thì chưa được kiểm aarch64,
  trừ khi máy có qemu (local thêm khoảng 20s). Đổi lại, không bắt mọi máy cài qemu/target musl.
  Xét lại khi local cần kiểm aarch64 bắt buộc (ví dụ trước khi có remote).
- Repo public (người dùng mở 2026-12-05): runner chuẩn x86 và ARM miễn phí. Đổi lại, PR từ fork chạy được workflow,
  nên workflow chỉ có `permissions: contents: read`, không secret, trigger `pull_request` (không `pull_request_target`).
  Xét lại nếu repo quay về private (phút ARM có thể tính phí).
- Baseline alloc tolerance 0, mọi khác biệt đều đỏ: mỗi thay đổi alloc trên đường chạy của workload golden phải
  `vsim allocs --update`, diff nằm trong commit. Đổi lại, mọi lần đường dữ liệu dài thêm đều hiện ra trong review.
- Kiểm chéo chỉ kiểm sim (digest), không kiểm backend thật trên ARM.

- Kiểm kê unsafe đếm theo tệp: hoán đổi site trong cùng tệp thì lọt (phase 03).
- Grep `REPR`/`ARCH` là lưới thô: macro sinh code hoặc string literal có thể lọt hoặc bắt nhầm. Lưới cuối là digest chéo
  kiến trúc (A6) và golden byte fixture (M1).

## Red team (2026-12-05) — đã xử lý
14 phát hiện, 0 Critical. Đã sửa: test alloc tự mâu thuẫn (đưa tự kiểm `-j1/-jN` vào `vsim allocs`); rò cwd/env trong
`ci.sh` (ghi vị trí bước); regex `ARCH` thiếu `cfg!`/`target_endian`/`target_pointer_width`/`target_feature`; regex `REPR`
thiếu `repr(u8, C)`; `clippy.toml` phải một chuỗi một dòng; `diff <(..)` nuốt mã thoát; `SIZE` phải đứng trước `continue`;
`alloc_zeroed`; regex kiểm kê thiếu `unsafe(`/`unsafe trait`; fixture cần `[workspace]` riêng; câu trade-off của ADR-0012;
bỏ hai mục YAGNI (dòng tóm tắt alloc trong `vsim run`, grep `alloc_count::`). Thời gian qemu đã đo (mục 14).

## Validate (2026-12-05)
- Thiếu qemu ở máy khác → **kiểm trên GitHub CI**. Runner `ubuntu-24.04-arm` native; qemu local thành tuỳ chọn (phase 06).
- Baseline alloc → **mọi lệch (tăng hay giảm) đều đỏ** (phase 05, đã đúng).
- Ngưỡng `SIZE` → **1500 dòng/tệp, 8000 dòng `src`/crate** (phase 04, đã đúng).
- Spike S1–S4 xanh (phase 00).

## Nợ
Không có nợ.

## Kết quả thực thi (2026-12-05)
- `scripts/ci.sh` xanh trên cây gộp (khoảng 1m40s, gồm bước aarch64 qemu: `ok digest x86_64 == aarch64`).
- Fixture phủ 65 → 93 mục. 7 fixture cấu trúc mới (thêm `arch_cfg_nested` sau review), 3 fixture lớp, 3 ca tự kiểm SIZE.
- `docs/unsafe-inventory.txt`: 4 tệp; `alloc_count.rs` (phase 05) bị lưới phase 03 bắt và kê bằng `--update`.
- Lệch spec: `raw.rs` đếm 13 site (spec ghi 14, chỉ là ví dụ); `vsim allocs` mặc định `-j` = số CPU (`flags.jobs()`, chặn `-j 0`);
  workflow dùng `rustup toolchain install || rustup show` (rustup ≥ 1.28 không tự cài toolchain).
- Fixture âm phase 06: digest phụ thuộc `cfg!(target_arch = "aarch64")` bị `vsim golden` dưới qemu bắt trước tới `cmp`.
- Chưa kiểm: workflow trên runner GitHub thật (chưa push), giá phút ARM cho repo private.
