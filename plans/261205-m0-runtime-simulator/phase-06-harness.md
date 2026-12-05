# Phase 06 — Harness: seed, swarm, digest, repro, coverage
<!-- Red Team: F6, F7, F8, F12, F14 -->

## Overview
- Priority: P1 · Effort: 1w · Status: Completed

## Tách trách nhiệm
- `vanta-sim` (lint-clean): seed → `FaultConfig` (swarm), seed → buggify set, trait workload, checker, digest.
- `vanta-sim-run` (được miễn trừ): tạo thread hoặc process, watchdog, CLI. **Không sinh ra bất kỳ dữ liệu nào đưa vào sim.**

## Digest
Hasher có tên cụ thể (vendored FxHash 64 hoặc SipHash-1-3 với key cố định). Hash gồm: mọi quyết định lập lịch, **mọi lần rút RNG**, hash payload của mọi I/O và message, mọi fault event, hash của history, và verdict.

## Lệnh
- `vsim run --workload W --seeds a..b -j N`: mỗi seed chạy trên một thread mới, thread kết thúc khi xong seed. Watchdog wall-clock: seed nào chạy quá T giây thì in seed và đánh dấu liveness fail.
- `vsim repro --seed S [--trace]`.
- `vsim determinism --seeds ...`: lần chạy thứ hai **ở process mới**, có ASLR, biến env khác. Có kiểm tra thêm giữa build debug và release.
- Golden digest: 20 seed cố định có digest được commit vào repo. CI fail nếu digest đổi mà `SEED_EPOCH` không tăng.

## Coverage (bắt buộc in ra sau mỗi lần chạy)
- Số lần mỗi loại fault kích hoạt, số lần mỗi điểm buggify kích hoạt, và số điểm await khác nhau mà tại đó có crash xảy ra.
- Gate: trong các lần chạy sạch, mỗi fault của M0 phải kích hoạt ≥ N lần (N chốt sau khi có số đo).

## Liveness
Có giai đoạn có lỗi, rồi đến giai đoạn heal. T được hiệu chỉnh từ lần chạy không có lỗi (×k). Có thêm ngân sách poll và ngân sách thời gian giả lập (phase 02).

## Success Criteria
- [x] `repro` cho ra đúng verdict cũ 100%. `determinism` trên 10⁴ seed: 0 lệch, chạy ở process mới, có so debug với release.
- [x] Báo cáo coverage được sinh ra.
