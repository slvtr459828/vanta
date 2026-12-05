# Brainstorm: luật kiến trúc, baseline, harness (trước M1)

Ngày: 2026-12-05 · Trạng thái: đã chốt hướng, chờ plan

## Vấn đề
M0 xong. Trước khi M1 sinh ra format dữ liệu đầu tiên, cần một bộ luật rẻ để:
1. giữ lựa chọn "chỉ x86" (ADR-0012 mục 6) là **trade-off chi phí kiểm thử**, không thành nợ;
2. giữ compile nhanh, kiến trúc sạch;
3. ưu tiên hình dạng dữ liệu, đường đi dữ liệu ngắn;
4. mọi thành phần mới đi qua harness sim và harness đo đường dữ liệu.

## Số đo hiện tại (2026-12-05, 8 core)
- 6 crate, 11.5k LOC src. Lớn nhất: `vanta-rt` 5.1k, file `exec/mod.rs` 1180 dòng.
- Clean build `--workspace` 4.2s, incremental 0.5s.
- Đã có: cấm proc-macro/build.rs/dep ngoài dưới sim, allowlist `deny.toml`, `unsafe_code = deny`, golden digest, `SEED_EPOCH`.
- Máy có `qemu-aarch64-static`; chưa có target aarch64, chưa có cross gcc. CI = `scripts/ci.sh` local.

## Quyết định đã chốt
| # | Câu hỏi | Chốt |
|---|---|---|
| 1 | Khi nào áp luật port-được | Đầu M1 (wire format ra đời ở M1 vì giao tiếp qua `Net`, ADR-0003) |
| 2 | Determinism chéo kiến trúc | Ngay bây giờ: `vsim golden` dưới qemu-aarch64 |
| 3 | Gate compile/kiến trúc | DAG crate cứng + baseline ratchet |
| 4 | Harness | Cả luật harness sim lẫn harness đo đường dữ liệu |
| 5 | Gate hiệu năng | Đếm tất định (alloc, byte/commit) trong sim; wall-clock chỉ warn |
| 6 | Codec | Module trong `vanta-io`, không tạo crate mới |

## Bộ luật

### A. Port-được (ADR-0013 mới)
| Luật | Thực thi | Hiện trạng |
|---|---|---|
| A1. Format đĩa/dây encode LE tường minh qua `vanta_io::codec`. Không `usize`/`isize` trong format. Không đọc struct thẳng từ buffer | `clippy.toml`: cấm `{u,i}{16,32,64,128}::{to,from}_ne_bytes`, `usize/isize::{to,from}_le_bytes`; grep `repr(C)`/`repr(packed)` ở crate lõi | `transmute` đã bị `unsafe_code=deny` chặn; `bytemuck`/`zerocopy` đã bị allowlist chặn |
| A2. Page engine là hằng số của Vanta, không lấy từ OS | core không có `libc` nên không gọi được `sysconf`; căn O_DIRECT theo 512B (ADR-0012), không theo page OS | gần như tự có |
| A3. Không intrinsic x86 không bản dự phòng | grep `::arch::` và `cfg(target_arch` ở crate lõi → đỏ, trừ một module kiểm toán (nếu có) kèm bản vô hướng + test so kết quả | `std::simd` chưa stable trên 1.97 → loại, dùng vòng lặp vô hướng |
| A4. Cache line không vào layout | grep `repr(align(` ở crate lõi; nếu cần, một hằng `CACHE_LINE` duy nhất ghi rõ "chỉ hiệu năng" | chưa có chỗ nào |
| A5. Kiểm kê `unsafe` + atomic | danh sách site trong `guardrails.md` + grep đếm (ratchet): thêm site là đỏ tới khi cập nhật danh sách → đây chính là checklist audit khi port | hiện: `exec/raw`, `NEXT_ID`, `vanta-rt-real` |
| A6. Determinism chéo kiến trúc | `ci.sh`: build `vsim` cho `aarch64-unknown-linux-musl` (link `rust-lld`, không cần gcc), chạy `vsim golden` dưới `qemu-aarch64-static`, so `golden/digests.txt` | mới |

ADR-0012 mục 6 giữ nguyên ("chỉ hỗ trợ x86_64"), thêm tham chiếu ADR-0013. A6 chỉ giữ cửa, không đổi cam kết hỗ trợ.

### B. Kiến trúc và compile
- **B1. DAG crate theo lớp**, khai báo trong `docs/layers.txt`, kiểm bằng `cargo metadata` (`scripts/check-layers.sh`):
  - L0 `vanta-io` (kiểu I/O + codec, không dep);
  - L1 `vanta-rt`, `vanta-rt-real`;
  - L2 crate domain (M1 trở đi) — chỉ phụ thuộc L0/L1 và crate domain thấp hơn theo thứ tự khai báo; không phụ thuộc trực tiếp `vanta-rt-real`;
  - L3 `vanta-sim` (checker), `vanta-toy`;
  - L4 binary miễn trừ `vanta-sim-run`.
  Phụ thuộc ngược lớp hoặc crate chưa khai báo → đỏ.
- **B2. Tạo crate mới** phải có: hai người dùng thật, HOẶC lý do compile đo được (crate nằm trên đường găng của build). Không tách theo LOC.
- **B3. Baseline ratchet** `baseline/budget.txt` (sinh bằng script, không sửa tay, giống golden):
  - số crate, số dep ngoài (đã có `approved-features.txt`, dùng lại);
  - LOC src mỗi crate, file lớn nhất — gate khi crate vượt ngưỡng (đề xuất 8k) hoặc file vượt 1500 → buộc bàn chuyện tách; dưới ngưỡng chỉ ghi nhận;
  - số đếm tất định của harness C2 — tolerance 0.
  Đổi có chủ ý: `--update`, diff baseline nằm trong commit.
- **B4. Thời gian build**: in ra trong `ci.sh` (clean + incremental), không gate.

### C. Harness
**C1. Luật harness sim** (bổ sung cho luật đóng milestone ở roadmap):
- thành phần/process mới phải có workload sim + cổng seed trước khi merge;
- fault mới phải có bug chứng minh (đã có);
- **mỗi format đĩa/dây có golden byte fixture**: `encode(mẫu) == bytes` trong file, `decode(bytes) == mẫu`; đổi format phải tăng `FORMAT_EPOCH` (giống `SEED_EPOCH`). Fixture này vừa khoá format vừa bắt rò rỉ phụ thuộc kiến trúc (chạy cả dưới qemu, A6);
- **decode toàn phần**: byte bất kỳ → `Err`, không panic; kiểm trong sim bằng byte từ `Rng` của sim (không thêm crate fuzz).

**C2. Harness đo đường dữ liệu** — đếm việc, không đo giờ:
- `#[global_allocator]` đếm trong binary `vsim` (crate miễn trừ, crate lõi không đổi);
- mỗi workload báo: số alloc / commit, byte cấp phát / commit (hoặc / message với workload không có commit);
- sim đơn luồng + tất định ⇒ số đếm lặp lại chính xác ⇒ hard gate trong B3, tolerance 0;
- seed/giây của `vsim` in ra, chỉ warn.
- Nguyên tắc kiến trúc đi kèm (ghi trong ADR-0013 hoặc guardrails): byte mạng/đĩa → decode **một lần** vào kiểu domain chuẩn → xử lý. Không DTO trung gian. C2 là lưới bắt vi phạm.

## Phương án đã loại
- **Giới hạn LOC cứng mỗi crate**: LOC không quyết định compile time của Rust (proc-macro, build.rs, dep, monomorphization mới quyết định — ba thứ đầu đã cấm). Ép tách crate ở quy mô này làm build chậm hơn.
- **Gate wall-clock / criterion**: nhiễu, thêm dep ngoài.
- **Đếm copy trong `IoBuf`**: phải đụng crate lõi, `thread_local!` bị cấm; copy vào `Vec` đã bị đếm gián tiếp qua alloc. Xét lại khi có copy không alloc (buffer tái dùng) đáng kể trên hot path.
- **Crate `vanta-codec` riêng**: mới một người dùng. Tách khi codec có ≥2 crate domain dùng VÀ `vanta-io` phình.
- **`std::simd`**: chưa stable.
- **Chỉ ghi tài liệu, không thực thi**: luật sẽ mục.
- **Chỉ `cargo check` aarch64**: không bắt lệch digest, mà digest là thứ cần chứng minh.

## Trade-off
- Thêm target aarch64 + qemu vào `ci.sh`: CI dài thêm (ước vài chục giây), cần `rustup target add aarch64-unknown-linux-musl`. Xét lại nếu qemu làm CI chậm > 1 phút.
- Ratchet tolerance 0 cho số alloc: mọi thay đổi alloc trên hot path đều phải `--update` có chủ ý — tốn thao tác, đổi lại thấy được mọi lần đường dữ liệu dài thêm.
- `vsim` link musl dưới qemu: kiểm digest của sim, **không** kiểm backend thật (io_uring) trên ARM. Phần đó vẫn để tới khi port (ADR-0012 "xét lại khi").

## Nợ
Không có nợ.

## Rủi ro / phải kiểm khi plan
- `vanta-sim-run` phụ thuộc `vanta-rt-real` (demo `kill9-log`) → `io-uring`/`libc` phải build được cho musl aarch64. Nếu không, tách bin `vsim` khỏi phụ thuộc đó hoặc chỉ build bin `vsim`.
- Global allocator đếm phải đếm theo phạm vi một seed (reset trước mỗi seed, `vsim` chạy một thread/seed → bộ đếm phải theo thread hoặc chạy `-j1` khi đo). Chốt cách khi plan.
- Danh sách `to_ne_bytes` trong `clippy.toml` cần fixture coverage (luật hiện hành: mỗi mục có fixture).

## Tiêu chí thành công
- `ci.sh` đỏ khi: dùng `to_ne_bytes`; `repr(C)`/`::arch::`/`repr(align(` ở crate lõi; crate phụ thuộc ngược lớp; site `unsafe`/atomic mới chưa kê; số alloc/commit tăng; digest aarch64 ≠ x86; golden byte format đổi mà không tăng `FORMAT_EPOCH`. Mỗi trường hợp có fixture tự kiểm.
- Golden digest 20 seed khớp giữa x86_64 và aarch64 (qemu) ngay hôm nay.

## Bước tiếp
1. ADR-0013 (port-được + nguyên tắc đường dữ liệu), tham chiếu từ ADR-0012.
2. `vanta_io::codec` tối thiểu (đọc/ghi LE, con trỏ vị trí, lỗi decode) — chỉ khi M1 cần message đầu tiên, không viết trước.
3. Script: `check-layers.sh`, `baseline` (sinh/kiểm), mở rộng `check-structure.sh`, bước qemu trong `ci.sh`.
4. Global allocator đếm trong `vsim` + cột alloc/commit trong báo cáo workload.
5. Cập nhật `guardrails.md` và roadmap (M1 cổng ra thêm: golden byte fixture, baseline xanh).
