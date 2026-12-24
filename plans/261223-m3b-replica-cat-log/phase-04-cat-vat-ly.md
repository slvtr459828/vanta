# Phase 04 — Cắt vật lý

## Context
Report §3.1, §3.2; plan.md (bảng sửa report, mục 5). Code: `log/recover.rs` (bảng `(inc, n)`, `recover_gen`), `log/writer.rs:220` (`ensure_file`), `:245` (`header_of`),
`log/format.rs` (`Hdr`, `HDR_FIXED` 56, `MAX_TABLE` 4096), `kv_harness.rs:1197` (`preload`), `master.rs` (`copy_history`).

## Overview
Ưu tiên P1 · Pending · 77 CPU-h · chỉ thu hồi chỗ và rút ngắn chép. Giao thức đã được kiểm ở phase 3.

## Cổng chặn
Nếu không làm phase này: log vẫn đầy đĩa theo lịch sử, và recovery khi mất một log vẫn chép cả lịch sử. Mất AZ ở 256 MiB hiện mất 12,2 s so với cổng 5 s.

## Việc cần làm
1. **Xoay file.** File đang ghi vượt `S` thì đóng và mở file có `inc` kế, dùng lại đường của incarnation mới. `inc` phải cấp từ một bộ đếm chung cho mọi segment
   trong process, để lần khởi động sau vẫn thấy `max_inc` đúng. `S` = 8 MiB, là tham số của log. Trong sim, 80% seed rút `S` cỡ 4–64 KiB
   bằng núm đã rút ở phase 1. Không dùng `buggify!`: một điểm chỉ bật ở khoảng 21% seed, không đủ cho cổng độ phủ. <!-- Red team #6 -->
2. **Header thêm `start`:** version ngay trước record đầu của file. `recover_gen` lấy `start` của file đầu còn lại làm `base` và làm `last_v` ban đầu, thay cho
   `prefix_rv` khi đầu chuỗi đã bị cắt.
3. **Xoá file.** Chỉ xoá nguyên file có record cuối ≤ `base`, theo thứ tự từ đầu, rồi `sync_dir`. Không xoá file đang ghi. Còn `Pull` hay `Fetch` đang đọc file thì chờ
   (`Rc<File>` giữ handle; kiểm unlink khi đang mở trong sim giống Linux).
4. **Recovery phân biệt cắt với hỏng.** Thiếu một đoạn liền ở **đầu** bảng = đã cắt. Thiếu file ở **giữa** = đáng ngờ. File đầu còn lại có header hỏng thì không biết
   `start`, phải coi là đáng ngờ. Bảng của file mới bỏ các file đã xoá, để không vượt `MAX_TABLE`.
   **Cả một thế hệ tiền tố bị xoá hết** cũng là đã cắt: `parts`, `prefix_intact` và bao đóng của `Retire` không đi vào `prev_gen` khi `prefix_rv ≤ base`. Sau
   restart suy ra từ đĩa: thư mục không còn file nào của `prev_gen` thì tầng đó đã cắt hết và `base = prefix_rv`; còn file mà header không dùng được thì
   là đáng ngờ. Thiếu luật này thì cả 3 log cùng trả `WrongGen` vài giây sau mỗi lần đổi thế hệ. <!-- Red team #4 -->
5. **Log thay thế chép từ `base`:** `LockedOk` thêm `base`. `p_i` của log thay thế = `max(base)` của các nguồn, truyền trong `InitSegment`. Từ đây `Fetch` có
   `from < base` trả `Cut{base}`; nguồn nào có `base > from` thì không dùng cho đoạn đó, master không panic. <!-- Red team #3 -->
6. **Preload cho cổng lịch sử dài:** thêm chế độ ghi đè một tập key nhỏ (khoảng 64 key × 128 KiB). Preload xong chờ `base` tiến qua phần preload rồi mới tiêm fault. Harness báo
   lỗi nếu chờ quá hạn, để cổng không đo nhầm khi chưa cắt gì.
7. **Đo bước chép dưới tải.** Ghi đều 20 MiB/s, mất một log, đo thời gian chép. Ước 3,3 s [suy], tức nhiều khả năng quá 2,5 s. Khi đó ghép `Fetch` khúc kế với `Copy` khúc hiện tại
   trong `copy_history` (2 khúc bay cùng lúc) rồi đo lại. Vẫn quá thì chạm điểm dừng 5.
8. **`log-server`:** thêm `Pop` và xoay file vào lịch thao tác. Oracle: mọi thứ trên `base` còn đủ, `Pull` dưới `base` luôn là `Cut`.
9. **Kiểm log trên đĩa thật** (lời hẹn ở M3a phase 05). Binary `crashtest-log` chạy writer và `recover` thật với xoay và xoá file; `scripts/realdisk.sh` nhận thêm binary
   này và phát lại các điểm mất điện bằng dm-log-writes, gồm cả đảo thứ tự. Phép kiểm: mọi record đã ack và `> base` còn đọc được, log không tự báo
   đáng ngờ oan vì xoá dở. Chỉ chạy qua `realdisk.yml`, không chạy local. <!-- Red team #12, Validation Q4 -->
10. **ADR-0019** (xoay file, `start`, luật xoá) và **ADR-0017** (chép từ `base`, đóng mục "xét lại khi M3").

## File phải sửa
`vanta-kv/src/log/{cut,format,recover,writer,mod}.rs`, `vanta-kv/src/{master,msg,lib}.rs`; `vanta-workload/src/{log_server,kv_harness,kv_cut}.rs`; `vanta-sim-run/src/{args,report}.rs`;
mới `vanta-sim-run/src/bin/crashtest_log.rs`; `scripts/realdisk.sh`, `.github/workflows/realdisk.yml`; ADR-0017, ADR-0019, `bug-catalog.md`.

## Bug chứng minh
| Bug | Nội dung | Oracle |
|---|---|---|
| D14 (sẵn có) | chép từ `base` bỏ sót batch cuối | lỗ trong chuỗi |
| D26 | log đang bị khoá vẫn cắt | master chép bị `Cut`, hoặc lỗ trong chuỗi. Nếu chỉ làm lại recovery mà không sai hay kẹt thì bỏ khỏi catalog và ghi là tối ưu |
| D27 | log thay thế khai `base` = `min` của các nguồn trong khi chỉ chép từ `max` | storage kéo gặp lỗ trong chuỗi |
| D28 | thiếu file ở giữa chuỗi được coi là đã cắt | mất commit đã ack, hoặc `log-server` |
| D29 | xoá file còn chứa record > `base` | sự thật trong `log-server`; storage gặp lỗ |
| D34 | thế hệ tiền tố đã xoá hết vẫn bị coi là đứt chuỗi | liveness; `log-server` có đổi thế hệ, cắt quá `prefix_rv`, khởi động lại |

## Cổng ra
- [ ] Sáu bug bắt ≤ 10⁴ (bỏ D26 nếu rơi vào ghi chú); D28 dùng lịch tường minh nếu p quá thấp.
- [ ] 4 `kv-*` và `log-server` 10⁵ sạch.
- [ ] ms/seed ≤ 1,5 × M3a trong cùng job (điểm dừng 2).
- [ ] 64 MiB, 256 MiB và 1 GiB lịch sử ghi đè, mất một log và mất AZ: thời gian chép không tăng theo lịch sử, p99 < 5 s.
- [ ] Bước chép ≤ 2,5 s ở tải ghi 20 MiB/s.
- [ ] Đo tỉ lệ seed có xoá file thật ở mỗi `kv-*`. Đây là số chốt ngưỡng của phase 6; dưới 50% thì chỉnh núm `S` ngay ở phase này.
- [ ] `realdisk.yml` với `crashtest-log`: 0 điểm hỏng; bản gài D29 bị bắt.
- [ ] Đĩa log cuối seed dài bị chặn theo đuôi, không theo lịch sử.

## Ngân sách
2 vòng 10⁵ (50) + catalog (4) + đo ms/seed (10) + lịch sử dài (3) + `log-server` (2) + đĩa thật (8) = **77 CPU-h**.

## KHÔNG làm
- Không cắt giữa file, không viết lại file, không punch hole.
- Không đọc xuyên thế hệ.
- Không chép thẳng nguồn → đích: đó là phương án kế nếu đường ống vẫn quá 2,5 s, và phải hỏi người dùng trước.
- Không kiểm coordinator trên dm-log-writes: thứ tự ghi của nó không đổi (nợ F).
- Không giới hạn dung lượng log khi có replica chậm (nợ B).
