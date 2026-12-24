# Phase 01 — Đuôi log và fault

## Context
Report §1 (phát hiện), §3.2, §3.6; plan.md (bảng sửa report, mục 1 và 2). `docs/adr/0017-*.md` R1/R3, `docs/adr/0012-*.md`,
`docs/disk-contract.md`. Code: `master.rs:326` (`step2`), `:416` (`copy_history`), `:513` (`step4`), `:606` (chọn RV);
`fd.rs:48-50`, `:151`, `:160`; `coord.rs:237` (`write_state`); `log/writer.rs`, `log/recover.rs`, `log/mod.rs:355` (`read_runs`).

## Overview
Ưu tiên P1 · Pending · 112 CPU-h · rủi ro lớn nhất milestone, vì đổi luật RV và mở fault trên file log cùng một phase.

## Cổng chặn
Nếu không làm phase này: một write bị mất ở đuôi log đọc ra `Stop::Clean`, và `RV = min(end)` bỏ commit đã ack (nợ 1). Khi log đã cắt thì không
còn chỗ lấy lại. Ngoài ra, mất hẳn một máy log với lịch sử trên khoảng 620 MiB thì cụm không bao giờ phục hồi [suy].

## Việc cần làm
Mỗi mục là một commit. **Mục 1–6 xong và 10⁵ sạch dưới fault của M3a rồi mới làm mục 7–8.** Làm ngược lại thì một seed đỏ không cho biết lỗi ở
luật hay ở fault.

1. **Trần dòng** `vanta-kv` → 11.500 trong `scripts/check-structure.sh`, kèm lý do.
2. **Kẹt theo tiến độ.** `CtlReq::Hb` thêm `progress: u64` (số batch đã chép, tăng đơn điệu trong một recovery; `FORMAT_EPOCH` 3). `copy_history` tăng
   `progress` sau mỗi `Copy` được ack. `Candidate::hear` đặt lại `step_at` khi `step` **hoặc** `progress` đổi. Không đổi `STALL_BASE`.
3. **Luật RV** (`step2`, `recover`):
   - Điều kiện chốt: ≥ 2 `LockedOk` ở ≥ 2 AZ khác nhau (`Ctx::az_of`). `LOCK_GRACE` chỉ bắt đầu đếm khi đã đủ điều kiện. Cả 3 đã trả lời mà chưa đủ
     thì `Stop::Exit`, candidate thử lại như hiện nay.
   - `RV = max(end)` trên mọi `LockedOk`, **kể cả đáng ngờ**. `Unusable` không tính là trả lời.
   - `end` trong `LockedOk` là **mốc đọc được liền mạch** (`reach` của `parts(of_gen, MAX)`), không phải `Seg::end()` như hiện nay (`writer.rs:440`).
     Log thủng ở tầng tiền tố vẫn có `Seg::end()` cao nhưng `Fetch` dừng ở lỗ; lấy số đó làm `RV` thì không donor nào giao được và mọi lần
     recovery sau đều kẹt y như vậy. <!-- Red team #1 -->
   - Tập giữ lại vẫn chỉ gồm log không đáng ngờ. Tập nguồn chép gồm mọi log có `end` (đọc được) `> from`, kể cả đáng ngờ, vì `Fetch` chỉ giao phần đã qua crc.
4. **Bù đuôi bằng một công thức** (`step4`): mỗi log của thế hệ mới nhận `InitSegment{prefix_rv: p_i}` rồi `copy_history` từ `p_i` tới `RV`.
   `p_i = min(end_i, RV)` với log giữ lại, `p_i = 0` với log thay thế (thành `base` ở phase 4). Log có `p_i = RV` không gửi `Copy`. `copy_history` nhận
   `from` làm tham số. Hai assert "`end >= RV`" ở donor và ở `WrongGen` không còn đúng, phải viết lại theo `p_i`.
5. **Trải lại log ra 3 AZ.** `Ctx::order` chỉ *ưu tiên* AZ chưa dùng, nên mất một AZ xong bộ log có thể là A-A-B. <!-- Red team #2, Validation Q2 -->
   - Master đang chạy mà bộ log phủ dưới 3 AZ: khi candidate của AZ thiếu ack `Hb` liên tục 3 s (master vốn đã gửi `Hb` tới mọi candidate) thì bàn
     giao cho thế hệ kế qua kênh `dead` sẵn có. Lần trải lại không thành thì giãn gấp đôi thời gian chờ, để không recovery liên tục.
   - `step4`: hai log giữ lại chung một AZ thì thử tuyển **một lượt** trên các máy của AZ thiếu. Được thì bỏ một trong hai log trùng (giữ log có
     `end` lớn hơn) và chép sang log mới; không được thì giữ cả hai như cũ.
   - Không thêm message nào.
6. **Log tự kiểm khi đọc và ghi.**
   - `recover`: `read_at` trả EIO thì coi như `Stop::Bad` tại chỗ đó (segment đáng ngờ), không trả lỗi ra ngoài.
   - `read_runs`: EIO hoặc sai crc thì `crash_self`; lần khởi động sau quét lại và đặt cờ đáng ngờ. Hiện EIO làm nó `pending()` mãi, còn sai
     crc thì `decode_rec` (`format.rs:74`) panic. Chỉ đổi cách phản ứng, không thêm phép kiểm crc thứ hai. <!-- Red team #13 -->
   - `writer`: lỗi ghi khác `Dead` (gồm `NoSpace`) thì `crash_self`. Trước khi sửa, bật fault và xem hành vi cũ có đỏ không. Không đỏ thì ghi là
     "dọn dẹp", không ghi là phòng thủ.
   - `step4`: log mới không trả lời `InitSegment` hoặc `Copy` thì xếp máy đó **xuống cuối** thứ tự tuyển trong recovery này. Hiện vòng lặp `continue`
     tuyển lại đúng máy cũ, nên một máy đầy đĩa giữ recovery tới khi bị `stall` đè. Xếp cuối chứ không loại, để không hết máy.
     Master không cần xử lý riêng `NoSpace`: writer đã `crash_self` nên master thấy lỗi RPC. <!-- Red team #10 -->
7. **Coordinator đọc lại.** `write_state`: ghi và sync hai slot như cũ, rồi đọc lại cả 4 KiB. Khác bản vừa ghi (hoặc EIO) thì ghi lại từ đầu. Chỉ ack sau
   khi khớp. Vòng lặp không giới hạn số lần; `Dead` thì thoát.
8. **Fault một AZ cho mọi file.**
   - `FaultConfig`: thay `disk_fault_prefix` bằng tập máy chịu fault âm thầm, **mặc định là mọi máy**. LSE, misdirect **và bit flip** đều xét tập này.
     Chỉ `kv-*`, `log-server`, `coord-register` thu hẹp về `bad_az`. Mặc định rỗng sẽ tắt bit flip của `durablelog` và `hidden-log`:
     `ci.sh:42` (`--min-fault-hits`) đỏ và mutant ở đó mất răng. LSE và misdirect vốn chỉ bật ở workload tự gọi `with_disk_faults`. <!-- Red team #9 -->
   - Swarm rút `bad_az` từ luồng con mới `(seed, 19)`, cùng lúc rút luôn các núm cho phase sau mà harness chưa dùng: mất máy vĩnh viễn
     (phase 5), mất file engine (phase 3), cỡ file log `S` (phase 4). `SEED_EPOCH` 22 (1a đã dùng 21).
   - Đĩa đầy áp cho mọi file, mỗi lần một máy, ở AZ bất kỳ.
   - Các lịch `LogRot`/D5/D8 trong `kv_sched.rs` chọn log đích nằm trong `bad_az`.
9. **Oracle "kẹt hợp lệ"** (`valid_stuck`, `kv_harness.rs:1108`): bỏ nhánh "mọi log đều đáng ngờ", vì luật mới phục hồi được ca đó; để nguyên thì
   oracle che lỗi liveness. Kẹt chỉ hợp lệ khi bộ log phủ dưới 3 AZ **và** các log còn segment đọc được nằm ở dưới 2 AZ (nợ E), hoặc đa số
   coordinator hỏng như cũ. Làm cùng commit với mục 3. Đếm số seed rơi vào nhánh này. <!-- Red team #14 -->
10. **Tài liệu:** ADR-0017 (R1: log đáng ngờ vẫn góp `end` đọc được; R3 bước 2–4; trải lại log), ADR-0012 và `fault-model.md` (mục "Ngân sách fault" của plan.md),
   `disk-contract.md` (EIO/`NoSpace` cho mọi file), `bug-catalog.md` (D8, D9, D13 nghĩa mới).

## File phải sửa
`vanta-kv/src/{master,fd,coord,msg,lib}.rs`, `log/{mod,recover,writer,format}.rs`; `vanta-rt/src/simtypes.rs`, `sim/{faults,store,mod}.rs`, `exec/mod.rs`,
`tests/{disk_faults,faults,golden}.rs`; `vanta-sim/src/swarm.rs`; `vanta-workload/src/{kv_random,kv_bank,kv_write_skew,kv_register,kv_harness,kv_fleet,kv_sched,btree_engine,log_server,coord_register}.rs`;
`vanta-sim-run/src/report.rs`; `scripts/check-structure.sh`; tài liệu ở mục 10.

## Bug chứng minh
| Bug | Nội dung | Oracle | Ghi chú |
|---|---|---|---|
| D9 (mới) | `RV = min(end)` | mất commit đã ack | |
| D8 (mới) | loại log đáng ngờ khỏi `max` | mất commit đã ack | lịch tường minh: log lành A xé đuôi, log xấu mất đuôi, log lành B tắt |
| D13 | ack khi 2/3 | mất commit đã ack | lịch tường minh, xem plan.md |
| D19 | chốt RV từ log trả lời đầu tiên | mất commit đã ack | |
| D20 | giữ log thiếu đuôi mà không chép | lỗ trong chuỗi `prev` | |
| D21 | coordinator bỏ đọc lại | lúc boot, `promised` và `value_gen` ≥ mọi thứ đã `Ack` | đo ở `coord-register` (ghi dày); p ở `kv-*` ước < 10⁻³ |
| D22 | kẹt theo bước (hành vi hiện nay) | liveness: cụm phải phục hồi | lịch tường minh, harness có chế độ giữ nguyên lịch sử dài để từ phase 4 vẫn đỏ <!-- Red team #11 --> |
| D32 | `Lock` trả `Seg::end()` | liveness: recovery kẹt | lịch tường minh: log ở `bad_az` giữ một batch chưa ack, tầng tiền tố của nó thủng |
| D33 | không trải lại log | liveness | lịch tường minh: tắt AZ C (bộ log thành A-A-B), bật lại, chờ, rồi tắt hẳn máy log ở B |

`D23` bỏ trống: phép kiểm crc đã có sẵn trong `decode_rec`.

## Cổng ra
- [ ] Chín bug ở bảng trên bắt trong ≤ 10⁴ seed; catalog D cũ chạy lại 10⁴, mọi bug vẫn đỏ. D6 tụt dưới ngân sách thì thêm lịch tường minh.
- [ ] 4 `kv-*`, `log-server`, `coord-register` 10⁵ sạch sau mục 6, và một lần nữa sau mục 8.
- [ ] 256 MiB, mất AZ, 50 seed: thế hệ đầu tiên chép xong, không bị đè. Chưa đòi < 5 s: chép 256 MiB mất khoảng 6,6 s cho tới khi log được cắt.
- [ ] 700 MiB, mất một máy log và không bật lại (thêm biến thể cho `--one-fault`, `strike` hiện bật lại sau tối đa 8 s), 8 seed: phục hồi được. Đây cũng là phép kiểm trực tiếp cho ngưỡng 620 MiB. Chạy cả với D22 để xác nhận nó kẹt.

## Ngân sách
4 vòng 10⁵ (100, gồm 2 vòng dự phòng) + catalog (7) + lịch sử dài (5) = **112 CPU-h**.

## KHÔNG làm
- Không đọc lại sau mỗi `sync` ở log: thêm một lần đọc trên đường commit nóng, trong khi `max` đã che.
- Không giữ log đáng ngờ, dù `end` của nó đáng tin.
- Không cân bằng log theo tải hay dung lượng: mục 5 chỉ khôi phục "mỗi AZ một log".
- Không kích hoạt núm mất máy vĩnh viễn trong swarm (phase 5). Biến thể `--one-fault` ở cổng ra là lịch riêng, không phải núm này.
- Không thêm `base` hay danh sách bên đọc vào `InitSegment` (phase 3).
