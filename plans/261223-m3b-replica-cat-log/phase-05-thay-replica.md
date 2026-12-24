# Phase 05 — Thay replica

## Context
Report §3.5; plan.md (bảng sửa report, mục 3; "Ngân sách fault"). Code: `fd.rs:57-90` (phục vụ và gửi `Hb`), `master.rs:625-652` (bước 5), `:685` (theo dõi vai trò), `worker.rs:246`,
`storage.rs` (`discover`), `storage/flush.rs` (`NoSpace`), `kv_harness.rs:618-660` (`domain_loop`).

## Overview
Ưu tiên P1 · Pending · 55 CPU-h · replica mới vào bằng đúng đường fetch của phase 3.

## Cổng chặn
Nếu không làm phase này: một máy storage chết hẳn → `min D` đứng yên → cả 3 log phình tới đầy đĩa → cụm dừng ghi.

## Việc cần làm
1. **Storage trả lời `Hb`** ở mức process, bật trước khi `open` engine. `HbAck` của storage mang `ready`. `ready` = không đang fetch **và** `applied ≥ RV`
   của thế hệ hiện hành. Không dùng "đang phục vụ đọc": storage mở cổng ngay khi engine rỗng mở xong (`storage.rs`, `run_on`), nên replica vừa tuyển sẽ
   báo `ready` khi chưa có dữ liệu. Master chưa nghe ack nào từ một replica thì coi là chưa `ready`. <!-- Red team #5 -->
2. **Master theo dõi 3 storage** sau `Opened`. Một replica im quá `T_DEAD` (3 s, lớn hơn thời gian máy tắt 200–2.000 ms) thì tuyển thế hệ kế, kèm chỉ số replica cần thay.
3. **Luật an toàn:** chỉ thay khi **hai replica còn lại đều `ready` và ở hai AZ khác nhau**. Hai bản cùng nằm ở AZ xấu có thể hỏng cùng lúc, và bản lành vừa bị
   thay thì không còn trong `CoreState` để fetch. <!-- Red team #5 --> Replica đang fetch dở mà chết thì vẫn thay được, vì hai replica kia `ready`. Chưa đủ thì tiếp tục chờ và
   giữ log nguyên.
4. **Bước 5 của recovery:** tuyển storage mới bằng `Ctx::order`, tránh máy cũ, máy log và ưu tiên AZ chưa có replica. Thế hệ mới ghi danh sách mới vào `CoreState` và vào
   `readers` của `InitSegment`. Lệnh thay mất giữa chừng (master chết) thì master sau tự thấy lại, không cần lưu.
5. **Storage bị thay** thấy `CoreState` không còn tên mình thì dừng và không trả lời đọc. File của nó để lại; nếu máy đó được tuyển lại thì storage mới xoá file trước khi mở.
6. **Harness:** bật núm mất máy vĩnh viễn đã rút từ phase 1. Tối đa một máy mỗi seed, thuộc `bad_az`, ưu tiên máy đang giữ storage hoặc log. Máy đó không dựng lại và bị loại
   khỏi điều kiện heal. Harness không dựng lại storage trên máy đã mất. Chỉ tiêm khi bộ log đang
   phủ đủ 3 AZ (nợ E: mất máy trong lúc bộ log A-A-B là hai miền lỗi cùng lúc). <!-- Red team #2 -->
7. **Bộ đếm:** số lần thay, số lần **thay nhầm** (máy cũ còn sống hoặc về lại sau đó), số lần luật mục 3 hoãn thay.
8. **ADR-0019** (thay replica), **ADR-0014 L1** (huỷ đăng ký = không có tên trong thế hệ mới), `fault-model.md` (mất máy vĩnh viễn).

## File phải sửa
`vanta-kv/src/{fd,master,msg,storage,worker,lib}.rs`, `storage/flush.rs`; `vanta-workload/src/{kv_harness,kv_fleet,kv_sched}.rs`; `vanta-sim-run/src/report.rs`; tài liệu ở mục 8.

## Bug chứng minh
| Bug | Nội dung | Oracle |
|---|---|---|
| D30 | không bao giờ thay | liveness: mất hẳn máy storage thì sau heal vẫn phải đủ 3 replica `ready`, và `base` phải tiến |
| D31 | thay mà không xét hai replica còn lại (`ready`, hai AZ) | cuối seed so 3 replica, hoặc fetch kẹt vì hết nguồn. Lịch tường minh: mất AZ lành A quá `T_DEAD`, rồi AZ lành B, trong khi replica ở AZ xấu hỏng |
| D35 | `ready` bật ngay khi engine mở xong | cuối seed so 3 replica, hoặc fetch kẹt. Lịch tường minh: replica mới tuyển bị cắt khỏi log và coordinator, rồi một replica lành im quá `T_DEAD` |
| S12 | storage bị thay vẫn phục vụ đọc | witness, qua client còn giữ địa chỉ cũ |

S12: replica cũ vẫn chờ `applied ≥ rv` nên có thể không sai được. Không bắt được trong 10⁴ thì chứng minh nó tương đương, bỏ khỏi catalog và ghi việc dừng ở mục 5 là dọn tài nguyên.

## Cổng ra
- [ ] D30, D31 và D35 bắt ≤ 10⁴; S12 bắt được hoặc đã được chứng minh tương đương.
- [ ] 4 `kv-*` 10⁵ sạch khi bật mất máy vĩnh viễn.
- [ ] ≥ 1% seed hoàn tất một lần thay replica.
- [ ] Số lần thay nhầm được ghi lại. Quá 5% seed thì chỉnh `T_DEAD` và đo lại trước khi sang phase 6.

## Ngân sách
2 vòng 10⁵ (50) + catalog (5) = **55 CPU-h**.

## KHÔNG làm
- Không ngừng ack `Hb` khi `NoSpace` kéo dài: đĩa đầy trong swarm dài tối đa 2 s, ngắn hơn `T_DEAD`, nên không bug nào chứng minh được. Gộp vào nợ B. <!-- Red team #10 -->
- Không cấm hai replica chung một AZ: cấm thì mất một AZ là không thay được gì.
- Không thay theo độ trễ hay số byte log bị giữ (nợ B).
- Không chuyển replica về AZ cũ khi AZ đó về.
- Không thay replica trong một thế hệ đang chạy.
- Không thay coordinator (M5).
- Không dùng lại dữ liệu của replica đã bị thay.
