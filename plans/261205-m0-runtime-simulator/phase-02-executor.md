# Phase 02 — Executor, context, kill an toàn, primitive đồng bộ
<!-- Red Team: F1, F8, F12(sched spec), F13 -->

## Overview
- Priority: P1 · Effort: 2.5w · Status: Completed

## Thiết kế
```text
Executor (một instance mỗi seed khi chạy sim; một instance mỗi core khi chạy real)
  tasks: Slab<Task>, TaskId = (index, generation)        // waker cũ không đánh thức nhầm task mới
  ready: VecDeque<TaskId> + cờ `queued` trên task        // dedupe wake
  timers: BTreeMap<(Instant, Source, seq), TaskId>       // thứ tự hoà: thời gian, rồi loại nguồn, rồi seq
  processes: BTreeMap<ProcessId, Process{incarnation, state: Alive|Dying|Dead, tasks: BTreeSet<TaskId>}>
  ctx: buggify set, rng streams, trace digest            // KHÔNG dùng static
```
- **Chọn task kế tiếp** trong sim theo chế độ, chế độ được chọn theo seed:
  - `Random`: lấy `idx = rng.below(len)`, rồi `ready.swap_remove_back(idx)`;
  - `Fifo`: giống real;
  - `Lifo`.
  Thuật toán này là một phần của "seed epoch". Thay đổi nó thì phải tăng `SEED_EPOCH`; golden digest trong CI sẽ báo nếu đổi mà quên tăng.
- **Context:** con trỏ thread-local `CURRENT` duy nhất, nằm trong module `exec::raw` đã audit. Được set khi vào `run()` và **reset bằng guard** khi thoát, kể cả khi panic. Mỗi seed chạy trên một thread mới và thread đó kết thúc khi xong seed (đã chốt khi validate).
- **Rng:** `with_rng(stream, |r| ...)`, không trả `&mut` ra ngoài.
- **Waker:** vtable `RawWaker` tự viết. Nếu bị gọi từ luồng khác thì `assert!` cứng (cả trong release), không chỉ `debug_assert`.

## Kill — mô hình crash
1. `state = Dying`. Từ thời điểm này, **mọi lời gọi sim API của process này đều là no-op hoặc trả `Err(Dead)`**: I/O, wake, spawn, send.
2. Drop các task theo thứ tự `TaskId` tăng dần. `Drop` có chạy, nhưng không gây được hiệu ứng nào ra ngoài.
3. Các I/O đang bay **không bị hủy**. Chúng được giao cho backend, kèm `incarnation` cũ (xem phase 05: write có thể vẫn đáp xuống đĩa sau khi process đã chết).
4. `state = Dead`. Khi restart thì tăng `incarnation`.
5. Catalog có một bug B10, loại "Drop guard ghi marker", để chứng minh quy tắc này.

## Primitive cho M1
`oneshot`, `mpsc` có giới hạn, `select2` và `join`, `Notify`. Tất cả đánh thức qua hàng đợi ready tất định và an toàn khi process bị kill.

## Liveness
- Mỗi seed có ngân sách số lần poll và ngân sách thời gian giả lập. Vượt ngân sách thì trả `LivenessViolation` kèm seed.
- Một task chạy vòng lặp không await thì không thể preempt. Harness phát hiện bằng watchdog wall-clock chạy ở thread ngoài (phase 06).

## Success Criteria
- [x] Cùng seed thì ra cùng chuỗi poll, kiểm 1000 lần (`tests/determinism.rs`, mỗi seed chạy hai lần; cộng golden digest `tests/golden.rs`).
- [x] Kill process đang có 10⁴ task chờ: không leak (slab, timer), và mọi lời gọi API sau `Dying` bị từ chối và đếm (`tests/kill.rs`). I/O chưa tồn tại (phase 03): hook `check_alive()` / `process_alive()` / `current_process()` đã có.
- [x] Waker của task đã chết, gọi lại sau khi slot đã bị tái dùng, không đánh thức task mới.
- [x] Mỗi primitive có test về thứ tự wake theo seed, và test kill khi đang chờ (`tests/primitives.rs`).
