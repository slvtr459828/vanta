# Phase 01 — Fault đĩa trong sim: sổ fault theo sector, LSE, misdirected, đĩa đầy

## Context
Report mục 7. `docs/disk-contract.md` (đã sửa ở phase 00), `crates/vanta-rt/src/simtypes.rs` (`FaultConfig`,
`FaultKind`, `FAULT_KINDS` = 18), `crates/vanta-rt/src/sim/{disk,store,faults,mod}.rs` (`faults.rs:160` BitFlip hiện
chỉ là bộ đếm/digest; `store.rs:355` `is_flipped` tính theo file), `crates/vanta-rt/src/sim_stub.rs`,
`crates/vanta-io/src/lib.rs:85-99` (`IoError`), `crates/vanta-rt-real/src/lib.rs`, `crates/vanta-sim/src/swarm.rs`.

## Overview
- Ưu tiên P1 · Pending · 1w.
- <!-- Red Team: tách pause khỏi phase này - 2026-12-22 --> Chỉ gồm fault đĩa và sổ fault. Pause và D12 nằm ở
  [phase-01b](./phase-01b-pause.md), một track riêng không chặn engine.
- <!-- Red Team: fault phải có bug chứng minh - 2026-12-22 --> Phase này **không có cổng riêng**. Fault đĩa chưa có người
  dùng nào ở đây; bug chứng minh của chúng (E2, E3, E6, E7, E14) gài ở phase 02, và cổng 3a-1 mới là chỗ chứng minh
  chúng có răng. Phase này chỉ kiểm ngữ nghĩa bằng test đơn vị.
- Không tăng `SEED_EPOCH` ở đây. Núm swarm của fault mới mặc định tắt cho workload `kv-*`, và chỉ bật ở phase 04a cùng lần
  tăng `SEED_EPOCH` duy nhất của M3a.

## Yêu cầu
**Giữ digest khi tắt:** trường mới thêm ở **cuối** `FaultConfig`, `FaultKind` mới thêm ở **cuối** `ALL`, nhóm swarm mới
thêm ở cuối. Với `FaultConfig::none()` và với swarm của mọi workload hiện có, digest giữ nguyên từng byte. Có test khẳng
định điều này.

0. <!-- Red Team: phạm vi fault đĩa - 2026-12-22 --> **Phạm vi:** một trường `disk_fault_prefix: &'static str` áp cho cả ba
   fault đĩa mới. Chỉ file có tên bắt đầu bằng tiền tố này mới bị LSE, misdirect hay đĩa đầy; chuỗi rỗng thì không áp.
   Lý do: log và coordinator chưa xử lý được EIO/NoSpace (`log/writer.rs:255-267`, `coord.rs:249-262` dùng `?`/`die`),
   nên fault toàn đĩa sẽ làm cụm chết lặp và cổng cluster không đạt được. Đây là nợ 3 của plan.
1. <!-- Red Team: sổ fault theo sector - 2026-12-22 --> **Sổ fault** (API chỉ có trong sim, ví dụ `sim::fault_ledger()`,
   với bản rỗng trong `sim_stub.rs`): với mỗi file, giữ **tập sector hỏng còn sống** cùng lý do (bit flip, torn, LSE,
   nạn nhân hoặc đích của misdirect). Ghi đè trọn một sector thì gỡ sector đó khỏi tập. `remove`/`set_len` cắt ngắn thì gỡ
   theo. Torn write và bit flip hiện có được nối vào sổ với offset thật; hành vi và luồng RNG của chúng không đổi. Có thêm
   nhật ký sự kiện đĩa đầy theo thời gian. Oracle tầng E hỏi được "sector `[a, b)` của file `f` có hỏng còn sống không".
2. **LSE** (`FaultKind::Lse`, `lse_ppm`): tại mỗi lần crash máy, mỗi file trong phạm vi có dữ liệu bền bị đánh dấu hỏng
   một sector ngẫu nhiên với xác suất `lse_ppm`. `read_at` chạm sector hỏng trả `Err(Io(EIO))`, không trả byte nào.
   `write_at` phủ trọn sector đó thì xoá dấu hỏng. Không có LSE tự phát lúc máy đang chạy.
3. **Misdirected write** (`FaultKind::MisdirectedWrite`, `misdirect_ppm`): write bị chọn đáp xuống offset khác trong cùng
   file, trong `[0, len)`. <!-- Red Team: E2 phải với tới được - 2026-12-22 --> Write có độ dài là bội của 4096 và offset
   căn 4096 thì đích cũng căn 4096. Write khác thì căn sector. Chỗ đích giữ dữ liệu cũ (lost write), chỗ nạn nhân bị đè.
   Hành vi `sync` không đổi. Sổ ghi cả hai.
4. **Đĩa đầy** (`FaultKind::DiskFull`, `disk_full_every`, `disk_full_len`): `Driver` chọn một máy, đặt dung lượng cho các
   file trong phạm vi bằng số byte của chúng đang dùng cộng một khoảng nhỏ ngẫu nhiên, trong `disk_full_len` rồi trả lại vô
   hạn. `write_at`/`set_len` làm tổng vượt dung lượng thì trả `Err(NoSpace)` đồng bộ, không ghi byte nào.
5. **`IoError::NoSpace`** trong `vanta-io` (thêm biến thể, `Display`, mọi `match`), ánh xạ `ENOSPC` ở `vanta-rt-real`.

## File liên quan
- Sửa: `crates/vanta-io/src/lib.rs`, `crates/vanta-rt/src/simtypes.rs`, `sim/{disk,store,faults,mod}.rs`, `sim_stub.rs`,
  `crates/vanta-rt-real/src/lib.rs`, `crates/vanta-sim/src/swarm.rs`.
- Không sửa `exec/mod.rs` (1180/1500 dòng); pause ở phase 01b tự lo trần dòng của nó.
- Không tạo crate mới.

## Các bước
1. `IoError::NoSpace` và ánh xạ ENOSPC; build cả hai backend.
2. Sổ fault theo sector; nối torn và bit flip hiện có vào sổ; test: ghi đè trọn sector thì gỡ, ghi một phần thì giữ.
3. Ba fault đĩa trong `store.rs`/`disk.rs`, kèm test đơn vị. Test hợp đồng kiểm rằng backend thật trả `NoSpace`/`EIO`
   đúng kiểu (dùng lại khung test hợp đồng hiện có).
4. `Driver` xếp lịch đĩa đầy; swarm có núm cho cả ba fault, mặc định tắt cho workload hiện có.
5. Test digest không đổi với mọi workload golden.

## Tiêu chí xong
- Test ngữ nghĩa xanh; digest của mọi workload golden không đổi (test riêng), nên chưa cần tăng `SEED_EPOCH`.
- `scripts/ci.sh` xanh trên GitHub.
- Sổ fault trả lời được truy vấn theo sector cho cả năm loại hỏng.

## Rủi ro
- **Nối torn/bit flip vào sổ mà vô tình đổi luồng RNG** sẽ làm digest đổi. Sổ chỉ quan sát, không rút số ngẫu nhiên.

## KHÔNG làm
- Pause (phase 01b), băng thông giới hạn (M3b).
- LSE tự phát lúc máy đang chạy (chỉ scrub ở M3b mới cần).
- Fault đĩa cho file ngoài tiền tố `eng-` (nợ 1 và 3).
- Gài mutant hay chạy soak ở phase này.
