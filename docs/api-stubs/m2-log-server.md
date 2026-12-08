# Stub M2: log server (append theo nhóm, sync rồi mới ack)

> **Cập nhật phase 02 (cổng A0).** Bản thật nằm ở `crates/vanta-kv/src/log/`. Khác stub: (1) segment theo `gen`, file
> `log-<gen>-<inc>`, mỗi incarnation một file mới (không ghi tiếp vào file cũ, không `set_len`); `recover()` không cắt, chỉ đặt cờ
> nghi ngờ; (2) một writer task sở hữu MỌI thay đổi (`Append` gom nhóm, `Lock`, `InitSegment`, `Copy`, `Retire`), `Lock` là file rỗng
> `lock-<gen>` + `sync_dir`, kiểm `gen >= locked_gen` ngay trước ack; (3) `Fetch` đọc một segment tới `min(to, end)` theo chunk 256 KiB;
> (4) tiền tố nhiều tầng: `{prev_gen, prefix_rv}` trong header, `Pull`/`Fetch` đọc đệ quy qua `prev_gen`, `Retire` giữ bao đóng bắc cầu;
> (5) `Pull` trả `NotYet` cho segment có lịch sử chưa nhận `Append` nào, và chỉ giao `<= max(KCV, prefix_rv)`; (6) trễ theo byte
> (`THROUGHPUT` 128 MiB/s) ở handler. Pseudocode dưới là stub phase 03, giữ để tham chiếu bề mặt API.
>
> Hợp đồng message M2a (Append, Lock, Fetch, Copy, `gen` trong mọi phản hồi, ngữ nghĩa ack lại/`Gap`/`Conflict`) nằm ở `docs/m2a-messages.md`: đó là nguồn đúng. Stub dưới đây chỉ chứng minh bề mặt `vanta_rt` đủ cho writer task; `Append { payload, ack }` và `encode_ok(lsn)` ở đây là minh hoạ, không phải wire format.

Pseudocode Rust-ish chỉ dùng bề mặt `vanta_rt` của phase 03. Mục đích: chứng minh API đủ, không cần lối thoát
(không vectored I/O, không fallocate). Hợp đồng: `docs/disk-contract.md`, `docs/net-contract.md`.

```rust
use vanta_rt::{disk, net, sleep, spawn, IoBuf, File, Conn, Duration};
use vanta_rt::sync::{mpsc, oneshot, select2, Either};

const SECTOR: usize = 512; // = đơn vị nguyên tử; mỗi bản ghi được đệm tới bội số của 512

struct Append { payload: Vec<u8>, ack: oneshot::Sender<Result<u64 /*lsn*/, LogError>> }

// Một task duy nhất sở hữu file. Client gửi Append qua mpsc có giới hạn (backpressure tự nhiên).
async fn log_writer(file: File, mut rx: mpsc::Receiver<Append>, mut tail: u64) {
    loop {
        // Gom nhóm: lấy một cái (chờ), rồi lấy thêm mọi cái đang sẵn (poll hết hàng đợi ready) tới 1 MiB.
        let Some(first) = rx.recv().await else { return };
        let mut group = vec![first];
        while group_bytes(&group) < (1 << 20) {
            match select2(Box::pin(rx.recv()), Box::pin(yield_now())).await {
                Either::Left(Some(a)) => group.push(a),
                _ => break,
            }
        }
        // Một IoBuf liền mạch (một lần copy; rẻ so với một syscall/io_uring op mỗi bản ghi).
        let mut buf = IoBuf::zeroed(group_padded_len(&group));
        let mut off = 0;
        for a in &group {
            off += encode_record(&mut buf[off..], tail + off as u64, &a.payload); // len, crc, payload, đệm 0
        }
        // Ghi: file chỉ ĐƯỢC nối dài; write nối dài + sync ⇒ size bền vững (hợp đồng).
        let (r, _buf) = file.write_at(buf, tail).await;
        r.expect("write lỗi: caller crash theo hợp đồng");
        // BARRIER: ack chỉ sau khi sync hoàn tất, sync bắt đầu SAU khi write hoàn tất.
        if let Err(e) = file.sync().await {
            // fsync lỗi = lỗi chết: không ack ai, crash process (real: abort()).
            vanta_rt::crash_self(e).await; // không bao giờ trả về
        }
        let mut lsn = tail;
        for a in group { let _ = a.ack.send(Ok(lsn)); lsn += record_len(&a.payload) as u64; }
        tail += off as u64;
    }
}

// Khởi động/phục hồi (M2a phase 02): KHÔNG CẮT. Dựng chuỗi theo bảng niêm phong trong header của file top mỗi gen; byte sai
// (CRC, `prev` đứt, thiếu record so với bảng, header hỏng) chỉ đặt cờ NGHI NGỜ (lưu bền trong header file kế) và dừng chuỗi
// tại đó, vì log không phân biệt được bản ghi xé với bit rot (ADR-0017 R1). Sau quét: sync mọi file trong chuỗi (dữ liệu
// recovery đọc có thể chưa bền), rồi kiểm size còn đủ phần đã quét (sync lỗi của incarnation đã chết hoàn tất muộn thì quét lại).
async fn recover() -> State { /* xem crates/vanta-kv/src/log/recover.rs */ }

// Mở/xoay segment: tên chỉ bền vững sau sync_dir.
fn open_segment(n: u64) -> File {
    let name = format!("seg-{n:016x}");
    let f = disk::open(&name, true).unwrap();
    disk::sync_dir().unwrap();          // PHẢI trước khi ghi dữ liệu mà ta định ack
    f
}

// Server: listen, mỗi kết nối một task đọc yêu cầu → Append, chờ ack rồi trả lời.
async fn serve(tx: mpsc::Sender<Append>) {
    let l = net::listen(PORT).unwrap();
    loop {
        let c = l.accept().await.unwrap();
        let tx = tx.clone();
        spawn(async move { handle_conn(c, tx).await });
    }
}
async fn handle_conn(c: Conn, tx: mpsc::Sender<Append>) {
    while let Ok(req) = c.recv().await {          // recv có thể chia/gộp khúc: framing là việc của RPC (M1)
        let (ack, rx) = oneshot::channel();
        if tx.send(Append { payload: req.to_vec(), ack }).await.is_err() { return }
        let reply = match rx.await { Ok(Ok(lsn)) => encode_ok(lsn), _ => encode_err() };
        if c.send(reply).await.0.is_err() { return }   // Reset/Closed ⇒ bỏ kết nối
    }
}
```

## Kết luận kiểm API
- Diễn đạt được đủ: gom nhóm bằng `IoBuf` liền mạch, ghi nối dài, `sync` làm barrier trước `ack`, phục hồi (không cắt) bằng
  `read_at` + `sync`, xoay segment bằng `open`+`sync_dir`, truyền yêu cầu bằng kênh/`Conn`.
- Không cần vectored I/O (gom bằng một lần copy) và không cần fallocate (file chỉ nối dài; hợp đồng đã nói size chỉ
  bền vững sau sync nên mỗi nhóm đã sync luôn).
- Phát hiện: (1) `yield_now`/`crash_self` ở trên là chỗ giả định: `yield_now` có sẵn, `crash_self` đã có từ phase 04
  (`vanta_rt::crash_self(why).await`: real `abort()`, sim kill process gọi rồi treo; xem doc trên hàm). (2) Việc "lấy
  mọi Append đang sẵn" cần `try_recv`; `mpsc::Receiver` chưa có (dùng `select2` với `yield_now` như trên được, vụng
  nhưng đủ). Cả hai là primitive executor, không phải API I/O: không sửa ở phase 03 (ngoài phạm vi).
