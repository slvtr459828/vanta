# Stub M2: log server (append theo nhóm, sync rồi mới ack)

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

// Khởi động/phục hồi: đọc tuần tự bằng read_at khối lớn; bản ghi cuối có thể bị xé ở ranh giới 512B ⇒ CRC sai
// ⇒ cắt log ở đó (set_len), rồi sync trước khi nhận ghi mới.
async fn recover(file: &File) -> u64 {
    let len = file.len().unwrap();
    let mut valid_end = 0;
    let mut off = 0;
    while off < len {
        let (r, buf) = file.read_at(IoBuf::zeroed(1 << 20), off).await;
        let n = r.unwrap();
        let (consumed, ok) = scan_records(&buf[..n]);   // dừng ở bản ghi đầu tiên sai CRC/len
        valid_end = off + consumed as u64;
        if !ok { break }
        off += n as u64;
    }
    file.set_len(valid_end).unwrap();   // đồng bộ; bền vững sau sync kế tiếp
    file.sync().await.unwrap();
    valid_end
}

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
- Diễn đạt được đủ: gom nhóm bằng `IoBuf` liền mạch, ghi nối dài, `sync` làm barrier trước `ack`, phục hồi bằng
  `read_at` + `set_len`, xoay segment bằng `open`+`sync_dir`, truyền yêu cầu bằng kênh/`Conn`.
- Không cần vectored I/O (gom bằng một lần copy) và không cần fallocate (file chỉ nối dài; hợp đồng đã nói size chỉ
  bền vững sau sync nên mỗi nhóm đã sync luôn).
- Phát hiện: (1) `yield_now`/`crash_self` ở trên là chỗ giả định: `yield_now` có sẵn, `crash_self` đã có từ phase 04
  (`vanta_rt::crash_self(why).await`: real `abort()`, sim kill process gọi rồi treo; xem doc trên hàm). (2) Việc "lấy
  mọi Append đang sẵn" cần `try_recv`; `mpsc::Receiver` chưa có (dùng `select2` với `yield_now` như trên được, vụng
  nhưng đủ). Cả hai là primitive executor, không phải API I/O: không sửa ở phase 03 (ngoài phạm vi).
