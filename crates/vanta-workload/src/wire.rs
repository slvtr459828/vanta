//! Kết nối có framing cho workload M0: bọc `Conn` bằng frame của `vanta_io::frame` và `FrameReader`, để KHÔNG workload
//! nào coi một `recv()` là một tin (docs/net-contract.md mục 5: TCP chia/gộp tuỳ ý; sim chia/gộp theo seed).
//!
//! Frame tối thiểu: `kind = 0`, `corr_id = 0`, payload là nguyên message cũ của workload. Điểm await của `send` và của
//! lần `recv` đầu được ghi theo nơi gọi trong workload (`#[track_caller]`). Khi một frame trải qua nhiều khúc (`Rechunk`),
//! các lần chờ sau ghi về dòng `recv` trong file này: coverage điểm crash có thêm một site chung, không mất site nào.
use std::future::Future;

use vanta_io::frame::{FrameReader, encode_frame};
use vanta_rt::{Conn, IoBuf, IoResult};

pub struct FrameConn {
    conn: Conn,
    rd: FrameReader,
}

impl FrameConn {
    pub fn new(conn: Conn) -> Self {
        FrameConn {
            conn,
            rd: FrameReader::new(),
        }
    }

    /// Gửi `payload` thành một frame. `Ok` mang nghĩa như `Conn::send`.
    #[track_caller]
    pub fn send(&self, payload: &[u8]) -> impl Future<Output = IoResult<()>> {
        let fut = self
            .conn
            .send(IoBuf::from_slice(&encode_frame(0, 0, payload)));
        async move { fut.await.0 }
    }

    /// Payload của frame hoàn chỉnh kế tiếp. Huỷ future (timeout) không mất byte đã nhận: chúng nằm trong `FrameReader`.
    /// Frame hỏng (CRC, `len`, epoch) là bug: sim không bao giờ làm hỏng byte của `Net`, nên panic cho seed fail to
    /// (workload thật phải đóng kết nối).
    #[track_caller]
    pub fn recv(&mut self) -> impl Future<Output = IoResult<Vec<u8>>> + '_ {
        let (conn, rd) = (&self.conn, &mut self.rd);
        let first = conn.recv();
        async move {
            let mut first = Some(first);
            loop {
                if let Some(f) = rd.pop().expect("sim không làm hỏng byte của Net") {
                    return Ok(f.payload.to_vec());
                }
                let chunk = match first.take() {
                    Some(f) => f.await?,
                    None => conn.recv().await?,
                };
                rd.push(&chunk);
            }
        }
    }
}
