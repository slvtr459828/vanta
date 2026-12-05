//! Demo cho `scripts/kill9.sh`: log nối đuôi có checksum, `fdatasync` TRƯỚC khi ack. Backend thật.
//!
//! CHỈ kiểm đường crash ở mức process (SIGKILL): dữ liệu đã `write` vào page cache sống qua cái chết của process,
//! nên bài này KHÔNG chứng minh độ bền khi mất điện (cần dm-log-writes/cắt điện VM, M3). Nó kiểm: (1) mọi bản ghi đã
//! ack đều còn, (2) đuôi bị xé (kill giữa hai nửa của một bản ghi) được nhận ra bằng CRC và cắt đi khi phục hồi.
//!
//! Dùng:  kill9-log run <dir>     phục hồi rồi nối đuôi vô hạn; mỗi bản ghi bền thì in `acked <seq>`
//!        kill9-log verify <dir>  chỉ đọc: in `valid <n> garbage <bytes>`
//! Bản ghi: `len u32 | crc32 u32 | seq u64 | payload`, `len` = 8 + payload, CRC phủ `seq | payload`.
use vanta_rt::{Config, IoBuf, Runtime, disk};

const HDR: usize = 8;

fn crc32(data: &[u8]) -> u32 {
    let mut c = !0u32;
    for &b in data {
        c ^= u32::from(b);
        for _ in 0..8 {
            c = if c & 1 != 0 {
                (c >> 1) ^ 0xEDB8_8320
            } else {
                c >> 1
            };
        }
    }
    !c
}

fn encode(seq: u64) -> Vec<u8> {
    // payload dài 1..=300 byte, nội dung suy ra từ seq: không cần lưu mẫu để kiểm.
    let plen = 1 + (seq.wrapping_mul(2_654_435_761) % 300) as usize;
    let mut body = seq.to_le_bytes().to_vec();
    body.extend((0..plen).map(|i| (seq as usize).wrapping_add(i * 31) as u8));
    let mut rec = Vec::with_capacity(HDR + body.len());
    rec.extend_from_slice(&(body.len() as u32).to_le_bytes());
    rec.extend_from_slice(&crc32(&body).to_le_bytes());
    rec.extend_from_slice(&body);
    rec
}

/// `(số bản ghi hợp lệ liên tiếp từ seq 0, độ dài hợp lệ)`.
fn scan(data: &[u8]) -> (u64, usize) {
    let (mut n, mut off) = (0u64, 0usize);
    while off + HDR <= data.len() {
        let len = u32::from_le_bytes(data[off..off + 4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(data[off + 4..off + 8].try_into().unwrap());
        let end = off + HDR + len;
        if len < 8 || end > data.len() || crc32(&data[off + HDR..end]) != crc {
            break;
        }
        if data[off + HDR..off + HDR + 8] != n.to_le_bytes() {
            break;
        }
        n += 1;
        off = end;
    }
    (n, off)
}

async fn read_all(f: &vanta_rt::File) -> Vec<u8> {
    let len = f.len().expect("len") as usize;
    let (r, b) = f.read_at(IoBuf::zeroed(len), 0).await;
    assert_eq!(r.expect("read"), len, "read ngắn");
    b.to_vec()
}

async fn run(dir: &str, verify_only: bool) {
    vanta_rt_real::set_disk_root(std::path::Path::new(dir));
    let f = disk::open("log", true).expect("open");
    let (n, valid) = scan(&read_all(&f).await);
    let garbage = f.len().expect("len") as usize - valid;
    if verify_only {
        println!("valid {n} garbage {garbage}");
        return;
    }
    if garbage > 0 {
        f.set_len(valid as u64).expect("truncate");
    }
    f.sync().await.expect("sync");
    disk::sync_dir().expect("sync_dir");
    println!("recovered {n} truncated {garbage}");
    let (mut seq, mut tail) = (n, valid as u64);
    loop {
        let rec = encode(seq);
        // hai nửa, KHÔNG sync giữa chừng: SIGKILL giữa hai nửa để lại đuôi bị xé
        let half = rec.len() / 2;
        for part in [&rec[..half], &rec[half..]] {
            let (r, _) = f.write_at(IoBuf::from_slice(part), tail).await;
            assert_eq!(r.expect("write"), part.len());
            tail += part.len() as u64;
        }
        f.sync().await.expect("sync");
        println!("acked {seq}");
        seq += 1;
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (mode, dir) = match args.as_slice() {
        [m, d] if m == "run" || m == "verify" => (m.clone(), d.clone()),
        _ => {
            eprintln!("usage: kill9-log run|verify <dir>");
            std::process::exit(2);
        }
    };
    Runtime::new(1, Config::default())
        .run(async move { run(&dir, mode == "verify").await })
        .expect("liveness");
}
