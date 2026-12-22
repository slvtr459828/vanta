//! CRC-32C (Castagnoli), thuần Rust, vô hướng: slicing-by-8 (tám bảng 256 mục tính lúc compile, tám byte mỗi vòng). Không
//! intrinsic, không nhánh theo kiến trúc (ADR-0013 A3), nên cùng kết quả ở mọi máy. Vẫn chậm hơn bản SSE4.2/ARMv8: trade-off
//! đã chấp nhận ở M1, đo ở phase 03a. Tham số: đa thức phản chiếu `0x82F63B78`, init và xorout `0xFFFF_FFFF` (vector chuẩn:
//! `crc32c(b"123456789") == 0xE306_9283`).

const POLY: u32 = 0x82F6_3B78;

/// `T[0]` là bảng một byte; `T[k][i]` = CRC của byte `i` theo sau `k` byte 0, để tám byte gộp được trong một bước.
const TABLES: [[u32; 256]; 8] = {
    let mut t = [[0u32; 256]; 8];
    let mut i = 0;
    while i < 256 {
        // `i < 256` nên ép kiểu không mất bit.
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 == 1 { (c >> 1) ^ POLY } else { c >> 1 };
            k += 1;
        }
        t[0][i] = c;
        i += 1;
    }
    let mut i = 0;
    while i < 256 {
        let mut k = 1;
        while k < 8 {
            let p = t[k - 1][i];
            t[k][i] = (p >> 8) ^ t[0][(p & 0xFF) as usize];
            k += 1;
        }
        i += 1;
    }
    t
};

/// Slicing-by-8: tám byte mỗi vòng (đọc little-endian tường minh nên cùng kết quả ở mọi kiến trúc), phần đuôi từng byte.
pub fn crc32c(data: &[u8]) -> u32 {
    let mut c = !0u32;
    let mut chunks = data.chunks_exact(8);
    for ch in &mut chunks {
        let lo = u32::from_le_bytes([ch[0], ch[1], ch[2], ch[3]]) ^ c;
        let hi = u32::from_le_bytes([ch[4], ch[5], ch[6], ch[7]]);
        c = TABLES[7][(lo & 0xFF) as usize]
            ^ TABLES[6][((lo >> 8) & 0xFF) as usize]
            ^ TABLES[5][((lo >> 16) & 0xFF) as usize]
            ^ TABLES[4][(lo >> 24) as usize]
            ^ TABLES[3][(hi & 0xFF) as usize]
            ^ TABLES[2][((hi >> 8) & 0xFF) as usize]
            ^ TABLES[1][((hi >> 16) & 0xFF) as usize]
            ^ TABLES[0][(hi >> 24) as usize];
    }
    for &b in chunks.remainder() {
        c = TABLES[0][usize::from((c as u8) ^ b)] ^ (c >> 8);
    }
    !c
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Vector chuẩn (RFC 3720 phụ lục B.4 và bộ kiểm của iSCSI/SCTP).
    #[test]
    fn standard_vectors() {
        assert_eq!(crc32c(b""), 0);
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(&[0u8; 32]), 0x8A91_36AA);
        assert_eq!(crc32c(&[0xFFu8; 32]), 0x62A8_AB43);
        let inc: Vec<u8> = (0..32).collect();
        assert_eq!(crc32c(&inc), 0x46DD_794E);
        let dec: Vec<u8> = (0..32).rev().collect();
        assert_eq!(crc32c(&dec), 0x113F_DB5C);
    }

    #[test]
    fn one_flipped_bit_changes_the_crc() {
        let base: Vec<u8> = (0..64).collect();
        let c = crc32c(&base);
        for i in 0..base.len() * 8 {
            let mut m = base.clone();
            m[i / 8] ^= 1 << (i % 8);
            assert_ne!(crc32c(&m), c, "bit {i}");
        }
    }

    /// Bản một byte một lần (định nghĩa gốc) làm chuẩn cho slicing-by-8.
    fn bytewise(data: &[u8]) -> u32 {
        let mut c = !0u32;
        for &b in data {
            c = TABLES[0][usize::from((c as u8) ^ b)] ^ (c >> 8);
        }
        !c
    }

    #[test]
    fn matches_bytewise_on_all_lengths_and_offsets() {
        let mut x = 0x1234_5678u32;
        let buf: Vec<u8> = (0..4096 + 16)
            .map(|_| {
                x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                (x >> 24) as u8
            })
            .collect();
        for off in 0..9 {
            for len in (0..80).chain([255, 256, 257, 1023, 4095, 4096]) {
                let d = &buf[off..off + len];
                assert_eq!(crc32c(d), bytewise(d), "off {off} len {len}");
            }
        }
    }
}
