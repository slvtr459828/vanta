//! CRC-32C (Castagnoli), thuần Rust, vô hướng: bảng tra 256 mục, mỗi lần một byte. Không intrinsic, không nhánh theo
//! kiến trúc (ADR-0013 A3), nên cùng kết quả ở mọi máy. Chậm hơn bản SSE4.2/ARMv8 nhiều lần: trade-off đã chấp nhận ở
//! M1, đo ở phase 03a. Tham số: đa thức phản chiếu `0x82F63B78`, init và xorout `0xFFFF_FFFF` (vector chuẩn:
//! `crc32c(b"123456789") == 0xE306_9283`).

const POLY: u32 = 0x82F6_3B78;

const TABLE: [u32; 256] = {
    let mut t = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        // `i < 256` nên ép kiểu không mất bit.
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 == 1 { (c >> 1) ^ POLY } else { c >> 1 };
            k += 1;
        }
        t[i] = c;
        i += 1;
    }
    t
};

pub fn crc32c(data: &[u8]) -> u32 {
    let mut c = !0u32;
    for &b in data {
        c = TABLE[usize::from((c as u8) ^ b)] ^ (c >> 8);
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
}
