//! Golden fixture của format page và meta (ADR-0013 D2, ADR-0018 E-1/E-2): khoá từng byte. Đổi format = tăng `PAGE_EPOCH`
//! và sửa bảng hex. Mỗi bảng là phần đầu (header + count + slot) và phần cuối (cell) của page 4096 B; giữa hai phần là số 0.
use vanta_btree::format::{
    Child, INLINE_MAX, MAX_VALUE, Meta, Node, OVF_CAP, PAGE, PAGE_EPOCH, Page, Val, decode_meta,
    decode_overflow, decode_page, encode_meta, encode_overflow, encode_page,
};

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// `(head_len, tail_len)` byte có nghĩa ở đầu/cuối page; phần giữa phải toàn 0.
fn check(name: &str, page: &[u8], head: usize, tail: usize, want_head: &str, want_tail: &str) {
    assert_eq!(page.len(), PAGE);
    assert!(
        page[head..PAGE - tail].iter().all(|&b| b == 0),
        "{name}: khoảng giữa phải toàn 0"
    );
    let (h, t) = (hex(&page[..head]), hex(&page[PAGE - tail..]));
    assert_eq!(
        (h.as_str(), t.as_str()),
        (want_head, want_tail),
        "{name}: format đổi? bảng mới:\n    head = {h}\n    tail = {t}"
    );
}

fn leaf() -> Page {
    Page {
        no: 5,
        wgen: 7,
        node: Node::Leaf(vec![
            (b"ab".to_vec(), Val::Inline(b"xyz".to_vec())),
            (b"b".to_vec(), Val::Inline(vec![])),
        ]),
    }
}

fn branch() -> Page {
    Page {
        no: 9,
        wgen: 11,
        node: Node::Branch {
            keys: vec![b"m".to_vec(), b"tt".to_vec()],
            kids: vec![
                Child { no: 2, wgen: 3 },
                Child { no: 4, wgen: 6 },
                Child { no: 8, wgen: 10 },
            ],
        },
    }
}

/// Leaf có một cell overflow (cờ bit 31 của `vlen`) và một cell inline sau nó.
fn leaf_overflow() -> Page {
    Page {
        no: 6,
        wgen: 8,
        node: Node::Leaf(vec![
            (
                b"k1".to_vec(),
                Val::Overflow {
                    len: 100_000,
                    head: Child { no: 13, wgen: 15 },
                },
            ),
            (b"k2".to_vec(), Val::Inline(b"v".to_vec())),
        ]),
    }
}

const NEXT: Child = Child { no: 21, wgen: 15 };

const META: Meta = Meta {
    root: 5,
    root_gen: 7,
    d: 0x0102_0304_0506_0708,
    seq: 9,
    page_count: 12,
};

#[test]
fn epoch_is_pinned() {
    assert_eq!(PAGE_EPOCH, 1);
}

/// `INLINE_MAX` bảo đảm ba cell tệ nhất (key 1024, value `INLINE_MAX`) vừa một leaf; `MAX_VALUE` vừa trong `u32` bỏ bit cờ.
#[test]
fn inline_max_keeps_three_worst_cells_in_a_leaf() {
    let cell = |v: Val| (vec![b'k'; 1024], v);
    let page = |es| Page {
        no: 3,
        wgen: 1,
        node: Node::Leaf(es),
    };
    let worst: Vec<_> = (0..3u8)
        .map(|i| {
            let (mut k, v) = cell(Val::Inline(vec![0; INLINE_MAX]));
            k[0] = i;
            (k, v)
        })
        .collect();
    let b = encode_page(&page(worst));
    assert!(decode_page(&b, true).is_ok());
    assert!(MAX_VALUE < 1 << 31 && MAX_VALUE.div_ceil(OVF_CAP) == 33);
}

#[test]
fn leaf_overflow_page_golden() {
    let p = leaf_overflow();
    let b = encode_page(&p);
    // header 27 + count 2 + 2 slot (4 B) = 33 B đầu; cell: (2+4+2+16) + (2+4+2+1) = 33 B cuối
    check("leaf-overflow", &b, 33, 33, LEAF_OVF_HEAD, LEAF_OVF_TAIL);
    assert_eq!(decode_page(&b, true).unwrap(), p);
}

#[test]
fn overflow_page_golden() {
    let b = encode_overflow(13, 15, NEXT, b"hello");
    // header 27 + next 16 + len 2 + 5 B data = 50 B
    check("overflow", &b, 50, 0, OVF_HEAD, "");
    let o = decode_overflow(&b, true).unwrap();
    assert_eq!(
        (o.no, o.wgen, o.next, o.data),
        (13, 15, NEXT, &b"hello"[..])
    );
    // Page overflow không phải page cây và ngược lại.
    assert!(decode_page(&b, true).is_err());
    assert!(decode_overflow(&encode_page(&leaf()), true).is_err());
    let full = encode_overflow(2, 3, Child { no: 0, wgen: 0 }, &[7; OVF_CAP]);
    assert_eq!(decode_overflow(&full, true).unwrap().data.len(), OVF_CAP);
}

#[test]
fn leaf_page_golden() {
    let p = leaf();
    let b = encode_page(&p);
    // header 27 + count 2 + 2 slot = 33 B đầu; cell: (2+4+2+3) + (2+4+1+0) = 18 B cuối
    check("leaf", &b, 33, 18, LEAF_HEAD, LEAF_TAIL);
    assert_eq!(decode_page(&b, true).unwrap(), p);
}

#[test]
fn branch_page_golden() {
    let p = branch();
    let b = encode_page(&p);
    // header 27 + count 2 + right 16 + 2 slot = 49 B đầu; cell: (2+1+16) + (2+2+16) = 39 B cuối
    check("branch", &b, 49, 39, BRANCH_HEAD, BRANCH_TAIL);
    assert_eq!(decode_page(&b, true).unwrap(), p);
}

#[test]
fn meta_page_golden() {
    let b = encode_meta(1, &META);
    // header 27 + 5 trường u64 = 67 B
    check("meta", &b, 67, 0, META_HEAD, "");
    assert_eq!(decode_meta(1, &b), Some(META));
    assert_eq!(decode_meta(0, &b), None, "slot sai");
}

#[test]
fn one_flipped_bit_fails_crc_and_every_truncation_is_an_error() {
    for b in [
        encode_page(&leaf()),
        encode_page(&branch()),
        encode_page(&leaf_overflow()),
        encode_overflow(13, 15, NEXT, b"hello"),
    ] {
        for bit in [0usize, 8, 40, 200, 4095 * 8, 17 * 8 + 3] {
            let mut x = b.to_vec();
            x[bit / 8] ^= 1 << (bit % 8);
            assert!(decode_page(&x, true).is_err(), "bit {bit}");
            assert!(decode_overflow(&x, true).is_err(), "bit {bit}");
        }
        for cut in [0, 1, 26, 27, 100, 4095] {
            assert!(decode_page(&b[..cut], true).is_err(), "cut {cut}");
            assert!(decode_overflow(&b[..cut], true).is_err(), "cut {cut}");
        }
    }
}

/// Decode là hàm toàn phần: page hợp lệ mà body bị phá (crc tính lại cho khớp) cho `Err` hoặc `Ok`, không panic.
#[test]
fn decode_never_panics_on_mangled_bodies() {
    let mut seed = 0x9E37_79B9_7F4A_7C15u64;
    for n in 0..40_000 {
        // Nửa đầu phá leaf (cell inline và overflow), nửa sau phá page overflow.
        let mut x = match n % 4 {
            0 => encode_page(&leaf()),
            1 => encode_page(&leaf_overflow()),
            _ => encode_overflow(13, 15, NEXT, b"hello"),
        }
        .to_vec();
        for _ in 0..4 {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let i = 27 + (seed >> 33) as usize % (PAGE - 27);
            x[i] = (seed >> 20) as u8;
        }
        let _ = decode_page(&x, false);
        let _ = decode_overflow(&x, false);
    }
}

const LEAF_HEAD: &str = "505654420301000500000000000000070000000000000025681cdd0200f50fee0f";
const LEAF_TAIL: &str = "01000000000062020003000000616278797a";
const BRANCH_HEAD: &str = "5056544202010009000000000000000b00000000000000f23f2137020008000000000000000a00000000000000ed0fd90f";
const BRANCH_TAIL: &str =
    "020074740400000000000000060000000000000001006d02000000000000000300000000000000";
const LEAF_OVF_HEAD: &str = "5056544203010006000000000000000800000000000000e395e6130200e80fdf0f";
const LEAF_OVF_TAIL: &str = "0200010000006b32760200a08601806b310d000000000000000f00000000000000";
const OVF_HEAD: &str = "505654420401000d000000000000000f00000000000000a8c5e80d15000000000000000f00000000000000050068656c6c6f";
const META_HEAD: &str = "5056544201010001000000000000000900000000000000beab43a005000000000000000700000000000000080706050403020109000000000000000c00000000000000";
