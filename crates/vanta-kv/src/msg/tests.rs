use super::*;
use crate::rpc::{decode_message, encode_message};
use vanta_io::frame::decode_frame;

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex"))
        .collect()
}

fn set(k: &str, v: &str) -> Mutation {
    Mutation::Set(k.into(), v.into())
}
fn range(a: &str, b: &str) -> KeyRange {
    KeyRange::new(a, b)
}

/// Ghi nhận lệch (không panic giữa chừng) để một lần chạy in đủ hex mới của mọi dòng.
fn pin<M: Message + PartialEq + std::fmt::Debug>(
    bad: &mut Vec<String>,
    name: &str,
    m: M,
    want: &str,
) {
    let got = hex(&encode_message(&m, 0x0102_0304_0506_0708));
    if got != want {
        bad.push(format!("{name} => {got}"));
        return;
    }
    let bytes = unhex(want);
    let f = decode_frame(&bytes).expect("decode golden frame");
    assert_eq!(decode_message::<M>(&f), Ok(m), "{name}: roundtrip");
}

/// Golden fixture của MỌI message: hex frame đầy đủ (len, crc32c, epoch, kind, corr_id, payload). Test đỏ in hex
/// mới; chép vào bảng CÓ CHỦ Ý và tăng `FORMAT_EPOCH` (không có công cụ `--update`).
#[test]
fn golden_fixture_pins_every_byte() {
    let mut bad = Vec::new();
    let b = &mut bad;
    pin(
        b,
        "seq-req",
        SeqReq { req_id: 7 },
        "1800000012da32ba0300010008070605040302010700000000000000",
    );
    pin(
        b,
        "seq-resp",
        SeqResp { prev: 5, v: 9 },
        "200000001bdd965a03000200080706050403020105000000000000000900000000000000",
    );
    let slices = vec![
        vec![set("a", "1"), Mutation::ClearRange(range("b", "d"))],
        vec![],
    ];
    pin(
        b,
        "log-append",
        LogReq::Append {
            generation: 2,
            prev: 5,
            v: 9,
            kcv: 4,
            slices: slices.clone(),
        },
        "52000000cde734af03000a000807060504030201020000000000000005000000000000000900000000000000040000000000000002000000020000000001000000610100000031010100000062010000006400000000",
    );
    pin(
        b,
        "log-pull",
        LogReq::Pull {
            generation: 2,
            from: 3,
            max_bytes: 4096,
        },
        "24000000dcb7cc3d03000b0008070605040302010200000000000000030000000000000000100000",
    );
    pin(
        b,
        "log-lock",
        LogReq::Lock {
            generation: 3,
            of_gen: 2,
        },
        "20000000891ea49203003200080706050403020103000000000000000200000000000000",
    );
    pin(
        b,
        "log-fetch",
        LogReq::Fetch {
            of_gen: 2,
            from: 3,
            to: 9,
        },
        "280000000006a593030033000807060504030201020000000000000003000000000000000900000000000000",
    );
    pin(
        b,
        "log-init-segment",
        LogReq::InitSegment {
            generation: 3,
            prev_gen: 2,
            prefix_rv: 9,
        },
        "28000000b60cc5a6030034000807060504030201030000000000000002000000000000000900000000000000",
    );
    pin(
        b,
        "log-retire",
        LogReq::Retire { generation: 3 },
        "18000000f241d7b80300350008070605040302010300000000000000",
    );
    pin(
        b,
        "log-copy",
        LogReq::Copy {
            generation: 3,
            from: 5,
            chunk: vec![(9, slices.clone()), (10, vec![])],
            last: true,
        },
        "5b00000040e0ccd40300360008070605040302010300000000000000050000000000000001020000000900000000000000020000000200000000010000006101000000310101000000620100000064000000000a0000000000000000000000",
    );
    pin(
        b,
        "log-ack",
        LogResp::Ack {
            generation: 2,
            v: 9,
        },
        "20000000a85f150a03000c00080706050403020102000000000000000900000000000000",
    );
    pin(
        b,
        "log-gap",
        LogResp::Gap { end: 4 },
        "180000008f449a2703000d0008070605040302010400000000000000",
    );
    pin(
        b,
        "log-conflict",
        LogResp::Conflict,
        "10000000a966d42403000e000807060504030201",
    );
    pin(
        b,
        "log-batches",
        LogResp::Batches {
            generation: 2,
            last_version: 9,
            batches: vec![(9, slices.clone()), (10, vec![])],
        },
        "5a0000006e2ea4e203000f00080706050403020102000000000000000900000000000000020000000900000000000000020000000200000000010000006101000000310101000000620100000064000000000a0000000000000000000000",
    );
    pin(
        b,
        "log-locked",
        LogResp::Locked { locked_gen: 4 },
        "18000000a0405c5c0300370008070605040302010400000000000000",
    );
    pin(
        b,
        "log-wrong-generation",
        LogResp::WrongGen { generation: 5 },
        "180000000e2237420300380008070605040302010500000000000000",
    );
    pin(
        b,
        "log-locked-ok",
        LogResp::LockedOk {
            end: 9,
            suspicious: true,
        },
        "190000001424abd3030039000807060504030201090000000000000001",
    );
    pin(
        b,
        "log-not-yet",
        LogResp::NotYet,
        "10000000fb1f8b9403003a000807060504030201",
    );
    pin(
        b,
        "log-ok",
        LogResp::Ok,
        "100000005e64dd5f03003b000807060504030201",
    );
    pin(
        b,
        "log-ok-end",
        LogResp::OkEnd { end: 9 },
        "1800000015acb51c03003c0008070605040302010900000000000000",
    );
    pin(
        b,
        "st-get",
        StReq::Get {
            key: b"k".to_vec(),
            rv: 8,
        },
        "1d000000f41072a5030014000807060504030201010000006b0800000000000000",
    );
    pin(
        b,
        "st-get-range",
        StReq::GetRange {
            range: range("a", "z"),
            rv: 8,
            limit: 3,
        },
        "26000000f52eb8320300150008070605040302010100000061010000007a080000000000000003000000",
    );
    pin(
        b,
        "st-value-none",
        StResp::Value(None),
        "11000000f8310e7903001600080706050403020100",
    );
    pin(
        b,
        "st-value-some",
        StResp::Value(Some(b"v".to_vec())),
        "1600000016e97ff6030016000807060504030201010100000076",
    );
    pin(
        b,
        "st-range",
        StResp::Range(vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), vec![]),
        ]),
        "27000000f05aa5ff0300170008070605040302010200000001000000610100000031010000006200000000",
    );
    pin(
        b,
        "st-future",
        StResp::FutureVersion,
        "1000000089444c19030018000807060504030201",
    );
    pin(
        b,
        "st-too-old",
        StResp::TooOld,
        "1000000032c50c8a03001a000807060504030201",
    );
    pin(
        b,
        "px-grv",
        PxReq::Grv,
        "10000000b5b061a903001e000807060504030201",
    );
    pin(
        b,
        "px-commit",
        PxReq::Commit {
            rv: 8,
            reads: vec![range("a", "c")],
            writes: vec![set("a", "1"), Mutation::ClearRange(range("b", "d"))],
            wranges: vec![range("x", "y")],
        },
        "4e000000a5f77c2303001f0008070605040302010800000000000000010000000100000061010000006302000000000100000061010000003101010000006201000000640100000001000000780100000079",
    );
    pin(
        b,
        "px-grv-ok",
        PxResp::Grv(8),
        "1800000076eaf5e50300200008070605040302010800000000000000",
    );
    pin(
        b,
        "px-committed",
        PxResp::Committed { cv: 9, idx: 2 },
        "1c00000074b18dde030021000807060504030201090000000000000002000000",
    );
    pin(
        b,
        "px-conflict",
        PxResp::Conflict,
        "10000000e922e45f030022000807060504030201",
    );
    pin(
        b,
        "px-too-old",
        PxResp::TooOld,
        "100000004c59b294030023000807060504030201",
    );
    pin(
        b,
        "px-open",
        PxReq::Open,
        "100000006e57897c030026000807060504030201",
    );
    pin(
        b,
        "px-opened",
        PxResp::Opened,
        "10000000cb2cdfb7030027000807060504030201",
    );
    pin(
        b,
        "worker-recruit",
        WorkerReq::Recruit {
            role: Role::Log,
            generation: 5,
            arg: 9,
            addrs: vec![(vanta_rt::MachineId(3), 10_042)],
        },
        "2b0000003caa49a7030050000807060504030201030500000000000000090000000000000001000000030000003a27",
    );
    pin(
        b,
        "worker-recruited",
        WorkerResp::Recruited {
            addr: (vanta_rt::MachineId(3), 10_042),
        },
        "1600000098f0d7c1030051000807060504030201030000003a27",
    );
    pin(
        b,
        "ctl-hb",
        CtlReq::Hb {
            generation: 5,
            step: 4,
            progress: 9,
        },
        "21000000d94e0b8103005a0008070605040302010500000000000000040900000000000000",
    );
    pin(
        b,
        "ctl-hb-ack",
        CtlResp::HbAck { generation: 5 },
        "180000003106346f03005b0008070605040302010500000000000000",
    );
    pin(
        b,
        "ctl-log-stuck",
        CtlReq::LogStuck {
            generation: 5,
            log: (vanta_rt::MachineId(3), 10_042),
        },
        "1e0000006ff3695103005c0008070605040302010500000000000000030000003a27",
    );
    pin(
        b,
        "ctl-ok",
        CtlResp::Ok,
        "1000000039ff78cc03005d000807060504030201",
    );
    pin(
        b,
        "ctl-wrong-gen",
        CtlResp::WrongGen { generation: 6 },
        "1800000067a573990300380008070605040302010600000000000000",
    );
    pin(
        b,
        "rs-resolve",
        RsReq::Resolve {
            prev: 5,
            v: 9,
            txns: vec![
                ConflictTxn {
                    rv: 4,
                    reads: vec![range("a", "c")],
                    writes: vec![range("x", "y")],
                },
                ConflictTxn {
                    rv: 6,
                    reads: vec![],
                    writes: vec![],
                },
            ],
        },
        "580000000b57ad55030028000807060504030201050000000000000009000000000000000200000004000000000000000100000001000000610100000063010000000100000078010000007906000000000000000000000000000000",
    );
    pin(
        b,
        "rs-resolved",
        RsResp::Resolved(vec![
            Decision::Accepted,
            Decision::Conflict,
            Decision::TooOld,
        ]),
        "170000004bf03d2003002900080706050403020103000000000102",
    );
    pin(
        b,
        "rs-rejected",
        RsResp::Rejected,
        "10000000e7c93e1903002a000807060504030201",
    );
    pin(
        b,
        "coord-read",
        CoordReq::Read { g: 7 },
        "1800000010c559420300460008070605040302010700000000000000",
    );
    pin(
        b,
        "coord-write",
        CoordReq::Write {
            g: 7,
            value: b"v".to_vec(),
        },
        "1d00000006914f7d03004700080706050403020107000000000000000100000076",
    );
    pin(
        b,
        "coord-peek",
        CoordReq::Peek,
        "100000000727f6a9030048000807060504030201",
    );
    pin(
        b,
        "coord-value",
        CoordResp::Value {
            value_gen: 5,
            value: b"xy".to_vec(),
        },
        "1e000000472a55460300490008070605040302010500000000000000020000007879",
    );
    pin(
        b,
        "coord-value-empty",
        CoordResp::Value {
            value_gen: 0,
            value: vec![],
        },
        "1c0000002a715dd4030049000807060504030201000000000000000000000000",
    );
    pin(
        b,
        "coord-ok",
        CoordResp::Ok,
        "10000000bca6b63a03004a000807060504030201",
    );
    pin(
        b,
        "coord-rejected",
        CoordResp::Rejected { promised_gen: 9 },
        "1800000036a282fa03004b0008070605040302010900000000000000",
    );
    pin(
        b,
        "coord-corrupt",
        CoordResp::Corrupt,
        "1000000080529b8a03004c000807060504030201",
    );
    assert!(
        bad.is_empty(),
        "golden đổi/chưa có: nếu cố ý, tăng FORMAT_EPOCH và chép vào bảng:\n{}",
        bad.join("\n")
    );
}

/// Mọi tiền tố cắt cụt của payload hợp lệ cho `Err`, không panic, và danh sách khai báo dối không cấp phát lớn.
#[test]
fn truncation_and_lying_lengths_are_errors() {
    let big = PxReq::Commit {
        rv: 1,
        reads: vec![range("a", "b")],
        writes: vec![set("k", "v"), Mutation::ClearRange(range("a", "c"))],
        wranges: vec![],
    };
    let mut w = Writer::new();
    big.encode(&mut w);
    let b = w.finish();
    for cut in 0..b.len() {
        assert!(
            PxReq::decode(31, &mut Reader::new(&b[..cut])).is_err(),
            "cut {cut}"
        );
    }
    let rs = RsReq::Resolve {
        prev: 1,
        v: 2,
        txns: vec![ConflictTxn {
            rv: 1,
            reads: vec![range("a", "b")],
            writes: vec![range("c", "d")],
        }],
    };
    let mut w = Writer::new();
    rs.encode(&mut w);
    let b = w.finish();
    for cut in 0..b.len() {
        assert!(
            RsReq::decode(40, &mut Reader::new(&b[..cut])).is_err(),
            "rs cut {cut}"
        );
    }
    assert_eq!(
        RsResp::decode(41, &mut Reader::new(&[1, 0, 0, 0, 3])),
        Err(DecodeError::BadTag(3))
    );
    // `n = u32::MAX` phần tử nhưng không có byte nào theo sau.
    let lie = [0xFF, 0xFF, 0xFF, 0xFF];
    assert_eq!(
        LogResp::decode(15, &mut Reader::new(&[&[0u8; 8][..], &lie].concat())),
        Err(DecodeError::Truncated)
    );
    assert_eq!(
        get_slices(&mut Reader::new(&lie)),
        Err(DecodeError::Truncated)
    );
    assert_eq!(
        get_mutation(&mut Reader::new(&[9])),
        Err(DecodeError::BadTag(9))
    );
    assert_eq!(
        StResp::decode(22, &mut Reader::new(&[2])),
        Err(DecodeError::BadTag(2))
    );
}

#[test]
fn coord_value_over_max_is_rejected() {
    let mut w = Writer::new();
    CoordReq::Write {
        g: 1,
        value: vec![0; crate::coord::MAX_VALUE + 1],
    }
    .encode(&mut w);
    let b = w.finish();
    assert!(CoordReq::decode(71, &mut Reader::new(&b)).is_err());
}

#[test]
fn foreign_kind_is_rejected() {
    assert_eq!(
        SeqReq::decode(2, &mut Reader::new(&[0; 8])),
        Err(DecodeError::BadKind(2))
    );
    assert_eq!(
        PxResp::decode(31, &mut Reader::new(&[])),
        Err(DecodeError::BadKind(31))
    );
}
