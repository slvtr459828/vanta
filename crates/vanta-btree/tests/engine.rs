//! Engine dưới sim (không workload): roundtrip nhiều tầng, restart, `get` chen giữa mọi `await` của `commit`, lùi meta.
//! Ở build thường mỗi test tự bỏ qua (crate lõi không được chứa `cfg(vanta_sim)`).
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::Future;
use std::rc::Rc;

use vanta_btree::{Engine, KeyRange, OK, ZOMBIE_MAX};
use vanta_rt::sim::{self, AzId, FaultConfig, create_machine, spawn_process_on};
use vanta_rt::sync::oneshot;
use vanta_rt::{
    Config, Duration, IoBuf, ProcessId, Runtime, SIM_BACKEND, Stream, disk, now, restart, sleep,
    spawn, spawn_in, with_rng,
};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;
type E = Engine<OK>;

fn run<T: 'static>(seed: u64, f: impl Future<Output = T> + 'static) -> T {
    Runtime::new(seed, Config::default())
        .run(f)
        .expect("no liveness violation")
        .value
}

async fn on<T: 'static>(pid: ProcessId, f: impl Future<Output = T> + 'static) -> T {
    let (tx, rx) = oneshot::channel();
    spawn_in(pid, async move {
        let _ = tx.send(f.await);
    })
    .expect("alive");
    rx.await.expect("task finished")
}

fn below(n: u64) -> u64 {
    with_rng(Stream::App, |r| r.below(n))
}

/// Khoá dài (~300 B) để cây nhanh có ba tầng, giá trị 50..250 B.
fn key(i: u64) -> Vec<u8> {
    let mut k = format!("{i:08}").into_bytes();
    k.resize(280 + (i % 40) as usize, b'k');
    k
}

fn batch(span: u64, n: u64, tag: u8) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    let mut m = BTreeMap::new();
    for _ in 0..n {
        let len = 50 + usize::try_from(below(200)).unwrap();
        m.insert(key(below(span)), vec![tag; len]);
    }
    m.into_iter().map(|(k, v)| (k, Some(v))).collect()
}

fn apply(model: &mut Model, b: &[(Vec<u8>, Option<Vec<u8>>)]) {
    for (k, v) in b {
        model.insert(k.clone(), v.clone().unwrap());
    }
}

async fn check_all(e: &E, model: &Model, span: u64) {
    for i in 0..span {
        let k = key(i);
        assert_eq!(e.get(&k).await.unwrap().as_ref(), model.get(&k), "key {i}");
    }
}

fn machine() -> ProcessId {
    let m = create_machine(AzId(0)).unwrap();
    spawn_process_on(m).unwrap()
}

/// Độ sâu cây đọc thô từ file (root -> leaf), qua `format`.
async fn depth(path: &str) -> usize {
    use vanta_btree::format::{Node, PAGE, decode_meta, decode_page};
    let f = disk::open(path, false).unwrap();
    let mut metas = Vec::new();
    for s in 0..2u64 {
        let (r, b) = f.read_at(IoBuf::zeroed(PAGE), s * PAGE as u64).await;
        r.unwrap();
        metas.extend(decode_meta(s, &b));
    }
    let m = metas.into_iter().max_by_key(|m| m.seq).expect("meta");
    let (mut no, mut d) = (m.root, 1);
    loop {
        let (r, b) = f.read_at(IoBuf::zeroed(PAGE), no * PAGE as u64).await;
        r.unwrap();
        match decode_page(&b, true).unwrap().node {
            Node::Leaf(_) => return d,
            Node::Branch { kids, .. } => (no, d) = (kids[0].no, d + 1),
        }
    }
}

#[test]
fn multilevel_roundtrip_and_restart() {
    if !SIM_BACKEND {
        return;
    }
    for seed in 0..6 {
        run(seed, async move {
            let p = machine();
            let mut model = Model::new();
            for round in 0..4u64 {
                let m = std::mem::take(&mut model);
                model = on(p, async move {
                    let mut model = m;
                    let e = E::open("eng-t").await.unwrap();
                    assert_eq!(e.durable_point(), round * 100, "D lùi sau open");
                    check_all(&e, &model, 300).await;
                    for c in 1..=8u64 {
                        let b = batch(300, 60, u8::try_from(round * 8 + c).unwrap());
                        e.commit(&b, round * 100 + c).await.unwrap();
                        apply(&mut model, &b);
                    }
                    check_all(&e, &model, 300).await;
                    // commit cuối đặt D = (round + 1) * 100: D mà lần open sau phải thấy
                    e.commit(&[], (round + 1) * 100).await.unwrap();
                    assert!(depth("eng-t").await >= 3, "cây chưa đủ sâu");
                    model
                })
                .await;
                // crash process rồi restart: đĩa còn nguyên, write mồ côi còn bay (quiesce của `open` lo)
                sim::crash_process(p).unwrap();
                restart(p).unwrap();
            }
        });
    }
}

/// `get` chạy liên tục chen giữa mọi `await` của `commit`: mỗi `get` thấy đúng state tại `D` mà engine đang phục vụ.
#[test]
fn get_interleaves_with_every_await_of_commit() {
    if !SIM_BACKEND {
        return;
    }
    for seed in 0..40 {
        run(seed, async move {
            let p = machine();
            on(p, async move {
                sim::set_faults(FaultConfig {
                    enabled: true,
                    tail_ppm: 150_000,
                    ..FaultConfig::none()
                })
                .unwrap();
                let e = Rc::new(E::open("eng-t").await.unwrap());
                let states: Rc<RefCell<BTreeMap<u64, Rc<Model>>>> = Rc::default();
                states.borrow_mut().insert(0, Rc::new(Model::new()));
                let stop = Rc::new(Cell::new(false));
                let reads = Rc::new(Cell::new(0u32));
                for _ in 0..4 {
                    let (e, states, stop, reads) = (
                        Rc::clone(&e),
                        Rc::clone(&states),
                        Rc::clone(&stop),
                        Rc::clone(&reads),
                    );
                    spawn(async move {
                        while !stop.get() {
                            let k = key(below(120));
                            let d = e.durable_point();
                            let got = e.get(&k).await.unwrap();
                            let want = states.borrow().get(&d).cloned().expect("state của D");
                            assert_eq!(got.as_ref(), want.get(&k), "get ở D={d}");
                            reads.set(reads.get() + 1);
                            sleep(Duration::from_micros(below(60))).await;
                        }
                    })
                    .unwrap();
                }
                let mut model = Model::new();
                for c in 1..=30u64 {
                    let b = batch(120, 25, u8::try_from(c).unwrap());
                    let mut next = model.clone();
                    apply(&mut next, &b);
                    states.borrow_mut().insert(c, Rc::new(next.clone()));
                    e.commit(&b, c).await.unwrap();
                    model = next;
                }
                stop.set(true);
                assert!(reads.get() > 50, "ít đọc chồng: {}", reads.get());
            })
            .await;
        });
    }
}

/// Slot meta mới nhất bị phá: `open` lùi về slot cũ (E-5), `D` lùi, state khớp commit cũ.
#[test]
fn open_falls_back_to_older_meta_when_newest_slot_is_damaged() {
    if !SIM_BACKEND {
        return;
    }
    run(1, async move {
        let p = machine();
        let mut model = Model::new();
        let mut prev = Model::new();
        let m = on(p, async move {
            let e = E::open("eng-t").await.unwrap();
            for c in 1..=3u64 {
                let b = batch(200, 40, u8::try_from(c).unwrap());
                e.commit(&b, c * 7).await.unwrap();
                prev = model.clone();
                apply(&mut model, &b);
            }
            (prev, model)
        })
        .await;
        sim::crash_process(p).unwrap();
        restart(p).unwrap();
        let (prev, model) = m;
        // Phá slot của commit cuối: đọc 2 meta thô, ghi rác lên slot có seq lớn hơn.
        on(p, async move {
            let f = disk::open("eng-t", false).unwrap();
            let mut seqs = Vec::new();
            for s in 0..2u64 {
                let (r, b) = f.read_at(IoBuf::zeroed(4096), s * 4096).await;
                r.unwrap();
                seqs.push(vanta_btree::format::decode_meta(s, &b).map(|m| m.seq));
            }
            let newest = if seqs[0] > seqs[1] { 0 } else { 1 };
            f.write_at(IoBuf::from_slice(&[0xAB; 4096]), newest * 4096)
                .await
                .0
                .unwrap();
            f.sync().await.unwrap();
            let e = E::open("eng-t").await.unwrap();
            assert_eq!(e.durable_point(), 14, "lùi về D của commit trước");
            check_all(&e, &prev, 200).await;
            let _ = model;
            // commit tiếp được và bền qua restart
            e.commit(&batch(200, 10, 99), 50).await.unwrap();
        })
        .await;
    });
}

/// `ZOMBIE_MAX` phủ mọi cấu hình swarm: write chậm nhất ở đuôi 128x cộng `zombie_delay_max` lớn nhất, và `sync` chậm nhất ở
/// đuôi 128x (sync lỗi muộn `discard` write mà incarnation mới đã đọc thấy).
#[test]
fn zombie_max_covers_the_sim_fault_config() {
    use vanta_rt::{DISK_SYNC_LAT, DISK_WRITE_LAT, TAIL_MAX_FACTOR};
    let worst_write = (DISK_WRITE_LAT.0.as_nanos() + DISK_WRITE_LAT.1.as_nanos()) * TAIL_MAX_FACTOR;
    let worst_sync = (DISK_SYNC_LAT.0.as_nanos() + DISK_SYNC_LAT.1.as_nanos()) * TAIL_MAX_FACTOR;
    let mut max_delay = 0;
    for seed in 0..100_000 {
        let f = vanta_sim::swarm::swarm(seed, Duration::from_millis(250));
        max_delay = max_delay.max(f.zombie_delay_max.as_nanos());
    }
    assert!(max_delay > 0, "swarm không bao giờ bật zombie?");
    assert!(
        ZOMBIE_MAX.as_nanos() >= max_delay + worst_write,
        "ZOMBIE_MAX {} < zombie_delay_max {max_delay} + trễ đuôi write {worst_write}",
        ZOMBIE_MAX.as_nanos(),
    );
    assert!(
        ZOMBIE_MAX.as_nanos() >= worst_sync,
        "ZOMBIE_MAX {} < trễ đuôi sync {worst_sync}",
        ZOMBIE_MAX.as_nanos(),
    );
}

/// Commit chết giữa chừng để lại page `wgen` lớn hơn mọi `seq` của meta, kể cả ngoài `page_count`: sau `open`, `seq` của commit
/// kế phải vượt nó (không thì lost write ở page đó để lại page cũ cùng `write_gen` lọt qua kiểm E-3). Page hỏng crc bỏ qua.
#[test]
fn open_floors_seq_above_every_wgen_left_on_disk() {
    use vanta_btree::format::{Node, PAGE, Page, decode_meta, encode_page};
    if !SIM_BACKEND {
        return;
    }
    const STRAY: u64 = 1000;
    run(3, async move {
        let p = machine();
        on(p, async move {
            let e = E::open("eng-t").await.unwrap();
            e.commit(&batch(100, 20, 1), 1).await.unwrap(); // meta.seq = 1
        })
        .await;
        sim::crash_process(p).unwrap();
        restart(p).unwrap();
        on(p, async move {
            // Page mồ côi: một ngoài `page_count` (nối dài file) với wgen = STRAY; một ngay sau đó hỏng crc (không được tính).
            let f = disk::open("eng-t", false).unwrap();
            let stray = Page {
                no: 40,
                wgen: STRAY,
                node: Node::Leaf(Vec::new()),
            };
            f.write_at(encode_page(&stray), 40 * PAGE as u64)
                .await
                .0
                .unwrap();
            let mut junk = encode_page(&Page {
                wgen: 5_000_000,
                no: 41,
                ..stray.clone()
            });
            junk[100] ^= 1;
            f.write_at(junk, 41 * PAGE as u64).await.0.unwrap();
            f.sync().await.unwrap();
            let e = E::open("eng-t").await.unwrap();
            assert_eq!(e.durable_point(), 1);
            e.commit(&batch(100, 20, 2), 2).await.unwrap();
            let mut seq = 0;
            for s in 0..2u64 {
                let (r, b) = f.read_at(IoBuf::zeroed(PAGE), s * PAGE as u64).await;
                r.unwrap();
                seq = seq.max(decode_meta(s, &b).map_or(0, |m| m.seq));
            }
            assert!(seq > STRAY, "seq {seq} không vượt wgen mồ côi {STRAY}");
            assert!(seq < 5_000_000, "page hỏng crc không được tính vào sàn");
        })
        .await;
    });
}

/// Giá trị bất kỳ: ~1/4 lớn (overflow, tới `MAX_VALUE`), phần còn lại inline.
fn any_value(tag: u8) -> Vec<u8> {
    let len = match below(8) {
        0 => 321 + usize::try_from(below(9000)).unwrap(),
        1 => 100_000 + usize::try_from(below(31_072)).unwrap(),
        _ => usize::try_from(below(300)).unwrap(),
    };
    (0..len).map(|i| (i as u8) ^ tag).collect()
}

fn model_range(m: &Model, b: &[u8], e: &[u8], limit: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
    if b >= e {
        return Vec::new();
    }
    m.range(b.to_vec()..e.to_vec())
        .take(limit)
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

/// Xoá (kể cả cả khoảng), value overflow, `range` có `limit`: so với `BTreeMap` sau mỗi commit và sau restart; chuỗi overflow
/// của value bị đè/xoá được nhả (file không phình mãi).
#[test]
fn delete_range_overflow_match_the_model() {
    if !SIM_BACKEND {
        return;
    }
    for seed in 0..4 {
        run(seed, async move {
            let p = machine();
            let (model, peak) = on(p, async move {
                let e = E::open("eng-t").await.unwrap();
                let mut model = Model::new();
                let mut peak = 0;
                for c in 1..=60u64 {
                    let mut b: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
                    for _ in 0..1 + below(20) {
                        let k = key(below(150));
                        b.insert(k, (below(4) != 0).then(|| any_value(c as u8)));
                    }
                    if below(5) == 0 {
                        // xoá cả khoảng
                        let (lo, hi) = (below(150), below(150));
                        for (k, _) in model.range(key(lo.min(hi))..key(lo.max(hi))) {
                            b.insert(k.clone(), None);
                        }
                    }
                    let batch: Vec<_> = b.into_iter().collect();
                    for (k, v) in &batch {
                        match v {
                            Some(v) => model.insert(k.clone(), v.clone()),
                            None => model.remove(k),
                        };
                    }
                    e.commit(&batch, c).await.unwrap();
                    check_all(&e, &model, 150).await;
                    for _ in 0..4 {
                        let (i, j) = (below(150), below(150));
                        let (b, en) = (key(i), key(j));
                        let limit = [1usize, 3, 10, usize::MAX][below(4) as usize];
                        let got = e.range(&KeyRange::new(b.clone(), en.clone()), limit).await;
                        assert_eq!(got.unwrap(), model_range(&model, &b, &en, limit));
                    }
                    peak = peak.max(live_and_file_pages("eng-t").await.0);
                }
                (model, peak)
            })
            .await;
            sim::crash_process(p).unwrap();
            restart(p).unwrap();
            on(p, async move {
                let e = E::open("eng-t").await.unwrap();
                check_all(&e, &model, 150).await;
                let all = e
                    .range(&KeyRange::new(vec![], vec![0xff; 2]), usize::MAX)
                    .await;
                assert_eq!(
                    all.unwrap(),
                    model_range(&model, &[], &[0xff; 2], usize::MAX)
                );
                // xoá hết: cây về một leaf rỗng, rồi dùng lại được
                let del: Vec<_> = model.keys().map(|k| (k.clone(), None)).collect();
                e.commit(&del, 99).await.unwrap();
                assert!(
                    e.range(&KeyRange::new(vec![], vec![0xff; 2]), 10)
                        .await
                        .unwrap()
                        .is_empty()
                );
                e.commit(&[(key(1), Some(vec![1; 200_000 / 2]))], 100)
                    .await
                    .unwrap();
                assert_eq!(e.get(&key(1)).await.unwrap().unwrap().len(), 100_000);
                let (_, file) = live_and_file_pages("eng-t").await;
                // File không co, nên số page của nó là đỉnh số page sống (`peak`, đo sau mỗi commit) cộng phần đang ở limbo
                // (page do vài commit cuối nhả, chưa tái dùng được vì còn vé đọc/cửa sổ bền) và 2 page meta. Bản đúng đo
                // được file <= peak + 12% (seed 0..4); bản không nhả chuỗi overflow >= 3.8 x peak. Mốc +25% nằm giữa, rộng
                // gấp đôi phía đúng mà vẫn bắt được rò.
                assert!(
                    file <= peak + peak / 4 + 2,
                    "file {file} page, đỉnh sống {peak}: chuỗi overflow không được nhả?"
                );
            })
            .await;
        });
    }
}

/// Page sống (cây + chuỗi overflow) và số page của file, đọc thô từ file: đầu vào của phép đo `open`.
async fn live_and_file_pages(path: &str) -> (u64, u64) {
    use vanta_btree::format::{
        Child, Node, OVF_CAP, PAGE, Val, decode_meta, decode_overflow, decode_page,
    };
    let f = disk::open(path, false).unwrap();
    let mut best = None;
    for s in 0..2u64 {
        let (r, b) = f.read_at(IoBuf::zeroed(PAGE), s * PAGE as u64).await;
        r.unwrap();
        best = best.max(decode_meta(s, &b).map(|m| (m.seq, m.root, m.root_gen)));
    }
    let (_, root, root_gen) = best.expect("meta");
    let (mut live, mut stack) = (
        0,
        vec![Child {
            no: root,
            wgen: root_gen,
        }],
    );
    while let Some(c) = stack.pop() {
        live += 1;
        let (r, b) = f.read_at(IoBuf::zeroed(PAGE), c.no * PAGE as u64).await;
        r.unwrap();
        match decode_page(&b, true).unwrap().node {
            Node::Branch { kids, .. } => stack.extend(kids),
            Node::Leaf(es) => {
                for (_, v) in es {
                    if let Val::Overflow { len, head } = v {
                        let mut cur = head;
                        for _ in 0..(len as usize).div_ceil(OVF_CAP) {
                            live += 1;
                            let (r, b) = f.read_at(IoBuf::zeroed(PAGE), cur.no * PAGE as u64).await;
                            r.unwrap();
                            cur = decode_overflow(&b, true).unwrap().next;
                        }
                    }
                }
            }
        }
    }
    (live, f.len().unwrap() / PAGE as u64)
}

/// Phép đo của phase 03 (ADR-0018, trade-off "đi cây lúc `open`"): thời gian sim của `open` (trừ quiesce) theo số page sống. Mỗi
/// page sống được đọc một lần (đi cây) và header của mọi page trong file được đọc một lần (sàn `seq`), nên số page đọc ~
/// `live + file_pages`. Chạy với `--nocapture` để thấy bảng; đây là số đưa vào `docs/bug-catalog.md`.
#[test]
fn open_time_grows_linearly_with_live_pages() {
    if !SIM_BACKEND {
        return;
    }
    let mut rows = Vec::new();
    for (name, keys, big) in [
        ("nhỏ", 30u64, 0u64),
        ("vừa", 600, 0),
        ("lớn", 6000, 0),
        ("overflow", 200, 20),
    ] {
        let t = run(7, async move {
            let p = machine();
            on(p, async move {
                let e = E::open("eng-t").await.unwrap();
                let mut b: Vec<_> = (0..keys)
                    .map(|i| (key(i), Some(vec![i as u8; 100 + (i % 150) as usize])))
                    .collect();
                for i in 0..big {
                    b.push((key(keys + i), Some(vec![i as u8; 128 * 1024])));
                }
                b.sort();
                for part in b.chunks(500) {
                    e.commit(part, 1).await.unwrap();
                }
            })
            .await;
            sim::crash_process(p).unwrap();
            restart(p).unwrap();
            let (live, file) = on(p, async { live_and_file_pages("eng-t").await }).await;
            let t = on(p, async {
                let t0 = now();
                let e = E::open("eng-t").await.unwrap();
                let t = now().duration_since(t0);
                drop(e);
                t
            })
            .await;
            (
                live,
                file,
                Duration::from_nanos(t.as_nanos() - ZOMBIE_MAX.as_nanos()),
            )
        });
        println!(
            "open {name}: live={} file_pages={} sim-time (không tính quiesce)={:?}",
            t.0, t.1, t.2
        );
        rows.push(t);
    }
    // Chi phí tăng theo số page sống (không phải hằng số).
    rows.sort_by_key(|r| r.0);
    for w in rows.windows(2) {
        assert!(
            w[0].2 < w[1].2,
            "open không chậm hơn khi nhiều page sống hơn: {rows:?}"
        );
    }
}
