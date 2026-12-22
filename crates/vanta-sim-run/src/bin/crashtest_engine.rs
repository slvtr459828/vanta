//! Kiểm engine `vanta-btree` trên ĐĨA THẬT (M3a phase 05), chạy dưới dm-log-writes bởi `scripts/realdisk.sh` (cần root,
//! chỉ chạy trên GitHub Actions). Backend thật: `fdatasync` đi qua page cache và ext4, thứ sim không mô hình hoá.
//!
//! Dùng:
//!   crashtest-engine run   <dir> <oracle> <seed> [--mutant e5] [--mark <dm>] [--commits N]
//!       mở `<dir>/eng-crash`, commit batch theo seed vô hạn (hoặc N commit). Oracle (file trên ĐĨA KHÁC) ghi TRƯỚC mỗi
//!       commit `P <d> <digest>` rồi `sync`; sau khi `Ok` ghi `A <d>`. Có `--mark`: sau `Ok` phát `dmsetup message <dm> 0 mark done-<d>`
//!       để harness biết commit nào đã xong tại điểm nào của log ghi.
//!   crashtest-engine check <dir> <oracle> <min_d>
//!       `open` engine, đọc toàn bộ cây, đối chiếu oracle: `D` phải là một `D` đã ghi `P`, `D >= min_d` (commit đã xong trước
//!       điểm replay), và digest của state đọc ra phải bằng digest `P` của `D`. In `ok d=<D>`, hoặc `FAIL ...` và thoát 1.
//!
//! Mỗi chu kỳ `run` bắt đầu từ file mới nên `D` là số commit, duy nhất. Batch sinh từ seed bằng PRNG riêng (không rand).
use std::collections::BTreeMap;
use std::io::Write;

use vanta_btree::format::{INLINE_MAX, MAX_VALUE};
use vanta_btree::{E5, Engine, KeyRange, OK};
use vanta_rt::{Config, Runtime};

const PATH: &str = "eng-crash";
const KEYS: u64 = 600;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        // splitmix64
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn digest<'a>(it: impl Iterator<Item = (&'a Vec<u8>, &'a Vec<u8>)>) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    let mut eat = |b: &[u8]| {
        for &x in (b.len() as u32).to_le_bytes().iter().chain(b) {
            h = (h ^ u64::from(x)).wrapping_mul(0x0000_0100_0000_01b3);
        }
    };
    for (k, v) in it {
        eat(k);
        eat(v);
    }
    h
}

fn value(rng: &mut Rng) -> Vec<u8> {
    // ~3% value lớn (chuỗi overflow), còn lại vừa phải để cây có nhiều leaf.
    let len = if rng.below(100) < 3 {
        INLINE_MAX as u64 + 1 + rng.below(MAX_VALUE as u64 / 8)
    } else {
        10 + rng.below(400)
    };
    let seed = rng.next() as u8;
    (0..len).map(|i| seed.wrapping_add(i as u8)).collect()
}

fn batch(rng: &mut Rng, model: &BTreeMap<Vec<u8>, Vec<u8>>) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    let mut ops: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
    for _ in 0..1 + rng.below(24) {
        let k = format!("key-{:05}", rng.below(KEYS)).into_bytes();
        let op = if rng.below(4) == 0 && model.contains_key(&k) {
            None
        } else {
            Some(value(rng))
        };
        ops.insert(k, op);
    }
    ops.into_iter().collect()
}

fn full_range() -> KeyRange {
    KeyRange::new(Vec::new(), vec![0xff])
}

async fn run<const B: u32>(dir: &str, oracle: &str, seed: u64, mark: Option<&str>, commits: u64) {
    vanta_rt_real::set_disk_root(std::path::Path::new(dir));
    let engine = Engine::<B>::open(PATH).await.expect("open");
    let mut log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(oracle)
        .expect("oracle");
    let mut rng = Rng(seed);
    let mut model = BTreeMap::new();
    writeln!(log, "P 0 {:016x}", digest(model.iter())).expect("oracle");
    log.sync_data().expect("oracle sync");
    for d in 1..=commits {
        let ops = batch(&mut rng, &model);
        for (k, v) in &ops {
            match v {
                Some(v) => model.insert(k.clone(), v.clone()),
                None => model.remove(k),
            };
        }
        writeln!(log, "P {d} {:016x}", digest(model.iter())).expect("oracle");
        log.sync_data().expect("oracle sync");
        engine.commit(&ops, d).await.expect("commit");
        writeln!(log, "A {d}").expect("oracle");
        if let Some(dm) = mark {
            let st = std::process::Command::new("dmsetup")
                .args(["message", dm, "0", &format!("mark done-{d}")])
                .status()
                .expect("dmsetup");
            assert!(st.success(), "dmsetup mark lỗi");
        }
    }
}

async fn check(dir: &str, oracle: &str, min_d: u64) -> Result<u64, String> {
    vanta_rt_real::set_disk_root(std::path::Path::new(dir));
    let mut planned: BTreeMap<u64, u64> = std::fs::read_to_string(oracle)
        .map_err(|e| format!("oracle: {e}"))?
        .lines()
        .filter_map(|l| {
            let mut w = l.split(' ');
            (w.next()? == "P").then_some(())?;
            Some((
                w.next()?.parse().ok()?,
                u64::from_str_radix(w.next()?, 16).ok()?,
            ))
        })
        .collect();
    // `D = 0` (chưa commit nào) luôn hợp lệ: process có thể chết trước cả lúc ghi dòng `P 0`.
    planned
        .entry(0)
        .or_insert_with(|| digest(BTreeMap::new().iter()));
    let engine = Engine::<{ OK }>::open(PATH)
        .await
        .map_err(|e| format!("open lỗi: {e:?}"))?;
    let d = engine.durable_point();
    if d < min_d {
        return Err(format!("D={d} lùi dưới D đã xong {min_d}"));
    }
    let Some(&want) = planned.get(&d) else {
        return Err(format!("D={d} không có trong oracle"));
    };
    let rows = engine
        .range(&full_range(), usize::MAX)
        .await
        .map_err(|e| format!("range lỗi: {e:?}"))?;
    let got = digest(rows.iter().map(|(k, v)| (k, v)));
    if got != want {
        return Err(format!(
            "state lệch ở D={d}: {} dòng, digest {got:016x} != {want:016x}",
            rows.len()
        ));
    }
    Ok(d)
}

fn usage() -> ! {
    eprintln!(
        "usage: crashtest-engine run <dir> <oracle> <seed> [--mutant e5] [--mark <dm>] [--commits N]\n       crashtest-engine check <dir> <oracle> <min_d>"
    );
    std::process::exit(2)
}

fn main() {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let num = |s: &String| s.parse::<u64>().unwrap_or_else(|_| usage());
    let flag = |name: &str| {
        a.iter()
            .position(|x| x == name)
            .map(|i| a.get(i + 1).unwrap_or_else(|| usage()))
    };
    match a.first().map(String::as_str) {
        Some("run") if a.len() >= 4 => {
            let (dir, oracle, seed) = (a[1].clone(), a[2].clone(), num(&a[3]));
            let mark = flag("--mark").cloned();
            let commits = flag("--commits").map_or(u64::MAX, num);
            let e5 = match flag("--mutant").map(String::as_str) {
                None => false,
                Some("e5") => true,
                Some(_) => usage(),
            };
            Runtime::new(1, Config::default())
                .run(async move {
                    let m = mark.as_deref();
                    if e5 {
                        run::<{ E5 }>(&dir, &oracle, seed, m, commits).await
                    } else {
                        run::<{ OK }>(&dir, &oracle, seed, m, commits).await
                    }
                })
                .expect("liveness");
        }
        Some("check") if a.len() == 4 => {
            let (dir, oracle, min_d) = (a[1].clone(), a[2].clone(), num(&a[3]));
            let r = Runtime::new(1, Config::default())
                .run(async move { check(&dir, &oracle, min_d).await })
                .expect("liveness");
            match r.value {
                Ok(d) => println!("ok d={d}"),
                Err(e) => {
                    println!("FAIL {e}");
                    std::process::exit(1);
                }
            }
        }
        _ => usage(),
    }
}
