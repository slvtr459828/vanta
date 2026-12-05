//! Baseline alloc (ADR-0013 D1): `golden/allocs.txt` ghi số alloc/byte của `run(seed)` cho 20 seed mỗi workload
//! `golden`. Tolerance 0: tăng hay giảm đều đỏ; đổi có chủ ý thì `vsim allocs --update` và commit diff.
//! Chỉ có nghĩa ở build release (LLVM bỏ được alloc ở release), nên debug bị từ chối.
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::time::Duration;

use vanta_sim::Opts;
use vanta_toy::WORKLOADS;

use crate::args::Flags;
use crate::runner::{Kind, run_seeds};

const SEEDS: std::ops::Range<u64> = 0..20;
type Table = BTreeMap<(String, u64), (u64, u64)>;

fn default_file() -> PathBuf {
    PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../golden/allocs.txt"
    ))
}

fn current(jobs: usize) -> Result<Table, String> {
    let mut t = Table::new();
    for e in WORKLOADS.iter().filter(|e| e.golden) {
        run_seeds(
            e,
            SEEDS,
            &Opts::default(),
            jobs,
            Duration::from_secs(60),
            |o| match o.kind {
                Kind::Report(_) => {
                    t.insert((e.name.to_string(), o.seed), (o.allocs, o.bytes));
                }
                Kind::Panic(m) => eprintln!("{} seed {}: panic: {m}", e.name, o.seed),
                Kind::Timeout => eprintln!("{} seed {}: watchdog", e.name, o.seed),
            },
        );
    }
    if t.len() != WORKLOADS.iter().filter(|e| e.golden).count() * SEEDS.count() {
        return Err("có seed panic/watchdog khi đếm alloc".into());
    }
    Ok(t)
}

fn read(path: &PathBuf) -> Result<Table, String> {
    let s = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut t = Table::new();
    for l in s
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        let f: Vec<&str> = l.split_whitespace().collect();
        let [w, seed, a, b] = f[..] else {
            return Err(format!("dòng allocs lạ: {l}"));
        };
        let num = |x: &str| x.parse::<u64>().map_err(|_| format!("số lạ trong: {l}"));
        t.insert((w.to_string(), num(seed)?), (num(a)?, num(b)?));
    }
    Ok(t)
}

fn write(path: &PathBuf, t: &Table) -> Result<(), String> {
    let mut s = String::from(
        "# Số alloc/byte của run(seed). Dòng: <workload> <seed> <allocs> <bytes>. KHÔNG sửa tay: vsim allocs --update.\n\
         # Chỉ có nghĩa ở build release x86_64. Mọi khác biệt (tăng hay giảm) đều đỏ.\n",
    );
    for ((w, seed), (a, b)) in t {
        s.push_str(&format!("{w} {seed} {a} {b}\n"));
    }
    std::fs::write(path, s).map_err(|e| format!("{}: {e}", path.display()))
}

pub fn cmd_allocs(flags: &Flags) -> Result<u8, String> {
    if cfg!(debug_assertions) {
        return Err(
            "vsim allocs chỉ chạy ở build release (baseline alloc không có nghĩa ở debug): build với --release"
                .into(),
        );
    }
    let path = flags.str("--file").map_or_else(default_file, PathBuf::from);
    let jobs = flags.num::<usize>("-j")?.unwrap_or(4);
    let now = current(jobs)?;
    if current(1)? != now {
        println!("FAIL: bộ đếm alloc không tất định (-j1 khác -j{jobs})");
        return Ok(1);
    }
    if flags.has("--update") {
        write(&path, &now)?;
        println!("đã ghi {} ({} dòng)", path.display(), now.len());
        return Ok(0);
    }
    let Ok(old) = read(&path) else {
        println!(
            "FAIL: không đọc được {}: chạy `vsim allocs --update`",
            path.display()
        );
        return Ok(1);
    };
    let keys: BTreeSet<_> = old.keys().chain(now.keys()).collect();
    let mut bad = 0usize;
    let mut sum: BTreeMap<&str, (i64, i64)> = BTreeMap::new();
    for k in keys {
        let (w, s) = (k.0.as_str(), k.1);
        match (old.get(k), now.get(k)) {
            (Some(&(a0, b0)), Some(&(a1, b1))) if (a0, b0) != (a1, b1) => {
                let (da, db) = (a1 as i64 - a0 as i64, b1 as i64 - b0 as i64);
                println!("{w} {s}: allocs {a0}→{a1} ({da:+}), bytes {b0}→{b1} ({db:+})");
                let e = sum.entry(w).or_default();
                e.0 += da;
                e.1 += db;
                bad += 1;
            }
            (Some(_), Some(_)) => {}
            (Some(_), None) => {
                println!("{w} {s}: có trong file, workload/seed không còn");
                bad += 1;
            }
            (None, _) => {
                println!("{w} {s}: chưa có trong file");
                bad += 1;
            }
        }
    }
    if bad > 0 {
        for (w, (da, db)) in &sum {
            println!("tổng {w}: allocs {da:+}, bytes {db:+}");
        }
        println!(
            "FAIL: {bad} dòng lệch baseline alloc. Đổi có chủ ý: `vsim allocs --update` rồi commit {}",
            path.display()
        );
        return Ok(1);
    }
    println!("allocs ok: {} dòng", now.len());
    Ok(0)
}
