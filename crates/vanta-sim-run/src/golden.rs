//! Golden digest: `golden/digests.txt` ghi digest của 20 seed cố định cho mỗi workload `golden`, kèm `SEED_EPOCH`.
//! CI (`vsim golden`) đỏ nếu digest đổi mà `SEED_EPOCH` không tăng. Digest đổi một cách CÓ Ý (đổi lập lịch, tiêu
//! thụ RNG, swarm, workload) => tăng `vanta_rt::SEED_EPOCH` rồi `vsim golden --update`.
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use vanta_rt::SEED_EPOCH;
use vanta_sim::Opts;
use vanta_workload::WORKLOADS;

use crate::args::Flags;
use crate::runner::{Kind, run_seeds};

const SEEDS: std::ops::Range<u64> = 0..20;
type Table = BTreeMap<(String, u64), u64>;

fn default_file() -> PathBuf {
    PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../golden/digests.txt"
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
                Kind::Report(r) => {
                    t.insert((e.name.to_string(), o.seed), r.digest);
                }
                Kind::Panic(m) => eprintln!("{} seed {}: panic: {m}", e.name, o.seed),
                Kind::Timeout => eprintln!("{} seed {}: watchdog", e.name, o.seed),
            },
        );
    }
    if t.len() != WORKLOADS.iter().filter(|e| e.golden).count() * SEEDS.count() {
        return Err("có seed panic/watchdog khi tính golden".into());
    }
    Ok(t)
}

fn read(path: &PathBuf) -> Result<(u32, Table), String> {
    let s = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let (mut epoch, mut t) = (None, Table::new());
    for l in s
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        let f: Vec<&str> = l.split_whitespace().collect();
        match f[..] {
            ["epoch", n] => epoch = Some(n.parse().map_err(|_| format!("epoch lạ: {n}"))?),
            [w, seed, d] => {
                let d = u64::from_str_radix(d.trim_start_matches("0x"), 16)
                    .map_err(|_| format!("digest lạ: {d}"))?;
                t.insert(
                    (
                        w.to_string(),
                        seed.parse().map_err(|_| format!("seed lạ: {seed}"))?,
                    ),
                    d,
                );
            }
            _ => return Err(format!("dòng golden lạ: {l}")),
        }
    }
    Ok((epoch.ok_or("thiếu dòng `epoch N`")?, t))
}

fn write(path: &PathBuf, t: &Table) -> Result<(), String> {
    let mut s = String::from(
        "# Golden digest (vsim golden). Dòng: <workload> <seed> <digest>. KHÔNG sửa tay.\n\
         # Digest đổi có chủ ý: tăng SEED_EPOCH (crates/vanta-rt/src/exec/mod.rs) rồi `vsim golden --update`.\n",
    );
    s.push_str(&format!("epoch {SEED_EPOCH}\n"));
    for ((w, seed), d) in t {
        s.push_str(&format!("{w} {seed} 0x{d:016x}\n"));
    }
    std::fs::write(path, s).map_err(|e| format!("{}: {e}", path.display()))
}

pub fn cmd_golden(flags: &Flags) -> Result<u8, String> {
    let path = flags.str("--file").map_or_else(default_file, PathBuf::from);
    let now = current(flags.num::<usize>("-j")?.unwrap_or(4))?;
    let old = read(&path).ok();
    let changed: Vec<_> = old
        .iter()
        .flat_map(|(_, t)| t.iter())
        .filter(|(k, d)| now.get(*k).is_some_and(|n| n != *d))
        .map(|(k, _)| k.clone())
        .collect();

    if flags.has("--update") {
        if let Some((e, _)) = &old
            && *e == SEED_EPOCH
            && !changed.is_empty()
            && !flags.has("--force")
        {
            return Err(format!(
                "{} digest đổi mà SEED_EPOCH vẫn {SEED_EPOCH}: tăng SEED_EPOCH trước (hoặc --force nếu biết mình làm gì)",
                changed.len()
            ));
        }
        write(&path, &now)?;
        println!(
            "đã ghi {} ({} dòng, epoch {SEED_EPOCH})",
            path.display(),
            now.len()
        );
        return Ok(0);
    }

    let Some((epoch, table)) = old else {
        println!(
            "FAIL: không đọc được {}: chạy `vsim golden --update`",
            path.display()
        );
        return Ok(1);
    };
    if !changed.is_empty() {
        for (w, s) in changed.iter().take(5) {
            println!("đổi: {w} seed {s}");
        }
        if epoch == SEED_EPOCH {
            println!(
                "FAIL: {} digest đổi mà SEED_EPOCH không tăng (file và code cùng epoch {epoch}). Hoặc hoàn tác thay đổi, hoặc tăng SEED_EPOCH (crates/vanta-rt/src/exec/mod.rs) rồi `vsim golden --update`.",
                changed.len()
            );
        } else {
            println!(
                "FAIL: SEED_EPOCH đã tăng ({epoch} -> {SEED_EPOCH}) và {} digest đổi: chạy `vsim golden --update` rồi commit {}",
                changed.len(),
                path.display()
            );
        }
        return Ok(1);
    }
    if epoch != SEED_EPOCH || table != now {
        println!(
            "FAIL: golden chưa đồng bộ (epoch file {epoch}, code {SEED_EPOCH}; workload thêm/bớt): `vsim golden --update` (thêm workload không cần tăng epoch)"
        );
        return Ok(1);
    }
    println!("golden ok: {} digest, epoch {SEED_EPOCH}", now.len());
    Ok(0)
}
