//! `vsim determinism`: chạy dải seed, rồi chạy lại ở PROCESS MỚI và so digest từng seed. Lần hai khác lần một ở:
//! địa chỉ ASLR, env (xoá sạch rồi thêm biến nhiễu dài => bố cục stack/heap khác), số thread song song (`-j` khác
//! => thứ tự hoàn tất seed khác), và (với `--other-binary`) có thể là build khác (debug vs release).
//! Env/nhiễu chỉ tác động process con, không đi vào sim (sim không đọc env).
use std::collections::BTreeMap;
use std::process::Command;
use std::time::Instant;

use vanta_sim::Verdict;

use crate::args::Flags;
use crate::runner::{Kind, SeedOutcome, run_seeds, watchdog};

type Digests = BTreeMap<u64, (String, u64)>;

fn collect(flags: &Flags, jobs: usize) -> Result<Digests, String> {
    let entry = flags.entry()?;
    let opts = flags.opts()?;
    let wd = watchdog(flags)?;
    let mut m = Digests::new();
    run_seeds(entry, flags.seeds()?, &opts, jobs, wd, |o: SeedOutcome| {
        let v = match &o.kind {
            Kind::Report(r) => (
                match &r.verdict {
                    Verdict::Pass => "pass",
                    Verdict::SafetyViolation(_) => "safety",
                    Verdict::LivenessViolation(_) => "liveness",
                }
                .to_string(),
                r.digest,
            ),
            Kind::Panic(_) => ("panic".into(), 0),
            Kind::Timeout => ("watchdog".into(), 0),
        };
        m.insert(o.seed, v);
    });
    Ok(m)
}

/// Nội bộ: in `D <seed> <kind> 0x<digest>` mỗi seed. Process con của `determinism` chạy lệnh này.
pub fn cmd_digests(flags: &Flags) -> Result<u8, String> {
    for (seed, (kind, d)) in collect(flags, flags.jobs()?)? {
        println!("D {seed} {kind} 0x{d:016x}");
    }
    Ok(0)
}

fn parse(out: &str) -> Result<Digests, String> {
    let mut m = Digests::new();
    for l in out.lines().filter_map(|l| l.strip_prefix("D ")) {
        let f: Vec<&str> = l.split(' ').collect();
        let [seed, kind, d] = f[..] else {
            return Err(format!("dòng lạ từ process con: {l}"));
        };
        let d = u64::from_str_radix(d.trim_start_matches("0x"), 16).map_err(|e| e.to_string())?;
        m.insert(
            seed.parse().map_err(|_| format!("seed lạ: {seed}"))?,
            (kind.to_string(), d),
        );
    }
    Ok(m)
}

pub fn cmd_determinism(flags: &Flags) -> Result<u8, String> {
    let seeds = flags.seeds()?;
    let n = seeds.end - seeds.start;
    let jobs = flags.jobs()?;
    let t0 = Instant::now();
    let first = collect(flags, jobs)?;
    let t1 = t0.elapsed();

    let exe = match flags.str("--other-binary") {
        Some(p) => p.into(),
        None => std::env::current_exe().map_err(|e| e.to_string())?,
    };
    let mut cmd = Command::new(&exe);
    cmd.arg("digests")
        .args(["--workload", flags.str("--workload").unwrap_or_default()])
        .args(["--seeds", flags.str("--seeds").unwrap_or_default()])
        .args(["-j", &(if jobs > 1 { 1 } else { 2 }).to_string()])
        .args(["--faults", flags.str("--faults").unwrap_or("on")])
        .args(["--liveness-k", &flags.opts()?.liveness_k.to_string()])
        .args(["--preload-bytes", &flags.opts()?.preload_bytes.to_string()])
        .env_clear()
        .env("VSIM_DET_CHILD", "1")
        .env("VSIM_ENV_NOISE", "x".repeat(4093));
    let t2 = Instant::now();
    let out = cmd
        .output()
        .map_err(|e| format!("không chạy được process con {}: {e}", exe.display()))?;
    let t2 = t2.elapsed();
    if !out.status.success() {
        return Err(format!(
            "process con thoát {}: {}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        ));
    }
    let second = parse(&String::from_utf8_lossy(&out.stdout))?;

    let bad: Vec<u64> = (seeds.clone())
        .filter(|s| first.get(s) != second.get(s) || !first.contains_key(s))
        .collect();
    println!(
        "== determinism: workload={} seeds={}..{} ({n}) j={jobs} vs j={} | process 2: {}",
        flags.str("--workload").unwrap_or_default(),
        seeds.start,
        seeds.end,
        if jobs > 1 { 1 } else { 2 },
        exe.display()
    );
    println!(
        "lần 1 (cùng process): {:.2}s | lần 2 (process mới, env sạch + nhiễu): {:.2}s",
        t1.as_secs_f64(),
        t2.as_secs_f64()
    );
    println!("khớp {}/{n}, lệch {}", n - bad.len() as u64, bad.len());
    for s in bad.iter().take(10) {
        println!(
            "MISMATCH seed={s}: {:?} vs {:?}",
            first.get(s),
            second.get(s)
        );
    }
    Ok(u8::from(!bad.is_empty()))
}
