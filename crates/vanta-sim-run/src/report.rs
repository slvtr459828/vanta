//! Tóm tắt + báo cáo coverage (BẮT BUỘC sau mỗi lần chạy) + gate coverage.
use std::collections::BTreeMap;
use std::ops::Range;
use std::time::Duration;

use vanta_rt::sim::{FAULT_KINDS, FaultKind};
use vanta_rt::{BuggifySite, CrashSite};
use vanta_sim::Opts;

use crate::runner::{Kind, SeedOutcome};

#[derive(Default)]
struct SiteAgg {
    seeds_touched: u64,
    seeds_enabled: u64,
    hits: u64,
    fired: u64,
}

pub struct Gate {
    pub min_fault_hits: Option<u64>,
    pub min_crash_sites: Option<u64>,
}

#[derive(Default)]
pub struct Agg {
    n: u64,
    pass: u64,
    safety: Vec<(u64, u64, String)>,
    liveness: Vec<(u64, u64, String)>,
    panics: Vec<(u64, String)>,
    timeouts: Vec<u64>,
    wall_ms: Vec<f64>,
    polls: u64,
    sim_ns: u64,
    heal_max: u64,
    kind_hits: [u64; FAULT_KINDS],
    kind_seeds: [u64; FAULT_KINDS],
    buggify: BTreeMap<CrashSite, SiteAgg>,
    crash: BTreeMap<CrashSite, u64>,
    untracked: u64,
    stats: BTreeMap<&'static str, u64>,
    /// Số đo thời gian theo seed (tên kết thúc `_ns`, ví dụ `gate_ns`): không cộng được, cần phân vị. `u64::MAX` = chưa xong (∞).
    series: BTreeMap<&'static str, Vec<u64>>,
}

/// Cổng thời gian 06b: p99 của `gate_ns` (fault -> commit ack đầu tiên của gen mới) phải dưới ngưỡng này.
const GATE_P99_NS: u64 = 5_000_000_000;

impl Agg {
    pub fn add(&mut self, o: &SeedOutcome) {
        self.n += 1;
        self.wall_ms.push(o.wall.as_secs_f64() * 1e3);
        let r = match &o.kind {
            Kind::Timeout => return self.timeouts.push(o.seed),
            Kind::Panic(m) => return self.panics.push((o.seed, m.clone())),
            Kind::Report(r) => r,
        };
        match &r.verdict {
            vanta_sim::Verdict::Pass => self.pass += 1,
            vanta_sim::Verdict::SafetyViolation(m) => {
                self.safety.push((o.seed, r.digest, m.clone()));
            }
            vanta_sim::Verdict::LivenessViolation(m) => {
                self.liveness.push((o.seed, r.digest, m.clone()));
            }
        }
        self.polls += r.polls;
        self.sim_ns += r.sim_end_ns;
        self.heal_max = self.heal_max.max(r.heal_ns.unwrap_or(0));
        for (k, n) in r.fault_counts.iter() {
            self.kind_hits[k as usize] += n;
            self.kind_seeds[k as usize] += u64::from(n > 0);
        }
        for (site, b) in &r.buggify {
            let a: &mut SiteAgg = self.buggify.entry(*site).or_default();
            let b: &BuggifySite = b;
            a.seeds_touched += 1;
            a.seeds_enabled += u64::from(b.enabled == Some(true));
            a.hits += b.hits;
            a.fired += b.fired;
        }
        for (site, n) in &r.crash_sites {
            *self.crash.entry(*site).or_default() += n;
        }
        self.untracked += r.crash_untracked;
        for (name, n) in &r.stats {
            if name.ends_with("_ns") {
                self.series.entry(name).or_default().push(*n);
            } else {
                *self.stats.entry(name).or_default() += n;
            }
        }
    }
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i]
}

/// Giây CPU của cả process (user+sys) từ /proc/self/stat, CLK_TCK giả định 100 (Linux x86_64 chuẩn).
pub fn cpu_seconds() -> f64 {
    let Ok(s) = std::fs::read_to_string("/proc/self/stat") else {
        return 0.0;
    };
    // sau ')' của comm: các trường bắt đầu từ #3; utime=#14, stime=#15
    let rest = s.rsplit_once(')').map_or("", |x| x.1);
    let f: Vec<&str> = rest.split_whitespace().collect();
    let tick = |i: usize| f.get(i).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0);
    (tick(11) + tick(12)) / 100.0
}

/// In tóm tắt + coverage; trả `true` nếu mọi thứ đạt (không fail, gate coverage đạt).
#[allow(
    clippy::too_many_arguments,
    reason = "một chỗ in báo cáo, mỗi tham số một số liệu"
)]
pub fn print_run(
    workload: &str,
    seeds: &Range<u64>,
    n: u64,
    opts: &Opts,
    jobs: usize,
    wall: Duration,
    cpu: f64,
    a: &Agg,
    gate: &Gate,
) -> bool {
    let faults = if opts.faults { "on" } else { "off" };
    let mut ms = a.wall_ms.clone();
    ms.sort_by(f64::total_cmp);
    let fails = a.safety.len() + a.liveness.len() + a.panics.len() + a.timeouts.len();
    let off: Vec<&str> = opts.disable.iter().map(|k| k.name()).collect();
    let off = if off.is_empty() {
        String::new()
    } else {
        format!(" disabled={}", off.join(","))
    };
    println!(
        "== run: workload={workload} seeds={}..{} ({n}) faults={faults}{off} j={jobs} liveness_k={}",
        seeds.start, seeds.end, opts.liveness_k
    );
    println!(
        "pass={} fail={fails} (safety={} liveness={} panic={} watchdog={})",
        a.pass,
        a.safety.len(),
        a.liveness.len(),
        a.panics.len(),
        a.timeouts.len()
    );
    let off_names = opts
        .disable
        .iter()
        .map(|k| k.name())
        .collect::<Vec<_>>()
        .join(",");
    let hint = |s: u64| {
        let f = if opts.faults { "" } else { " --faults off" };
        let d = if opts.disable.is_empty() {
            String::new()
        } else {
            format!(" --disable-fault {}", off_names)
        };
        let p = if opts.pause { " --with-pause" } else { "" };
        format!("vsim repro --workload {workload} --seed {s}{f}{p}{d}")
    };
    let mut shown = 0;
    for (kind, list) in [("safety", &a.safety), ("liveness", &a.liveness)] {
        for (s, d, m) in list {
            if shown < 20 {
                println!(
                    "FAIL {kind} seed={s} digest=0x{d:016x}: {m}\n     {}",
                    hint(*s)
                );
                shown += 1;
            }
        }
    }
    for (s, m) in a.panics.iter().take(10) {
        println!("FAIL panic seed={s}: {m}\n     {}", hint(*s));
    }
    for s in a.timeouts.iter().take(10) {
        println!(
            "FAIL watchdog seed={s} (liveness, wall-clock)\n     {}",
            hint(*s)
        );
    }
    if fails > shown + 20 {
        println!("... và còn nữa ({fails} fail tổng cộng)");
    }
    let secs = wall.as_secs_f64().max(1e-9);
    println!(
        "ms/seed: median={:.2} p95={:.2} max={:.2} | {:.0} seeds/s | wall={:.2}s cpu={:.2}s | polls/seed={} sim/seed={}ms heal_max={}us",
        pct(&ms, 0.5),
        pct(&ms, 0.95),
        ms.last().copied().unwrap_or(0.0),
        n as f64 / secs,
        secs,
        cpu,
        a.polls.checked_div(n).unwrap_or(0),
        (a.sim_ns / n.max(1)) / 1_000_000,
        a.heal_max / 1_000
    );

    if !a.stats.is_empty() {
        println!("\n== workload stats (cộng qua các seed)");
        for (name, v) in &a.stats {
            println!("  {name:<28} {v:>12}");
        }
    }
    let mut gate_ok = true;
    if opts.one_fault.is_some() {
        println!("\n== cổng thời gian (one-fault, {n} seed; seed không xong hoặc fail tính là ∞)");
        println!("{:<20} {:>12} {:>12} {:>12}", "bước", "p50", "p99", "max");
        let show = |v: u64| {
            if v == u64::MAX {
                "∞".to_string()
            } else {
                format!("{:.1}ms", v as f64 / 1e6)
            }
        };
        for (name, vals) in &a.series {
            // Seed panic/watchdog không có số đo: ∞, không loại khỏi mẫu.
            let mut v = vals.clone();
            v.resize(n as usize, u64::MAX);
            v.sort_unstable();
            let p = |q: f64| v[((v.len() as f64 - 1.0) * q).round() as usize];
            println!(
                "{name:<20} {:>12} {:>12} {:>12}",
                show(p(0.5)),
                show(p(0.99)),
                show(v[v.len() - 1])
            );
            if *name == "gate_ns" {
                gate_ok = p(0.99) < GATE_P99_NS;
            }
        }
        if !a.series.contains_key("gate_ns") {
            gate_ok = false;
        }
        println!(
            "{}",
            if gate_ok {
                "TIME GATE ok (p99 < 5 s)"
            } else {
                "TIME GATE FAIL (p99 >= 5 s hoặc không có số đo)"
            }
        );
    }
    println!("\n== coverage ({n} seeds, faults {faults})");
    println!("{:<20} {:>10} {:>8}", "fault kind", "hits", "seeds");
    let mut cov_ok = true;
    for k in FaultKind::ALL {
        let (h, s) = (a.kind_hits[k as usize], a.kind_seeds[k as usize]);
        // Mất AZ và partition AZ chỉ có ở workload kv (topology AZ1-3): smoke/durablelog luôn 0 hit. Cổng ci.sh của kv tự kiểm hai loại này.
        // Fault đĩa M3a (`lse`, `misdirected_write`, `disk_full`) chỉ có ở workload bật `disk_fault_prefix` (`btree-engine`, `kv-*`). `pause`: tắt mặc định (`--with-pause`), chỉ `kv-*` bật (`Workload::PAUSE`).
        let off_by_default = matches!(
            k,
            FaultKind::AzLoss
                | FaultKind::AzPartition
                | FaultKind::Lse
                | FaultKind::MisdirectedWrite
                | FaultKind::DiskFull
                | FaultKind::Pause
        );
        let bad = !off_by_default && gate.min_fault_hits.is_some_and(|m| h < m);
        cov_ok &= !bad;
        println!(
            "{:<20} {h:>10} {s:>8}{}",
            k.name(),
            if bad {
                "   <-- dưới --min-fault-hits"
            } else {
                ""
            }
        );
    }
    println!("\nbuggify sites: {}", a.buggify.len());
    if !a.buggify.is_empty() {
        println!(
            "{:<44} {:>8} {:>8} {:>10} {:>8}",
            "site (file:line:col)", "touched", "enabled", "hits", "fired"
        );
    }
    for ((f, l, c), s) in &a.buggify {
        println!(
            "{:<44} {:>8} {:>8} {:>10} {:>8}",
            format!("{f}:{l}:{c}"),
            s.seeds_touched,
            s.seeds_enabled,
            s.hits,
            s.fired
        );
    }
    let sites_ok = gate
        .min_crash_sites
        .is_none_or(|m| a.crash.len() as u64 >= m);
    cov_ok &= sites_ok;
    println!(
        "\ncrash await points: {} distinct (+{} kill ở chỗ không nhãn){}",
        a.crash.len(),
        a.untracked,
        if sites_ok {
            ""
        } else {
            "   <-- dưới --min-crash-sites"
        }
    );
    for ((f, l, c), k) in &a.crash {
        println!("  {:<44} {k:>8}", format!("{f}:{l}:{c}"));
    }
    if !cov_ok {
        println!("\nCOVERAGE GATE FAIL");
    }
    fails == 0 && cov_ok && gate_ok
}
