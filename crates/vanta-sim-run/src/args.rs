//! Parse tham số bằng tay (không crate ngoài). `--flag value`, `-j N`, và cờ bool. Mọi cờ lạ là lỗi.
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::str::FromStr;

use vanta_rt::sim::FaultKind;
use vanta_sim::{OneFault, Opts};
use vanta_workload::find;

const VALUED: &[&str] = &[
    "--workload",
    "--seeds",
    "--seed",
    "-j",
    "--faults",
    "--disable-fault",
    "--watchdog",
    "--liveness-k",
    "--preload-bytes",
    "--one-fault",
    "--min-fault-hits",
    "--min-crash-sites",
    "--other-binary",
    "--file",
];
const BOOLS: &[&str] = &["--trace", "--update", "--force", "--with-pause"];

pub struct Flags {
    vals: BTreeMap<String, String>,
    bools: BTreeSet<String>,
}

impl Flags {
    pub fn parse(a: &[String]) -> Result<Flags, String> {
        let (mut vals, mut bools) = (BTreeMap::new(), BTreeSet::new());
        let mut it = a.iter();
        while let Some(f) = it.next() {
            if BOOLS.contains(&f.as_str()) {
                bools.insert(f.clone());
            } else if VALUED.contains(&f.as_str()) {
                let v = it.next().ok_or(format!("{f} cần một giá trị"))?;
                vals.insert(f.clone(), v.clone());
            } else {
                return Err(format!("cờ lạ: {f}"));
            }
        }
        Ok(Flags { vals, bools })
    }
    pub fn has(&self, f: &str) -> bool {
        self.bools.contains(f)
    }
    pub fn str(&self, f: &str) -> Option<&str> {
        self.vals.get(f).map(String::as_str)
    }
    pub fn num<T: FromStr>(&self, f: &str) -> Result<Option<T>, String> {
        self.str(f)
            .map(|v| v.parse().map_err(|_| format!("{f}: không phải số: {v}")))
            .transpose()
    }
    pub fn need<T: FromStr>(&self, f: &str) -> Result<T, String> {
        self.num(f)?.ok_or(format!("thiếu {f}"))
    }
    pub fn seeds(&self) -> Result<Range<u64>, String> {
        let s = self.str("--seeds").ok_or("thiếu --seeds A..B")?;
        parse_range(s)
    }
    pub fn jobs(&self) -> Result<usize, String> {
        Ok(match self.num::<usize>("-j")? {
            Some(0) => return Err("-j phải >= 1".into()),
            Some(n) => n,
            None => std::thread::available_parallelism().map_or(1, usize::from),
        })
    }
    pub fn entry(&self) -> Result<&'static vanta_sim::Entry, String> {
        let w = self.str("--workload").ok_or("thiếu --workload W")?;
        find(w).ok_or(format!("workload lạ: {w} (xem `vsim workloads`)"))
    }
    /// Chỉ đọc cờ dòng lệnh: không sinh gì.
    pub fn opts(&self) -> Result<Opts, String> {
        let mut o = Opts::default();
        match self.str("--faults") {
            None | Some("on") => {}
            Some("off") => o.faults = false,
            Some(v) => return Err(format!("--faults on|off, không phải {v}")),
        }
        if let Some(k) = self.num::<u64>("--liveness-k")? {
            if k == 0 {
                return Err("--liveness-k phải >= 1".into());
            }
            o.liveness_k = k;
        }
        if let Some(b) = self.num::<u64>("--preload-bytes")? {
            o.preload_bytes = b;
        }
        if let Some(k) = self.str("--one-fault") {
            o.one_fault = Some(
                OneFault::parse(k).ok_or(format!("--one-fault master|log|az, không phải {k}"))?,
            );
        }
        if let Some(list) = self.str("--disable-fault") {
            for name in list.split(',') {
                let k = FaultKind::ALL
                    .into_iter()
                    .find(|k| k.name() == name)
                    .ok_or(format!("--disable-fault: loại lạ: {name}"))?;
                o.disable.push(k);
            }
        }
        o.pause = self.has("--with-pause");
        o.trace = self.has("--trace");
        Ok(o)
    }
}

pub fn parse_range(s: &str) -> Result<Range<u64>, String> {
    let bad = || format!("dải seed không hợp lệ: {s} (dạng A..B hoặc N)");
    let r = match s.split_once("..") {
        Some((a, b)) => a.parse().map_err(|_| bad())?..b.parse().map_err(|_| bad())?,
        None => {
            let n: u64 = s.parse().map_err(|_| bad())?;
            n..n + 1
        }
    };
    if r.start >= r.end {
        return Err(bad());
    }
    Ok(r)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges() {
        assert_eq!(parse_range("3..7"), Ok(3..7));
        assert_eq!(parse_range("5"), Ok(5..6));
        assert!(parse_range("7..3").is_err());
        assert!(parse_range("a..3").is_err());
    }

    #[test]
    fn flags() {
        let a: Vec<String> = ["--workload", "smoke", "-j", "4", "--trace"]
            .map(String::from)
            .into();
        let f = Flags::parse(&a).unwrap();
        assert_eq!(f.str("--workload"), Some("smoke"));
        assert_eq!(f.jobs(), Ok(4));
        assert!(f.has("--trace"));
        assert!(Flags::parse(&["--nope".to_string()]).is_err());
        assert!(Flags::parse(&["-j".to_string()]).is_err());
    }

    #[test]
    fn disable_fault_names() {
        let parse = |v: &str| {
            Flags::parse(&["--disable-fault".to_string(), v.to_string()])
                .unwrap()
                .opts()
        };
        assert!(parse("none").is_err());
        let o = parse("machine_crash,partition_sym").unwrap();
        assert_eq!(
            o.disable,
            [FaultKind::MachineCrash, FaultKind::PartitionSym]
        );
        assert!(
            Flags::parse(&[])
                .unwrap()
                .opts()
                .unwrap()
                .disable
                .is_empty()
        );
    }
}
