//! Kiểm `vsim` như người dùng: process thật, mã thoát thật. Bỏ qua khi binary build không có `--cfg vanta_sim`.
use std::process::{Command, Output};

fn vsim(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_vsim"))
        .args(args)
        .output()
        .expect("run vsim")
}

fn out(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).into_owned()
}

fn sim() -> bool {
    vanta_rt::SIM_BACKEND
}

/// `D seed kind 0xdigest` -> (seed, kind, digest)
fn digests(workload: &str, seeds: &str) -> Vec<(u64, String, String)> {
    let o = vsim(&[
        "digests",
        "--workload",
        workload,
        "--seeds",
        seeds,
        "-j",
        "4",
    ]);
    out(&o)
        .lines()
        .filter_map(|l| l.strip_prefix("D "))
        .map(|l| {
            let f: Vec<&str> = l.split(' ').collect();
            (f[0].parse().unwrap(), f[1].to_string(), f[2].to_string())
        })
        .collect()
}

#[test]
fn repro_matches_run_for_failing_and_passing_seeds() {
    if !sim() {
        return;
    }
    let all = digests("smoke-bug", "0..40");
    assert_eq!(all.len(), 40);
    let (mut p, mut f) = (0, 0);
    for (seed, kind, digest) in &all {
        let r = out(&vsim(&[
            "repro",
            "--workload",
            "smoke-bug",
            "--seed",
            &seed.to_string(),
        ]));
        let want = format!("verdict={kind} digest={digest}");
        assert!(r.contains(&want), "seed {seed}: repro lệch ({want}): {r}");
        if kind == "pass" { p += 1 } else { f += 1 }
    }
    assert!(p > 3 && f > 3, "{p} pass / {f} fail");
    // `run` in cùng digest cho seed fail, và thoát 1
    let (fseed, _, fdigest) = all.iter().find(|x| x.1 != "pass").unwrap();
    let o = vsim(&[
        "run",
        "--workload",
        "smoke-bug",
        "--seeds",
        &fseed.to_string(),
    ]);
    assert_eq!(o.status.code(), Some(1));
    assert!(
        out(&o).contains(&format!("seed={fseed} digest={fdigest}")),
        "{}",
        out(&o)
    );
}

#[test]
fn run_prints_coverage_and_the_gate_fails_below_threshold() {
    if !sim() {
        return;
    }
    let o = vsim(&["run", "--workload", "smoke", "--seeds", "0..300", "-j", "4"]);
    let s = out(&o);
    assert_eq!(o.status.code(), Some(0), "{s}");
    for want in [
        "== coverage",
        "machine_crash",
        "buggify sites: 1",
        "crash await points",
        "seeds/s",
        "pass=300",
    ] {
        assert!(s.contains(want), "thiếu `{want}` trong:\n{s}");
    }
    let o = vsim(&[
        "run",
        "--workload",
        "smoke",
        "--seeds",
        "0..300",
        "--min-fault-hits",
        "100000",
    ]);
    assert_eq!(o.status.code(), Some(1));
    assert!(out(&o).contains("COVERAGE GATE FAIL"));
    let o = vsim(&[
        "run",
        "--workload",
        "smoke",
        "--seeds",
        "0..300",
        "--min-fault-hits",
        "1",
        "--min-crash-sites",
        "3",
    ]);
    assert_eq!(o.status.code(), Some(0), "{}", out(&o));
}

#[test]
fn determinism_across_a_fresh_process_has_no_mismatch() {
    if !sim() {
        return;
    }
    let o = vsim(&[
        "determinism",
        "--workload",
        "smoke",
        "--seeds",
        "0..300",
        "-j",
        "4",
    ]);
    let s = out(&o);
    assert_eq!(o.status.code(), Some(0), "{s}");
    assert!(s.contains("khớp 300/300, lệch 0"), "{s}");
}

#[test]
fn golden_requires_an_epoch_bump_when_digests_change() {
    if !sim() {
        return;
    }
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"));
    let f = dir.join("golden-test.txt");
    let fs = f.to_str().unwrap();
    let _ = std::fs::remove_file(&f);
    assert_eq!(
        vsim(&["golden", "--file", fs]).status.code(),
        Some(1),
        "thiếu file => đỏ"
    );
    assert_eq!(
        vsim(&["golden", "--update", "--file", fs]).status.code(),
        Some(0)
    );
    let ok = vsim(&["golden", "--file", fs]);
    assert_eq!(ok.status.code(), Some(0), "{}", out(&ok));

    let text = std::fs::read_to_string(&f).unwrap();
    assert_eq!(text.lines().filter(|l| l.starts_with("smoke ")).count(), 20);
    // sửa một digest, giữ epoch => đỏ "không tăng", và --update từ chối
    let line = text.lines().find(|l| l.starts_with("smoke 0 ")).unwrap();
    let last = if line.ends_with('0') { '1' } else { '0' };
    let tampered = text.replacen(line, &format!("{}{last}", &line[..line.len() - 1]), 1);
    std::fs::write(&f, &tampered).unwrap();
    let bad = vsim(&["golden", "--file", fs]);
    assert_eq!(bad.status.code(), Some(1));
    assert!(out(&bad).contains("SEED_EPOCH không tăng"), "{}", out(&bad));
    assert_eq!(
        vsim(&["golden", "--update", "--file", fs]).status.code(),
        Some(2)
    );
    // epoch của file khác code (giả lập đã tăng epoch) => đỏ, hướng dẫn --update, và --update được phép
    let epoch_line = format!(
        "{}\n",
        text.lines().find(|l| l.starts_with("epoch ")).unwrap()
    );
    let old_epoch = tampered.replace(&epoch_line, "epoch 0\n");
    std::fs::write(&f, old_epoch).unwrap();
    let bad = vsim(&["golden", "--file", fs]);
    assert_eq!(bad.status.code(), Some(1));
    assert!(out(&bad).contains("đã tăng"), "{}", out(&bad));
    assert_eq!(
        vsim(&["golden", "--update", "--file", fs]).status.code(),
        Some(0)
    );
    assert_eq!(vsim(&["golden", "--file", fs]).status.code(), Some(0));
    let _ = std::fs::remove_file(&f);
}
