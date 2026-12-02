//! Baseline process-kill campaign: the same crash-sim procedure as `process_kill.rs`, run against
//! dtn-wal and three baselines on an identical workload (single enqueues and 2-5 bundle batches).
//!
//! For every trial the recovered state must equal the reference model after the acknowledged
//! operations, optionally plus the in-flight one. Anything else is classified as:
//!
//! * lost acknowledged data — an acknowledged bundle is missing or has the wrong contents;
//! * partial operation      — every acknowledged bundle is intact, but only part of the
//!                            in-flight batch survived (an atomicity violation).
//!
//! After a violation the model is re-synchronised to what was recovered, so each trial is
//! judged independently. With `DTN_WAL_BASELINE_FRESH=1` every trial starts from an empty store,
//! so no engine spends its kill window re-reading an ever-growing log at start-up (the naive logs
//! never compact, which otherwise hides their crashes behind slow start-up). Run all engines (2,000 trials each by default):
//!
//! ```text
//! DTN_WAL_BASELINE_TRIALS=2000 cargo test --release --test baseline_kill -- --nocapture
//! ```

#[path = "support/engines.rs"]
mod engines;

use std::fs;
use std::io::Write;
use std::process::Command;
use std::time::Duration;

use crash_sim::process::KillCampaign;
use crash_sim::SimpleRng;
use dtn_wal::{Bundle, Priority};
use engines::{apply, Engine, Kind, State};
use tempfile::TempDir;

/// Writers generate operations on the fly and never run out before the kill (a fast engine that
/// finished early would exit cleanly and flush its buffers, hiding the crash).
const MAX_OPS: usize = 50_000_000;

#[derive(Clone, Debug)]
enum Op {
    One(Bundle),
    Batch(Vec<Bundle>),
}

fn bundle(rng: &mut SimpleRng) -> Bundle {
    let len = rng.gen_range(16, 200);
    Bundle::new(
        format!("b{}", rng.gen_range(0, 64)),
        format!("node{}", rng.gen_range(0, 5)),
        "ground",
        Priority::from_u8(rng.gen_range(0, 4) as u8),
        (0..len).map(|_| rng.next_u8()).collect(),
        0,
        rng.gen_range(0, 1_000) as u64,
    )
}

fn op_stream(seed: u64) -> impl Iterator<Item = Op> {
    let mut rng = SimpleRng::new(seed);
    (0..MAX_OPS).map(move |_| {
        if rng.gen_range(0, 10) < 7 {
            Op::One(bundle(&mut rng))
        } else {
            let n = rng.gen_range(2, 6);
            Op::Batch((0..n).map(|_| bundle(&mut rng)).collect())
        }
    })
}

/// The first `n` operations of a trial (the stream is deterministic for a seed).
fn ops_for(seed: u64, n: usize) -> Vec<Op> {
    op_stream(seed).take(n).collect()
}

fn ids(op: &Op) -> Vec<&str> {
    match op {
        Op::One(b) => vec![b.id.as_str()],
        Op::Batch(bs) => bs.iter().map(|b| b.id.as_str()).collect(),
    }
}

fn apply_op(s: &mut State, op: &Op) {
    match op {
        Op::One(b) => apply(s, b),
        Op::Batch(bs) => bs.iter().for_each(|b| apply(s, b)),
    }
}

#[test]
#[ignore = "child process entry point"]
fn baseline_target() {
    let (Ok(dir), Ok(seed), Ok(kind)) = (
        std::env::var("BASELINE_DIR"),
        std::env::var("BASELINE_SEED"),
        std::env::var("BASELINE_ENGINE"),
    ) else {
        return;
    };
    let mut e = Engine::open(Kind::parse(&kind), dir.as_ref(), true);
    let mut out = std::io::stdout().lock();
    for (i, op) in op_stream(seed.parse().unwrap()).enumerate() {
        match &op {
            Op::One(b) => e.enqueue(b),
            Op::Batch(bs) => e.batch(bs),
        }
        writeln!(out, "ACK {i}").unwrap();
        out.flush().unwrap();
    }
}

#[derive(Default, Debug)]
struct Tally {
    trials: u64,
    ok: u64,
    lost_acked: u64,
    lost_bundles: u64,
    partial_ops: u64,
    recovery_errors: u64,
    acked_ops: u64,
    trials_with_acks: u64,
}

fn run(kind: Kind, trials: u64) -> Tally {
    let work = TempDir::new().unwrap();
    let dir = work.path().join("store");
    let exe = std::env::current_exe().unwrap();
    let mut model = State::new();
    let mut t = Tally::default();
    let fresh = std::env::var("DTN_WAL_BASELINE_FRESH").is_ok();
    let report = KillCampaign::new(trials)
        .seed(0xBA5E_0000 ^ kind as u64)
        .kill_window(Duration::from_millis(2), Duration::from_millis(80))
        .run(
            |trial| {
                if fresh {
                    let _ = fs::remove_dir_all(&dir);
                }
                let mut cmd = Command::new(&exe);
                cmd.args(["baseline_target", "--exact", "--ignored", "--nocapture", "--test-threads=1", "-q"])
                    .env("BASELINE_DIR", &dir)
                    .env("BASELINE_SEED", trial.seed.to_string())
                    .env("BASELINE_ENGINE", kind.name());
                cmd
            },
            |trial, outcome| {
                let k = outcome.acks.iter().filter(|l| l.starts_with("ACK ")).count();
                let ops = ops_for(trial.seed, k + 1);
                let check = work.path().join(format!("check-{}", trial.index));
                engines::copy_dir(&dir, &check);
                let got = engines::recover(kind, &check);
                fs::remove_dir_all(&check).ok();
                t.trials += 1;
                t.acked_ops += k as u64;
                t.trials_with_acks += (k > 0) as u64;
                if fresh {
                    model = State::new();
                }

                let mut acked = model.clone();
                ops[..k].iter().for_each(|op| apply_op(&mut acked, op));
                let mut with_next = acked.clone();
                if k < ops.len() {
                    apply_op(&mut with_next, &ops[k]);
                }
                let got = match got {
                    Ok(g) => g,
                    Err(_) => {
                        t.recovery_errors += 1;
                        model = State::new();
                        return Ok(());
                    }
                };
                if got == acked || got == with_next {
                    t.ok += 1;
                } else {
                    // Lost = an acknowledged bundle the in-flight operation does not touch is missing
                    // or wrong. Bundles the in-flight op touches can only be partially updated.
                    let touched: std::collections::BTreeSet<&str> = ops.get(k).map(ids).unwrap_or_default().into_iter().collect();
                    let lost = acked
                        .iter()
                        .filter(|(id, v)| !touched.contains(id.as_str()) && got.get(*id) != Some(v))
                        .count();
                    if lost > 0 {
                        t.lost_acked += 1;
                        t.lost_bundles += lost as u64;
                    } else {
                        t.partial_ops += 1;
                    }
                }
                model = got;
                Ok(())
            },
        )
        .unwrap();
    println!(
        "{:<13} trials {:>5} (killed {}, exited early {}, with >=1 ack {}) | consistent {:>5} | lost acknowledged data {:>5} ({} bundles) | partial operation {:>5} | recovery errors {} | acked ops {} | {:.1?}",
        kind.name(), t.trials, report.killed, report.exited_early, t.trials_with_acks, t.ok, t.lost_acked, t.lost_bundles, t.partial_ops, t.recovery_errors, t.acked_ops, report.elapsed
    );
    t
}

#[test]
fn baseline_kill_campaign() {
    let trials = std::env::var("DTN_WAL_BASELINE_TRIALS").ok().and_then(|v| v.parse().ok()).unwrap_or(200);
    let only = std::env::var("DTN_WAL_BASELINE_ENGINE").ok();
    println!("\n=== baseline process-kill campaign ({trials} trials per engine) ===");
    for kind in [Kind::DtnWal, Kind::Sqlite, Kind::NoCommit, Kind::BufferedAck] {
        if only.as_deref().is_some_and(|o| o != kind.name()) {
            continue;
        }
        let t = run(kind, trials);
        if matches!(kind, Kind::DtnWal | Kind::Sqlite) {
            assert_eq!(t.ok, t.trials, "{} must stay consistent", kind.name());
        }
    }
}
