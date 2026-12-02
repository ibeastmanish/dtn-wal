//! Checksum ablation: flip every bit of a 7-transaction log, once for dtn-wal and once for the
//! same records in a length-prefixed log without checksums or commit frames (`no-commit`).
//!
//! Each flip is classified by what a restarted process would see:
//!
//! * detected        — recovery reports an error, or (dtn-wal) cuts the damaged tail off and
//!                     says so in its recovery report;
//! * no effect       — recovery returns the original state;
//! * silently dropped — recovery returns an earlier, valid state without reporting anything;
//! * silently altered — recovery returns data that was never written.
//!
//! ```text
//! cargo test --release --test corruption_ablation -- --nocapture
//! ```

#[path = "support/engines.rs"]
mod engines;

use std::fs;

use dtn_wal::{Bundle, BundleQueue, Options, Priority};
use engines::{apply, parse_log, Engine, Kind, State};
use tempfile::TempDir;

fn b(i: u64, tag: &str) -> Bundle {
    Bundle::new(format!("b{i}"), "node1", "ground", Priority::from_u8((i % 4) as u8), format!("{tag}-payload-{i}").into_bytes(), 1_000, 500 + i)
}

/// Seven transactions: singles, batches and an update of an existing bundle.
fn transactions() -> Vec<Vec<Bundle>> {
    vec![
        vec![b(1, "first")],
        vec![b(2, "batch"), b(3, "batch"), b(4, "batch")],
        vec![b(1, "updated")],
        vec![b(5, "single")],
        vec![b(6, "batch"), b(7, "batch")],
        vec![b(8, "single")],
        vec![b(9, "single")],
    ]
}

fn prefix_states() -> Vec<State> {
    let mut out = vec![State::new()];
    let mut s = State::new();
    for tx in transactions() {
        tx.iter().for_each(|x| apply(&mut s, x));
        out.push(s.clone());
    }
    out
}

#[derive(Default, Debug)]
struct Counts {
    bits: u64,
    detected: u64,
    no_effect: u64,
    silently_dropped: u64,
    silently_altered: u64,
}

fn classify(c: &mut Counts, got: Result<(State, bool), String>, prefixes: &[State]) {
    c.bits += 1;
    let full = prefixes.last().unwrap();
    match got {
        Err(_) => c.detected += 1,
        Ok((s, reported)) => {
            if &s == full {
                c.no_effect += 1;
            } else if prefixes.contains(&s) {
                if reported { c.detected += 1 } else { c.silently_dropped += 1 }
            } else {
                c.silently_altered += 1;
            }
        }
    }
}

fn dtn_options() -> Options {
    Options::new().fsync(false).max_segment_bytes(1 << 20)
}

fn dtn_state(q: &BundleQueue) -> State {
    q.entries().into_iter().map(|e| (e.bundle.id.clone(), (e.bundle.payload, e.bundle.priority.as_u8(), e.bundle.ttl_seconds))).collect()
}

fn sweep_dtn_wal(prefixes: &[State]) -> (Counts, usize) {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("src");
    {
        let q = BundleQueue::open_with(&src, dtn_options()).unwrap();
        for tx in transactions() {
            if tx.len() == 1 { q.enqueue(&tx[0]).unwrap() } else { q.enqueue_batch(&tx).unwrap() }
        }
    }
    let segs: Vec<_> = fs::read_dir(&src).unwrap().map(|e| e.unwrap().path()).filter(|p| p.extension().is_some_and(|x| x == "seg")).collect();
    assert_eq!(segs.len(), 1, "expected a single segment");
    let seg = segs[0].clone();
    let original = fs::read(&seg).unwrap();
    let mut c = Counts::default();
    for i in 0..original.len() * 8 {
        let dir = tmp.path().join("t");
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let mut bytes = original.clone();
        bytes[i / 8] ^= 1 << (i % 8);
        fs::write(dir.join(seg.file_name().unwrap()), &bytes).unwrap();
        let got = BundleQueue::open_with(&dir, dtn_options()).map_err(|e| e.to_string()).map(|q| {
            let r = q.recovery_report();
            (dtn_state(&q), r.truncated_bytes > 0 || r.discarded_records > 0)
        });
        classify(&mut c, got, prefixes);
    }
    (c, original.len())
}

fn sweep_no_checksum(prefixes: &[State]) -> (Counts, usize) {
    let tmp = TempDir::new().unwrap();
    {
        let mut e = Engine::open(Kind::NoCommit, tmp.path(), false);
        for tx in transactions() {
            e.batch(&tx);
        }
    }
    let original = fs::read(tmp.path().join("naive.log")).unwrap();
    let mut c = Counts::default();
    for i in 0..original.len() * 8 {
        let mut bytes = original.clone();
        bytes[i / 8] ^= 1 << (i % 8);
        // The naive engine has no way to notice damage, so nothing is ever "reported".
        classify(&mut c, Ok((parse_log(&bytes).0, false)), prefixes);
    }
    (c, original.len())
}

#[test]
fn checksum_ablation() {
    let prefixes = prefix_states();
    let (d, dlen) = sweep_dtn_wal(&prefixes);
    let (n, nlen) = sweep_no_checksum(&prefixes);
    println!("\n=== bit-flip sweep over a 7-transaction log ===");
    for (name, c, len) in [("dtn-wal", &d, dlen), ("no-checksum", &n, nlen)] {
        println!(
            "{name:<12} {len:>5} bytes, {:>6} flips | detected {:>6} | no effect {:>5} | silently dropped {:>5} | silently altered {:>5}",
            c.bits, c.detected, c.no_effect, c.silently_dropped, c.silently_altered
        );
    }
    assert_eq!(d.silently_altered, 0, "dtn-wal must never return altered data");
}
