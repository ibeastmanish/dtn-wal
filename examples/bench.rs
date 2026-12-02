//! dtn-wal performance evaluation: commit latency, batch throughput, recovery time versus log
//! length, CRC32C throughput and space overhead, against SQLite and a naive append log.
//!
//!   cargo run --release --example bench -- results.json
//!
//! Run on an otherwise idle machine; numbers are wall-clock and machine-specific.

#[path = "../tests/support/engines.rs"]
mod engines;

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::time::Instant;

use dtn_wal::{Bundle, BundleQueue, Options, Priority};
use tempfile::TempDir;

fn bundle(i: u64, payload: usize) -> Bundle {
    Bundle::new(format!("b{i}"), "node1", "ground", Priority::Normal, vec![(i % 251) as u8; payload], 1_000, 3_600)
}

fn pct(v: &mut [f64], p: f64) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[((v.len() as f64 * p).ceil() as usize).clamp(1, v.len()) - 1]
}

enum Target {
    Dtn(BundleQueue),
    Sqlite(rusqlite::Connection),
    Naive(File, bool),
}

impl Target {
    fn open(name: &str, dir: &Path) -> Target {
        match name {
            "dtn-wal (fsync on)" => Target::Dtn(BundleQueue::open_with(dir, Options::new()).unwrap()),
            "dtn-wal (fsync off)" => Target::Dtn(BundleQueue::open_with(dir, Options::new().fsync(false)).unwrap()),
            "SQLite WAL, FULL + fullfsync" => Target::Sqlite(engines::open_sqlite(dir, true, true)),
            "SQLite WAL, FULL (macOS default fsync)" => Target::Sqlite(engines::open_sqlite(dir, true, false)),
            "naive log + F_FULLFSYNC" | "naive log, no sync" => {
                fs::create_dir_all(dir).unwrap();
                let f = OpenOptions::new().create(true).append(true).open(dir.join("naive.log")).unwrap();
                Target::Naive(f, name.contains("F_FULLFSYNC"))
            }
            _ => unreachable!(),
        }
    }
    fn one(&mut self, b: &Bundle) {
        match self {
            Target::Dtn(q) => q.enqueue(b).unwrap(),
            Target::Sqlite(c) => engines::sqlite_upsert(c, b),
            Target::Naive(f, sync) => {
                f.write_all(&engines::encode(b)).unwrap();
                if *sync {
                    f.sync_data().unwrap();
                }
            }
        }
    }
    fn batch(&mut self, bs: &[Bundle]) {
        match self {
            Target::Dtn(q) => q.enqueue_batch(bs).unwrap(),
            Target::Sqlite(c) => {
                let tx = c.transaction().unwrap();
                bs.iter().for_each(|b| engines::sqlite_upsert(&tx, b));
                tx.commit().unwrap();
            }
            Target::Naive(f, sync) => {
                let buf: Vec<u8> = bs.iter().flat_map(engines::encode).collect();
                f.write_all(&buf).unwrap();
                if *sync {
                    f.sync_data().unwrap();
                }
            }
        }
    }
}

const TARGETS: [&str; 6] = [
    "dtn-wal (fsync on)",
    "dtn-wal (fsync off)",
    "SQLite WAL, FULL + fullfsync",
    "SQLite WAL, FULL (macOS default fsync)",
    "naive log + F_FULLFSYNC",
    "naive log, no sync",
];

fn main() {
    let out = std::env::args().nth(1).unwrap_or_else(|| "bench_results.json".into());
    let mut json = Vec::<String>::new();
    println!("dtn-wal benchmark ({} {})", std::env::consts::OS, std::env::consts::ARCH);

    // 1. Single-bundle commit latency (256-byte payload).
    println!("\n[1] commit latency, one 256-byte bundle per commit");
    let mut rows = Vec::new();
    for name in TARGETS {
        let tmp = TempDir::new().unwrap();
        let mut t = Target::open(name, tmp.path());
        let slow = !name.contains("off") && !name.contains("no sync") && !name.contains("default");
        let n = if slow { 400 } else { 4_000 };
        for i in 0..20 {
            t.one(&bundle(i, 256));
        }
        let mut lat = Vec::with_capacity(n);
        let start = Instant::now();
        for i in 0..n as u64 {
            let s = Instant::now();
            t.one(&bundle(i % 1_000, 256));
            lat.push(s.elapsed().as_secs_f64() * 1e3);
        }
        let ops = n as f64 / start.elapsed().as_secs_f64();
        let (p50, p99) = (pct(&mut lat.clone(), 0.5), pct(&mut lat, 0.99));
        println!("  {name:<40} n={n:<5} p50 {p50:>8.3} ms  p99 {p99:>8.3} ms  {ops:>9.0} commits/s");
        rows.push(format!(r#"{{"engine":"{name}","n":{n},"p50_ms":{p50:.4},"p99_ms":{p99:.4},"commits_per_s":{ops:.1}}}"#));
    }
    json.push(format!(r#""commit_latency":[{}]"#, rows.join(",")));

    // 2. Batch throughput (64 bundles per atomic batch).
    println!("\n[2] batch throughput, 64 x 256-byte bundles per commit");
    let mut rows = Vec::new();
    for name in TARGETS {
        let tmp = TempDir::new().unwrap();
        let mut t = Target::open(name, tmp.path());
        let slow = !name.contains("off") && !name.contains("no sync") && !name.contains("default");
        let batches = if slow { 100 } else { 1_000 };
        let start = Instant::now();
        for k in 0..batches as u64 {
            let bs: Vec<Bundle> = (0..64).map(|j| bundle((k * 64 + j) % 4_096, 256)).collect();
            t.batch(&bs);
        }
        let rate = (batches * 64) as f64 / start.elapsed().as_secs_f64();
        println!("  {name:<40} {rate:>10.0} bundles/s");
        rows.push(format!(r#"{{"engine":"{name}","batches":{batches},"bundles_per_s":{rate:.1}}}"#));
    }
    json.push(format!(r#""batch_throughput":[{}]"#, rows.join(",")));

    // 3. Recovery (open) time versus number of operations written.
    println!("\n[3] dtn-wal recovery time (open + replay), default options");
    let mut rows = Vec::new();
    for (label, live_set) in [("1,000 live bundles (overwrites)", Some(1_000u64)), ("all bundles unique", None)] {
        for n in [1_000u64, 10_000, 100_000] {
            let tmp = TempDir::new().unwrap();
            {
                let q = BundleQueue::open_with(tmp.path(), Options::new().fsync(false)).unwrap();
                for i in 0..n {
                    q.enqueue(&bundle(live_set.map_or(i, |m| i % m), 256)).unwrap();
                }
            }
            let bytes: u64 = fs::read_dir(tmp.path()).unwrap().map(|e| e.unwrap().metadata().unwrap().len()).sum();
            let mut times = Vec::new();
            let mut segs = 0;
            for _ in 0..5 {
                let s = Instant::now();
                let q = BundleQueue::open_with(tmp.path(), Options::new().fsync(false)).unwrap();
                times.push(s.elapsed().as_secs_f64() * 1e3);
                segs = q.segment_count();
            }
            let med = pct(&mut times, 0.5);
            println!("  {label:<34} ops {n:>7}  on disk {:>8.2} MB  segments {segs:>3}  open {med:>8.2} ms", bytes as f64 / 1e6);
            rows.push(format!(r#"{{"workload":"{label}","ops":{n},"bytes":{bytes},"segments":{segs},"open_ms_median":{med:.3}}}"#));
        }
    }
    json.push(format!(r#""recovery":[{}]"#, rows.join(",")));

    // 4. CRC32C throughput.
    let buf = vec![0xA5u8; 64 << 20];
    let mut best = 0f64;
    for _ in 0..10 {
        let s = Instant::now();
        std::hint::black_box(crc32c::crc32c(std::hint::black_box(&buf)));
        best = best.max(buf.len() as f64 / s.elapsed().as_secs_f64() / 1e9);
    }
    println!("\n[4] CRC32C (crc32c 0.6, hardware path): {best:.2} GB/s on a 64 MiB buffer (best of 10)");
    json.push(format!(r#""crc32c_gb_per_s":{best:.3}"#));

    // 5. Space overhead per bundle.
    let tmp = TempDir::new().unwrap();
    {
        let q = BundleQueue::open_with(tmp.path(), Options::new().fsync(false).max_segment_bytes(64 << 20)).unwrap();
        for i in 0..1_000 {
            q.enqueue(&bundle(i, 256)).unwrap();
        }
    }
    let bytes: u64 = fs::read_dir(tmp.path()).unwrap().map(|e| e.unwrap().metadata().unwrap().len()).sum();
    let per = bytes as f64 / 1_000.0;
    println!("[5] space: {per:.1} bytes on disk per 256-byte bundle (single enqueues, incl. commit frames)");
    json.push(format!(r#""bytes_per_256B_bundle":{per:.1}"#));

    fs::write(&out, format!("{{{}}}\n", json.join(",\n"))).unwrap();
    println!("\nresults written to {out}");
}
