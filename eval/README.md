# dtn-wal evaluation (2 December 2026, Apple Silicon Mac)

| Experiment | Command | Result file |
|---|---|---|
| 10,000-trial process-kill campaign | `DTN_WAL_KILL_TRIALS=10000 cargo test --release --test process_kill -- --nocapture` | `results/process_kill_10000_rerun.txt` |
| Baseline crash campaign (dtn-wal, SQLite, no-commit, buffered-ack) | `DTN_WAL_BASELINE_FRESH=1 DTN_WAL_BASELINE_TRIALS=2000 cargo test --release --test baseline_kill -- --nocapture` | `results/baseline_kill_fresh.txt` |
| Checksum ablation (every bit flip, 7-transaction log) | `cargo test --release --test corruption_ablation -- --nocapture` | `results/corruption_ablation.txt` |
| Performance (latency, throughput, recovery, CRC, space) | `cargo run --release --example bench -- results.json` | `results/bench_run.txt`, `results/bench_results.json` |

Notes
- The baselines in `tests/support/engines.rs` are ablations, each removing one mechanism:
  `no-commit` (no commit frames), `buffered-ack` (acknowledges before data reaches the kernel).
  SQLite runs in WAL mode with `synchronous=FULL` and `fullfsync=ON`.
- `baseline_kill_carryover_superseded.txt` is an earlier run where the store carried over between
  trials. The naive logs never compact, so their start-up parsing grew until most kills landed
  before any write, hiding their failures. The fresh-store run (`DTN_WAL_BASELINE_FRESH=1`) is the
  one reported. dtn-wal and SQLite were consistent in both runs.
- SIGKILL leaves the kernel page cache intact, so these experiments do not measure the value of
  `fsync`; that needs physical power-cut tests.
