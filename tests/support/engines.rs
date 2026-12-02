//! Baseline storage engines for the dtn-wal evaluation (shared by tests and the benchmark).
//!
//! Each baseline removes one of dtn-wal's mechanisms so its effect can be measured:
//!
//! * `NoCommit`    — length-prefixed append log, one write per record, torn tail truncated on
//!                   open, optional fsync, but **no commit frames**: a batch is not atomic.
//! * `BufferedAck` — the same log written through an 8 KiB `BufWriter`; an operation is
//!                   acknowledged **before its bytes reach the kernel**.
//! * `Sqlite`      — SQLite in WAL mode with full synchronous commits: the general-purpose
//!                   engine dtn-wal v0.1 was built on.
//! * `DtnWal`      — the engine under test.
//!
//! Records are compared on (payload, priority, ttl) with dtn-wal's upsert semantics.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Read, Write};
use std::path::{Path, PathBuf};

use dtn_wal::{Bundle, BundleQueue, Options};

pub type State = BTreeMap<String, (Vec<u8>, u8, u64)>;

pub fn apply(state: &mut State, b: &Bundle) {
    state.insert(b.id.clone(), (b.payload.clone(), b.priority.as_u8(), b.ttl_seconds));
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    DtnWal,
    NoCommit,
    BufferedAck,
    Sqlite,
}

impl Kind {
    pub fn parse(s: &str) -> Kind {
        match s {
            "dtn-wal" => Kind::DtnWal,
            "no-commit" => Kind::NoCommit,
            "buffered-ack" => Kind::BufferedAck,
            "sqlite" => Kind::Sqlite,
            other => panic!("unknown engine {other}"),
        }
    }
    pub fn name(&self) -> &'static str {
        match self {
            Kind::DtnWal => "dtn-wal",
            Kind::NoCommit => "no-commit",
            Kind::BufferedAck => "buffered-ack",
            Kind::Sqlite => "sqlite",
        }
    }
}

// ------------------------------------------------------------------ naive length-prefixed log
const LOG: &str = "naive.log";

pub fn encode(b: &Bundle) -> Vec<u8> {
    let mut body = Vec::with_capacity(32 + b.id.len() + b.payload.len());
    body.extend_from_slice(&(b.id.len() as u16).to_le_bytes());
    body.extend_from_slice(b.id.as_bytes());
    body.push(b.priority.as_u8());
    body.extend_from_slice(&b.ttl_seconds.to_le_bytes());
    body.extend_from_slice(&(b.payload.len() as u32).to_le_bytes());
    body.extend_from_slice(&b.payload);
    let mut rec = (body.len() as u32).to_le_bytes().to_vec();
    rec.extend_from_slice(&body);
    rec
}

/// Parses records until the first incomplete one. Returns the state and the valid length.
/// There is no checksum, so a damaged-but-complete record is accepted as data.
pub fn parse_log(bytes: &[u8]) -> (State, usize) {
    let mut state = State::new();
    let mut off = 0;
    while off + 4 <= bytes.len() {
        let len = u32::from_le_bytes(bytes[off..off + 4].try_into().unwrap()) as usize;
        let end = match off.checked_add(4 + len) {
            Some(e) if e <= bytes.len() => e,
            _ => break,
        };
        let body = &bytes[off + 4..end];
        match decode_body(body) {
            Some((id, val)) => {
                state.insert(id, val);
            }
            None => break,
        }
        off = end;
    }
    (state, off)
}

fn decode_body(b: &[u8]) -> Option<(String, (Vec<u8>, u8, u64))> {
    let idl = u16::from_le_bytes(b.get(0..2)?.try_into().ok()?) as usize;
    let id = String::from_utf8(b.get(2..2 + idl)?.to_vec()).ok()?;
    let mut p = 2 + idl;
    let prio = *b.get(p)?;
    p += 1;
    let ttl = u64::from_le_bytes(b.get(p..p + 8)?.try_into().ok()?);
    p += 8;
    let pl = u32::from_le_bytes(b.get(p..p + 4)?.try_into().ok()?) as usize;
    p += 4;
    let payload = b.get(p..p + pl)?.to_vec();
    (p + pl == b.len()).then_some((id, (payload, prio, ttl)))
}

fn open_log(dir: &Path) -> File {
    fs::create_dir_all(dir).unwrap();
    let path = dir.join(LOG);
    let mut bytes = Vec::new();
    if let Ok(mut f) = File::open(&path) {
        f.read_to_end(&mut bytes).unwrap();
    }
    let (_, valid) = parse_log(&bytes);
    let f = OpenOptions::new().create(true).append(true).open(&path).unwrap();
    f.set_len(valid as u64).unwrap(); // a sensible naive engine drops a torn tail
    f
}

// ------------------------------------------------------------------ engines
pub enum Engine {
    DtnWal(BundleQueue),
    NoCommit { file: File, fsync: bool },
    BufferedAck(BufWriter<File>),
    Sqlite(rusqlite::Connection),
}

pub fn dtn_options_kill() -> Options {
    Options::new().max_segment_bytes(1024).compact_after_segments(4)
}

impl Engine {
    pub fn open(kind: Kind, dir: &Path, fsync: bool) -> Engine {
        match kind {
            Kind::DtnWal => Engine::DtnWal(BundleQueue::open_with(dir, dtn_options_kill().fsync(fsync)).unwrap()),
            Kind::NoCommit => Engine::NoCommit { file: open_log(dir), fsync },
            Kind::BufferedAck => Engine::BufferedAck(BufWriter::with_capacity(8192, open_log(dir))),
            Kind::Sqlite => Engine::Sqlite(open_sqlite(dir, fsync, true)),
        }
    }

    pub fn enqueue(&mut self, b: &Bundle) {
        match self {
            Engine::DtnWal(q) => q.enqueue(b).unwrap(),
            Engine::NoCommit { file, fsync } => {
                file.write_all(&encode(b)).unwrap();
                if *fsync {
                    file.sync_data().unwrap();
                }
            }
            Engine::BufferedAck(w) => w.write_all(&encode(b)).unwrap(),
            Engine::Sqlite(c) => sqlite_upsert(c, b),
        }
    }

    pub fn batch(&mut self, bs: &[Bundle]) {
        match self {
            Engine::DtnWal(q) => q.enqueue_batch(bs).unwrap(),
            Engine::NoCommit { .. } | Engine::BufferedAck(_) => bs.iter().for_each(|b| self.enqueue(b)),
            Engine::Sqlite(c) => {
                let tx = c.transaction().unwrap();
                bs.iter().for_each(|b| sqlite_upsert(&tx, b));
                tx.commit().unwrap();
            }
        }
    }
}

pub fn open_sqlite(dir: &Path, sync: bool, fullfsync: bool) -> rusqlite::Connection {
    fs::create_dir_all(dir).unwrap();
    let c = rusqlite::Connection::open(dir.join("queue.sqlite")).unwrap();
    c.pragma_update(None, "journal_mode", "WAL").unwrap();
    c.pragma_update(None, "synchronous", if sync { "FULL" } else { "OFF" }).unwrap();
    c.pragma_update(None, "fullfsync", if fullfsync { "ON" } else { "OFF" }).unwrap();
    c.execute(
        "CREATE TABLE IF NOT EXISTS bundles (id TEXT PRIMARY KEY, payload BLOB NOT NULL, prio INTEGER NOT NULL, ttl INTEGER NOT NULL)",
        [],
    )
    .unwrap();
    c
}

pub fn sqlite_upsert(c: &rusqlite::Connection, b: &Bundle) {
    c.execute(
        "INSERT INTO bundles (id, payload, prio, ttl) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(id) DO UPDATE SET payload = excluded.payload, prio = excluded.prio, ttl = excluded.ttl",
        rusqlite::params![b.id, b.payload, b.priority.as_u8() as i64, b.ttl_seconds as i64],
    )
    .unwrap();
}

/// Recovers the engine's state from `dir` exactly as a restarted process would.
pub fn recover(kind: Kind, dir: &Path) -> Result<State, String> {
    match kind {
        Kind::DtnWal => {
            let q = BundleQueue::open_with(dir, dtn_options_kill()).map_err(|e| e.to_string())?;
            Ok(q.entries()
                .into_iter()
                .map(|e| (e.bundle.id.clone(), (e.bundle.payload, e.bundle.priority.as_u8(), e.bundle.ttl_seconds)))
                .collect())
        }
        Kind::NoCommit | Kind::BufferedAck => {
            let mut bytes = Vec::new();
            if let Ok(mut f) = File::open(dir.join(LOG)) {
                f.read_to_end(&mut bytes).map_err(|e| e.to_string())?;
            }
            Ok(parse_log(&bytes).0)
        }
        Kind::Sqlite => {
            if !dir.join("queue.sqlite").exists() {
                return Ok(State::new());
            }
            let c = open_sqlite(dir, true, true);
            let mut st = c.prepare("SELECT id, payload, prio, ttl FROM bundles").map_err(|e| e.to_string())?;
            let rows = st
                .query_map([], |r| {
                    Ok((r.get::<_, String>(0)?, (r.get::<_, Vec<u8>>(1)?, r.get::<_, i64>(2)? as u8, r.get::<_, i64>(3)? as u64)))
                })
                .map_err(|e| e.to_string())?;
            rows.collect::<Result<State, _>>().map_err(|e| e.to_string())
        }
    }
}

pub fn copy_dir(from: &Path, to: &PathBuf) {
    fs::create_dir_all(to).unwrap();
    if let Ok(rd) = fs::read_dir(from) {
        for e in rd {
            let e = e.unwrap();
            fs::copy(e.path(), to.join(e.file_name())).unwrap();
        }
    }
}
