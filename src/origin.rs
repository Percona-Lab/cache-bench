//! Simulated database. The statement itself says how long it runs and how much it returns:
//!   SELECT * FROM obj WHERE id=7 AND cost_ms=50 AND bytes=20000 AND warn=0
//! Every row carries the number and times of the execution that made it, the user, and a checksum.

use crate::now_us;
use crate::wire::{self, Conn};
use anyhow::Result;
use bytes::{BufMut, BytesMut};
use parking_lot::Mutex;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use xxhash_rust::xxh3::xxh3_64;

pub const ROW: usize = 4000;

/// One execution of a statement. Its number is its position in the log plus 1.
#[derive(Clone, Copy, Debug)]
pub struct Exec {
    pub id: u64,
    pub arrived: u64,
    /// After waiting for a free worker.
    pub started: u64,
    /// When the result was ready. u64::MAX while running.
    pub done: u64,
}

pub struct Origin {
    pub log: Mutex<Vec<Exec>>,
    /// Interrupt the next execution for these ids in the middle of its rows.
    pub interrupt: Mutex<HashSet<u64>>,
    /// Answer every statement with an error.
    pub failing: AtomicBool,
    /// Added to the time of every statement.
    pub slower_ms: AtomicU64,
    workers: Option<Semaphore>,
    pool: Vec<u8>,
    conns: AtomicU32,
}

impl Origin {
    /// `workers`: statements that run at the same time, 0 = no limit.
    pub fn new(workers: usize) -> Arc<Self> {
        let mut r = fastrand::Rng::with_seed(1);
        Arc::new(Origin {
            log: Mutex::default(),
            interrupt: Mutex::default(),
            failing: AtomicBool::new(false),
            slower_ms: AtomicU64::new(0),
            workers: (workers > 0).then(|| Semaphore::new(workers)),
            pool: (0..ROW * 4).map(|_| r.alphanumeric() as u8).collect(),
            conns: AtomicU32::new(1),
        })
    }
    pub async fn serve(self: Arc<Self>, l: TcpListener) {
        while let Ok((s, _)) = l.accept().await {
            let me = self.clone();
            tokio::spawn(async move { me.session(Conn::new(s)).await });
        }
    }
    async fn session(&self, mut c: Conn) -> Result<()> {
        let mut user = wire::accept(&mut c, self.conns.fetch_add(1, Relaxed)).await?;
        // Prepared statements: text and parameter types.
        let mut prepared: Vec<(Vec<u8>, Vec<u8>)> = vec![];
        while let Some(f) = c.frame().await? {
            let p = f.slice(4..);
            match p.first() {
                Some(&wire::COM_QUIT) | None => break,
                Some(&wire::COM_QUERY) => self.query(&mut c, &p[1..], &user, false).await?,
                Some(&wire::COM_PREPARE) => {
                    prepared.push((p[1..].to_vec(), vec![]));
                    self.prepare(&mut c, &p[1..], prepared.len() as u32).await?;
                }
                Some(&wire::COM_EXECUTE) => {
                    let id = p.get(1..5).map_or(0, |b| u32::from_le_bytes(b.try_into().unwrap())) as usize;
                    let sql = prepared.get_mut(id.wrapping_sub(1)).and_then(|s| wire::fill_in(&s.0, &p, &mut s.1));
                    match sql {
                        Some(sql) => self.query(&mut c, &sql, &user, true).await?,
                        None => c.send_packet(1, &wire::err(1210, "Incorrect arguments to EXECUTE")).await?,
                    }
                }
                Some(&wire::COM_CLOSE) => {} // no response
                Some(&wire::COM_CHANGE_USER) => user = wire::change_user(&mut c, &p).await?,
                Some(&(wire::COM_PING | wire::COM_INIT_DB | wire::COM_RESET)) => c.send_packet(1, wire::ok()).await?,
                Some(n) => c.send_packet(1, &wire::err(1047, &format!("command {n} is not simulated"))).await?,
            }
        }
        Ok(())
    }
    async fn prepare(&self, c: &mut Conn, q: &[u8], id: u32) -> Result<()> {
        let params = q.iter().filter(|c| **c == b'?').count();
        let names = if is_obj(q) { COLUMNS.map(Into::into).to_vec() } else { select_list(&lower(q)) };
        let (mut out, mut seq) = (BytesMut::new(), 1u8);
        let mut head = vec![0];
        head.extend(id.to_le_bytes());
        head.extend((names.len() as u16).to_le_bytes());
        head.extend((params as u16).to_le_bytes());
        head.extend([0, 0, 0]);
        wire::put_packet(&mut out, &mut seq, &head);
        for list in [vec!["?".to_string(); params], names] {
            for n in &list {
                wire::put_packet(&mut out, &mut seq, &wire::column(n));
            }
            if !list.is_empty() {
                wire::put_packet(&mut out, &mut seq, &wire::eof(0));
            }
        }
        Ok(c.send(&out).await?)
    }
    /// `binary`: the statement was prepared. All columns are text, so rows differ only in the first bytes.
    async fn query(&self, c: &mut Conn, q: &[u8], user: &str, binary: bool) -> Result<()> {
        let Some(id) = wire::number(q, b" id=").filter(|_| is_obj(q)) else {
            return self.other(c, q, binary).await;
        };
        let get = |n: &[u8]| wire::number(q, n).unwrap_or(0);
        let (cost, bytes, warn) = (get(b"cost_ms="), get(b"bytes=") as usize, get(b"warn=") as u16);
        let arrived = now_us();
        let no = {
            let mut l = self.log.lock();
            l.push(Exec { id, arrived, started: u64::MAX, done: u64::MAX });
            l.len()
        };
        // As with a real server, a statement keeps running when its client has gone.
        let permit = match &self.workers {
            Some(s) => Some(s.acquire().await?),
            None => None,
        };
        let started = now_us();
        self.log.lock()[no - 1].started = started;
        let cost = cost + self.slower_ms.load(Relaxed);
        if cost > 0 {
            tokio::time::sleep(Duration::from_millis(cost)).await;
        }
        let done = now_us();
        self.log.lock()[no - 1].done = done;
        drop(permit);
        if self.failing.load(Relaxed) {
            return Ok(c.send_packet(1, &wire::err(1105, "simulated failure")).await?);
        }
        let interrupt = self.interrupt.lock().remove(&id);

        let (mut out, mut seq) = (BytesMut::with_capacity(128 << 10), 1u8);
        wire::put_packet(&mut out, &mut seq, &[COLUMNS.len() as u8]);
        for n in COLUMNS {
            wire::put_packet(&mut out, &mut seq, &wire::column(n));
        }
        wire::put_packet(&mut out, &mut seq, &wire::eof(0));
        let total = bytes.div_ceil(ROW).max(1);
        let mut row = BytesMut::with_capacity(ROW + 200);
        for r in 0..total {
            if interrupt && r >= total / 2 {
                wire::put_packet(&mut out, &mut seq, &wire::err(1317, "Query execution was interrupted"));
                return Ok(c.send(&out).await?);
            }
            row.clear();
            for v in [id, r as u64, total as u64, no as u64, started, done] {
                wire::put_str(&mut row, v.to_string().as_bytes());
            }
            wire::put_str(&mut row, user.as_bytes());
            let n = (bytes - (r * ROW).min(bytes)).min(ROW);
            let at = (no * 31 + r * 7) % (ROW * 3);
            wire::put_str(&mut row, &self.pool[at..at + n]);
            let sum = xxh3_64(&row);
            row.put_u8(16);
            row.extend_from_slice(format!("{sum:016x}").as_bytes());
            if binary {
                wire::put_packet(&mut out, &mut seq, &[&BINARY[..1 + (COLUMNS.len() + 9) / 8], &row].concat());
            } else {
                wire::put_packet(&mut out, &mut seq, &row);
            }
            if out.len() > 100 << 10 {
                c.send(&out).await?;
                out.clear();
            }
        }
        wire::put_packet(&mut out, &mut seq, &wire::eof(warn));
        Ok(c.send(&out).await?)
    }
    /// What proxies and connectors ask on their own. SELECT: one row with a plausible value
    /// in each column. SHOW: no rows, so there is no replication. Everything else: OK.
    async fn other(&self, c: &mut Conn, q: &[u8], binary: bool) -> Result<()> {
        let q = lower(q);
        if std::env::var_os("CACHE_BENCH_TRACE").is_some() {
            eprintln!("{q}");
        }
        let word: String = q.chars().skip_while(|c| !c.is_ascii_alphabetic()).take(4).collect();
        let mut names = vec![];
        if word == "show" {
            names.push("v".to_string());
        } else if word == "sele" {
            names = select_list(&q);
        } else {
            return Ok(c.send_packet(1, wire::ok()).await?);
        }
        let (mut out, mut seq) = (BytesMut::new(), 1u8);
        let mut put = |p: &[u8]| wire::put_packet(&mut out, &mut seq, p);
        put(&[names.len() as u8]);
        names.iter().for_each(|n| put(&wire::column(n)));
        put(&wire::eof(0));
        if word == "sele" {
            let mut row = BytesMut::new();
            names.iter().for_each(|n| wire::put_str(&mut row, variable(n).as_bytes()));
            if binary {
                put(&[&BINARY[..1 + (names.len() + 9) / 8], &row].concat());
            } else {
                put(&row);
            }
        }
        put(&wire::eof(0));
        Ok(c.send(&out).await?)
    }
}

/// First byte and NULL bitmap of a binary row, for up to 246 columns.
const BINARY: [u8; 32] = [0; 32];

fn is_obj(q: &[u8]) -> bool {
    q.windows(8).any(|w| w.eq_ignore_ascii_case(b"FROM obj") || w.eq_ignore_ascii_case(b"ROM `obj"))
}
fn lower(q: &[u8]) -> String {
    String::from_utf8_lossy(q).to_lowercase()
}
/// Column names of a simple SELECT; empty for other statements.
fn select_list(q: &str) -> Vec<String> {
    let Some(at) = q.find("select") else { return vec![] };
    let list = q[at + 6..].split(" from ").next().unwrap_or("").trim().trim_end_matches(';');
    list.split(',').map(|n| n.trim().to_string()).collect()
}

/// Value of a server variable or anything else.
fn variable(expr: &str) -> &'static str {
    let known = [
        ("max_allowed_packet", "67108864"),
        ("timeout", "28800"),
        ("version_comment", "simulated"),
        ("version", "8.4.0"),
        ("read_only", "0"),
        ("sql_mode", ""),
        ("time_zone", "SYSTEM"),
        ("character_set", "utf8mb4"),
        ("collation", "utf8mb4_0900_ai_ci"),
    ];
    known.iter().find(|k| expr.contains(k.0)).map_or("1", |k| k.1)
}

pub const COLUMNS: [&str; 9] = ["id", "seq", "total", "exec", "started_us", "done_us", "usr", "pad", "crc"];

/// Checks a result row by row.
#[derive(Default, Debug, Clone, Copy)]
pub struct Check {
    pub exec: u64,
    pub started: u64,
    pub done: u64,
    pub bytes: u64,
    total: u64,
    rows: u64,
}
impl Check {
    pub fn row(&mut self, p: &[u8], id: u64, user: &str) -> Result<(), String> {
        let body = p.len().checked_sub(17).ok_or("short row")?;
        if format!("{:016x}", xxh3_64(&p[..body])).as_bytes() != &p[body + 1..] {
            return Err("checksum is wrong".into());
        }
        let mut b = p;
        let mut num = || -> Option<u64> { std::str::from_utf8(wire::get_str(&mut b)?).ok()?.parse().ok() };
        let v: Vec<u64> = (0..6).map_while(|_| num()).collect();
        let [rid, seq, total, exec, started, done] = v[..] else { return Err("unreadable row".into()) };
        let usr = wire::get_str(&mut b).unwrap_or_default();
        if rid != id {
            return Err(format!("asked for id {id}, got {rid}"));
        }
        if usr != user.as_bytes() {
            return Err(format!("result was made for user {}", String::from_utf8_lossy(usr)));
        }
        if self.rows == 0 {
            (self.exec, self.started, self.done, self.total) = (exec, started, done, total);
        }
        if (exec, seq) != (self.exec, self.rows) {
            return Err(format!("row {seq} of execution {exec} where row {} of {} belongs", self.rows, self.exec));
        }
        self.rows += 1;
        self.bytes += p.len() as u64;
        Ok(())
    }
    pub fn end(&self) -> Result<(), String> {
        if self.rows == self.total && self.rows > 0 {
            Ok(())
        } else {
            Err(format!("incomplete: {} of {} rows", self.rows, self.total))
        }
    }
}
