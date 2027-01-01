//! Simulated database. The statement itself says how long it runs and how much it returns:
//!   SELECT * FROM obj WHERE id=7 AND cost_ms=50 AND bytes=20000 AND warn=0
//! Every row carries the number and times of the execution that made it, the user, and a checksum.

use crate::now_us;
use crate::pg;
use crate::wire::{self, Conn};
use anyhow::Result;
use bytes::{BufMut, Bytes, BytesMut};
use parking_lot::Mutex;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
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
    /// Speaks the protocol of PostgreSQL.
    pg: bool,
}

/// What a statement asks for.
struct Wanted {
    id: u64,
    cost_ms: u64,
    bytes: usize,
    warn: u64,
}
/// An execution.
struct Ran {
    no: usize,
    started: u64,
    done: u64,
    interrupt: bool,
    rows: usize,
}

impl Origin {
    /// `workers`: statements that run at the same time, 0 = no limit.
    pub fn new(workers: usize, pg: bool) -> Arc<Self> {
        let mut r = fastrand::Rng::with_seed(1);
        Arc::new(Origin {
            log: Mutex::default(),
            interrupt: Mutex::default(),
            failing: AtomicBool::new(false),
            slower_ms: AtomicU64::new(0),
            workers: (workers > 0).then(|| Semaphore::new(workers)),
            pool: (0..ROW * 4).map(|_| r.alphanumeric() as u8).collect(),
            conns: AtomicU32::new(1),
            pg,
        })
    }
    pub async fn serve(self: Arc<Self>, l: TcpListener) {
        while let Ok((s, _)) = l.accept().await {
            let me = self.clone();
            tokio::spawn(async move { me.session(s).await });
        }
    }
    async fn session(&self, s: TcpStream) -> Result<()> {
        if self.pg { self.session_pg(Conn::new(s, true)).await } else { self.session_my(Conn::new(s, false)).await }
    }
    /// Run a statement: it takes the time, and is in the log.
    async fn execute(&self, w: &Wanted) -> Result<Ran> {
        let arrived = now_us();
        let no = {
            let mut l = self.log.lock();
            l.push(Exec { id: w.id, arrived, started: u64::MAX, done: u64::MAX });
            l.len()
        };
        // As with a real server, a statement keeps running when its client has gone.
        let permit = match &self.workers {
            Some(s) => Some(s.acquire().await?),
            None => None,
        };
        let started = now_us();
        self.log.lock()[no - 1].started = started;
        let cost = w.cost_ms + self.slower_ms.load(Relaxed);
        if cost > 0 {
            tokio::time::sleep(Duration::from_millis(cost)).await;
        }
        let done = now_us();
        self.log.lock()[no - 1].done = done;
        drop(permit);
        let interrupt = !self.failing.load(Relaxed) && self.interrupt.lock().remove(&w.id);
        Ok(Ran { no, started, done, interrupt, rows: w.bytes.div_ceil(ROW).max(1) })
    }
    /// The values of row number `r`, without the checksum.
    fn values(&self, w: &Wanted, x: &Ran, r: usize, user: &str, mut put: impl FnMut(&[u8])) {
        for v in [w.id, r as u64, x.rows as u64, x.no as u64, x.started, x.done] {
            put(v.to_string().as_bytes());
        }
        put(user.as_bytes());
        let n = (w.bytes - (r * ROW).min(w.bytes)).min(ROW);
        let at = (x.no * 31 + r * 7) % (ROW * 3);
        put(&self.pool[at..at + n]);
    }
    async fn session_my(&self, mut c: Conn) -> Result<()> {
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
        let w = Wanted { id, cost_ms: get(b"cost_ms="), bytes: get(b"bytes=") as usize, warn: get(b"warn=") };
        let x = self.execute(&w).await?;
        if self.failing.load(Relaxed) {
            return Ok(c.send_packet(1, &wire::err(1105, "simulated failure")).await?);
        }

        let (mut out, mut seq) = (BytesMut::with_capacity(128 << 10), 1u8);
        wire::put_packet(&mut out, &mut seq, &[COLUMNS.len() as u8]);
        for n in COLUMNS {
            wire::put_packet(&mut out, &mut seq, &wire::column(n));
        }
        wire::put_packet(&mut out, &mut seq, &wire::eof(0));
        let mut row = BytesMut::with_capacity(ROW + 200);
        for r in 0..x.rows {
            if x.interrupt && r >= x.rows / 2 {
                wire::put_packet(&mut out, &mut seq, &wire::err(1317, "Query execution was interrupted"));
                return Ok(c.send(&out).await?);
            }
            row.clear();
            self.values(&w, &x, r, user, |v| wire::put_str(&mut row, v));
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
        wire::put_packet(&mut out, &mut seq, &wire::eof(w.warn as u16));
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

/// A real PostgreSQL server that answers what proxies ask about tables, functions and privileges. Without it, such
/// questions get meaningless answers. CACHE_BENCH_CATALOG=host:port, with the user's password in
/// CACHE_BENCH_CATALOG_PASSWORD.
struct Catalog {
    user: String,
    db: String,
    conn: Option<Conn>,
    /// State of the transaction.
    state: u8,
}
impl Catalog {
    /// Pass on messages and bring back the answers.
    async fn ask(&mut self, c: &mut Conn, batch: &[Bytes]) -> Result<()> {
        let last = batch.last().map_or(0, |f| f[0]);
        if self.conn.is_none()
            && (last != b'S' || batch.len() > 1)
            && let Ok(addr) = std::env::var("CACHE_BENCH_CATALOG")
        {
            let mut x = Conn::connect(&addr, true).await?;
            let pw = std::env::var("CACHE_BENCH_CATALOG_PASSWORD").unwrap_or_default();
            x.login(&self.user, &pw, &self.db).await?;
            self.conn = Some(x);
        }
        let Some(x) = &mut self.conn else { return self.pretend(c, batch).await };
        x.send(&batch.concat()).await?;
        // After Flush there is no message that marks the end.
        let mut open = batch.iter().filter(|f| b"PBDEC".contains(&f[0])).count();
        let all = last == b'S' || last == b'Q';
        while all || open > 0 {
            let f = x.need().await?;
            match f[0] {
                b'Z' => self.state = f[5],
                b'E' => open = 0,
                b'1' | b'2' | b'3' | b'T' | b'n' | b'C' | b'I' | b's' => open = open.saturating_sub(1),
                _ => {}
            }
            c.send(&f).await?;
            if f[0] == b'Z' {
                break;
            }
        }
        Ok(())
    }
    /// SELECT and SHOW: one row. Everything else: done.
    async fn pretend(&mut self, c: &mut Conn, batch: &[Bytes]) -> Result<()> {
        let mut out = BytesMut::new();
        for f in batch {
            match f[0] {
                b'Q' => {
                    let q = lower(pg::cstr(&f[5..]).map_or(b"", |q| q.0));
                    if std::env::var_os("CACHE_BENCH_TRACE").is_some() {
                        eprintln!("{q}");
                    }
                    let word: String = q
                        .chars()
                        .skip_while(|c| !c.is_ascii_alphabetic())
                        .take_while(|c| c.is_ascii_alphabetic())
                        .collect();
                    match word.as_str() {
                        "select" | "show" => {
                            let n = select_list(&q).len().max(1);
                            out.extend_from_slice(&pg::columns(&vec!["v"; n], false));
                            let mut row = BytesMut::new();
                            row.put_u16(n as u16);
                            (0..n).for_each(|_| pg::put_str(&mut row, b"1"));
                            pg::put(&mut out, b'D', &row);
                            pg::put(&mut out, b'C', b"SELECT 1\0");
                        }
                        w => {
                            self.state = match w {
                                "begin" | "start" => b'T',
                                "commit" | "rollback" | "end" | "abort" => b'I',
                                _ => self.state,
                            };
                            pg::put(&mut out, b'C', format!("{}\0", w.to_uppercase()).as_bytes());
                        }
                    }
                    pg::put(&mut out, b'Z', &[self.state]);
                }
                b'P' => pg::put(&mut out, b'1', b""),
                b'B' => pg::put(&mut out, b'2', b""),
                b'C' => pg::put(&mut out, b'3', b""),
                b'D' => {
                    if f[5] == b'S' {
                        pg::put(&mut out, b't', &[0, 0]);
                    }
                    pg::put(&mut out, b'n', b"");
                }
                b'E' => pg::put(&mut out, b'C', b"SET\0"),
                b'S' => pg::put(&mut out, b'Z', &[self.state]),
                _ => {}
            }
        }
        Ok(c.send(&out).await?)
    }
}

impl Origin {
    async fn session_pg(&self, mut c: Conn) -> Result<()> {
        let (user, db) = pg::accept(&mut c, self.conns.fetch_add(1, Relaxed)).await?;
        let mut cat = Catalog { user: user.clone(), db, conn: None, state: b'I' };
        let mut own = pg::Statements::default();
        let mut batch: Vec<Bytes> = vec![];
        while let Some(f) = c.frame().await? {
            let kind = f[0];
            if kind == b'X' {
                break;
            }
            batch.push(f);
            if kind == b'Q' {
                let f = batch.remove(0);
                let q = pg::cstr(&f[5..]).map_or(&b""[..], |q| q.0);
                if pg::is_obj(q) {
                    self.rows(&mut c, q, &user, Some(false)).await?;
                    c.send(&pg::build(b'Z', &[cat.state])).await?;
                } else {
                    cat.ask(&mut c, &[f]).await?;
                }
            } else if kind == b'S' || kind == b'H' {
                let all = std::mem::take(&mut batch);
                let seen: Vec<_> = all.iter().map(|f| own.see(f[0], &f[5..])).collect();
                if seen.iter().all(|s| *s == pg::Seen::Other) {
                    cat.ask(&mut c, &all).await?;
                    continue;
                }
                let mut ok = true;
                for (f, s) in all.iter().zip(seen) {
                    let m = match s {
                        _ if !ok => continue,
                        pg::Seen::Prepared => pg::build(b'1', b""),
                        pg::Seen::Bound => pg::build(b'2', b""),
                        pg::Seen::Closed => pg::build(b'3', b""),
                        pg::Seen::Describe(None, binary) => pg::columns(&COLUMNS, binary),
                        pg::Seen::Describe(Some(n), _) => {
                            let p = [&(n as u16).to_be_bytes()[..], &20u32.to_be_bytes().repeat(n)].concat();
                            [pg::build(b't', &p), pg::columns(&COLUMNS, false)].concat().into()
                        }
                        pg::Seen::Run(q) => {
                            ok = self.rows(&mut c, &q, &user, None).await?;
                            continue;
                        }
                        pg::Seen::Other if b"SH".contains(&f[0]) => continue,
                        // Closing something that we do not know is no error.
                        pg::Seen::Other if f[0] == b'C' => pg::build(b'3', b""),
                        pg::Seen::Other => {
                            ok = false;
                            pg::error("0A000", "not simulated: a batch with other statements")
                        }
                    };
                    c.send(&m).await?;
                }
                if kind == b'S' {
                    c.send(&pg::build(b'Z', &[cat.state])).await?;
                }
            }
        }
        Ok(())
    }
    /// Run a statement and send its rows; `head`: first the columns, binary or not. false = it has failed.
    async fn rows(&self, c: &mut Conn, q: &[u8], user: &str, head: Option<bool>) -> Result<bool> {
        let get = |n: &str| pg::number(q, n).unwrap_or(0);
        let w = Wanted { id: get("id"), cost_ms: get("cost_ms"), bytes: get("bytes") as usize, warn: get("warn") };
        let x = self.execute(&w).await?;
        if self.failing.load(Relaxed) {
            c.send(&pg::error("XX000", "simulated failure")).await?;
            return Ok(false);
        }
        let mut out = BytesMut::with_capacity(128 << 10);
        head.into_iter().for_each(|b| out.extend_from_slice(&pg::columns(&COLUMNS, b)));
        let mut row = BytesMut::with_capacity(ROW + 200);
        for r in 0..x.rows {
            if x.interrupt && r >= x.rows / 2 {
                out.extend_from_slice(&pg::error("57014", "canceling statement due to user request"));
                c.send(&out).await?;
                return Ok(false);
            }
            row.clear();
            row.put_u16(COLUMNS.len() as u16);
            self.values(&w, &x, r, user, |v| pg::put_str(&mut row, v));
            let sum = xxh3_64(&row[2..]);
            pg::put_str(&mut row, format!("{sum:016x}").as_bytes());
            pg::put(&mut out, b'D', &row);
            if out.len() > 100 << 10 {
                c.send(&out).await?;
                out.clear();
            }
        }
        if w.warn > 0 {
            out.extend_from_slice(&pg::notice("simulated warning"));
        }
        pg::put(&mut out, b'C', format!("SELECT {}\0", x.rows).as_bytes());
        c.send(&out).await?;
        Ok(true)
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
    /// `p`: the row, for PostgreSQL after the number of columns.
    pub fn row(&mut self, p: &[u8], id: u64, user: &str, pg: bool) -> Result<(), String> {
        #[allow(clippy::type_complexity)]
        let (len, get): (usize, for<'a> fn(&mut &'a [u8]) -> Option<&'a [u8]>) =
            if pg { (4, pg::get_str) } else { (1, wire::get_str) };
        let body = p.len().checked_sub(16 + len).ok_or("short row")?;
        if format!("{:016x}", xxh3_64(&p[..body])).as_bytes() != &p[body + len..] {
            return Err("checksum is wrong".into());
        }
        let mut b = p;
        let mut num = || -> Option<u64> { std::str::from_utf8(get(&mut b)?).ok()?.parse().ok() };
        let v: Vec<u64> = (0..6).map_while(|_| num()).collect();
        let [rid, seq, total, exec, started, done] = v[..] else { return Err("unreadable row".into()) };
        let usr = get(&mut b).unwrap_or_default();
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
