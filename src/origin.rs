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
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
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
        while let Some(f) = c.frame().await? {
            let p = f.slice(4..);
            match p.first() {
                Some(&wire::COM_QUIT) | None => break,
                Some(&wire::COM_QUERY) => self.query(&mut c, &p[1..], &user).await?,
                Some(&wire::COM_CHANGE_USER) => user = wire::change_user(&mut c, &p).await?,
                Some(&(wire::COM_PING | wire::COM_INIT_DB | wire::COM_RESET)) => c.send_packet(1, wire::ok()).await?,
                Some(n) => c.send_packet(1, &wire::err(1047, &format!("command {n} is not simulated"))).await?,
            }
        }
        Ok(())
    }
    async fn query(&self, c: &mut Conn, q: &[u8], user: &str) -> Result<()> {
        let Some(id) = wire::number(q, b" id=").filter(|_| q.windows(8).any(|w| w == b"FROM obj")) else {
            return self.other(c, q).await;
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
        if cost > 0 {
            tokio::time::sleep(Duration::from_millis(cost)).await;
        }
        let done = now_us();
        self.log.lock()[no - 1].done = done;
        drop(permit);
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
            wire::put_packet(&mut out, &mut seq, &row);
            if out.len() > 100 << 10 {
                c.send(&out).await?;
                out.clear();
            }
        }
        wire::put_packet(&mut out, &mut seq, &wire::eof(warn));
        Ok(c.send(&out).await?)
    }
    /// What proxies and connectors ask on their own: SELECT gets one row with "1", everything else OK.
    async fn other(&self, c: &mut Conn, q: &[u8]) -> Result<()> {
        let word: Vec<u8> =
            q.iter().skip_while(|c| !c.is_ascii_alphabetic()).take(4).map(u8::to_ascii_lowercase).collect();
        if !matches!(&word[..], b"sele" | b"show") {
            return Ok(c.send_packet(1, wire::ok()).await?);
        }
        let (mut out, mut seq) = (BytesMut::new(), 1u8);
        for p in [&[1][..], &wire::column("v"), &wire::eof(0), &[1, b'1'], &wire::eof(0)] {
            wire::put_packet(&mut out, &mut seq, p);
        }
        Ok(c.send(&out).await?)
    }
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
