//! Small caching proxies with known behaviour, good and bad. They show what each technique achieves, and that the
//! benchmark notices what it should. Not meant for any other use.

use crate::now_us;
use crate::pg;
use crate::wire::{self, Conn};
use anyhow::Result;
use bytes::Bytes;
use clap::ValueEnum;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::watch;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Herd {
    /// Every client that misses runs the query.
    None,
    /// One client runs it, the others wait. If the result cannot be cached, they all run it at once.
    Wait,
    /// Like wait, but if the result cannot be cached they run it one after another.
    Convoy,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Defect {
    None,
    /// Serves results for twice the time allowed.
    Stale,
    /// Stores what arrived before an interrupted result broke off, and serves it as complete.
    Truncated,
    /// Waiting clients are not told when the client that runs the query goes away.
    Hang,
    /// One cache for all users.
    Users,
}

#[derive(clap::Args, Debug, Clone)]
pub struct Opts {
    #[arg(long)]
    pub listen: String,
    #[arg(long)]
    pub backend: String,
    /// Capacity in bytes.
    #[arg(long)]
    pub size: u64,
    /// Largest result to store in bytes, 0 = no limit.
    #[arg(long, default_value_t = 0)]
    pub max_result: u64,
    #[arg(long, value_enum, default_value = "none")]
    pub herd: Herd,
    #[arg(long, value_enum, default_value = "none")]
    pub defect: Defect,
    /// PostgreSQL, not MySQL.
    #[arg(long)]
    pub postgresql: bool,
}

type Key = (String, Vec<u8>);
struct Entry {
    wire: Vec<Bytes>,
    size: u64,
    created: u64,
    tick: u64,
}
/// Plain LRU: makes room for whatever comes.
#[derive(Default)]
struct Lru {
    map: HashMap<Key, Entry>,
    order: BTreeMap<u64, Key>,
    size: u64,
    tick: u64,
}
impl Lru {
    fn get(&mut self, k: &Key, newer_than: u64) -> Option<Vec<Bytes>> {
        let e = self.map.get_mut(k).filter(|e| e.created >= newer_than)?;
        self.tick += 1;
        self.order.remove(&e.tick);
        e.tick = self.tick;
        self.order.insert(self.tick, k.clone());
        Some(e.wire.clone())
    }
    fn remove(&mut self, k: &Key) {
        if let Some(e) = self.map.remove(k) {
            self.order.remove(&e.tick);
            self.size -= e.size;
        }
    }
    fn put(&mut self, k: Key, wire: Vec<Bytes>, created: u64, max: u64) {
        // One copy of exactly the right size: the parts belong to larger read buffers, which would stay in memory.
        let wire = vec![Bytes::from(wire.concat().into_boxed_slice())];
        self.remove(&k);
        let size = wire.iter().map(|b| b.len() as u64).sum::<u64>() + k.1.len() as u64 + 200;
        while self.size + size > max {
            let Some((_, old)) = self.order.pop_first() else { return };
            self.remove(&old);
        }
        self.tick += 1;
        self.size += size;
        self.order.insert(self.tick, k.clone());
        self.map.insert(k, Entry { wire, size, created, tick: self.tick });
    }
}

#[derive(Clone)]
enum Flight {
    Running,
    Done(Vec<Bytes>),
    NotShareable,
}

struct Cache {
    o: Opts,
    lru: Mutex<Lru>,
    flights: Mutex<HashMap<Key, watch::Receiver<Flight>>>,
}

/// Removes the flight when dropped; the waiters notice because the sender is gone.
struct Leader<'a> {
    cache: &'a Cache,
    key: Key,
    tx: Option<watch::Sender<Flight>>,
}
impl Leader<'_> {
    fn finish(mut self, f: Flight) {
        self.cache.flights.lock().remove(&self.key);
        self.tx.take().unwrap().send_replace(f);
    }
}
impl Drop for Leader<'_> {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            if self.cache.o.defect == Defect::Hang {
                std::mem::forget(tx);
            } else {
                self.cache.flights.lock().remove(&self.key);
            }
        }
    }
}

pub async fn run(o: Opts) -> Result<()> {
    let l = TcpListener::bind(&o.listen).await?;
    let me = Arc::new(Cache { o, lru: Mutex::default(), flights: Mutex::default() });
    let mut id = 0;
    loop {
        let (s, _) = l.accept().await?;
        id += 1;
        let me = me.clone();
        tokio::spawn(async move { me.session(Conn::new(s, me.o.postgresql), id).await });
    }
}

/// What came back from the database.
struct Got {
    frames: Vec<Bytes>,
    warnings: bool,
    failed: bool,
    too_large: bool,
    /// The connection to the database broke.
    lost: Option<std::io::Error>,
}
impl Got {
    /// Failed, but looks like a complete result. Only stored with the defect `truncated`.
    fn end_early(&mut self, mut seq: u8, pg: bool) {
        self.failed = true;
        if pg {
            self.frames.extend([pg::build(b'C', b"SELECT 1\0"), pg::build(b'Z', b"I")]);
            return;
        }
        let mut b = bytes::BytesMut::new();
        wire::put_packet(&mut b, &mut seq, &wire::eof(0));
        self.frames.push(b.freeze());
    }
}

impl Cache {
    async fn session(&self, mut c: Conn, id: u32) -> Result<()> {
        let pg = self.o.postgresql;
        let user = if pg { pg::accept(&mut c, id).await?.0 } else { wire::accept(&mut c, id).await? };
        let mut back = Conn::connect(&self.o.backend, pg).await?;
        back.login(&user, "", "bench").await?;
        while let Some(f) = c.frame().await? {
            if pg {
                match f[0] {
                    b'Q' => self.query(&mut c, &mut back, &user, &f).await?,
                    b'X' => break,
                    k => anyhow::bail!("only simple queries, not {}", k as char),
                }
                continue;
            }
            match f.get(4) {
                Some(&wire::COM_QUERY) => self.query(&mut c, &mut back, &user, &f).await?,
                Some(&wire::COM_QUIT) | None => break,
                Some(_) => c.send_packet(1, wire::ok()).await?,
            }
        }
        Ok(())
    }
    async fn query(&self, c: &mut Conn, back: &mut Conn, user: &str, f: &Bytes) -> Result<()> {
        let q = &f[5..];
        let Some(ttl) = wire::number(q, b"sqlcache: ttl=") else {
            return fetch(back, c, f, 0).await?.lost.map_or(Ok(()), |e| Err(e.into()));
        };
        let ttl = if self.o.defect == Defect::Stale { ttl * 2 } else { ttl } * 1000;
        let user = if self.o.defect == Defect::Users { "" } else { user };
        let key = (user.to_string(), q.to_vec());
        let max = if self.o.max_result > 0 { self.o.max_result } else { u64::MAX };
        let mut leader = None;
        loop {
            let hit = self.lru.lock().get(&key, now_us().saturating_sub(ttl));
            if let Some(w) = hit {
                return reply(c, &w).await;
            }
            if self.o.herd == Herd::None {
                break;
            }
            let rx = {
                let mut fl = self.flights.lock();
                if let Some(rx) = fl.get(&key) {
                    Some(rx.clone())
                } else {
                    let (tx, rx) = watch::channel(Flight::Running);
                    fl.insert(key.clone(), rx);
                    leader = Some(Leader { cache: self, key: key.clone(), tx: Some(tx) });
                    None
                }
            };
            let Some(mut rx) = rx else { break };
            let end = rx.wait_for(|f| !matches!(f, Flight::Running)).await.map(|f| f.clone());
            match end {
                Ok(Flight::Done(w)) => return reply(c, &w).await,
                Ok(Flight::NotShareable) if self.o.herd == Herd::Wait => break,
                _ => {} // look again; one of the waiters takes over
            }
        }
        let created = now_us();
        let g = fetch(back, c, f, max).await?;
        let lost = g.lost;
        let broken = g.failed && !(self.o.defect == Defect::Truncated && g.frames.len() > 12);
        if broken || g.warnings || g.too_large {
            if let Some(l) = leader {
                l.finish(Flight::NotShareable);
            }
            return lost.map_or(Ok(()), |e| Err(e.into()));
        }
        self.lru.lock().put(key, g.frames.clone(), created, self.o.size);
        if let Some(l) = leader {
            l.finish(Flight::Done(g.frames));
        }
        lost.map_or(Ok(()), |e| Err(e.into()))
    }
}

async fn reply(c: &mut Conn, w: &[Bytes]) -> Result<()> {
    for b in w {
        c.send(b).await?;
    }
    Ok(())
}

/// Run the statement, send the result to the client as it arrives, and keep a copy of up to `keep` bytes.
async fn fetch(back: &mut Conn, c: &mut Conn, f: &Bytes, keep: u64) -> Result<Got> {
    back.send(f).await?;
    let mut g = Got { frames: vec![], warnings: false, failed: false, too_large: false, lost: None };
    let mut out: Vec<u8> = vec![];
    let (mut eofs, mut size, mut first, mut seq) = (0, 0, true, 0u8);
    loop {
        let x = match back.need().await {
            Ok(x) => x,
            Err(e) => {
                g.end_early(seq.wrapping_add(1), back.pg);
                g.lost = Some(e);
                return Ok(g);
            }
        };
        seq = x[3];
        let p = &x[4..];
        let mut end = false;
        if back.pg {
            match x[0] {
                b'Z' => end = true,
                b'E' if !g.failed => g.end_early(0, true),
                b'N' => g.warnings = true,
                _ => {}
            }
        } else if p.first() == Some(&0xff) {
            end = true;
            g.end_early(x[3], false);
        } else if first && p.first() == Some(&0) {
            end = true;
        } else if wire::is_eof(p) {
            eofs += 1;
            end = eofs == 2;
            g.warnings |= p[1..3] != [0, 0];
        }
        first = false;
        size += x.len() as u64;
        if size > keep {
            g.too_large = true;
            g.frames.clear();
        }
        out.extend_from_slice(&x);
        if !g.too_large && !g.failed {
            g.frames.push(x);
        }
        if end || out.len() > 64 << 10 || !back.buffered() {
            c.send(&out).await?;
            out.clear();
        }
        if end {
            return Ok(g);
        }
    }
}
