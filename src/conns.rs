//! Many connections that are idle most of the time: how fast they open, and how long their queries take.

use crate::driver::Query;
use crate::now_us;
use crate::pg;
use crate::wire::{self, Conn};
use anyhow::{Context, Result};
use bytes::BytesMut;
use parking_lot::Mutex;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;
use tokio::net::TcpSocket;
use tokio::sync::{Semaphore, watch};

#[derive(clap::Args, Clone)]
pub struct Opts {
    /// Proxy or database
    to: SocketAddr,
    /// Connections
    #[arg(short, default_value_t = 1000)]
    n: usize,
    /// Local addresses to connect from; each gives about 28,000 connections with the usual settings of Linux
    #[arg(long, value_delimiter = ',')]
    from: Vec<IpAddr>,
    /// Logins at the same time
    #[arg(long, default_value_t = 64)]
    opening: usize,
    /// Seconds between two queries of a connection. 0 = no queries
    #[arg(long, default_value_t = 5.0)]
    every: f64,
    /// Seconds after all are open
    #[arg(long, default_value_t = 20)]
    hold: u64,
    /// Different queries
    #[arg(long, default_value_t = 1000)]
    keys: u64,
    #[arg(long, default_value_t = 1)]
    cost_ms: u64,
    #[arg(long, default_value_t = 200)]
    bytes: u64,
    /// Put before each statement
    #[arg(long, default_value = "")]
    prefix: String,
    /// Another statement for all
    #[arg(long)]
    sql: Option<String>,
    #[arg(long, default_value = "bench")]
    user: String,
    #[arg(long, default_value = "", env = "BENCH_PASSWORD")]
    password: String,
    #[arg(long, default_value = "bench")]
    db: String,
    #[arg(long)]
    postgresql: bool,
}

#[derive(Default)]
struct Sums {
    open: AtomicU64,
    refused: AtomicU64,
    failed: AtomicU64,
    took: Mutex<Vec<u32>>,
    first: Mutex<Option<String>>,
}

async fn open(o: &Opts, i: usize) -> Result<Conn> {
    let s = if o.to.is_ipv4() { TcpSocket::new_v4()? } else { TcpSocket::new_v6()? };
    if let Some(ip) = o.from.get(i % o.from.len().max(1)) {
        // Choose the port when the destination is known, so that a port can be used for several.
        unsafe {
            let on: libc::c_int = 1;
            use std::os::fd::AsRawFd;
            libc::setsockopt(s.as_raw_fd(), libc::SOL_IP, libc::IP_BIND_ADDRESS_NO_PORT, (&raw const on).cast(), 4);
        }
        s.bind(SocketAddr::new(*ip, 0))?;
    }
    let mut c = Conn::new(s.connect(o.to).await.context("connect")?, o.postgresql);
    c.login(&o.user, &o.password, &o.db).await?;
    c.buf = BytesMut::new();
    Ok(c)
}

async fn ask(c: &mut Conn, sql: &[u8]) -> Result<()> {
    if c.pg {
        c.send(&pg::build(b'Q', &[sql, b"\0"].concat())).await?;
        loop {
            let f = c.need().await?;
            match f[0] {
                b'E' => anyhow::bail!("{:?}", pg::error_of(&f[5..])),
                b'Z' => break,
                _ => {}
            }
        }
        c.buf = BytesMut::new();
        return Ok(());
    }
    c.command(wire::COM_QUERY, sql).await?;
    let mut eofs = 0;
    while eofs < 2 {
        let p = c.packet().await?;
        match p.first() {
            Some(&0xff) => anyhow::bail!("{}", String::from_utf8_lossy(&p[3..])),
            Some(&0) if eofs == 0 => return Ok(()),
            _ => eofs += wire::is_eof(&p) as u32,
        }
    }
    c.buf = BytesMut::new();
    Ok(())
}

pub async fn run(o: Opts) -> Result<()> {
    let (o, sums) = (Arc::new(o), Arc::new(Sums::default()));
    let (stop, stopped) = watch::channel(false);
    let slots = Arc::new(Semaphore::new(o.opening));
    let begin = now_us();
    for i in 0..o.n {
        let slot = slots.clone().acquire_owned().await?;
        let (o, sums, mut stopped) = (o.clone(), sums.clone(), stopped.clone());
        tokio::spawn(async move {
            let r = tokio::time::timeout(Duration::from_secs(30), open(&o, i)).await;
            drop(slot);
            let mut c = match r.map_err(Into::into).and_then(|r| r) {
                Ok(c) => c,
                Err(e) => {
                    sums.refused.fetch_add(1, Relaxed);
                    sums.first.lock().get_or_insert(format!("{e:#}"));
                    return;
                }
            };
            sums.open.fetch_add(1, Relaxed);
            let work = async {
                if o.every == 0.0 {
                    return std::future::pending::<Result<()>>().await;
                }
                let every = Duration::from_secs_f64(o.every);
                let mut t =
                    tokio::time::interval_at(tokio::time::Instant::now() + every.mul_f64(fastrand::f64()), every);
                t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    t.tick().await;
                    let q = Query {
                        id: fastrand::u64(1..=o.keys),
                        cost_ms: o.cost_ms,
                        bytes: o.bytes,
                        ..Default::default()
                    };
                    let sql = o.sql.clone().unwrap_or_else(|| q.sql(&o.prefix));
                    let at = now_us();
                    ask(&mut c, sql.as_bytes()).await?;
                    sums.took.lock().push((now_us() - at) as u32);
                }
            };
            tokio::select! {
                r = work => if let Err(e) = r {
                    sums.failed.fetch_add(1, Relaxed);
                    sums.open.fetch_sub(1, Relaxed);
                    sums.first.lock().get_or_insert(format!("{e:#}"));
                },
                _ = stopped.changed() => {}
            }
        });
    }
    drop(slots.acquire_many(o.opening as u32).await?);
    let s = (now_us() - begin) as f64 / 1e6;
    let (n, no) = (sums.open.load(Relaxed), sums.refused.load(Relaxed));
    println!("{n} connections open after {s:.1} s ({:.0} per second), {no} refused", n as f64 / s);
    let mut left = o.hold;
    while left > 0 {
        let step = left.min(10);
        sums.took.lock().clear();
        tokio::time::sleep(Duration::from_secs(step)).await;
        left -= step;
        let mut l = std::mem::take(&mut *sums.took.lock());
        l.sort_unstable();
        let at = |q: f64| l.get(((l.len().max(1) - 1) as f64 * q) as usize).map_or(0.0, |x| *x as f64 / 1000.0);
        println!(
            "{} open  {:.0} queries/s  ms: p50 {:.2}  p95 {:.2}  p99 {:.2}  p99.9 {:.2}  max {:.1}  failed {}",
            sums.open.load(Relaxed),
            l.len() as f64 / step as f64,
            at(0.5),
            at(0.95),
            at(0.99),
            at(0.999),
            at(1.0),
            sums.failed.load(Relaxed)
        );
    }
    if let Some(e) = &*sums.first.lock() {
        println!("first error: {e}");
    }
    stop.send_replace(true);
    Ok(())
}
