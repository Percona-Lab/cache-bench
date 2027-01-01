//! Sends the load and judges every answer.

use crate::now_us;
use crate::origin::Check;
use crate::pg;
use crate::wire::{self, Conn};
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc};

#[derive(Clone, Debug)]
pub struct Endpoint {
    pub addr: String,
    pub user: String,
    pub password: String,
    /// Put before each statement; asks for caching.
    pub prefix: String,
    /// The same with "{ttl_ms}" in it, if each statement can have its own time to live.
    pub own_ttl: Option<String>,
    /// PostgreSQL, not MySQL.
    pub pg: bool,
}
impl Endpoint {
    fn sql(&self, q: &Query) -> String {
        match &self.own_ttl {
            Some(p) if q.ttl_ms > 0 => q.sql(&p.replace("{ttl_ms}", &q.ttl_ms.to_string())),
            _ => q.sql(&self.prefix),
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Query {
    pub id: u64,
    pub cost_ms: u64,
    pub bytes: u64,
    pub warn: bool,
    /// Makes the text differ in more than its values, 0 = no.
    pub pattern: u64,
    /// Where the target allows it: a time to live only for this statement, 0 = no.
    pub ttl_ms: u64,
}
impl Query {
    pub fn sql(&self, prefix: &str) -> String {
        let Query { id, cost_ms, bytes, warn, .. } = self;
        let pattern = if self.pattern > 0 { format!(" AND x{}=0", self.pattern) } else { String::new() };
        let select = if prefix.contains("SELECT ") { "" } else { "SELECT " };
        format!(
            "{prefix}{select}* FROM obj WHERE id={id} AND cost_ms={cost_ms} AND bytes={bytes} AND warn={}{pattern}",
            *warn as u8
        )
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    Ok,
    /// An error message from the server or proxy.
    Error(String),
    /// The connection broke, or could not be made.
    Closed,
    Timeout,
    /// Complete according to the protocol, but not the right answer.
    Wrong(String),
}

#[derive(Clone, Debug)]
pub struct Answer {
    pub stream: u8,
    pub q: Query,
    /// When the request was due. Latency counts from here.
    pub due: u64,
    pub sent: u64,
    pub end: u64,
    pub outcome: Outcome,
    /// False if the client tried again after this failure.
    pub last: bool,
    /// False for repeated attempts.
    pub first: bool,
    /// Execution that made the result, 0 if unknown.
    pub exec: u64,
    pub exec_started: u64,
    pub exec_done: u64,
}
impl Answer {
    pub fn ok(&self) -> bool {
        self.outcome == Outcome::Ok
    }
    pub fn latency(&self) -> u64 {
        self.end - self.due
    }
}

/// How a client reads.
#[derive(Clone, Copy, Debug)]
pub enum Reader {
    Normal,
    /// This many bytes per second.
    Slow(u64),
}

pub struct Pool {
    pub ep: Endpoint,
    idle: Mutex<Vec<Conn>>,
    slots: Semaphore,
    timeout: Duration,
}

impl Pool {
    pub fn new(ep: Endpoint, max: usize, timeout: Duration) -> Arc<Self> {
        Arc::new(Pool { ep, idle: Mutex::default(), slots: Semaphore::new(max), timeout })
    }
    pub async fn connect(&self) -> anyhow::Result<Conn> {
        let mut c = Conn::connect(&self.ep.addr, self.ep.pg).await?;
        c.login(&self.ep.user, &self.ep.password, "bench").await?;
        Ok(c)
    }
    /// Open connections in advance, so that logins are not part of the measurement.
    pub async fn warm(&self, n: usize) -> anyhow::Result<()> {
        let have = self.idle.lock().len();
        for _ in have..n {
            let c = self.connect().await?;
            self.idle.lock().push(c);
        }
        Ok(())
    }
    pub fn give(&self, c: Vec<Conn>) {
        self.idle.lock().extend(c);
    }
    pub async fn run(&self, stream: u8, q: Query, due: u64, reader: Reader) -> Answer {
        let mut a = Answer {
            stream,
            q,
            due,
            sent: now_us(),
            end: 0,
            outcome: Outcome::Closed,
            last: true,
            first: true,
            exec: 0,
            exec_started: 0,
            exec_done: 0,
        };
        let work = async {
            let _slot = self.slots.acquire().await;
            let idle = self.idle.lock().pop();
            let mut c = match idle {
                Some(c) => c,
                None => match self.connect().await {
                    Ok(c) => c,
                    Err(_) => return,
                },
            };
            a.sent = now_us();
            if ask(&mut c, &self.ep, &mut a, reader).await.is_ok() {
                self.idle.lock().push(c);
            } else {
                a.outcome = Outcome::Closed;
            }
        };
        if tokio::time::timeout(self.timeout, work).await.is_err() {
            a.outcome = Outcome::Timeout;
        }
        a.end = now_us();
        a
    }
}

async fn ask(c: &mut Conn, ep: &Endpoint, a: &mut Answer, reader: Reader) -> std::io::Result<()> {
    let sql = ep.sql(&a.q);
    match ep.pg {
        true => c.send(&pg::query(&sql)).await?,
        false => c.command(wire::COM_QUERY, sql.as_bytes()).await?,
    }
    let (mut chk, mut eofs, mut bad) = (Check::default(), 0, None);
    let (mut read, mut failed) = (0, None);
    loop {
        let p = c.need().await?;
        read += p.len() as u64;
        if let Reader::Slow(rate) = reader
            && read > rate / 20
        {
            tokio::time::sleep(Duration::from_micros(read * 1_000_000 / rate)).await;
            read = 0;
        }
        if ep.pg {
            match p[0] {
                b'Z' => break,
                b'E' => failed = Some(pg::error_of(&p[5..]).0),
                b'D' if bad.is_none() => {
                    bad = chk.row(p.get(7..).unwrap_or_default(), a.q.id, &ep.user, true).err();
                }
                _ => {}
            }
            continue;
        }
        let p = p.slice(4..);
        if p.first() == Some(&0xff) {
            failed = Some(wire::err_code(&p).to_string());
            break;
        }
        if wire::is_eof(&p) {
            eofs += 1;
            if eofs == 2 {
                break;
            }
        } else if eofs == 1 && bad.is_none() {
            bad = chk.row(&p, a.q.id, &ep.user, false).err();
        } else if eofs == 0 && p.first() == Some(&0) {
            bad = Some("no result set".to_string());
            break;
        }
    }
    if let Some(code) = failed {
        a.outcome = Outcome::Error(code);
        return Ok(());
    }
    (a.exec, a.exec_started, a.exec_done) = (chk.exec, chk.started, chk.done);
    a.outcome = match bad.or_else(|| chk.end().err()) {
        None => Outcome::Ok,
        Some(e) => Outcome::Wrong(e),
    };
    Ok(())
}

/// Requests at random times with a fixed average rate, whether or not earlier ones were answered.
pub struct Load {
    pub stream: u8,
    /// Per second.
    pub rate: f64,
    pub from: u64,
    pub to: u64,
    pub seed: u64,
    /// How often a client tries again after a failure.
    pub retries: u64,
}

impl Load {
    /// Starts the load. The receiver ends when the last answer is there.
    pub fn start(
        self,
        pool: &Arc<Pool>,
        mut pick: impl FnMut(&mut fastrand::Rng) -> Query + Send + 'static,
    ) -> mpsc::UnboundedReceiver<Answer> {
        let (tx, rx) = mpsc::unbounded_channel();
        let (pool, rt) = (pool.clone(), tokio::runtime::Handle::current());
        // A thread of its own: timers of the async runtime are only accurate to a millisecond.
        std::thread::spawn(move || {
            let mut r = fastrand::Rng::with_seed(self.seed);
            let mut due = self.from as f64;
            loop {
                due += -(1.0 - r.f64()).ln() / self.rate * 1e6;
                let at = due as u64;
                if at >= self.to {
                    return;
                }
                let q = pick(&mut r);
                loop {
                    let left = at.saturating_sub(now_us());
                    match left {
                        0 => break,
                        1..=200 => std::hint::spin_loop(),
                        _ => std::thread::sleep(Duration::from_micros(left - 150)),
                    }
                }
                let (pool, tx) = (pool.clone(), tx.clone());
                rt.spawn(async move {
                    for n in 0..=self.retries {
                        let mut a = pool.run(self.stream, q, at, Reader::Normal).await;
                        a.last = a.ok() || n == self.retries;
                        a.first = n == 0;
                        let last = a.last;
                        let _ = tx.send(a);
                        if last {
                            break;
                        }
                    }
                });
            }
        });
        rx
    }
}

pub async fn collect(mut rx: mpsc::UnboundedReceiver<Answer>) -> Vec<Answer> {
    let mut v = vec![];
    while let Some(a) = rx.recv().await {
        v.push(a);
    }
    v
}

/// Zipf distribution over 0..n.
pub struct Zipf(Vec<f64>);
impl Zipf {
    pub fn new(n: usize, theta: f64) -> Self {
        let mut sum = 0.0;
        let mut v: Vec<f64> = (1..=n)
            .map(|i| {
                sum += 1.0 / (i as f64).powf(theta);
                sum
            })
            .collect();
        v.iter_mut().for_each(|x| *x /= sum);
        Zipf(v)
    }
    pub fn pick(&self, r: &mut fastrand::Rng) -> usize {
        let x = r.f64();
        self.0.partition_point(|c| *c < x).min(self.0.len() - 1)
    }
}

/// Log-normal value that is always the same for the same id.
pub fn lognormal(id: u64, salt: u64, median: f64, sigma: f64) -> f64 {
    let mut r = fastrand::Rng::with_seed(id.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ salt);
    let z = (-2.0 * (1.0 - r.f64()).ln()).sqrt() * (std::f64::consts::TAU * r.f64()).cos();
    median * (sigma * z).exp()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn distributions() {
        let z = Zipf::new(1000, 1.0);
        let mut r = fastrand::Rng::with_seed(3);
        let hot = (0..100_000).filter(|_| z.pick(&mut r) == 0).count();
        assert!((12_000..15_000).contains(&hot), "{hot}"); // 1/H(1000) = 13.4%
        let mut v: Vec<f64> = (0..10_001).map(|i| lognormal(i, 1, 100.0, 1.0)).collect();
        v.sort_by(f64::total_cmp);
        assert!((90.0..110.0).contains(&v[5000]), "{}", v[5000]);
        assert!((240.0..300.0).contains(&v[8413]), "{}", v[8413]); // one sigma: e
        assert_eq!(lognormal(5, 1, 100.0, 1.0), lognormal(5, 1, 100.0, 1.0));
    }
}
