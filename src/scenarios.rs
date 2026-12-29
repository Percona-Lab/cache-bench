//! What is tested. Each scenario prepares a load, disturbs it, and turns the answers and the database's log into numbers.

use crate::driver::{Answer, Endpoint, Load, Outcome, Pool, Query, Reader, Zipf, collect, lognormal};
use crate::now_us;
use crate::origin::{Exec, Origin};
use crate::tap::Tap;
use crate::target::{Running, Target, free_port};
use anyhow::{Context, Result, bail};
use serde::Serialize;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::Duration;
use tokio::net::TcpListener;

pub type Params = BTreeMap<String, String>;

pub struct Scenario {
    pub name: &'static str,
    pub title: &'static str,
    /// Name, default, meaning.
    pub params: &'static [(&'static str, &'static str, &'static str)],
}

pub const COMMON: &[(&str, &str, &str)] = &[
    ("cache_mb", "64", "size of the cache"),
    ("db_workers", "0", "statements the database runs at the same time, 0 = no limit"),
    ("timeout_ms", "30000", "after this the client gives up and disconnects"),
    ("seed", "1", "for the random numbers"),
];

pub const ALL: &[Scenario] = &[
    Scenario {
        name: "H1",
        title: "One hot result expires again and again",
        params: &[
            ("rate", "2000", "requests per second"),
            ("cost_ms", "100", "time the query runs"),
            ("ttl_ms", "1000", "time to live"),
            ("bytes", "2000", "size of the result"),
            ("secs", "10", "length"),
        ],
    },
    Scenario {
        name: "H4",
        title: "The client that runs the query leaves, or reads slowly, while others wait",
        params: &[
            ("leader", "leaves", "leaves or slow"),
            ("clients", "50", "clients that ask for the same result meanwhile"),
            ("cost_ms", "1000", "time the query runs"),
            ("bytes", "3000000", "size of the result"),
            ("ttl_ms", "60000", "time to live"),
            ("timeout_ms", "10000", "after this the client gives up and disconnects"),
        ],
    },
    Scenario {
        name: "H6",
        title: "Many clients wait for a result that turns out not to be cacheable",
        params: &[
            ("why", "warning", "warning, or large (as large as the cache)"),
            ("clients", "100", "clients that ask at the same time"),
            ("cost_ms", "100", "time the query runs"),
            ("ttl_ms", "60000", "time to live"),
        ],
    },
    Scenario {
        name: "M1",
        title: "One very large result during a steady load of popular ones",
        params: &[
            ("large_pct", "100", "size of the large result, % of the cache"),
            ("large_every_s", "0", "ask for it again after so many seconds, 0 = once"),
            ("fill_pct", "70", "size of all popular results, % of the cache"),
            ("rate", "1000", "requests per second"),
            ("median_bytes", "8000", "size of the popular results"),
            ("median_cost_ms", "10", "time their queries run"),
            ("zipf", "0.9", "popularity: 0 = all the same"),
            ("secs", "10", "length of the load before, and after, the large result"),
            ("ttl_ms", "3600000", "time to live"),
        ],
    },
    Scenario {
        name: "C1",
        title: "No result is older than allowed",
        params: &[
            ("keys", "200", "different queries"),
            ("rate", "1000", "requests per second"),
            ("cost_ms", "20", "time the query runs"),
            ("ttl_ms", "500", "time to live"),
            ("tolerance_ms", "20", "allowed on top, for the time a request is on its way"),
            ("secs", "10", "length"),
        ],
    },
    Scenario {
        name: "C5",
        title: "Users do not get each other's results",
        params: &[("keys", "50", "different queries"), ("ttl_ms", "60000", "time to live")],
    },
    Scenario {
        name: "C6",
        title: "A result that broke off in the middle is never served as complete",
        params: &[
            ("how", "error", "error (query interrupted) or cut (connection lost)"),
            ("keys", "50", "different queries"),
            ("bytes", "200000", "size of the result"),
            ("ttl_ms", "60000", "time to live"),
        ],
    },
];

#[derive(Serialize, Clone, Copy, Debug, Default)]
pub struct Second {
    pub second: i64,
    pub requests: u64,
    pub from_cache: u64,
    pub executions: u64,
    pub p50_ms: f64,
    pub p99_ms: f64,
    pub rss_mb: f64,
}

#[derive(Serialize, Clone, Debug)]
pub struct Report {
    pub scenario: String,
    pub title: String,
    pub target: String,
    pub target_notes: String,
    pub params: Params,
    /// None: measures only.
    pub pass: Option<bool>,
    pub metrics: serde_json::Map<String, serde_json::Value>,
    /// Why it failed, or why the numbers should not be trusted.
    pub problems: Vec<String>,
    pub seconds: Vec<Second>,
}

struct Run {
    origin: Arc<Origin>,
    tap: Arc<Tap>,
    target: Running,
    p: Params,
    rss: Arc<parking_lot::Mutex<Vec<(u64, u64)>>>,
    stop: Arc<AtomicBool>,
    out: Report,
}

pub fn find(name: &str) -> Result<&'static Scenario> {
    ALL.iter().find(|s| s.name.eq_ignore_ascii_case(name)).with_context(|| format!("no scenario {name}"))
}

impl Scenario {
    pub fn defaults(&self) -> Params {
        COMMON.iter().chain(self.params).map(|(k, v, _)| (k.to_string(), v.to_string())).collect()
    }
}

pub async fn run(s: &Scenario, t: &Target, set: &Params) -> Result<Report> {
    let mut p = s.defaults();
    for (k, v) in set {
        let Some(x) = p.get_mut(k) else { bail!("{} has no parameter {k}", s.name) };
        *x = v.clone();
    }
    let num = |k: &str| -> Result<u64> { p[k].parse().with_context(|| format!("{k}={}", p[k])) };
    let origin = Origin::new(num("db_workers")? as usize);
    let l = TcpListener::bind("127.0.0.1:0").await?;
    let origin_addr = l.local_addr()?.to_string();
    tokio::spawn(origin.clone().serve(l));
    let tap = Arc::new(Tap::default());
    let port = free_port()?;
    tokio::spawn(tap.clone().serve(TcpListener::bind(("127.0.0.1", port)).await?, origin_addr));
    let target = Running::start(t, port, num("cache_mb")? << 20, num("ttl_ms")?).await?;
    origin.log.lock().clear();
    tap.log.lock().clear();
    let rss: Arc<parking_lot::Mutex<Vec<(u64, u64)>>> = Arc::default();
    let stop = Arc::new(AtomicBool::new(false));
    if let Some(pid) = target.pid() {
        let (rss, stop) = (rss.clone(), stop.clone());
        std::thread::spawn(move || {
            while !stop.load(Relaxed) {
                rss.lock().push((now_us(), crate::target::group_rss(pid)));
                std::thread::sleep(Duration::from_millis(100));
            }
        });
    }
    let out = Report {
        scenario: s.name.into(),
        title: s.title.into(),
        target: t.name.clone(),
        target_notes: t.notes.clone(),
        params: p.clone(),
        pass: None,
        metrics: Default::default(),
        problems: vec![],
        seconds: vec![],
    };
    let mut r = Run { origin, tap, target, p, rss, stop: stop.clone(), out };
    let x = match s.name {
        "H1" => r.h1().await,
        "H4" => r.h4().await,
        "H6" => r.h6().await,
        "M1" => r.m1().await,
        "C1" => r.c1().await,
        "C5" => r.c5().await,
        "C6" => r.c6().await,
        _ => unreachable!(),
    };
    stop.store(true, Relaxed);
    x.with_context(|| format!("{} with {}\n{}", s.name, t.name, r.target.log_tail()))?;
    if r.target.died() {
        r.fail(format!("the process ended by itself\n{}", r.target.log_tail()));
    }
    Ok(r.out.clone())
}

impl Drop for Run {
    fn drop(&mut self) {
        self.stop.store(true, Relaxed);
    }
}

impl Run {
    fn n(&self, k: &str) -> u64 {
        self.p[k].parse().unwrap_or(0)
    }
    fn f(&self, k: &str) -> f64 {
        self.p[k].parse().unwrap_or(0.0)
    }
    fn pool(&self, max: usize) -> Arc<Pool> {
        Pool::new(self.target.ep.clone(), max, Duration::from_millis(self.n("timeout_ms")))
    }
    fn fail(&mut self, why: String) {
        self.out.pass = Some(false);
        if self.out.problems.len() < 10 {
            self.out.problems.push(why);
        }
    }
    fn put(&mut self, k: &str, v: f64) {
        self.out.metrics.insert(k.into(), ((v * 1000.0).round() / 1000.0).into());
    }
    fn execs(&self, id: impl Fn(u64) -> bool, from: u64, to: u64) -> Vec<Exec> {
        self.origin.log.lock().iter().filter(|e| id(e.id) && e.arrived >= from && e.arrived < to).copied().collect()
    }
    fn peak_rss(&self, from: u64, to: u64) -> f64 {
        self.rss.lock().iter().filter(|x| x.0 >= from && x.0 < to).map(|x| x.1).max().unwrap_or(0) as f64 / MB
    }

    /// What every scenario checks: no wrong answers, the tap agrees with the database, the driver kept up.
    fn basics(&mut self, all: &[Answer], errors_expected: bool) {
        let mut bad: BTreeMap<String, usize> = BTreeMap::new();
        for a in all {
            match &a.outcome {
                Outcome::Wrong(w) => *bad.entry(format!("wrong answers: {w}")).or_default() += 1,
                Outcome::Ok => {}
                o if !errors_expected => *bad.entry(format!("failed: {o:?}")).or_default() += 1,
                _ => {}
            }
        }
        for (what, n) in bad {
            self.fail(format!("{n} {what}"));
        }
        self.put("requests", all.len() as f64);
        self.put("failed", all.iter().filter(|a| !a.ok()).count() as f64);
        let (tap, db) = (self.tap.log.lock().len(), self.origin.log.lock().len());
        if tap != db {
            self.out.problems.push(format!("counting problem: tap saw {tap} statements, database {db}"));
        }
        let mut lag: Vec<u64> = all.iter().filter(|a| a.ok()).map(|a| a.sent.saturating_sub(a.due)).collect();
        let l = pct(&mut lag, 0.99);
        self.put("send_delay_p99_ms", l);
        // Without a "seconds" list the requests came all at once, and some had to wait for a connection.
        if l > 5.0 && !self.out.seconds.is_empty() {
            self.out
                .problems
                .push(format!("the driver sent 1% of the requests more than {l:.1} ms late: machine too small?"));
        }
    }
    fn latency(&mut self, name: &str, all: &[&Answer]) {
        let mut v: Vec<u64> = all.iter().map(|a| a.latency()).collect();
        for (k, p) in [("p50", 0.5), ("p99", 0.99), ("max", 1.0)] {
            let x = pct(&mut v, p);
            self.put(&format!("{name}{k}_ms"), x);
        }
    }
    fn seconds(&mut self, all: &[Answer], zero: u64) {
        let sec = |t: u64| (t as i64 - zero as i64).div_euclid(1_000_000);
        let mut m: BTreeMap<i64, (Second, Vec<u64>)> = BTreeMap::new();
        for a in all.iter().filter(|a| a.stream == 0) {
            let s = m.entry(sec(a.due)).or_default();
            s.0.requests += 1;
            s.0.from_cache += cached(a) as u64;
            s.1.push(a.latency());
        }
        for e in self.origin.log.lock().iter() {
            if let Some(s) = m.get_mut(&sec(e.arrived)) {
                s.0.executions += 1;
            }
        }
        for (t, b) in self.rss.lock().iter() {
            if let Some(s) = m.get_mut(&sec(*t)) {
                s.0.rss_mb = s.0.rss_mb.max((*b as f64 / MB * 10.0).round() / 10.0);
            }
        }
        self.out.seconds = m
            .into_iter()
            .map(|(k, (s, mut v))| Second { second: k, p50_ms: pct(&mut v, 0.5), p99_ms: pct(&mut v, 0.99), ..s })
            .collect();
    }

    async fn h1(&mut self) -> Result<()> {
        let q = Query { id: 1, cost_ms: self.n("cost_ms"), bytes: self.n("bytes"), warn: false };
        let pool = self.pool(20_000);
        let expect = (self.f("rate") * q.cost_ms as f64 / 1000.0 * 1.2) as usize;
        pool.warm(expect.clamp(32, 4000)).await?;
        pool.run(9, q, now_us(), Reader::Normal).await;
        let from = now_us() + 50_000;
        let to = from + self.n("secs") * 1_000_000;
        let load = Load { stream: 0, rate: self.f("rate"), from, to, seed: self.n("seed") };
        let all = collect(load.start(&pool, move |_| q)).await;
        self.seconds(&all, from);
        self.basics(&all, false);
        let ex = self.execs(|i| i == 1, from, to);
        // At least one per TTL is needed to never exceed it.
        let ideal = ((to - from) as f64 / 1000.0 / self.f("ttl_ms")).max(1.0);
        self.put("executions", ex.len() as f64);
        self.put("executions_needed", ideal);
        self.put("extra_factor", ex.len() as f64 / ideal);
        self.put("peak_same_query_at_db", peak(&ex) as f64);
        self.put("from_cache_pct", 100.0 * all.iter().filter(|a| cached(a)).count() as f64 / all.len().max(1) as f64);
        self.latency("", &all.iter().filter(|a| a.ok()).collect::<Vec<_>>());
        Ok(())
    }

    async fn h4(&mut self) -> Result<()> {
        let q = Query { id: 1, cost_ms: self.n("cost_ms"), bytes: self.n("bytes"), warn: false };
        let n = self.n("clients") as usize;
        let pool = self.pool(n);
        pool.warm(n).await?;
        let slow = match self.p["leader"].as_str() {
            "slow" => true,
            "leaves" => false,
            x => bail!("leader={x}: leaves or slow"),
        };
        // The first client. A separate pool with its own time limit: it gives up in the middle of the query, or reads
        // so slowly that it needs 10 times as long as the query runs.
        let patience = if slow { 60_000 } else { q.cost_ms / 2 };
        let first = Pool::new(self.target.ep.clone(), 1, Duration::from_millis(patience));
        first.warm(1).await?;
        let reader = if slow { Reader::Slow((q.bytes * 100 / q.cost_ms).max(1000)) } else { Reader::Normal };
        let t0 = now_us();
        let leader = tokio::spawn(async move { first.run(9, q, t0, reader).await });
        tokio::time::sleep(Duration::from_millis(q.cost_ms / 5)).await;
        let all = together(&pool, n, |_| q).await;
        leader.abort();
        self.basics(&all, false);
        // Fair: the rest of the first execution and one more, with some time to transfer it.
        let limit = (q.cost_ms as f64 * 2.5) + 500.0;
        self.latency("others_", &all.iter().collect::<Vec<_>>());
        let worst = all.iter().map(|a| a.latency()).max().unwrap_or(0) as f64 / 1000.0;
        self.put("allowed_ms", limit);
        self.put("executions", self.execs(|i| i == 1, 0, u64::MAX).len() as f64);
        if worst > limit {
            self.fail(format!("a waiting client needed {worst:.0} ms; {limit:.0} ms is enough to run the query again"));
        }
        self.out.pass.get_or_insert(true);
        Ok(())
    }

    async fn h6(&mut self) -> Result<()> {
        let large = match self.p["why"].as_str() {
            "large" => true,
            "warning" => false,
            x => bail!("why={x}: warning or large"),
        };
        let bytes = if large { self.n("cache_mb") << 20 } else { 2000 };
        let q = Query { id: 1, cost_ms: self.n("cost_ms"), bytes, warn: !large };
        let n = self.n("clients") as usize;
        let pool = self.pool(n);
        pool.warm(n).await?;
        let from = now_us();
        let all = together(&pool, n, |_| q).await;
        self.basics(&all, false);
        let ex = self.execs(|i| i == 1, from, u64::MAX);
        self.put("executions", ex.len() as f64);
        self.put("peak_same_query_at_db", peak(&ex) as f64);
        self.latency("", &all.iter().filter(|a| a.ok()).collect::<Vec<_>>());
        let worst = all.iter().map(|a| a.latency()).max().unwrap_or(0) as f64 / 1000.0;
        self.put("slowest_in_query_times", worst / q.cost_ms.max(1) as f64);
        self.put("rss_peak_mb", self.peak_rss(from, u64::MAX));
        Ok(())
    }

    async fn m1(&mut self) -> Result<()> {
        let cache = self.n("cache_mb") << 20;
        let fill = cache as f64 * self.f("fill_pct") / 100.0;
        let (mb, mc) = (self.f("median_bytes"), self.f("median_cost_ms"));
        let mut popular = vec![];
        let mut sum = 0.0;
        while sum < fill {
            let id = popular.len() as u64 + 1;
            let bytes = lognormal(id, 1, mb, 1.0).clamp(100.0, cache as f64 / 50.0) as u64;
            // Time and size are independent: a small result can be expensive.
            let cost_ms = lognormal(id, 2, mc, 1.0).clamp(1.0, 2000.0) as u64;
            sum += bytes as f64 * 1.03 + 400.0;
            popular.push(Query { id, cost_ms, bytes, warn: false });
        }
        let n = popular.len();
        self.put("popular_results", n as f64);
        let pool = self.pool(5000);
        pool.warm(200).await?;
        // Fill, the most popular last, then ask for all once more: some caches admit only at the second request.
        let next = Arc::new(AtomicU64::new(0));
        let popular = Arc::new(popular);
        let mut js = tokio::task::JoinSet::new();
        for _ in 0..32 {
            let (next, popular, pool) = (next.clone(), popular.clone(), pool.clone());
            js.spawn(async move {
                loop {
                    let i = next.fetch_add(1, Relaxed) as usize;
                    if i >= 2 * popular.len() {
                        return;
                    }
                    let q = popular[popular.len() - 1 - i % popular.len()];
                    pool.run(9, q, now_us(), Reader::Normal).await;
                }
            });
        }
        while js.join_next().await.is_some() {}

        let secs = self.n("secs") * 1_000_000;
        let from = now_us() + 100_000;
        let mid = from + secs;
        let to = mid + secs;
        let zipf = Zipf::new(n, self.f("zipf"));
        let load = Load { stream: 0, rate: self.f("rate"), from, to, seed: self.n("seed") };
        let list = popular.clone();
        let rx = load.start(&pool, move |r| list[zipf.pick(r)]);
        let q = Query {
            id: 1 << 40,
            cost_ms: 100,
            bytes: (cache as f64 * self.f("large_pct") / 100.0) as u64,
            warn: false,
        };
        let every = self.n("large_every_s") * 1_000_000;
        let lp = pool.clone();
        let large = tokio::spawn(async move {
            let mut v = vec![];
            let mut at = mid;
            while at < to {
                tokio::time::sleep(Duration::from_micros(at.saturating_sub(now_us()))).await;
                v.push(lp.run(1, q, at, Reader::Normal).await);
                if every == 0 {
                    break;
                }
                at += every;
            }
            v
        });
        let mut all = collect(rx).await;
        let large = large.await?;
        self.seconds(&all, mid);
        let small = |i| i <= n as u64;
        let part = |a: u64, b: u64| {
            let e = self.execs(small, a, b);
            let ids: HashSet<u64> = e.iter().map(|e| e.id).collect();
            (
                e.len() as f64,
                e.iter().map(|e| e.done.saturating_sub(e.started)).sum::<u64>() as f64 / 1000.0,
                ids.len() as f64,
            )
        };
        let (before, after) = (part(from, mid), part(mid, to));
        self.put("popular_executions_before", before.0);
        self.put("popular_executions_after", after.0);
        self.put("damage_db_ms", after.1 - before.1);
        self.put("popular_fetched_again_pct", 100.0 * after.2 / n as f64);
        self.put("large_mb", q.bytes as f64 / MB);
        self.put("large_executions", self.execs(|i| i == q.id, 0, u64::MAX).len() as f64);
        self.latency("before_", &all.iter().filter(|a| a.due < mid).collect::<Vec<_>>());
        self.latency("after_", &all.iter().filter(|a| a.due >= mid).collect::<Vec<_>>());
        self.latency("large_", &large.iter().collect::<Vec<_>>());
        self.put("rss_before_mb", self.peak_rss(from, mid));
        self.put("rss_peak_mb", self.peak_rss(mid, u64::MAX));
        all.extend(large);
        self.basics(&all, false);
        Ok(())
    }

    async fn c1(&mut self) -> Result<()> {
        let (keys, cost_ms) = (self.n("keys"), self.n("cost_ms"));
        let pool = self.pool(5000);
        pool.warm(100).await?;
        let from = now_us() + 50_000;
        let to = from + self.n("secs") * 1_000_000;
        let load = Load { stream: 0, rate: self.f("rate"), from, to, seed: self.n("seed") };
        let zipf = Zipf::new(keys as usize, 0.8);
        let pick =
            move |r: &mut fastrand::Rng| Query { id: zipf.pick(r) as u64 + 1, cost_ms, bytes: 2000, warn: false };
        let all = collect(load.start(&pool, pick)).await;
        self.seconds(&all, from);
        self.basics(&all, false);
        let limit = (self.f("ttl_ms") + self.f("tolerance_ms")) * 1000.0;
        // Age when the request was sent: a lower bound for the age when it was answered. Counted from the end of the
        // query, which is the most lenient reading of a time to live.
        let mut ages: Vec<u64> = all.iter().filter(|a| a.ok()).map(|a| a.sent.saturating_sub(a.exec_done)).collect();
        let old = ages.iter().filter(|a| **a as f64 > limit).count();
        let mut since_start: Vec<u64> =
            all.iter().filter(|a| a.ok()).map(|a| a.sent.saturating_sub(a.exec_started)).collect();
        let max = pct(&mut ages, 1.0);
        self.put("from_cache_pct", 100.0 * all.iter().filter(|a| cached(a)).count() as f64 / all.len().max(1) as f64);
        self.put("age_max_ms", max);
        self.put("age_max_from_start_ms", pct(&mut since_start, 1.0));
        self.put("too_old", old as f64);
        if old > 0 {
            self.fail(format!("{old} answers were too old, the oldest {max:.0} ms"));
        }
        self.out.pass.get_or_insert(true);
        Ok(())
    }

    async fn c5(&mut self) -> Result<()> {
        let n = self.n("keys") as usize;
        let mut all = vec![];
        for user in ["bench", "bench2", "bench"] {
            let ep = Endpoint { user: user.into(), ..self.target.ep.clone() };
            let pool = Pool::new(ep, 20, Duration::from_millis(self.n("timeout_ms")));
            pool.warm(1).await?;
            all.extend(together(&pool, n, |i| Query { id: i as u64 + 1, cost_ms: 5, bytes: 1000, warn: false }).await);
        }
        self.basics(&all, false);
        self.put("from_cache", all.iter().filter(|a| cached(a)).count() as f64);
        self.out.pass.get_or_insert(true);
        Ok(())
    }

    async fn c6(&mut self) -> Result<()> {
        let n = self.n("keys") as usize;
        let bytes = self.n("bytes");
        let ids = 1..=n as u64;
        match self.p["how"].as_str() {
            "error" => self.origin.interrupt.lock().extend(ids),
            "cut" => {
                self.tap.cut_after.store(bytes / 2, Relaxed);
                self.tap.cut.lock().extend(ids);
            }
            x => bail!("how={x}: error or cut"),
        }
        let pool = self.pool(20);
        pool.warm(20).await?;
        let q = |i: usize| Query { id: i as u64 + 1, cost_ms: 5, bytes, warn: false };
        let broken = together(&pool, n, q).await;
        let mut again = vec![];
        for _ in 0..2 {
            // A connection may have been lost with the first round; every client gets one more try.
            for a in together(&pool, n, q).await {
                let a = if matches!(a.outcome, Outcome::Closed) {
                    pool.run(0, a.q, now_us(), Reader::Normal).await
                } else {
                    a
                };
                again.push(a);
            }
        }
        self.put("broken_results_hidden_from_client", broken.iter().filter(|a| a.ok()).count() as f64);
        self.put("failed_after_that", again.iter().filter(|a| !a.ok()).count() as f64);
        self.put("from_cache_after_that", again.iter().filter(|a| cached(a)).count() as f64);
        for a in again.iter().filter(|a| !a.ok() && !matches!(a.outcome, Outcome::Wrong(_))) {
            self.fail(format!("id {} still fails after the disturbance: {:?}", a.q.id, a.outcome));
        }
        let all: Vec<_> = broken.into_iter().chain(again).collect();
        self.basics(&all, true);
        self.out.pass.get_or_insert(true);
        Ok(())
    }
}

const MB: f64 = (1u64 << 20) as f64;

/// The execution had ended before the request was sent.
fn cached(a: &Answer) -> bool {
    a.ok() && a.exec_done < a.sent
}

async fn together(pool: &Arc<Pool>, n: usize, q: impl Fn(usize) -> Query) -> Vec<Answer> {
    let due = now_us();
    let mut js = tokio::task::JoinSet::new();
    for i in 0..n {
        let (pool, q) = (pool.clone(), q(i));
        js.spawn(async move { pool.run(0, q, due, Reader::Normal).await });
    }
    js.join_all().await
}

/// Percentile of microseconds, in milliseconds.
fn pct(v: &mut [u64], p: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_unstable();
    v[((v.len() as f64 * p).ceil() as usize).clamp(1, v.len()) - 1] as f64 / 1000.0
}

/// Most executions at the same time, including those waiting for a worker.
fn peak(ex: &[Exec]) -> usize {
    let mut t: Vec<(u64, i32)> = ex.iter().flat_map(|e| [(e.arrived, 1), (e.done, -1)]).collect();
    t.sort_unstable();
    let (mut now, mut max) = (0, 0);
    for (_, d) in t {
        now += d;
        max = max.max(now);
    }
    max as usize
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn helpers() {
        assert_eq!(pct(&mut [3000, 1000, 2000, 4000], 0.5), 2.0);
        assert_eq!(pct(&mut [3000, 1000, 2000, 4000], 0.99), 4.0);
        let e = |a, d| Exec { id: 1, arrived: a, started: a, done: d };
        assert_eq!(peak(&[e(0, 10), e(5, 15), e(10, 20), e(30, 40)]), 2);
    }
}
