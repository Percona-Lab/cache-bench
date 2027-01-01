//! What is tested. Each scenario prepares a load, disturbs it, and turns the answers and the database's log into numbers.

mod memory;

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
        name: "H3",
        title: "Many results stored together expire together",
        params: &[
            ("keys", "2000", "different queries"),
            ("rate", "4000", "requests per second"),
            ("cost_ms", "50", "time the query runs"),
            ("ttl_ms", "3000", "time to live"),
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
        name: "H8",
        title: "Clients lose interest: how much is refreshed for nobody?",
        params: &[
            ("keys", "100", "different queries"),
            ("rate", "1000", "requests per second"),
            ("cost_ms", "20", "time the query runs"),
            ("ttl_ms", "1000", "time to live"),
            ("secs", "4", "length of the load; then twice as long without"),
        ],
    },
    Scenario {
        name: "H9",
        title: "The query runs longer than its result may live",
        params: &[
            ("rate", "500", "requests per second"),
            ("cost_ms", "600", "time the query runs"),
            ("ttl_ms", "200", "time to live"),
            ("bytes", "2000", "size of the result"),
            ("secs", "8", "length"),
        ],
    },
    Scenario {
        name: "H10",
        title: "The database answers with errors for a while",
        params: &[
            ("keys", "20", "different queries"),
            ("rate", "1000", "requests per second"),
            ("cost_ms", "20", "time the query runs"),
            ("ttl_ms", "1000", "time to live"),
            ("fail_s", "3", "how long it fails"),
            ("secs", "4", "length before, and after"),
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
        name: "M3",
        title: "Many results used only once, during a steady load of popular ones",
        params: &[
            ("once_rate", "1000", "queries per second that are never repeated"),
            ("once_bytes", "16000", "size of their results"),
            ("fill_pct", "70", "size of all popular results, % of the cache"),
            ("rate", "1000", "requests per second"),
            ("median_bytes", "8000", "size of the popular results"),
            ("median_cost_ms", "10", "time their queries run"),
            ("zipf", "0.9", "popularity: 0 = all the same"),
            ("secs", "10", "length before, and during"),
            ("ttl_ms", "3600000", "time to live"),
        ],
    },
    Scenario {
        name: "M7",
        title: "Many clients read large results slowly: how much is held in memory?",
        params: &[
            ("clients", "50", "clients"),
            ("bytes", "20000000", "size of a result"),
            ("read_rate", "5000000", "bytes per second that each client reads"),
            ("cached", "0", "1: ask for caching"),
            ("same", "0", "1: all ask for the same result"),
            ("settle_s", "5", "time after that"),
            ("ttl_ms", "3600000", "time to live"),
        ],
    },
    Scenario {
        name: "M9",
        title: "Memory really used for many small results, compared with the configured size",
        params: &[
            ("bytes", "200", "size of a result"),
            ("fill", "2", "data stored, as a multiple of the cache size"),
            ("clients", "32", "connections"),
            ("ttl_ms", "3600000", "time to live"),
        ],
    },
    Scenario {
        name: "M10",
        title: "A full cache where results of very different size replace each other all the time",
        params: &[
            ("median_bytes", "1000", "size of the results"),
            ("sigma", "1.5", "spread of the sizes; 1.5: 5% are more than 12 times the median"),
            ("rounds", "10", "how often new data of the size of the cache comes"),
            ("clients", "32", "connections"),
            ("ttl_ms", "3600000", "time to live"),
        ],
    },
    Scenario {
        name: "M11",
        title: "Almost everything expires, a few results stay in use: is the memory given back?",
        params: &[
            ("median_bytes", "1000", "size of the results"),
            ("sigma", "1", "spread of the sizes"),
            ("fill", "1", "data stored, as a multiple of the cache size"),
            ("rate", "500", "requests per second for the results that stay in use, one in 20"),
            ("clients", "32", "connections that fill the cache"),
            ("ttl_ms", "20000", "time to live"),
            ("settle_s", "20", "time after the last one expired"),
        ],
    },
    Scenario {
        name: "M12",
        title: "The size of the results changes: small, large, and small again",
        params: &[
            ("small_bytes", "300", "size of a small result"),
            ("large_bytes", "50000", "size of a large one"),
            ("fill", "2", "data stored each time, as a multiple of the cache size"),
            ("clients", "32", "connections"),
            ("ttl_ms", "3600000", "time to live"),
        ],
    },
    Scenario {
        name: "M13",
        title: "Memory for many connections, and after they are closed",
        params: &[
            ("clients", "5000", "connections"),
            ("bytes", "20000", "size of the one result that each asks for"),
            ("settle_s", "10", "time after they are closed"),
            ("ttl_ms", "3600000", "time to live"),
        ],
    },
    Scenario {
        name: "M14",
        title: "Statements that differ in more than their values: what does it cost to know them?",
        params: &[
            ("patterns", "50000", "different statements"),
            ("bytes", "200", "size of a result"),
            ("clients", "32", "connections"),
            ("limit_s", "120", "stop after this time"),
            ("ttl_ms", "3600000", "time to live"),
        ],
    },
    Scenario {
        name: "M15",
        title: "Light load for a while: memory of a small server's cache",
        params: &[
            ("rate", "50", "requests per second"),
            ("keys", "1000", "different queries"),
            ("median_bytes", "2000", "size of the results"),
            ("large_rate", "0.5", "queries per second that are not repeated and have a large result"),
            ("large_bytes", "3000000", "its size"),
            ("ttl_ms", "5000", "time to live"),
            ("secs", "60", "length"),
        ],
    },
    Scenario {
        name: "M16",
        title: "A large cache from empty to full, reads, many results expire at once, and new ones come",
        params: &[
            ("median_bytes", "1000", "size of the results"),
            ("sigma", "1", "spread of the sizes"),
            ("fill", "1.3", "data stored, as a multiple of the cache size"),
            ("clients", "64", "connections"),
            ("rate", "500", "requests per second for 1000 popular results, all the time"),
            ("secs", "15", "length of the random reads from the full cache"),
            ("expire_pct", "50", "part that expires at the same moment, if a statement can have its own time to live"),
            ("expire_at_s", "60", "when, from the start"),
            ("ttl_ms", "14400000", "time to live of the others; of all, if a statement cannot have its own"),
            ("settle_s", "20", "time after they expired"),
            ("hook", "", "program to run when the cache is full, after the expiry, and at the end"),
        ],
    },
    Scenario {
        name: "F1",
        title: "The cache is restarted under load, and the database cannot carry the load alone",
        params: &[
            ("keys", "2000", "different queries"),
            ("rate", "2000", "requests per second"),
            ("cost_ms", "40", "time the query runs"),
            ("db_workers", "16", "statements the database runs at the same time; 16 x 40 ms = 400 per second"),
            ("ttl_ms", "20000", "time to live"),
            ("timeout_ms", "1000", "after this the client gives up and disconnects"),
            ("retries", "3", "how often it tries again"),
            ("secs", "20", "length after the restart"),
        ],
    },
    Scenario {
        name: "F2",
        title: "The database becomes slow for a while",
        params: &[
            ("keys", "500", "different queries"),
            ("rate", "1000", "requests per second"),
            ("cost_ms", "10", "time the query runs"),
            ("db_workers", "16", "statements the database runs at the same time"),
            ("ttl_ms", "2000", "time to live"),
            ("slower_ms", "500", "added to each query while it is slow"),
            ("slow_s", "5", "how long it is slow"),
            ("timeout_ms", "1000", "after this the client gives up and disconnects"),
            ("retries", "3", "how often it tries again"),
            ("secs", "10", "length after that"),
        ],
    },
    Scenario {
        name: "P1",
        title: "Speed: clients that send the next request as soon as they have the answer",
        params: &[
            ("clients", "64", "connections"),
            ("keys", "1000", "different queries"),
            ("bytes", "1000", "size of the result"),
            ("cached", "1", "0: do not ask for caching, to see what the cache costs"),
            ("ttl_ms", "3600000", "time to live"),
            ("secs", "5", "length"),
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
    pub mem_mb: f64,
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
    /// Memory of the cache in MB, the highest value of each second from its start.
    pub memory_mb: Vec<f64>,
}

struct Run {
    origin: Arc<Origin>,
    tap: Arc<Tap>,
    target: Running,
    p: Params,
    mem: Arc<parking_lot::Mutex<Vec<(u64, u64)>>>,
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
    let origin = Origin::new(num("db_workers")? as usize, t.postgresql);
    let l = TcpListener::bind("127.0.0.1:0").await?;
    let origin_addr = l.local_addr()?.to_string();
    tokio::spawn(origin.clone().serve(l));
    let tap = Arc::new(Tap { pg: t.postgresql, ..Default::default() });
    let port = free_port()?;
    tokio::spawn(tap.clone().serve(TcpListener::bind(("127.0.0.1", port)).await?, origin_addr));
    let target = Running::start(t, port, num("cache_mb")? << 20, num("ttl_ms")?).await?;
    origin.log.lock().clear();
    tap.log.lock().clear();
    let mem: Arc<parking_lot::Mutex<Vec<(u64, u64)>>> = Arc::default();
    let stop = Arc::new(AtomicBool::new(false));
    if let Some(pid) = target.pid() {
        let (mem, stop) = (mem.clone(), stop.clone());
        std::thread::spawn(move || {
            while !stop.load(Relaxed) {
                mem.lock().push((now_us(), crate::target::group_usage(pid).0));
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
        memory_mb: vec![],
    };
    let mut r = Run { origin, tap, target, p, mem, stop: stop.clone(), out };
    let x = match s.name {
        "H1" | "H9" => r.h1().await,
        "H3" => r.h3().await,
        "H8" => r.h8().await,
        "H10" => r.h10().await,
        "M3" => r.m3().await,
        "F1" | "F2" => r.f1_f2(s.name == "F1").await,
        "P1" => r.p1().await,
        "M7" => r.m7().await,
        "M9" => r.m9().await,
        "M10" => r.m10().await,
        "M11" => r.m11().await,
        "M12" => r.m12().await,
        "M13" => r.m13().await,
        "M14" => r.m14().await,
        "M15" => r.m15().await,
        "M16" => r.m16().await,
        "H4" => r.h4().await,
        "H6" => r.h6().await,
        "M1" => r.m1().await,
        "C1" => r.c1().await,
        "C5" => r.c5().await,
        "C6" => r.c6().await,
        _ => unreachable!(),
    };
    if let Some(pid) = r.target.pid() {
        let (end, all) = (crate::target::group_usage(pid).0, r.mem.lock().clone());
        let first = all.first().copied().unwrap_or_default();
        let peak = all.iter().map(|m| m.1).max().unwrap_or(0).max(end);
        for (k, v) in [("mem_start_mb", first.1), ("mem_peak_mb", peak), ("mem_end_mb", end)] {
            r.put(k, v as f64 / MB);
        }
        for (t, b) in all {
            let (sec, mb) = (((t - first.0) / 1_000_000) as usize, (b as f64 / MB * 10.0).round() / 10.0);
            if r.out.memory_mb.len() <= sec {
                r.out.memory_mb.resize(sec + 1, 0.0);
            }
            r.out.memory_mb[sec] = r.out.memory_mb[sec].max(mb);
        }
    }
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
    fn peak_mem(&self, from: u64, to: u64) -> f64 {
        self.mem.lock().iter().filter(|x| x.0 >= from && x.0 < to).map(|x| x.1).max().unwrap_or(0) as f64 / MB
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
        let mut lag: Vec<u64> =
            all.iter().filter(|a| a.ok() && a.first).map(|a| a.sent.saturating_sub(a.due)).collect();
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
        for (t, b) in self.mem.lock().iter() {
            if let Some(s) = m.get_mut(&sec(*t)) {
                s.0.mem_mb = s.0.mem_mb.max((*b as f64 / MB * 10.0).round() / 10.0);
            }
        }
        self.out.seconds = m
            .into_iter()
            .map(|(k, (s, mut v))| Second { second: k, p50_ms: pct(&mut v, 0.5), p99_ms: pct(&mut v, 0.99), ..s })
            .collect();
    }

    async fn h1(&mut self) -> Result<()> {
        let q = Query { id: 1, cost_ms: self.n("cost_ms"), bytes: self.n("bytes"), warn: false, ..Default::default() };
        let pool = self.pool(20_000);
        let expect = (self.f("rate") * q.cost_ms as f64 / 1000.0 * 1.2) as usize;
        pool.warm(expect.clamp(32, 4000)).await?;
        pool.run(9, q, now_us(), Reader::Normal).await;
        let from = now_us() + 50_000;
        let to = from + self.n("secs") * 1_000_000;
        let load = Load { stream: 0, rate: self.f("rate"), from, to, seed: self.n("seed"), retries: 0 };
        let all = collect(load.start(&pool, move |_| q)).await;
        self.seconds(&all, from);
        self.basics(&all, false);
        let ex = self.execs(|i| i == 1, from, to);
        // At least one per TTL is needed to never exceed it, and there is no point in more than one at a time.
        let ideal = ((to - from) as f64 / 1000.0 / self.f("ttl_ms").max(self.f("cost_ms"))).max(1.0);
        self.put("executions", ex.len() as f64);
        self.put("executions_needed", ideal);
        self.put("extra_factor", ex.len() as f64 / ideal);
        self.put("peak_same_query_at_db", peak(&ex) as f64);
        self.put("from_cache_pct", 100.0 * all.iter().filter(|a| cached(a)).count() as f64 / all.len().max(1) as f64);
        self.latency("", &all.iter().filter(|a| a.ok()).collect::<Vec<_>>());
        Ok(())
    }

    async fn h4(&mut self) -> Result<()> {
        let q = Query { id: 1, cost_ms: self.n("cost_ms"), bytes: self.n("bytes"), warn: false, ..Default::default() };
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
        let q = Query { id: 1, cost_ms: self.n("cost_ms"), bytes, warn: !large, ..Default::default() };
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
        Ok(())
    }

    /// Fill the cache with results of different size, cost and popularity.
    async fn popular(&mut self, pool: &Arc<Pool>) -> Arc<Vec<Query>> {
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
            popular.push(Query { id, cost_ms, bytes, warn: false, ..Default::default() });
        }
        self.put("popular_results", popular.len() as f64);
        // The most popular last, then ask for all once more: some caches admit only at the second request.
        popular.reverse();
        fill_cache(pool, &popular, 2).await;
        popular.reverse();
        Arc::new(popular)
    }

    async fn m1(&mut self) -> Result<()> {
        let cache = self.n("cache_mb") << 20;
        let pool = self.pool(5000);
        pool.warm(200).await?;
        let popular = self.popular(&pool).await;
        let n = popular.len();
        let secs = self.n("secs") * 1_000_000;
        let from = now_us() + 100_000;
        let mid = from + secs;
        let to = mid + secs;
        let zipf = Zipf::new(n, self.f("zipf"));
        let load = Load { stream: 0, rate: self.f("rate"), from, to, seed: self.n("seed"), retries: 0 };
        let list = popular.clone();
        let rx = load.start(&pool, move |r| list[zipf.pick(r)]);
        let q = Query {
            id: 1 << 40,
            cost_ms: 100,
            bytes: (cache as f64 * self.f("large_pct") / 100.0) as u64,
            ..Default::default()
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
        self.damage(n, from, mid, to);
        self.put("large_mb", q.bytes as f64 / MB);
        self.put("large_executions", self.execs(|i| i == q.id, 0, u64::MAX).len() as f64);
        self.latency("before_", &all.iter().filter(|a| a.due < mid).collect::<Vec<_>>());
        self.latency("after_", &all.iter().filter(|a| a.due >= mid).collect::<Vec<_>>());
        self.latency("large_", &large.iter().collect::<Vec<_>>());
        self.put("mem_before_mb", self.peak_mem(from, mid));
        all.extend(large);
        self.basics(&all, false);
        Ok(())
    }

    /// What happened to the popular results after `mid`, compared with before.
    fn damage(&mut self, n: usize, from: u64, mid: u64, to: u64) {
        let part = |a: u64, b: u64| {
            let e = self.execs(|i| i <= n as u64, a, b);
            let ids: HashSet<u64> = e.iter().map(|e| e.id).collect();
            let ms = e.iter().map(|e| e.done.saturating_sub(e.started)).sum::<u64>() as f64 / 1000.0;
            (e.len() as f64, ms, ids.len() as f64)
        };
        let (before, after) = (part(from, mid), part(mid, to));
        self.put("popular_executions_before", before.0);
        self.put("popular_executions_after", after.0);
        self.put("damage_db_ms", after.1 - before.1);
        self.put("popular_fetched_again_pct", 100.0 * after.2 / n as f64);
    }

    async fn m3(&mut self) -> Result<()> {
        let pool = self.pool(5000);
        pool.warm(200).await?;
        let popular = self.popular(&pool).await;
        let n = popular.len();
        let secs = self.n("secs") * 1_000_000;
        let from = now_us() + 100_000;
        let (mid, to) = (from + secs, from + 2 * secs);
        let zipf = Zipf::new(n, self.f("zipf"));
        let seed = self.n("seed");
        let list = popular.clone();
        let rx = Load { stream: 0, rate: self.f("rate"), from, to, seed, retries: 0 }
            .start(&pool, move |r| list[zipf.pick(r)]);
        let (mut id, bytes) = (1 << 40, self.n("once_bytes"));
        let once = Load { stream: 1, rate: self.f("once_rate"), from: mid, to, seed: seed + 1, retries: 0 };
        let once = once.start(&pool, move |_| {
            id += 1;
            Query { id, cost_ms: 5, bytes, warn: false, ..Default::default() }
        });
        let (mut all, once) = tokio::join!(collect(rx), collect(once));
        self.seconds(&all, mid);
        self.damage(n, from, mid, to);
        self.put("once_mb", once.iter().map(|a| a.q.bytes).sum::<u64>() as f64 / MB);
        self.latency("before_", &all.iter().filter(|a| a.due < mid).collect::<Vec<_>>());
        self.latency("after_", &all.iter().filter(|a| a.due >= mid).collect::<Vec<_>>());
        all.extend(once);
        self.basics(&all, false);
        Ok(())
    }

    async fn h3(&mut self) -> Result<()> {
        let (keys, cost_ms) = (self.n("keys"), self.n("cost_ms"));
        let pool = self.pool(8000);
        pool.warm(500).await?;
        let q = move |id| Query { id, cost_ms, bytes: 2000, warn: false, ..Default::default() };
        let mut js = tokio::task::JoinSet::new();
        for i in 1..=keys {
            let pool = pool.clone();
            js.spawn(async move { pool.run(9, q(i), now_us(), Reader::Normal).await });
        }
        js.join_all().await;
        let from = now_us() + 50_000;
        let to = from + self.n("secs") * 1_000_000;
        let load = Load { stream: 0, rate: self.f("rate"), from, to, seed: self.n("seed"), retries: 0 };
        let all = collect(load.start(&pool, move |r| q(r.u64(1..=keys)))).await;
        self.seconds(&all, from);
        self.basics(&all, false);
        let ex = self.execs(|_| true, from, to);
        self.put("executions", ex.len() as f64);
        self.put("peak_at_db", peak(&ex) as f64);
        let mean = ex.iter().map(|e| e.done.min(to) - e.arrived.min(to)).sum::<u64>() as f64 / (to - from) as f64;
        self.put("mean_at_db", mean);
        self.latency("", &all.iter().collect::<Vec<_>>());
        Ok(())
    }

    async fn h8(&mut self) -> Result<()> {
        let (keys, cost_ms, secs) = (self.n("keys"), self.n("cost_ms"), self.n("secs") * 1_000_000);
        let pool = self.pool(2000);
        pool.warm(100).await?;
        let from = now_us() + 50_000;
        let to = from + secs;
        let load = Load { stream: 0, rate: self.f("rate"), from, to, seed: self.n("seed"), retries: 0 };
        let pick = move |r: &mut fastrand::Rng| Query {
            id: r.u64(1..=keys),
            cost_ms,
            bytes: 2000,
            warn: false,
            ..Default::default()
        };
        let all = collect(load.start(&pool, pick)).await;
        tokio::time::sleep(Duration::from_micros(2 * secs)).await;
        self.seconds(&all, from);
        self.basics(&all, false);
        let useful: HashSet<u64> = all.iter().filter(|a| a.ok()).map(|a| a.exec).collect();
        let during = self.execs(|_| true, from, to).len();
        let after = self.execs(|_| true, to, u64::MAX).len();
        self.put("executions", (during + after) as f64);
        self.put("executions_after_last_request", after as f64);
        self.put("never_shown_to_anyone", (during + after).saturating_sub(useful.len()) as f64);
        self.latency("", &all.iter().collect::<Vec<_>>());
        Ok(())
    }

    async fn h10(&mut self) -> Result<()> {
        let (keys, cost_ms, ttl) = (self.n("keys"), self.n("cost_ms"), self.n("ttl_ms") * 1000);
        let pool = self.pool(4000);
        pool.warm(200).await?;
        let from = now_us() + 50_000;
        let fail = from + self.n("secs") * 1_000_000;
        let good = fail + self.n("fail_s") * 1_000_000;
        let to = good + self.n("secs") * 1_000_000;
        let load = Load { stream: 0, rate: self.f("rate"), from, to, seed: self.n("seed"), retries: 0 };
        let pick = move |r: &mut fastrand::Rng| Query {
            id: r.u64(1..=keys),
            cost_ms,
            bytes: 2000,
            warn: false,
            ..Default::default()
        };
        let rx = load.start(&pool, pick);
        sleep_until(fail).await;
        self.origin.failing.store(true, Relaxed);
        sleep_until(good).await;
        self.origin.failing.store(false, Relaxed);
        let good = now_us();
        let all = collect(rx).await;
        self.seconds(&all, fail);
        self.basics(&all, true);
        let rate = |a: u64, b: u64| self.execs(|_| true, a, b).len() as f64 / (b - a) as f64 * 1e6;
        let (before, during) = (rate(from + ttl, fail), rate(fail, good));
        self.put("executions_per_s_before", before);
        self.put("executions_per_s_failing", during);
        let served = all.iter().filter(|a| a.due >= fail && a.due < good && a.ok()).count();
        let asked = all.iter().filter(|a| a.due >= fail && a.due < good).count();
        self.put("served_while_failing_pct", 100.0 * served as f64 / asked.max(1) as f64);
        let last_error = all.iter().filter(|a| !a.ok()).map(|a| a.due).max().unwrap_or(good);
        self.put("errors_after_repair_ms", last_error.saturating_sub(good) as f64 / 1000.0);
        // Errors that were already on their way are fine; stored ones are not.
        if last_error > good + cost_ms * 1000 + 100_000 {
            self.fail("clients still get errors although the database works again".into());
        }
        self.out.pass.get_or_insert(true);
        Ok(())
    }

    async fn f1_f2(&mut self, restart: bool) -> Result<()> {
        let (keys, cost_ms) = (self.n("keys"), self.n("cost_ms"));
        let pool = self.pool(20_000);
        pool.warm(200).await?;
        let q = move |id| Query { id, cost_ms, bytes: 2000, warn: false, ..Default::default() };
        fill_cache(&pool, &(1..=keys).map(q).collect::<Vec<_>>(), 1).await;
        let from = now_us() + 50_000;
        let mid = from + 3_000_000;
        let end = if restart { mid } else { mid + self.n("slow_s") * 1_000_000 };
        let to = end + self.n("secs") * 1_000_000;
        let zipf = Zipf::new(keys as usize, 0.9);
        let load = Load { stream: 0, rate: self.f("rate"), from, to, seed: self.n("seed"), retries: self.n("retries") };
        let rx = load.start(&pool, move |r| q(zipf.pick(r) as u64 + 1));
        sleep_until(mid).await;
        if restart {
            self.target.restart()?;
        } else {
            self.origin.slower_ms.store(self.n("slower_ms"), Relaxed);
            sleep_until(end).await;
            self.origin.slower_ms.store(0, Relaxed);
        }
        let all = collect(rx).await;
        self.seconds(&all, end);
        self.basics(&all, true);
        let fin: Vec<&Answer> = all.iter().filter(|a| a.last).collect();
        self.put("attempts_per_request", all.len() as f64 / fin.len().max(1) as f64);
        let lost = |a: u64, b: u64| {
            let v: Vec<_> = fin.iter().filter(|x| x.due >= a && x.due < b).collect();
            100.0 * v.iter().filter(|x| !x.ok()).count() as f64 / v.len().max(1) as f64
        };
        let (before, after) = (lost(from, mid), lost(mid, to));
        self.put("given_up_before_pct", before);
        self.put("given_up_after_pct", after);
        // Healthy: 99% of the requests of this 100 ms succeed within 2 query times. Recovered: healthy until the end.
        let step = 100_000;
        let ok = |t: u64| {
            let v: Vec<_> = fin.iter().filter(|x| x.due >= t && x.due < t + step).collect();
            let good = v.iter().filter(|x| x.ok() && x.latency() < 2 * cost_ms * 1000 + 20_000).count();
            good as f64 >= 0.99 * v.len() as f64
        };
        let mut t = to - step;
        while t > end && ok(t) {
            t -= step;
        }
        let recovered = t < to - 10 * step;
        self.put("recovered", recovered as u8 as f64);
        self.put(
            "recovery_ms",
            if recovered { t.saturating_sub(end) as f64 / 1000.0 } else { (to - end) as f64 / 1000.0 },
        );
        let ex = self.execs(|_| true, mid, to);
        self.put("executions_after", ex.len() as f64);
        self.put("peak_at_db", peak(&ex) as f64);
        self.latency("after_", &fin.iter().filter(|a| a.due >= mid).copied().collect::<Vec<_>>());
        Ok(())
    }

    async fn m9(&mut self) -> Result<()> {
        let (bytes, clients) = (self.n("bytes"), self.n("clients") as usize);
        let pool = self.pool(clients);
        pool.warm(clients).await?;
        let empty = self.target.pid().map(|p| crate::target::group_usage(p).0).unwrap_or(0);
        let from = now_us();
        // At least 400 bytes per result are needed for the query text, column descriptions and bookkeeping.
        let n = (self.f("fill") * self.f("cache_mb") * MB / (bytes as f64 + 400.0)) as u64;
        let q = move |id| Query { id, cost_ms: 0, bytes, warn: false, ..Default::default() };
        fill_cache(&pool, &(1..=n).map(q).collect::<Vec<_>>(), 1).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        // How many of them are still there? Looks at a sample.
        let to = now_us();
        let mut js = tokio::task::JoinSet::new();
        for i in 0..1000 {
            let pool = pool.clone();
            js.spawn(async move { pool.run(0, q(1 + i * n / 1000), now_us(), Reader::Normal).await });
        }
        let all = js.join_all().await;
        self.basics(&all, false);
        let kept = all.iter().filter(|a| cached(a)).count() as f64 / 1000.0 * n as f64;
        let used = self.peak_mem(from, to) - empty as f64 / MB;
        self.put("results", n as f64);
        self.put("still_cached", kept);
        self.put("mem_growth_mb", used);
        self.put("mem_per_cache_mb", used / self.f("cache_mb"));
        self.put("bytes_per_cached_result", used * MB / kept.max(1.0));
        Ok(())
    }

    async fn p1(&mut self) -> Result<()> {
        let (keys, bytes, clients) = (self.n("keys"), self.n("bytes"), self.n("clients") as usize);
        let q = move |id| Query { id, cost_ms: 0, bytes, warn: false, ..Default::default() };
        if self.n("cached") == 0 {
            self.target.ep.prefix = String::new();
        }
        let pool = self.pool(clients);
        pool.warm(clients).await?;
        fill_cache(&pool, &(1..=keys).map(q).collect::<Vec<_>>(), 2).await;
        let cpu = |r: &Run| (r.target.pid().map(|p| crate::target::group_usage(p).1).unwrap_or(0.0), own_cpu());
        let from = now_us();
        let to = from + self.n("secs") * 1_000_000;
        let c0 = cpu(self);
        let mut js = tokio::task::JoinSet::new();
        for i in 0..clients {
            let pool = pool.clone();
            js.spawn(async move {
                let mut r = fastrand::Rng::with_seed(i as u64);
                let mut v = vec![];
                while now_us() < to {
                    v.push(pool.run(0, q(r.u64(1..=keys)), now_us(), Reader::Normal).await);
                }
                v
            });
        }
        let all: Vec<Answer> = js.join_all().await.into_iter().flatten().collect();
        let c1 = cpu(self);
        let n = all.len() as f64;
        self.basics(&all, false);
        self.put("requests_per_s", n / (now_us() - from).min(to - from) as f64 * 1e6);
        self.put("from_cache_pct", 100.0 * all.iter().filter(|a| cached(a)).count() as f64 / n.max(1.0));
        self.latency("", &all.iter().collect::<Vec<_>>());
        self.put("cache_cpu_us_per_request", (c1.0 - c0.0) * 1e6 / n);
        self.put("driver_cpu_us_per_request", (c1.1 - c0.1) * 1e6 / n);
        Ok(())
    }

    async fn c1(&mut self) -> Result<()> {
        let (keys, cost_ms) = (self.n("keys"), self.n("cost_ms"));
        let pool = self.pool(5000);
        pool.warm(100).await?;
        let from = now_us() + 50_000;
        let to = from + self.n("secs") * 1_000_000;
        let load = Load { stream: 0, rate: self.f("rate"), from, to, seed: self.n("seed"), retries: 0 };
        let zipf = Zipf::new(keys as usize, 0.8);
        let pick = move |r: &mut fastrand::Rng| Query {
            id: zipf.pick(r) as u64 + 1,
            cost_ms,
            bytes: 2000,
            warn: false,
            ..Default::default()
        };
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
            all.extend(
                together(&pool, n, |i| Query {
                    id: i as u64 + 1,
                    cost_ms: 5,
                    bytes: 1000,
                    warn: false,
                    ..Default::default()
                })
                .await,
            );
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
        let q = |i: usize| Query { id: i as u64 + 1, cost_ms: 5, bytes, warn: false, ..Default::default() };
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

async fn sleep_until(t: u64) {
    tokio::time::sleep(Duration::from_micros(t.saturating_sub(now_us()))).await;
}

/// Ask for everything `rounds` times, 32 at a time, in order.
async fn fill_cache(pool: &Arc<Pool>, list: &[Query], rounds: usize) {
    let next = Arc::new(AtomicU64::new(0));
    let list = Arc::new(list.to_vec());
    let mut js = tokio::task::JoinSet::new();
    for _ in 0..32 {
        let (next, list, pool) = (next.clone(), list.clone(), pool.clone());
        js.spawn(async move {
            loop {
                let i = next.fetch_add(1, Relaxed) as usize;
                if i >= rounds * list.len() {
                    return;
                }
                pool.run(9, list[i % list.len()], now_us(), Reader::Normal).await;
            }
        });
    }
    js.join_all().await;
}

/// CPU time of this program in seconds.
fn own_cpu() -> f64 {
    let mut u: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
    let t = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    t(u.ru_utime) + t(u.ru_stime)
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
