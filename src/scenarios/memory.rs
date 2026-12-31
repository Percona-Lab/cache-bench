//! Memory that the cache really uses, in situations that are hard for it.

use super::*;

/// Results of different sizes; the same id has always the same size.
fn mixed(median: f64, sigma: f64, max: f64) -> impl Fn(u64) -> Query + Copy + Send + Sync + 'static {
    move |id| Query { id, bytes: lognormal(id, 1, median, sigma).clamp(20.0, max) as u64, ..Default::default() }
}
/// Average of the same, roughly, with column descriptions and text.
fn mean(median: f64, sigma: f64) -> f64 {
    median * (sigma * sigma / 2.0).exp() + 400.0
}

impl Run {
    fn mem_now(&self) -> f64 {
        self.target.pid().map_or(0.0, |p| crate::target::group_usage(p).0 as f64 / MB)
    }
    /// Middle value of the last `secs` seconds.
    fn mem_lately(&self, secs: u64) -> f64 {
        let from = now_us().saturating_sub(secs * 1_000_000);
        let mut v: Vec<u64> = self.mem.lock().iter().filter(|x| x.0 >= from).map(|x| x.1).collect();
        v.sort_unstable();
        v.get(v.len() / 2).map_or(0.0, |x| *x as f64 / MB)
    }
    /// Ask once for each id, with all connections of the pool. Stops after `limit_s`. Returns how many were asked, and
    /// how many there were after each 100 ms.
    async fn ask_all(
        &mut self,
        pool: &Arc<Pool>,
        clients: usize,
        ids: std::ops::RangeInclusive<u64>,
        q: impl Fn(u64) -> Query + Copy + Send + Sync + 'static,
        limit_s: u64,
    ) -> (u64, Vec<(u64, u64)>) {
        let (first, last) = (*ids.start(), *ids.end());
        let until = now_us() + limit_s * 1_000_000;
        let next = Arc::new(AtomicU64::new(first));
        let bad: Arc<parking_lot::Mutex<BTreeMap<String, u64>>> = Arc::default();
        let mut js = tokio::task::JoinSet::new();
        for _ in 0..clients {
            let (next, pool, bad) = (next.clone(), pool.clone(), bad.clone());
            js.spawn(async move {
                while now_us() < until {
                    let id = next.fetch_add(1, Relaxed);
                    if id > last {
                        return;
                    }
                    let a = pool.run(9, q(id), now_us(), Reader::Normal).await;
                    if !a.ok() {
                        *bad.lock().entry(format!("{:?}", a.outcome)).or_default() += 1;
                    }
                }
            });
        }
        let mut steps = vec![(now_us(), 0)];
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        loop {
            tokio::select! {
                x = js.join_next() => if x.is_none() { break },
                _ = tick.tick() => steps.push((now_us(), next.load(Relaxed).min(last + 1) - first)),
            }
        }
        let n = next.load(Relaxed).min(last + 1) - first;
        steps.push((now_us(), n));
        let bad = std::mem::take(&mut *bad.lock());
        for (what, n) in bad {
            self.fail(format!("{n} failed while filling: {what}"));
        }
        if n < last + 1 - first {
            self.out.problems.push(format!("only {n} of {} queries in {limit_s} s", last + 1 - first));
        }
        (n, steps)
    }
    /// How many of these are still in the cache, and how many MB of data. Asks for a sample,
    /// the newest first: each miss stores a result again and pushes others out, mostly old ones.
    async fn still_there(
        &mut self,
        pool: &Arc<Pool>,
        ids: std::ops::RangeInclusive<u64>,
        q: impl Fn(u64) -> Query + Copy + Send + 'static,
    ) -> (f64, f64) {
        let (first, n) = (*ids.start(), ids.end() + 1 - ids.start());
        let step = n.div_ceil(500).max(1);
        let mut js = tokio::task::JoinSet::new();
        for id in (0..n / step).rev().map(|i| first + i * step) {
            let pool = pool.clone();
            js.spawn(async move { pool.run(9, q(id), now_us(), Reader::Normal).await });
        }
        let all = js.join_all().await;
        self.basics(&all, false);
        let there: Vec<_> = all.iter().filter(|a| cached(a)).collect();
        let one = n as f64 / all.len() as f64;
        (there.len() as f64 * one, there.iter().map(|a| a.q.bytes).sum::<u64>() as f64 / MB * one)
    }

    pub(super) async fn m7(&mut self) -> Result<()> {
        let (clients, bytes, rate) = (self.n("clients") as usize, self.n("bytes"), self.n("read_rate"));
        if self.n("cached") == 0 {
            self.target.ep.prefix = String::new();
        }
        let same = self.n("same") == 1;
        let pool = self.pool(clients);
        pool.warm(clients).await?;
        let before = self.mem_now();
        let (from, due) = (now_us(), now_us());
        let mut js = tokio::task::JoinSet::new();
        for i in 0..clients as u64 {
            let pool = pool.clone();
            let q = Query { id: if same { 1 } else { i + 1 }, bytes, ..Default::default() };
            js.spawn(async move { pool.run(0, q, due, Reader::Slow(rate)).await });
        }
        let all = js.join_all().await;
        let peak = self.peak_mem(from, now_us());
        self.basics(&all, false);
        self.latency("", &all.iter().collect::<Vec<_>>());
        self.put("read_mb", clients as f64 * bytes as f64 / MB);
        self.put("mem_growth_mb", peak - before);
        self.put("growth_mb_per_client", (peak - before) / clients as f64);
        tokio::time::sleep(Duration::from_secs(self.n("settle_s"))).await;
        let after = self.mem_lately(1);
        self.put("mem_afterwards_mb", after);
        Ok(())
    }

    pub(super) async fn m10(&mut self) -> Result<()> {
        let (clients, sigma, rounds) = (self.n("clients") as usize, self.f("sigma"), self.n("rounds"));
        let cache = self.f("cache_mb") * MB;
        let q = mixed(self.f("median_bytes"), sigma, cache / 50.0);
        let n = (cache / mean(self.f("median_bytes"), sigma)) as u64;
        let pool = self.pool(clients);
        pool.warm(clients).await?;
        let mut peaks = vec![];
        for r in 0..rounds {
            let from = now_us();
            self.ask_all(&pool, clients, r * n + 1..=(r + 1) * n, q, 600).await;
            peaks.push(self.peak_mem(from, u64::MAX).max(self.mem_now()));
        }
        let now = self.mem_now();
        // Whatever it kept came from the last rounds, or not: some keep the small ones.
        let (kept, data) = self.still_there(&pool, 1..=rounds * n, q).await;
        self.put("results_per_round", n as f64);
        for r in [2, rounds / 2, rounds] {
            if let Some(p) = peaks.get(r.max(1) as usize - 1) {
                self.put(&format!("mem_round_{r}_mb"), *p);
            }
        }
        self.put("still_cached", kept);
        self.put("data_mb", data);
        self.put("data_pct_of_mem", 100.0 * data / now.max(1.0));
        self.put("mem_per_cache_mb", peaks.iter().fold(0.0, |a: f64, b| a.max(*b)) / self.f("cache_mb"));
        Ok(())
    }

    pub(super) async fn m11(&mut self) -> Result<()> {
        let (clients, sigma) = (self.n("clients") as usize, self.f("sigma"));
        let cache = self.f("cache_mb") * MB;
        let q = mixed(self.f("median_bytes"), sigma, cache / 50.0);
        let n = (cache * self.f("fill") / mean(self.f("median_bytes"), sigma)) as u64;
        let ttl = self.n("ttl_ms") * 1000;
        let pool = self.pool(clients.max(200));
        pool.warm(clients.max(200)).await?;
        let begin = now_us();
        self.ask_all(&pool, clients, 1..=n, q, 600).await;
        let filled = now_us();
        let gone = filled + ttl;
        if filled > begin + ttl {
            self.out.problems.push("results expired before all were stored; use a longer ttl_ms".into());
        }
        // One result in 20 stays in use, all over the memory.
        let to = gone + self.n("settle_s") * 1_000_000;
        let load = Load { stream: 0, rate: self.f("rate"), from: filled, to, seed: self.n("seed"), retries: 0 };
        let all = collect(load.start(&pool, move |r| q(r.u64(0..n / 20) * 20 + 1))).await;
        self.seconds(&all, filled);
        self.basics(&all, false);
        let full = self.peak_mem(begin, begin + ttl);
        let after = self.mem_lately(2);
        self.put("results", n as f64);
        self.put("mem_full_mb", full);
        self.put("mem_afterwards_mb", after);
        self.put("kept_by_process_pct", 100.0 * after / full.max(1.0));
        let part = |a: u64, b: u64| all.iter().filter(|x| x.due >= a && x.due < b).collect::<Vec<_>>();
        self.latency("before_", &part(filled, begin + ttl));
        self.latency("expiry_", &part(begin + ttl, gone + 2_000_000));
        Ok(())
    }

    pub(super) async fn m12(&mut self) -> Result<()> {
        let clients = self.n("clients") as usize;
        let cache = self.f("cache_mb") * MB;
        let pool = self.pool(clients);
        pool.warm(clients).await?;
        let mut first = 1;
        let sizes = [("small", "small_bytes"), ("large", "large_bytes"), ("small_again", "small_bytes")];
        for (name, size) in sizes {
            let bytes = self.n(size);
            // Not all of one size, or everything would fit where something else was.
            let q = mixed(bytes as f64, 0.3, cache / 20.0);
            let n = (cache * self.f("fill") / mean(bytes as f64, 0.3)) as u64;
            let from = now_us();
            self.ask_all(&pool, clients, first..=first + n - 1, q, 600).await;
            let peak = self.peak_mem(from, u64::MAX).max(self.mem_now());
            let (_, data) = self.still_there(&pool, first..=first + n - 1, q).await;
            self.put(&format!("{name}_mem_mb"), peak);
            self.put(&format!("{name}_data_mb"), data);
            first += n;
        }
        Ok(())
    }

    pub(super) async fn m13(&mut self) -> Result<()> {
        let n = self.n("clients") as usize;
        let pool = self.pool(n);
        let (opened, conns) = (Arc::new(AtomicU64::new(0)), Arc::new(parking_lot::Mutex::new(vec![])));
        let before = self.mem_now();
        let mut js = tokio::task::JoinSet::new();
        for _ in 0..64 {
            let (opened, conns, pool) = (opened.clone(), conns.clone(), pool.clone());
            js.spawn(async move {
                while opened.fetch_add(1, Relaxed) < n as u64 {
                    let c = pool.connect().await?;
                    conns.lock().push(c);
                }
                anyhow::Ok(())
            });
        }
        while let Some(x) = js.join_next().await {
            x?.context("opening the connections")?;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        let open = self.mem_now();
        // All at the same time, so that each connection is used.
        pool.give(std::mem::take(&mut *conns.lock()));
        let bytes = self.n("bytes");
        let all = together(&pool, n, |i| Query { id: i as u64 + 1, cost_ms: 1000, bytes, ..Default::default() }).await;
        self.basics(&all, false);
        tokio::time::sleep(Duration::from_secs(2)).await;
        let used = self.mem_now();
        drop(pool);
        tokio::time::sleep(Duration::from_secs(self.n("settle_s"))).await;
        let closed = self.mem_now();
        self.put("mem_open_mb", open);
        self.put("mem_used_mb", used);
        self.put("mem_closed_mb", closed);
        self.put("kb_per_connection", (open - before) * 1024.0 / n as f64);
        self.put("kb_per_used_connection", (used - before) * 1024.0 / n as f64);
        Ok(())
    }

    pub(super) async fn m14(&mut self) -> Result<()> {
        let (n, clients, bytes) = (self.n("patterns"), self.n("clients") as usize, self.n("bytes"));
        let pool = self.pool(clients);
        pool.warm(clients).await?;
        // A full cache first: then the results themselves take no more.
        let first = (1.5 * self.f("cache_mb") * MB / (bytes as f64 + 400.0)) as u64;
        let q = move |id| Query { id, bytes, ..Default::default() };
        self.ask_all(&pool, clients, 1..=first, q, 600).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        let before = self.mem_lately(1);
        let q = move |id| Query { id, bytes, pattern: id, ..Default::default() };
        let from = now_us();
        let (done, steps) = self.ask_all(&pool, clients, first + 1..=first + n, q, self.n("limit_s")).await;
        let took = steps.last().map_or(1, |s| s.0 - steps[0].0) as f64 / 1e6;
        tokio::time::sleep(Duration::from_secs(2)).await;
        let after = self.mem_lately(1);
        self.put("patterns", done as f64);
        self.put("queries_per_s", done as f64 / took);
        self.put("mem_before_mb", before);
        self.put("mem_afterwards_mb", after);
        self.put("mem_growth_mb", self.peak_mem(from, u64::MAX) - before);
        self.put("growth_bytes_per_pattern", (after - before) * MB / (done as f64).max(1.0));
        Ok(())
    }

    pub(super) async fn m15(&mut self) -> Result<()> {
        let pool = self.pool(100);
        pool.warm(20).await?;
        let (keys, large) = (self.n("keys"), self.n("large_bytes"));
        let from = now_us() + 50_000;
        let to = from + self.n("secs") * 1_000_000;
        let q = mixed(self.f("median_bytes"), 1.0, 1e6);
        let load = Load { stream: 0, rate: self.f("rate"), from, to, seed: self.n("seed"), retries: 0 };
        let rx = load.start(&pool, move |r| q(r.u64(1..=keys)));
        // Now and then a large one.
        let mut id = 1 << 40;
        let load = Load { stream: 1, rate: self.f("large_rate"), from, to, seed: 7, retries: 0 };
        let big = load.start(&pool, move |_| {
            id += 1;
            Query { id, bytes: large, ..Default::default() }
        });
        let (mut all, big) = tokio::join!(collect(rx), collect(big));
        self.seconds(&all, from);
        self.put("popular_data_mb", (1..=keys).map(|i| q(i).bytes).sum::<u64>() as f64 / MB);
        let x = self.mem_lately(5);
        self.put("mem_at_the_end_mb", x);
        self.latency("", &all.iter().collect::<Vec<_>>());
        all.extend(big);
        self.basics(&all, false);
        Ok(())
    }

    /// Runs the command given as "hook", if any: for things that only one product has. Its arguments: the phase and the process id.
    async fn hook(&mut self, phase: &str) -> Result<()> {
        if !self.p["hook"].is_empty() {
            let mut c = std::process::Command::new(&self.p["hook"]);
            c.arg(phase).arg(self.target.pid().unwrap_or(0).to_string());
            let s = tokio::task::spawn_blocking(move || c.status()).await?.context("hook")?;
            if !s.success() {
                self.out.problems.push(format!("hook {phase}: {s}"));
            }
        }
        Ok(())
    }

    pub(super) async fn m16(&mut self) -> Result<()> {
        let (clients, sigma, bytes) = (self.n("clients") as usize, self.f("sigma"), self.f("median_bytes"));
        let cache = self.f("cache_mb") * MB;
        let q = mixed(bytes, sigma, 10e6);
        let n = (cache * self.f("fill") / mean(bytes, sigma)) as u64;
        let pool = self.pool(clients);
        pool.warm(clients).await?;
        let begin = now_us();
        let own = self.target.ep.own_ttl.is_some();
        let expiry = begin + if own { self.n("expire_at_s") * 1_000_000 } else { self.n("ttl_ms") * 1000 };
        let share = self.n("expire_pct");
        // Different results that all expire at the same moment.
        let fq = move |id: u64| {
            let short = id.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 32 & 0xffff < share * 65536 / 100;
            let left = expiry.saturating_sub(now_us()).div_ceil(1_000_000).max(1) * 1000;
            Query { ttl_ms: if short { left } else { 0 }, ..q(id) }
        };
        // Popular results, asked for from the beginning to the end: does anything disturb them?
        let hot_pool = self.pool(2000);
        hot_pool.warm(50).await?;
        let (stop, rate, seed) = (Arc::new(AtomicBool::new(false)), self.f("rate"), self.n("seed"));
        let hot = tokio::spawn({
            let stop = stop.clone();
            async move {
                let (mut from, mut all, mut parts) = (now_us() + 20_000, vec![], vec![]);
                while !stop.load(Relaxed) {
                    let load = Load { stream: 0, rate, from, to: from + 1_000_000, seed: seed + from, retries: 0 };
                    let rx = load.start(&hot_pool, move |r| Query { ttl_ms: 0, ..q((1 << 41) + r.u64(1..=1000)) });
                    parts.push(tokio::spawn(collect(rx)));
                    from += 1_000_000;
                    sleep_until(from - 10_000).await;
                }
                for p in parts {
                    all.extend(p.await.unwrap_or_default());
                }
                all
            }
        });
        let mut phases = vec![("fill_", begin)];

        let (done, steps) = self.ask_all(&pool, clients, 1..=n, fq, 100_000).await;
        let speed = |a: f64, b: f64| {
            let at = |x: f64| steps.iter().find(|s| s.1 as f64 >= x * done as f64).copied().unwrap_or((0, 0));
            let (a, b) = (at(a), at(b));
            (b.1 - a.1) as f64 / (b.0.saturating_sub(a.0)).max(1) as f64 * 1e6
        };
        self.put("queries_to_fill", done as f64);
        self.put("fill_s", (now_us() - begin) as f64 / 1e6);
        self.put("fill_per_s_first_10_pct", speed(0.0, 0.1));
        self.put("fill_per_s_last_10_pct", speed(0.9, 1.0));
        let x = self.peak_mem(begin, u64::MAX);
        self.put("fill_mem_peak_mb", x);

        phases.push(("full_", now_us()));
        let (kept, data) = self.still_there(&pool, 1..=n, fq).await;
        self.put("still_cached", kept);
        self.put("data_mb", data);
        let x = self.mem_now();
        self.put("data_pct_of_mem", 100.0 * data / x.max(1.0));
        let to = now_us() + self.n("secs") * 1_000_000;
        let cpu = |r: &Run| r.target.pid().map(|p| crate::target::group_usage(p).1).unwrap_or(0.0);
        let (c0, t0) = (cpu(self), now_us());
        let mut js = tokio::task::JoinSet::new();
        for i in 0..clients as u64 {
            let pool = pool.clone();
            js.spawn(async move {
                let mut r = fastrand::Rng::with_seed(i);
                let (mut asked, mut found) = (0u64, 0u64);
                while now_us() < to {
                    let a = pool.run(8, fq(r.u64(1..=n)), now_us(), Reader::Normal).await;
                    asked += 1;
                    found += cached(&a) as u64;
                }
                (asked, found)
            });
        }
        let (asked, found) = js.join_all().await.iter().fold((0, 0), |s, x| (s.0 + x.0, s.1 + x.1));
        self.put("random_reads_per_s", asked as f64 / (now_us() - t0) as f64 * 1e6);
        self.put("random_reads_found_pct", 100.0 * found as f64 / (asked as f64).max(1.0));
        let x = (cpu(self) - c0) * 1e6 / (asked as f64).max(1.0);
        self.put("cache_cpu_us_per_request", x);

        phases.push(("hook_", now_us()));
        self.hook("full").await?;
        phases.push(("quiet_", now_us()));
        if now_us() > expiry {
            self.out.problems.push("the time of expiry came too early; use a larger expire_at_s or ttl_ms".into());
        }
        let c0 = (cpu(self), now_us());
        sleep_until(expiry).await;
        let c1 = (cpu(self), now_us());
        self.put("quiet_cpu_pct", (c1.0 - c0.0) * 1e8 / (c1.1 - c0.1).max(1) as f64);
        phases.push(("expiry_", now_us()));
        // Without a time to live per statement they expire as slowly as they came.
        let more = if own { 0 } else { steps.last().map_or(0, |s| s.0 - begin) };
        sleep_until(expiry + more + self.n("settle_s") * 1_000_000).await;
        let c2 = (cpu(self), now_us());
        self.put("expiry_cpu_s", c2.0 - c1.0);
        let x = self.mem_lately(2);
        self.put("expired_mem_mb", x);
        phases.push(("expired_hook_", now_us()));
        self.hook("expired").await?;

        phases.push(("refill_", now_us()));
        let from = now_us();
        let more = n / 5;
        let (_, s) = self.ask_all(&pool, clients, n + 1..=n + more, q, 100_000).await;
        self.put("refill_per_s", more as f64 / s.last().map_or(1, |x| x.0 - from).max(1) as f64 * 1e6);
        let x = self.peak_mem(from, u64::MAX);
        self.put("refill_mem_peak_mb", x);
        phases.push(("last_hook_", now_us()));
        self.hook("end").await?;

        stop.store(true, Relaxed);
        phases.push(("", u64::MAX));
        let all = hot.await?;
        self.seconds(&all, begin);
        self.basics(&all, false);
        for w in phases.windows(2) {
            let part: Vec<_> = all.iter().filter(|a| a.due >= w[0].1 && a.due < w[1].1).collect();
            if !part.is_empty() {
                self.latency(w[0].0, &part);
            }
        }
        Ok(())
    }
}
