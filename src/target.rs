//! The caches under test: how to start them and how to ask them to cache.

use crate::driver::{Endpoint, Pool, Query, Reader};
use crate::now_us;
use anyhow::{Context, Result, bail};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::time::Duration;

/// A target file. In all texts, {listen_port}, {backend_port}, {listen2_port} and {listen3_port} (free ports for
/// administration), {ttl_s} (rounded up), {soft_ttl_ms} (80% of the time to live), {cache_bytes}, {cache_mb}, {ttl_ms} and {dir} are filled in.
#[derive(Deserialize, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct Target {
    pub name: String,
    /// For PostgreSQL, not MySQL.
    #[serde(default)]
    pub postgresql: bool,
    /// Program and arguments. None: no cache, straight to the database.
    #[serde(default)]
    pub command: Vec<String>,
    /// Files to write into {dir} before the start.
    #[serde(default)]
    pub files: BTreeMap<String, String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Put before each statement. If it contains SELECT, that is not added again: for hints that must come after it.
    #[serde(default)]
    pub prefix: String,
    #[serde(default = "bench")]
    pub user: String,
    #[serde(default = "bench")]
    pub password: String,
    /// Shown with the results.
    #[serde(default)]
    pub notes: String,
}
fn bench() -> String {
    "bench".into()
}

/// (name, options of the reference cache, what it is)
pub const BUILTIN: &[(&str, &str, &str)] = &[
    ("direct", "", "no cache"),
    ("naive", "--herd none", "LRU; every miss goes to the database; stores results of any size"),
    ("wait", "--herd wait --max-result {tenth}", "one client per query, others wait; results up to 10% of the cache"),
    ("convoy", "--herd convoy --max-result {tenth}", "like wait, but queries that cannot be cached run one by one"),
    ("bad-stale", "--herd wait --defect stale", "defect: serves results for twice the TTL"),
    ("bad-truncated", "--herd wait --defect truncated", "defect: stores interrupted results"),
    ("bad-hang", "--herd wait --defect hang", "defect: waiters are forgotten when the first client leaves"),
    ("bad-users", "--herd wait --defect users", "defect: one cache for all users"),
];

impl Target {
    pub fn load(name: &str, pg: bool) -> Result<Self> {
        if let Some((n, opts, notes)) = BUILTIN.iter().find(|b| b.0 == name) {
            let mut command = vec![];
            if !opts.is_empty() {
                let exe = std::env::current_exe()?.to_string_lossy().into_owned();
                let args =
                    "refcache --listen 127.0.0.1:{listen_port} --backend 127.0.0.1:{backend_port} --size {cache_bytes}";
                command =
                    [&exe].into_iter().cloned().chain(args.split(' ').chain(opts.split(' ')).map(Into::into)).collect();
                command.extend(pg.then(|| "--postgresql".to_string()));
            }
            return Ok(Target {
                name: n.to_string(),
                postgresql: pg,
                command,
                files: BTreeMap::new(),
                env: BTreeMap::new(),
                prefix: "/* sqlcache: ttl={ttl_ms}ms */ ".into(),
                user: bench(),
                password: bench(),
                notes: notes.to_string(),
            });
        }
        let names: Vec<_> = BUILTIN.iter().map(|b| b.0).collect();
        let s = std::fs::read_to_string(name)
            .with_context(|| format!("target {name}: neither a file nor one of {}", names.join(", ")))?;
        let t: Target = toml::from_str(&s).with_context(|| format!("target file {name}"))?;
        anyhow::ensure!(
            t.postgresql == pg,
            "{name} is {}for PostgreSQL: see --postgresql",
            if pg { "not " } else { "" }
        );
        Ok(t)
    }
}

pub struct Running {
    pub ep: Endpoint,
    child: Option<Child>,
    dir: PathBuf,
    argv: Vec<String>,
    env: Vec<(String, String)>,
}

pub fn free_port() -> Result<u16> {
    // Not from the range used for outgoing connections (32768 and up): another run could take it before it is used.
    for _ in 0..1000 {
        let p = fastrand::u16(10_000..32_000);
        if std::net::TcpListener::bind(("127.0.0.1", p)).is_ok() {
            return Ok(p);
        }
    }
    bail!("no free port")
}

impl Running {
    /// Starts the target with an empty cache and waits until it answers.
    pub async fn start(t: &Target, backend_port: u16, cache_bytes: u64, ttl_ms: u64) -> Result<Self> {
        let port = if t.command.is_empty() { backend_port } else { free_port()? };
        let dir = std::env::temp_dir().join(format!("cache-bench-{}-{port}", std::process::id()));
        std::fs::create_dir_all(&dir)?;
        let more = [free_port()?, free_port()?];
        let fill = |s: &str| {
            s.replace("{listen_port}", &port.to_string())
                .replace("{listen2_port}", &more[0].to_string())
                .replace("{listen3_port}", &more[1].to_string())
                .replace("{soft_ttl_ms}", &(ttl_ms * 4 / 5).to_string())
                .replace("{backend_port}", &backend_port.to_string())
                .replace("{cache_bytes}", &cache_bytes.to_string())
                .replace("{cache_mb}", &(cache_bytes >> 20).to_string())
                .replace("{tenth}", &(cache_bytes / 10).to_string())
                .replace("{ttl_ms}", &ttl_ms.to_string())
                .replace("{ttl_s}", &ttl_ms.div_ceil(1000).to_string())
                .replace("{dir}", &dir.to_string_lossy())
        };
        for (f, text) in &t.files {
            std::fs::write(dir.join(f), fill(text))?;
        }
        let addr = format!("127.0.0.1:{port}");
        let own_ttl = t.prefix.contains("{ttl_ms}").then(|| t.prefix.clone());
        let (user, password, prefix) = (t.user.clone(), t.password.clone(), fill(&t.prefix));
        let ep = Endpoint { addr, user, password, prefix, own_ttl, pg: t.postgresql };
        let argv = t.command.iter().map(|a| fill(a)).collect();
        let env = t.env.iter().map(|(k, v)| (k.clone(), fill(v))).collect();
        let mut r = Running { ep, child: None, dir, argv, env };
        r.spawn()?;
        let until = now_us() + 20_000_000;
        loop {
            // Without the prefix, so that nothing is stored.
            let p = Pool::new(Endpoint { prefix: String::new(), ..r.ep.clone() }, 1, Duration::from_secs(2));
            let a = p.run(0, Query { id: u64::MAX >> 1, ..Default::default() }, now_us(), Reader::Normal).await;
            if a.ok() {
                return Ok(r);
            }
            if r.child.as_mut().is_some_and(|c| c.try_wait().is_ok_and(|s| s.is_some())) || now_us() > until {
                let why = p.connect().await.err().map(|e| e.to_string()).unwrap_or_default();
                bail!("{} does not answer: {:?} {why}\n{}", t.name, a.outcome, r.log_tail());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    fn spawn(&mut self) -> Result<()> {
        if let Some((prog, args)) = self.argv.split_first() {
            let log = std::fs::File::options().create(true).append(true).open(self.dir.join("log"))?;
            let mut c = Command::new(prog);
            c.args(args).envs(self.env.iter().cloned()).stdin(Stdio::null()).stdout(log.try_clone()?).stderr(log);
            std::os::unix::process::CommandExt::process_group(&mut c, 0);
            self.child = Some(c.spawn().with_context(|| format!("starting {prog}"))?);
        }
        Ok(())
    }
    fn kill(&mut self) {
        if let Some(mut c) = self.child.take() {
            // The whole process group, which contains only what we started.
            unsafe { libc::kill(-(c.id() as i32), libc::SIGKILL) };
            let _ = c.wait();
        }
    }
    /// Kill it and start it again, with an empty cache. Does not wait until it answers.
    pub fn restart(&mut self) -> Result<()> {
        self.kill();
        self.spawn()
    }
    pub fn log_tail(&self) -> String {
        let s = std::fs::read(self.dir.join("log")).unwrap_or_default();
        String::from_utf8_lossy(&s[s.len().saturating_sub(2000)..]).into_owned()
    }
    /// Has the process ended by itself?
    pub fn died(&mut self) -> bool {
        self.child.as_mut().is_some_and(|c| c.try_wait().is_ok_and(|s| s.is_some()))
    }
    pub fn pid(&self) -> Option<u32> {
        self.child.as_ref().map(|c| c.id())
    }
}
impl Drop for Running {
    fn drop(&mut self) {
        self.kill();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Memory in bytes and CPU time in seconds of all processes of a group. Only memory of their own (anonymous and shared),
/// not the parts of program files that are in memory. What several processes share counts once.
pub fn group_usage(group: u32) -> (u64, f64) {
    let (mut all, mut shared, mut ticks) = (vec![], 0, 0);
    for e in std::fs::read_dir("/proc").into_iter().flatten().flatten() {
        let Ok(s) = std::fs::read_to_string(e.path().join("stat")) else { continue };
        // After the name in parentheses: state, parent, process group, ... ; see proc_pid_stat(5).
        let f: Vec<&str> = s.rsplit(')').next().unwrap_or("").split_whitespace().collect();
        let n = |i: usize| f.get(i).and_then(|p| p.parse::<u64>().ok()).unwrap_or(0);
        if n(2) == group as u64 {
            ticks += n(11) + n(12);
            let s = std::fs::read_to_string(e.path().join("status")).unwrap_or_default();
            // Each process counts the shared pages that it has used: the one that has used most of them knows the size.
            shared = shared.max(kb(&s, "RssShmem:"));
            all.push((e.path(), kb(&s, "RssAnon:")));
        }
    }
    let own = if all.len() > 1 { own_memory(all) } else { all.iter().map(|a| a.1).sum() };
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as f64;
    ((own + shared) << 10, ticks as f64 / hz)
}
fn kb(s: &str, name: &str) -> u64 {
    s.lines().find_map(|l| l.strip_prefix(name)?.split_whitespace().next()?.parse().ok()).unwrap_or(0)
}
/// Anonymous memory in KB. A forked process shares pages with its parent until one of them writes to it, and only
/// smaps_rollup divides them. That takes long with much shared memory, so each call reads a few processes again.
fn own_memory(all: Vec<(PathBuf, u64)>) -> u64 {
    static KNOWN: Mutex<BTreeMap<PathBuf, (u64, u64)>> = Mutex::new(BTreeMap::new());
    let mut known = KNOWN.lock().unwrap();
    known.retain(|p, _| all.iter().any(|a| a.0 == *p));
    let start = now_us();
    let mut oldest: Vec<_> = all.iter().map(|a| (known.get(&a.0).map_or(0, |k| k.0), &a.0)).collect();
    oldest.sort_unstable();
    for (at, p) in oldest {
        if at > 0 && now_us() - start > 20_000 {
            break;
        }
        let s = std::fs::read_to_string(p.join("smaps_rollup")).unwrap_or_default();
        known.insert(p.clone(), (now_us(), kb(&s, "Pss_Anon:")));
    }
    known.values().map(|k| k.1).sum()
}
