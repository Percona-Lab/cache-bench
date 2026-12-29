//! The caches under test: how to start them and how to ask them to cache.

use crate::driver::{Endpoint, Pool, Query, Reader};
use crate::now_us;
use anyhow::{Context, Result, bail};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

/// A target file. In all texts, {listen_port}, {backend_port}, {cache_bytes}, {cache_mb}, {ttl_ms} and {dir} are filled in.
#[derive(Deserialize, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct Target {
    pub name: String,
    /// Program and arguments. None: no cache, straight to the database.
    #[serde(default)]
    pub command: Vec<String>,
    /// Files to write into {dir} before the start.
    #[serde(default)]
    pub files: BTreeMap<String, String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Put before each statement.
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
    pub fn load(name: &str) -> Result<Self> {
        if let Some((n, opts, notes)) = BUILTIN.iter().find(|b| b.0 == name) {
            let mut command = vec![];
            if !opts.is_empty() {
                let exe = std::env::current_exe()?.to_string_lossy().into_owned();
                let args =
                    "refcache --listen 127.0.0.1:{listen_port} --backend 127.0.0.1:{backend_port} --size {cache_bytes}";
                command =
                    [&exe].into_iter().cloned().chain(args.split(' ').chain(opts.split(' ')).map(Into::into)).collect();
            }
            return Ok(Target {
                name: n.to_string(),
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
        toml::from_str(&s).with_context(|| format!("target file {name}"))
    }
}

pub struct Running {
    pub ep: Endpoint,
    child: Option<Child>,
    dir: PathBuf,
}

pub fn free_port() -> Result<u16> {
    Ok(std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?.port())
}

impl Running {
    /// Starts the target with an empty cache and waits until it answers.
    pub async fn start(t: &Target, backend_port: u16, cache_bytes: u64, ttl_ms: u64) -> Result<Self> {
        let port = if t.command.is_empty() { backend_port } else { free_port()? };
        let dir = std::env::temp_dir().join(format!("cache-bench-{}-{port}", std::process::id()));
        std::fs::create_dir_all(&dir)?;
        let fill = |s: &str| {
            s.replace("{listen_port}", &port.to_string())
                .replace("{backend_port}", &backend_port.to_string())
                .replace("{cache_bytes}", &cache_bytes.to_string())
                .replace("{cache_mb}", &(cache_bytes >> 20).to_string())
                .replace("{tenth}", &(cache_bytes / 10).to_string())
                .replace("{ttl_ms}", &ttl_ms.to_string())
                .replace("{dir}", &dir.to_string_lossy())
        };
        for (f, text) in &t.files {
            std::fs::write(dir.join(f), fill(text))?;
        }
        let child = match t.command.split_first() {
            None => None,
            Some((prog, args)) => {
                let log = std::fs::File::create(dir.join("log"))?;
                let mut c = Command::new(fill(prog));
                c.args(args.iter().map(|a| fill(a))).envs(t.env.iter().map(|(k, v)| (k, fill(v))));
                c.stdin(Stdio::null()).stdout(log.try_clone()?).stderr(log);
                std::os::unix::process::CommandExt::process_group(&mut c, 0);
                Some(c.spawn().with_context(|| format!("starting {prog}"))?)
            }
        };
        let addr = format!("127.0.0.1:{port}");
        let ep = Endpoint { addr, user: t.user.clone(), password: t.password.clone(), prefix: fill(&t.prefix) };
        let mut r = Running { ep, child, dir };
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
        if let Some(c) = &mut self.child {
            // The whole process group, which contains only what we started.
            unsafe { libc::kill(-(c.id() as i32), libc::SIGKILL) };
            let _ = c.wait();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Memory (resident) of all processes of a group, in bytes.
pub fn group_rss(group: u32) -> u64 {
    let mut pages = 0;
    for e in std::fs::read_dir("/proc").into_iter().flatten().flatten() {
        let Ok(s) = std::fs::read_to_string(e.path().join("stat")) else { continue };
        // After the name in parentheses: state, parent, process group, ... ; resident pages are field 24.
        let f: Vec<&str> = s.rsplit(')').next().unwrap_or("").split_whitespace().collect();
        if f.get(2).and_then(|g| g.parse().ok()) == Some(group) {
            pages += f.get(21).and_then(|p| p.parse::<u64>().ok()).unwrap_or(0);
        }
    }
    pages * unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64
}
