mod conns;
mod driver;
mod origin;
mod pg;
mod refcache;
mod scenarios;
mod tap;
mod target;
mod wire;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use scenarios::{Params, Report};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Instant;
use tokio::net::TcpListener;

/// Microseconds since the program started. Driver, tap and database share this clock.
pub fn now_us() -> u64 {
    static ZERO: OnceLock<Instant> = OnceLock::new();
    ZERO.get_or_init(Instant::now).elapsed().as_micros() as u64
}

/// Benchmarks and stress tests for database query caches
#[derive(Parser)]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// List scenarios with their parameters, and the built-in targets
    List,
    /// Run scenarios against targets
    Run {
        /// Scenarios, separated by commas, or "all"
        scenarios: String,
        /// Built-in targets or target files, separated by commas
        #[arg(short, long, value_delimiter = ',', default_value = "direct,naive,wait")]
        target: Vec<String>,
        /// name=value. Several values, as in name=1,10,100, make one run each
        #[arg(short, long)]
        set: Vec<String>,
        #[arg(short, long, default_value_t = 1)]
        repeat: u32,
        /// The targets are caches for PostgreSQL
        #[arg(long)]
        postgresql: bool,
        /// Directory for the JSON files
        #[arg(short, long, default_value = "results")]
        out: PathBuf,
    },
    /// Only the simulated database, for trying things by hand
    Database {
        #[arg(long, default_value = "127.0.0.1:3390")]
        listen: String,
        #[arg(long, default_value_t = 0)]
        workers: usize,
        #[arg(long)]
        postgresql: bool,
    },
    /// Only the tap in front of a database; prints the number of statements each second
    Tap {
        #[arg(long, default_value = "127.0.0.1:3391")]
        listen: String,
        to: String,
        #[arg(long)]
        postgresql: bool,
    },
    /// Open many connections and use each of them now and then
    Connections(conns::Opts),
    /// Reference cache; started by the built-in targets
    #[command(hide = true)]
    Refcache(refcache::Opts),
}

#[tokio::main]
async fn main() -> Result<()> {
    now_us();
    raise_file_limit();
    match Cli::parse().cmd {
        Cmd::List => {
            for s in scenarios::ALL {
                println!("{}  {}", s.name, s.title);
                for (k, v, d) in s.params {
                    println!("      {k:<16} {v:<10} {d}");
                }
            }
            println!("\nFor all of them:");
            for (k, v, d) in scenarios::COMMON {
                println!("      {k:<16} {v:<10} {d}");
            }
            println!("\nBuilt-in targets:");
            for (n, _, d) in target::BUILTIN {
                println!("      {n:<16} {d}");
            }
            Ok(())
        }
        Cmd::Database { listen, workers, postgresql } => {
            println!("simulated database on {listen}");
            origin::Origin::new(workers, postgresql).serve(TcpListener::bind(&listen).await?).await;
            Ok(())
        }
        Cmd::Tap { listen, to, postgresql } => {
            let t = Arc::new(tap::Tap { pg: postgresql, ..Default::default() });
            println!("{listen} -> {to}");
            tokio::spawn(t.clone().serve(TcpListener::bind(&listen).await?, to));
            let mut n = 0;
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                let l = t.log.lock();
                if l.len() > n {
                    let slowest = l[n..].iter().map(|s| s.last_byte.saturating_sub(s.at)).max().unwrap_or(0);
                    println!("{} statements, slowest {:.1} ms", l.len() - n, slowest as f64 / 1000.0);
                    n = l.len();
                }
            }
        }
        Cmd::Connections(o) => conns::run(o).await,
        Cmd::Refcache(o) => refcache::run(o).await,
        Cmd::Run { scenarios, target, set, repeat, postgresql, out } => {
            let targets = target.iter().map(|t| target::Target::load(t, postgresql)).collect::<Result<Vec<_>>>()?;
            run(&scenarios, &targets, &set, repeat, &out).await
        }
    }
}

async fn run(names: &str, targets: &[target::Target], set: &[String], repeat: u32, out: &PathBuf) -> Result<()> {
    let list = if names == "all" {
        scenarios::ALL.iter().collect()
    } else {
        names.split(',').map(scenarios::find).collect::<Result<Vec<_>>>()?
    };
    let mut variants = vec![Params::new()];
    for s in set {
        let (k, v) = s.split_once('=').with_context(|| format!("{s}: expected name=value"))?;
        variants = variants
            .iter()
            .flat_map(|p| v.split(',').map(|v| p.clone().into_iter().chain([(k.to_string(), v.to_string())]).collect()))
            .collect();
    }
    std::fs::create_dir_all(out)?;
    let mut failed = 0;
    for s in list {
        println!("\n{}  {}", s.name, s.title);
        for v in &variants {
            let mut row = vec![];
            for t in targets {
                for n in 1..=repeat {
                    let r = scenarios::run(s, t, v).await?;
                    failed += (r.pass == Some(false)) as u32;
                    let vary: String = v.iter().map(|(k, v)| format!("-{k}={}", v.replace('/', "_"))).collect();
                    let f = out.join(format!("{}{vary}-{}-{n}.json", s.name, t.name));
                    std::fs::write(&f, serde_json::to_string_pretty(&r)?)?;
                    row.push(r);
                }
            }
            show(v, &row);
        }
    }
    println!("\nDetails in {}", out.display());
    if failed > 0 {
        println!("{failed} checks failed");
        std::process::exit(2);
    }
    Ok(())
}

/// One column per run.
fn show(v: &Params, runs: &[Report]) {
    if !v.is_empty() {
        println!("  {}", v.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join(" "));
    }
    let line = |name: &str, f: &dyn Fn(&Report) -> String| {
        print!("  {name:<34}");
        runs.iter().for_each(|r| print!(" {:>14}", f(r)));
        println!();
    };
    line("", &|r| r.target.clone());
    if runs.iter().any(|r| r.pass.is_some()) {
        line("check", &|r| r.pass.map_or("-", |p| if p { "pass" } else { "FAIL" }).into());
    }
    let mut keys: Vec<&String> = vec![];
    for k in runs.iter().flat_map(|r| r.metrics.keys()) {
        if !keys.contains(&k) {
            keys.push(k);
        }
    }
    for k in keys {
        line(k, &|r| r.metrics.get(k).and_then(|v| v.as_f64()).map_or("-".into(), number));
    }
    for r in runs {
        for p in &r.problems {
            println!("  ! {}: {p}", r.target);
        }
    }
}

fn number(v: f64) -> String {
    match v.abs() {
        x if x >= 100.0 || v.fract() == 0.0 => format!("{v:.0}"),
        x if x >= 10.0 => format!("{v:.1}"),
        _ => format!("{v:.2}"),
    }
}

/// A herd needs many connections.
fn raise_file_limit() {
    unsafe {
        let mut l = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut l) == 0 {
            l.rlim_cur = l.rlim_max;
            libc::setrlimit(libc::RLIMIT_NOFILE, &l);
        }
    }
}
