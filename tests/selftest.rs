//! Does the benchmark notice what it should? The built-in targets have known behaviour, good and bad.

use serde_json::Value;
use std::process::Command;

/// One JSON report per target, in the given order.
fn run(scenario: &str, targets: &str, set: &[&str]) -> Vec<Value> {
    run_with(&[], scenario, targets, set)
}
fn run_with(more: &[&str], scenario: &str, targets: &str, set: &[&str]) -> Vec<Value> {
    let name = format!("cache-bench-test-{}-{scenario}-{}{}", std::process::id(), set.join("-"), more.concat());
    let dir = std::env::temp_dir().join(name);
    let mut c = Command::new(env!("CARGO_BIN_EXE_cache-bench"));
    c.args(["run", scenario, "-t", targets, "-o"]).arg(&dir).args(more);
    set.iter().for_each(|s| {
        c.args(["-s", s]);
    });
    let o = c.output().unwrap();
    println!("{}{}", String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr));
    let files: Vec<_> = std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().path()).collect();
    let all: Vec<Value> = files.iter().map(|f| serde_json::from_slice(&std::fs::read(f).unwrap()).unwrap()).collect();
    std::fs::remove_dir_all(dir).unwrap();
    targets.split(',').map(|t| all.iter().find(|r| r["target"] == t).expect(t).clone()).collect()
}
fn m(r: &Value, k: &str) -> f64 {
    r["metrics"][k].as_f64().unwrap_or_else(|| panic!("{k} in {r}"))
}
fn only_last_fails(r: &[Value]) {
    let pass: Vec<_> = r.iter().map(|r| r["pass"].as_bool().unwrap()).collect();
    let mut want = vec![true; r.len()];
    want[r.len() - 1] = false;
    assert_eq!(pass, want);
}

#[test]
fn herd() {
    let r = run("H1", "direct,naive,wait", &["rate=500", "secs=4", "ttl_ms=500"]);
    assert_eq!(m(&r[0], "executions"), m(&r[0], "requests"));
    assert_eq!(m(&r[0], "from_cache_pct"), 0.0);
    // About 50 requests arrive while the query runs, 6 to 7 times.
    assert!((100.0..600.0).contains(&m(&r[1], "executions")), "{}", m(&r[1], "executions"));
    assert!(m(&r[1], "peak_same_query_at_db") > 20.0);
    assert!((5.0..=9.0).contains(&m(&r[2], "executions")));
    assert_eq!(m(&r[2], "peak_same_query_at_db"), 1.0);
}

#[test]
fn first_client_leaves() {
    only_last_fails(&run("H4", "direct,naive,wait,bad-hang", &["cost_ms=500", "timeout_ms=4000"]));
}

#[test]
fn first_client_is_slow() {
    let r = run("H4", "direct,naive", &["cost_ms=500", "leader=slow"]);
    assert!(r.iter().all(|r| r["pass"] == true));
}

#[test]
fn result_cannot_be_cached() {
    let r = run("H6", "naive,wait,convoy", &["clients=30"]);
    assert!(m(&r[0], "slowest_in_query_times") < 1.9);
    assert!((1.9..2.9).contains(&m(&r[1], "slowest_in_query_times")));
    assert!(m(&r[2], "slowest_in_query_times") >= 30.0);
    assert_eq!(m(&r[2], "peak_same_query_at_db"), 1.0);
}

#[test]
fn large_result() {
    let r = run("M1", "naive,wait", &["cache_mb=16", "secs=3", "rate=500", "large_pct=90"]);
    assert_eq!(m(&r[0], "popular_executions_before"), 0.0);
    assert!(m(&r[0], "popular_fetched_again_pct") > 20.0);
    assert!(m(&r[0], "damage_db_ms") > 500.0);
    assert_eq!(m(&r[1], "popular_executions_after"), 0.0);
}

#[test]
fn too_old() {
    let r = run("C1", "direct,wait,bad-stale", &["secs=3", "rate=500"]);
    only_last_fails(&r);
    let max = m(&r[2], "age_max_ms");
    assert!((800.0..1020.0).contains(&max), "{max}");
}

#[test]
fn other_users() {
    only_last_fails(&run("C5", "direct,naive,wait,bad-users", &[]));
}

#[test]
fn broken_results() {
    for how in ["how=error", "how=cut"] {
        only_last_fails(&run("C6", "direct,naive,wait,bad-truncated", &[how]));
    }
}

#[test]
fn slower_than_its_time_to_live() {
    let r = run("H9", "naive,wait", &["secs=4", "rate=200", "cost_ms=400", "ttl_ms=100"]);
    assert!(m(&r[0], "peak_same_query_at_db") > 40.0);
    assert_eq!(m(&r[1], "peak_same_query_at_db"), 1.0);
    assert!(m(&r[1], "extra_factor") < 1.5);
}

#[test]
fn database_errors() {
    let r = run("H10", "direct,wait", &["secs=2", "fail_s=1"]);
    for r in &r {
        assert_eq!(r["pass"], true);
        assert!(m(r, "failed") > 500.0);
        assert_eq!(m(r, "errors_after_repair_ms"), 0.0);
    }
    assert!(m(&r[0], "served_while_failing_pct") < m(&r[1], "served_while_failing_pct"));
}

#[test]
fn results_used_once() {
    let r = run("M3", "naive", &["cache_mb=16", "secs=3", "rate=500", "median_bytes=4000"]);
    assert_eq!(m(&r[0], "popular_executions_before"), 0.0);
    assert!(m(&r[0], "popular_fetched_again_pct") > 10.0);
}

#[test]
fn memory() {
    let r = run("M9", "wait", &["cache_mb=32"]);
    let x = m(&r[0], "mem_per_cache_mb");
    assert!((0.8..2.0).contains(&x), "{x}");
    let kept = m(&r[0], "still_cached") / m(&r[0], "results");
    assert!((0.1..0.6).contains(&kept), "{kept}");
}

#[test]
fn restart_under_load() {
    let r = run("F1", "naive,wait", &["secs=6", "rate=600", "keys=300", "db_workers=8"]);
    for r in &r {
        assert_eq!(m(r, "given_up_before_pct"), 0.0);
    }
    assert_eq!(m(&r[1], "recovered"), 1.0);
    assert!(m(&r[0], "executions_after") > 1.5 * m(&r[1], "executions_after"));
}

#[test]
fn speed() {
    let r = run("P1", "naive", &["secs=1"]);
    assert_eq!(m(&r[0], "from_cache_pct"), 100.0);
    assert!(m(&r[0], "cache_cpu_us_per_request") > 1.0);
    let r = run("P1", "naive", &["secs=1", "cached=0"]);
    assert_eq!(m(&r[0], "from_cache_pct"), 0.0);
}

#[test]
fn memory_in_hard_cases() {
    // To store a result the reference cache holds all of it.
    let r = run("M7", "wait", &["clients=10", "bytes=5000000", "read_rate=5000000", "settle_s=1", "cached=1"]);
    assert!(m(&r[0], "mem_growth_mb") > 45.0, "{r:?}");
    let r = run("M10", "wait", &["cache_mb=16", "rounds=4"]);
    assert!((0.7..3.0).contains(&m(&r[0], "mem_per_cache_mb")), "{r:?}");
    assert!((4.0..17.0).contains(&m(&r[0], "data_mb")), "{r:?}");
    let r = run("M11", "wait", &["cache_mb=16", "ttl_ms=3000", "settle_s=2"]);
    assert!(m(&r[0], "mem_full_mb") > 10.0 && m(&r[0], "expiry_p99_ms") > 0.0, "{r:?}");
    let r = run("M12", "wait", &["cache_mb=16", "fill=1.5"]);
    assert!(m(&r[0], "large_data_mb") > 10.0 && m(&r[0], "small_again_data_mb") > 4.0, "{r:?}");
}

#[test]
fn memory_for_connections_and_statements() {
    let r = run("M13", "wait", &["clients=500", "settle_s=1"]);
    assert!(m(&r[0], "kb_per_used_connection") > 1.0, "{r:?}");
    let r = run("M14", "wait", &["cache_mb=16", "patterns=5000"]);
    assert_eq!(m(&r[0], "patterns"), 5000.0);
    let r = run("M15", "wait", &["secs=4"]);
    assert!(r[0]["memory_mb"].as_array().unwrap().len() >= 4 && m(&r[0], "mem_at_the_end_mb") > 1.0, "{r:?}");
}

#[test]
fn large_cache() {
    let r = run("M16", "wait", &["cache_mb=32", "secs=2", "expire_at_s=8", "settle_s=2", "hook=true"]);
    assert!((30.0..95.0).contains(&m(&r[0], "random_reads_found_pct")), "{r:?}");
    assert!(m(&r[0], "expiry_p99_ms") > 0.0 && m(&r[0], "refill_per_s") > 100.0, "{r:?}");
    assert_eq!(r[0]["problems"].as_array().unwrap().len(), 0, "{r:?}");
}

/// The same with the other protocol.
#[test]
fn postgresql() {
    let run = |s: &str, t: &str, set: &[&str]| run_with(&["--postgresql"], s, t, set);
    let r = run("H1", "direct,naive,wait", &["rate=500", "secs=4", "ttl_ms=500"]);
    assert_eq!(m(&r[0], "executions"), m(&r[0], "requests"));
    assert!(m(&r[1], "peak_same_query_at_db") > 20.0);
    assert!((5.0..=9.0).contains(&m(&r[2], "executions")));
    only_last_fails(&run("H4", "direct,naive,wait,bad-hang", &["cost_ms=500", "timeout_ms=4000"]));
    assert!(run("H4", "direct,naive", &["cost_ms=500", "leader=slow"]).iter().all(|r| r["pass"] == true));
    let r = run("H6", "naive,convoy", &["clients=30"]);
    assert!(m(&r[0], "slowest_in_query_times") < 1.9 && m(&r[1], "slowest_in_query_times") >= 30.0);
    only_last_fails(&run("C1", "direct,wait,bad-stale", &["secs=3", "rate=500"]));
    only_last_fails(&run("C5", "direct,naive,wait,bad-users", &[]));
    for how in ["how=error", "how=cut"] {
        only_last_fails(&run("C6", "direct,naive,wait,bad-truncated", &[how]));
    }
    let r = run("H10", "direct,wait", &["secs=2", "fail_s=1"]);
    assert!(r.iter().all(|r| r["pass"] == true && m(r, "failed") > 500.0));
    let r = run("M9", "wait", &["cache_mb=32"]);
    assert!((0.8..2.0).contains(&m(&r[0], "mem_per_cache_mb")), "{r:?}");
}
