# cache-bench

Benchmarks and stress tests for database query caches: caching proxies such as ProxySQL, MaxScale, ReadySet and
[FunCache](https://github.com/Percona-Lab/FunCache), and caching done in the application.

Most cache benchmarks measure how fast a hit is. This one is about what happens when things go wrong: a popular
result expires while a thousand clients want it, one huge result pushes out everything else, the cache restarts under
full load, or a client gets data that is too old or not its own.

> **Status: first version.** Scenarios run against a simulated database on one machine. Results for
> products are not published yet: so far there are only single runs.
> Comments are welcome as issues.
>
> **AI disclosure.** Research, design and code were done with an AI assistant (Claude) and have only been spot-checked by
> a person. They may contain mistakes. Please open an issue if you find one.
>
> **Interest.** FunCache comes from the same people as this benchmark. It gets the same tests as everything else, its known
> weak spots are listed too, and every product should run with its best settings. Corrections from the other projects are welcome.

For MySQL, MariaDB and PostgreSQL.

- [What can go wrong in a database cache](docs/challenges.md): the research, with sources
- [Design](docs/design.md): how we plan to test it
- [What the test suites of other caches check](docs/existing-tests.md)

## Try it

```sh
cargo build --release
target/release/cache-bench list                          # scenarios, parameters, built-in targets
target/release/cache-bench run H1 -t direct,naive,wait   # one hot result expires
target/release/cache-bench run H1 -t naive -s cost_ms=1,10,100 -s rate=5000
target/release/cache-bench run all -t targets/funcache.toml
```

The simulated database, the tap that counts queries, and the clients run inside the program; it starts the cache under test
itself. A proxy is described in a small file, see [targets/funcache.toml](targets/funcache.toml). Each run writes a JSON file
with all settings and per-second data to `results/`. The exit code is 2 if a check failed.

| | Scenario |
|---|---|
| H1 | One hot result expires again and again |
| H3 | Many results stored together expire together |
| H4 | The client that runs the query leaves, or reads slowly, while others wait |
| H6 | Many clients wait for a result that turns out not to be cacheable |
| H8 | Clients lose interest: how much is refreshed for nobody? |
| H9 | The query runs longer than its result may live |
| H10 | The database answers with errors for a while |
| M1 | One very large result during a steady load of popular ones |
| M3 | Many results used only once, during a steady load of popular ones |
| M7 | Many clients read large results slowly: how much is held in memory? |
| M9 | Memory really used for many small results, compared with the configured size |
| M10 | A full cache where results of very different size replace each other all the time |
| M11 | Almost everything expires, a few results stay in use: is the memory given back? |
| M12 | The size of the results changes: small, large, and small again |
| M13 | Memory for many connections, and after they are closed |
| M14 | Statements that differ in more than their values: what does it cost to know them? |
| M15 | Light load for a while: memory of a small server's cache |
| M16 | A large cache from empty to full, reads, many results expire at once, and new ones come |
| F1 | The cache is restarted under load, and the database cannot carry the load alone |
| F2 | The database becomes slow for a while |
| P1 | Speed: clients that send the next request as soon as they have the answer |
| C1 | No result is older than allowed |
| C5 | Users do not get each other's results |
| C6 | A result that broke off in the middle is never served as complete |

Target files for real products are in [targets](targets): FunCache, ProxySQL 3.0, MaxScale 24.02 and ReadySet 1.34 (shallow caches). Install the
product first; only its program is needed. Each file says which settings differ from the defaults. If you know better ones, please tell us.

## PostgreSQL

With `--postgresql`, all scenarios run with the protocol of PostgreSQL, and with the targets in [targets/postgresql](targets/postgresql): FunCache, ProxySQL 3.0, Pgpool-II 4.8 and
ReadySet 1.34 (shallow caches). The built-in targets work as well:

```sh
cache-bench run H1 --postgresql -t naive,wait,targets/postgresql/funcache.toml
```

Proxies ask the database about its tables, functions and privileges. The simulated database passes such questions on to a real PostgreSQL server, which needs the roles `bench` and `bench2` with the same password, a
database `bench`, and an empty table that both may read. Without this server the answers mean nothing, and Pgpool-II may not cache.

```sql
create table obj (id bigint primary key, seq bigint, total bigint, exec bigint, started_us bigint, done_us bigint, usr text, pad text, crc text, cost_ms bigint, bytes bigint, warn bigint);
```

```sh
export CACHE_BENCH_CATALOG=127.0.0.1:5432 CACHE_BENCH_CATALOG_PASSWORD=...
```

Not included: PgCache, which has no time to live and follows the changes of real tables instead, so the simulated database cannot test it; MaxScale, whose cache is for MySQL and MariaDB only.

## Memory

Every run reports the memory of the cache's processes: at the start (`mem_start_mb`), the highest value, and at the end; the JSON file has one value per
second (`memory_mb`). Counted is memory of their own, anonymous and shared, not the program files. What several processes share counts once. M7 and M9 to M16 are about memory: do holes between
results add up, is memory given back, what do connections and unknown statements cost? `data_mb` is the size of the results that
were still cached, from a sample, and `data_pct_of_mem` what part of the process that is.

M16 is for large caches. Give it a machine with enough memory, about 80 bytes per query for the benchmark's own log on top, and enough time before the expiry, more than twice what the filling takes. Otherwise the
statements ask for results that are younger than those stored first, and these count as not found:

```sh
cache-bench run M16 -t targets/funcache.toml -s cache_mb=16000 -s expire_at_s=600
```

A target whose statements can carry a time to live lets half of the results expire at the same moment. With the others all results expire, at the pace at which they came;
set `ttl_ms` instead. `hook` names a program that runs when the cache is full, after the expiry, and at the end, with the phase and the process id as arguments.

## Many connections

`cache-bench connections` opens connections, up to 100,000 and more, and keeps them open while each asks a query now and then:

```sh
ulimit -n 250000
cache-bench connections 127.0.0.1:3307 -n 100000 --from 127.0.0.2,127.0.0.3,127.0.0.4,127.0.0.5 --every 10 --hold 30
```

It reports how fast they were opened, how many were refused, and the response times. One client address has only about 28,000 ports to one server
with the usual settings of Linux, so give it several with `--from`. `--every 0` keeps the connections silent; then start a second
one with few busy connections, to see whether the silent ones slow it down.

## Does the benchmark notice problems?

The built-in targets are small caches with known behaviour. `naive` has no protection at all, `wait` lets one client run the query for all,
and each `bad-` one has one deliberate defect. `cargo test --release` checks that every scenario tells them apart. Examples, from an
8-CPU virtual machine:

| | naive | wait |
|---|---|---|
| H1, 2,000 requests/s, 5 s: queries at the database (5 needed) | 812 | 5 |
| M1, one result as large as the cache: popular results fetched again | 58% | 0% |
| M1: database time that cost | 34.7 s | 0 |

Licensed under [Apache 2.0](LICENSE).
