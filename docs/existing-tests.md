# What the test suites of other caches check

We read the tests of products that cache query results, and of two caches from other fields, to find cases we had missed. This page lists
what they check and what we took over. State of December 2026; read from the source, not run.

| Suite | Most useful for us |
|---|---|
| [ProxySQL][px] TAP tests | Prepared statements, protocol differences between clients, session settings |
| [MaxScale][mx] system tests | Shared storage (Redis, memcached) that fails and comes back |
| [ReadySet][rs] | Waiting clients, refreshing, session variables, byte-for-byte equal answers, its own benchmark |
| [pgpool-II][pp] `006.memqcache` | Privileges, roles and schema changes |
| [Varnish][vt] test cases | Results that cannot be cached, waiting clients, errors during a refresh |
| [CacheLib][cl] CacheBench | Hit ratio with recorded loads, consistency under stress |

None of them has a test that measures damage to *other* queries: what a very large result pushes out, or how long
the database suffers after a restart. Those stay the core of cache-bench.

## Cases and where they went

**Many clients at once (H)**

| Case | Seen in | Here |
|---|---|---|
| Waiting clients whose awaited result cannot be cached must not queue up one by one, nor all start at once | Varnish (hit-for-miss, waiting list) | H6, done |
| The client that started the query leaves while others wait | Varnish, ReadySet | H4, done |
| The query takes longer than its result may live | ReadySet | H9, done |
| Refreshes that nobody uses, with a limit on the extra load | ReadySet (adaptive refresh) | H8, done |
| The database fails during a refresh; are old results still served, and does refreshing start again afterwards? | Varnish (grace), ReadySet | H10, done |
| Waiting has a time limit, after which clients run the query themselves | ReadySet | H4 with a very slow query, to do |

**Memory (M)**

| Case | Seen in | Here |
|---|---|---|
| A result larger than the whole cache (crashed MaxScale once, MXS-2727) | MaxScale | M1 with `large_pct` above 100 |
| Limit on how much may be pushed out for one new object | Varnish (`nuke_limit`) | M1, done |
| Expired results are removed by several threads while others read | ProxySQL | M4, to do |
| Popular set changes over time | CacheBench | M8, to do |

**Correct data (C)**

| Case | Seen in | Here |
|---|---|---|
| Age counts from the start of the query, also when an old result is refreshed | Varnish, ReadySet | C1, done |
| Cut-off answer from the database | Varnish | C6, done |
| Session variables that change results: `sql_select_limit`, `group_concat_max_len`, `lc_time_names`, `div_precision_increment`, `default_week_format`, `block_encryption_mode`, `windowing_use_high_precision`, besides `time_zone` and `sql_mode` | ReadySet, ProxySQL | C4, to do |
| The same after `SET GLOBAL`, seen by a new session; after resetting a connection | ReadySet | C4, to do |
| `SET` inside a statement batch | ProxySQL | C4, to do |
| Right removed in another session; `SET ROLE`; user changed on an open connection | pgpool-II | C5, to do |
| Table changed or dropped in another session | pgpool-II | C5, to do |
| Prepared statements: text and binary answers kept apart, parameters sent in parts, cursors, malformed execute | ProxySQL | C7, to do |
| Clients with different protocol options (`DEPRECATE_EOF`) share an entry | ProxySQL | C7, to do |
| Answers with several results; empty results; warnings | ProxySQL | C7, to do |
| Answer from the cache equal to that of the server, byte for byte, for all column types | ReadySet | C7, to do |
| Transaction state reported to the client is its own, not that of the client that filled the cache | ProxySQL | C7, to do |

**Failures (F)**

| Case | Seen in | Here |
|---|---|---|
| Shared storage is unreachable: clients must not be held up, and it is used again once it is back | MaxScale | F3, to do |
| Results come back from the database, but every one is an error | Varnish | H10, done |

## Load used by others

- ReadySet has a benchmark for its shallow caches: a product catalogue with hot, warm and cold parts that change at different
  rates. It measures *staleness* as the time since the first change that the served answer lacks. That is a better measure than the age of a
  result, because an old result of unchanged data is still right. We will add it with C2, where data changes.
- MaxScale mixes a given percentage of updates and selects (our P4).
- CacheBench replays recorded loads. No recorded SQL load with sizes and execution times seems to be public.

[px]: https://github.com/sysown/proxysql/tree/v3.0/test/tap/tests
[mx]: https://github.com/mariadb-corporation/MaxScale/tree/24.02/system-test
[rs]: https://github.com/readysettech/readyset
[pp]: https://github.com/pgpool/pgpool2/tree/master/src/test/regression/tests/006.memqcache
[vt]: https://github.com/varnishcache/varnish-cache/tree/master/bin/varnishtest/tests
[cl]: https://github.com/facebook/CacheLib/tree/main/cachelib/cachebench
