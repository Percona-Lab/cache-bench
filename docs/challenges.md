# What can go wrong in a database cache

Research from December 2026. Statements about products come from their documentation, source code or issue trackers and
**have not been tested by us yet**; testing them is the purpose of this project. The codes (H1, M1, ...) are the
scenarios in the [design](design.md).

## 1. Many clients miss at once (H)

When a popular result expires, every client that wants it goes to the database. Facebook measured 17,000 database
queries per second at peak for a set of keys prone to this, and 1,300 after letting only one client per key refill
the cache ([Scaling Memcache at Facebook][fb], 3.2.1).

| Remedy | What it leaves open |
|---|---|
| One client runs the query, the others wait | What if that client dies, is slow to read, or gets an error? |
| Serve the old result while one client refreshes it | Does not help on the first miss or after the result is gone |
| Refresh early at random ([XFetch][xf]) | No guarantee: two may refresh, or nobody if the query is rare |
| Refresh in the background | Wastes work on results nobody wants any more |
| Random variation of the TTL | Helps when many keys expire together, not with one hot key |

Less obvious cases:

- **The awaited result cannot be cached** (too large, has warnings). The waiters then either run one after another, or
  all start at once. FunCache does the second: its source releases all waiters to the server together.
- **Waiting has a time limit.** If the database is slow, all waiters give up at the same moment.
- **The herd is multiplied** by the number of proxies, or of threads if each has its own cache. This is MaxScale's
  default (`cached_data=thread_specific`) ([settings][mx]).
- **Refreshes pile up** when the query takes longer than the refresh interval. ReadySet documents this for scheduled
  refreshes ([docs][rs]) and fixed a bug where refreshes of one key accumulated ([#1626][rs1626]).

Products: ProxySQL has a soft TTL, off by default ([docs][px]), and an open request for protection on a plain miss
([#5777][px5777]). MaxScale describes one query per refresh between soft and hard TTL. ReadySet can make requests wait for the first.

## 2. Memory: the wrong things stay (M)

- **One very large result.** Making room for it can push out thousands of small, popular ones. MaxScale has no limit on the size of a
  result by default ([`max_resultset_size`][mx]). ProxySQL's source stores a result only if it did not have to start
  streaming it, by default at 4 MB. FunCache has a limit of 4 MB. Such limits raise the opposite question: the most expensive query may
  never be cached.
- **Many results used only once**, such as a report or a crawler going through all products. A plain
  LRU cache lets them push out popular ones. In 6,594 production traces, a stretch covering 10% of the objects typically contained
  72% that were requested only once ([S3-FIFO][s3]).
- **Which result is worth keeping?** A 1 kB result may take 10 s to compute, a 1 MB result 5 ms. Counting only
  use or size ignores the cost of getting it back. ReadySet weighs the query time.
- **The limit is not a limit.** ProxySQL documents its size as a soft limit without LRU eviction ([docs][px]). Above 90% its source drops
  entries by age of last use, in the oldest tenth of the *time range*, so a pass may free almost nothing if one entry is much older than the rest. MaxScale's
  limit is per thread by default. ReadySet's shallow cache had no limit by default until August 2026
  ([#1637][rs1637], fixed).
- **Full of results that do not expire.** FunCache's shared tier stores nothing new when it is full until something
  expires, so a flood of long-lived results could keep it closed to better ones.
- **Memory outside the cache.** Results are buffered for clients that read slowly, and once per client if copied. A large
  result has been reported to get ProxySQL killed for lack of memory ([#1990][px1990], open), and reading a 512 MB cached result with 10-20
  clients to stall it ([#1482][px1482], closed). Statistics per query pattern and per key grow too.

## 3. Wrong or old data (C)

- **Older than promised.** Is the TTL counted from the start of the query, its end, or the last use? ReadySet
  counts from the last *access* ([docs][rs]), so the refresh interval decides the age. With two tiers or a refresh in between, ages can add up.
- **Old data stored after an invalidation.** A client reads x=1; another writes x=2 and invalidates; the first now stores x=1,
  which stays. Facebook's leases exist for this as well ([3.2.1][fb]). At Meta such races took weeks to track down before they
  built a checker that looks only at what clients can observe ([Cache made consistent][cc]).
- **Going back in time.** A client reads new data from one proxy and older data from the next, or does not see its own write.
- **Someone else's data.** MaxScale's default (`users=mixed`) says itself that "a user can access data he should not have access to"
  ([settings][mx]). Similar: privileges revoked after the result was stored. At OpenAI, cancelled
  requests left connections out of step, so users received other users' cached data ([report][oai]).
- **Same text, different meaning.** Time zone, `sql_mode`, character set, default database, temporary tables and user
  variables change a result. ProxySQL's cache for PostgreSQL ignored session settings ([#6593][px6593]).
- **Half a result.** A query that was killed, or whose connection broke in the middle, must not be stored.
- **Transactions.** A result from an old snapshot must not be given to others, and a transaction must not mix cached and
  current rows if the application relies on its isolation level.

## 4. Failure and recovery (F)

The most dangerous property of a cache is that the database is no longer able to do the work without it. A database that can
handle 300 queries/s can serve 3,000 behind a cache with 90% hits. When the cache is lost, it gets ten times its
capacity. Queries time out, so nothing is stored, so the overload stays even after the original cause is gone. This is a *metastable
failure*; retries sustained more than half of the incidents studied in [Metastable Failures in the Wild][ms].

Slack had such an outage on 22 February 2022: cache nodes were replaced during peak traffic, and the misses hit an
expensive query. Recovery needed limits on client traffic, so that the cache could fill ([report][slack]).

Things to try: restart the cache under load, slow the database down for a moment, make the shared tier slow rather than dead,
freeze a proxy that holds a lock, let the clocks of two proxies differ, and combine each with clients that retry.

## 5. Cost of the cache itself (P)

MySQL removed its own query cache in 8.0. It did not scale on machines with many cores and could become the
bottleneck ([MySQL blog][qc]). So we also measure what a cache costs when it does *not* help: the time added to a miss, one hot
result read by all cores, large results, and a mix with many writes. In-memory caches are often not read-mostly: over 35% of
Twitter's 153 clusters had more than 30% writes ([Twitter][tw]).

## 6. Local, shared, or both (D)

A cache next to each application server is fast but holds a copy of everything on every server, starts empty on each new server, and
the servers may disagree. A shared cache holds each result once and survives restarts of the application, but every hit costs a network trip,
and a hot or large result can saturate one node. Combining them raises new questions: how small can the local
part be, how old can a result get when it has passed through two caches, and what happens when the shared part fails.

## 7. Hostile or unlucky queries (A)

- Random values in every query (`WHERE id = <random>`, `LIMIT <random>`) fill the cache with useless results.
- Query text made by a tool, with ever-changing `IN` lists, aliases or comments, creates endless patterns and keys. For
  ProxySQL it was reported that a different comment alone causes a miss ([#4564][px4564], closed).
- Many queries for things that do not exist: are empty results cached?

## What exists already

Tests of other caches, and what we took over from them, are on [a page of their own](existing-tests.md).

[CacheBench][cl] (CacheLib) and [libCacheSim][lcs] test cache libraries and eviction algorithms with keys and values, not SQL.
sysbench and BenchBase produce SQL load but do not know whether an answer was cached, old or wrong. On GitHub we found several small
demonstrations of the thundering herd, mostly with Redis, and none for caching SQL proxies.

[fb]: https://pdos.csail.mit.edu/6.824/papers/memcache-fb.pdf
[xf]: https://www.vldb.org/pvldb/vol8/p886-vattani.pdf
[ms]: https://www.usenix.org/system/files/osdi22-huang-lexiang.pdf
[s3]: https://www.pdl.cmu.edu/PDL-FTP/Storage/FIFOqueues-SOSP23.pdf
[tw]: https://www.pdl.cmu.edu/PDL-FTP/associated/OSDI20_TwemcacheWorkload.pdf
[cc]: https://engineering.fb.com/2022/06/08/core-infra/cache-made-consistent/
[slack]: https://slack.engineering/slacks-incident-on-2-22-22/
[oai]: https://openai.com/index/march-20-chatgpt-outage/
[qc]: https://dev.mysql.com/blog-archive/mysql-8-0-retiring-support-for-the-query-cache/
[px]: https://proxysql.com/documentation/query-cache
[px1482]: https://github.com/sysown/proxysql/issues/1482
[px1990]: https://github.com/sysown/proxysql/issues/1990
[px4564]: https://github.com/sysown/proxysql/issues/4564
[px5777]: https://github.com/sysown/proxysql/issues/5777
[px6593]: https://github.com/sysown/proxysql/issues/6593
[mx]: https://mariadb.com/docs/maxscale/reference/maxscale-filters/maxscale-cache/cache-settings
[rs]: https://readyset.io/docs/concepts/shallow-caching
[rs1626]: https://github.com/readysettech/readyset/issues/1626
[rs1637]: https://github.com/readysettech/readyset/issues/1637
[cl]: https://github.com/meta/CacheLib
[lcs]: https://github.com/1a1a11a/libCacheSim
