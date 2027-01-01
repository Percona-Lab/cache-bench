# Design

Proposal, December 2026. Step 1 of the [order of work](#order-of-work) is done; the reference caches are small proxies for now, so that they are
tested in the same way as products. See [what can go wrong](challenges.md) for the reasons behind the scenarios.

## Principles

1. **Judge from outside.** Counters of the products are recorded, but the verdict comes from what clients receive and what reaches
   the database. The same test then works for every product.
2. **Compare with the ideal.** "500 queries reached the database" means little. "1 was needed" makes it a result.
3. **Send load as users do.** Requests arrive on schedule, whether or not earlier ones were answered (open loop), and latency counts
   from the scheduled time. A test that waits for each answer slows down with the server and hides the problem.
4. **Best settings for each product**, published with the result, plus the defaults, because many people run those.
5. **No overall score.** A result is a list of answers, one per question.

## Parts

```
 driver ----> cache under test ----> tap ----> MySQL / MariaDB
 (clients)    (or none)                 \----> built-in simulated database
    \____________ one process, one clock ____/
```

One Rust program, `cache-bench`, holds both the driver and the tap, so events on the two sides of the cache can be compared
on the same clock. For tests on several servers the same program runs as an agent on each one, see [Layouts](#layouts).

**Tap.** Sits between the cache and the database and sees every query that gets through. It counts and times them, and can
add delay, limit concurrency, return errors, cut a connection in the middle of a result, or stop answering.

**Simulated database.** Speaks the protocols of MySQL and PostgreSQL and answers from a formula: chosen size, chosen run time, chosen capacity. This
makes herds and overload repeatable on a laptop and in CI. Real servers are used for correctness and for
final performance numbers.

**Results that describe themselves.** Each answer carries its key, the version of the data, the user and session settings it was made for, and a checksum.
The simulated database adds the number of the execution and its start time. The driver can then tell for every answer:

| Question | How |
|---|---|
| Hit or miss? | Same execution number as an earlier answer |
| How old? | Time since the next version was committed |
| Correct and complete? | Checksum, key and settings match the request |
| Meant for this user? | User in the answer |

With a real server, data versions are ordinary columns raised by a writer in the driver; executions are counted by the tap.

**Drivers for each product**: start, configure, flush, stop, read counters. First round, all for MySQL: no cache, ProxySQL,
MaxScale, FunCache, ReadySet, and reference implementations inside the driver (Valkey as cache-aside: naive, one client per key,
leases, XFetch). The references show what each technique achieves, and check the benchmark itself: the naive one must fail the
herd test.

ReadySet is tested as two entries, because its modes solve different problems:

| | Shallow | Deep |
|---|---|---|
| Keeps | the result, for a time | a result it updates from the replication stream |
| Comparable to the others | directly, in all scenarios | only in part: nothing expires, so H1 and H3 do not apply |
| What matters instead | | delay after a write (C1 to C3), memory, time to build a cache, queries it does not support |
| Database behind it | simulated or real; from its source, this mode seems to need no replication (to be confirmed) | real MySQL only |

For the deep mode the tap must also pass the replication stream through, and can delay it.

## Layouts

Where the cache runs matters as much as which one it is. Every layout has the same application servers and database:

| | Layout | On each application server | Shared |
|---|---|---|---|
| L0 | No cache | - | - |
| L1 | Local only | full cache | - |
| L2 | Remote proxy | - | one or more proxies with the cache in their memory |
| L3 | Shared store alone | proxy or library that keeps nothing itself | distributed cache |
| L4 | Small local + shared store | proxy or library with a small cache | distributed cache |
| L5 | Central proxies + shared store | - | several proxies with a cache in their memory, and a distributed cache behind them |

The main question is **L4 against L3**: what does a small cache next to each application add to a shared one, and what does it cost?
L5 is the central alternative to L4, for example FunCache on two or three servers of its own instead of next to every application: fewer
copies and nothing to install on application servers, but every hit costs a network trip.
L2 and L3 are both "remote", but differ: L2 costs one network trip and keeps results in one proxy's memory, L3 spreads them over
several servers that can fail one at a time.

| Entry | L1 | L2 | L3 | L4 | L5 |
|---|---|---|---|---|---|
| FunCache | yes | yes | with FoundationDB and no local cache (setting to be tested or added) | with FoundationDB | with FoundationDB |
| MaxScale | in memory | in memory | with Redis as storage; Valkey is not named in its documentation but uses the same protocol, to be tested | no local cache in front of Redis found in its documentation | - |
| ProxySQL, ReadySet | yes | yes | no built-in option found in their documentation | - | - |
| Reference (application + Valkey) | in-process cache | - | Valkey | Valkey plus in-process cache, kept current by [client-side caching][csc] | - |

Valkey does not cache queries by itself: it stores values under keys and knows no SQL. It takes part as the store that something else uses:
the application ("cache-aside": look up the key, on a miss ask MySQL and store the result; here the driver plays that role), or
MaxScale through its Redis storage. FoundationDB has the same place behind FunCache.

What we expect, to be confirmed or refuted:

- L4 wins when a few results get most of the requests and when results are large: a 1 MB result read 1,000 times per second is
  8 Gbit/s of network traffic in L3 and none from a local cache.
- L4 gains little when popularity is spread evenly, because the local cache rarely has the result.
- L4 pays with memory (the same result on every server), CPU taken from the application, and servers that disagree for a while.
- L1 sends more to the database with every application server added; L3 and L4 should not.

**Fair comparison.** Each layout gets the same total memory, counting every copy: local caches on all servers, and replicas in the shared
store. How it is divided is a setting to optimize, so each layout is shown at its best. Cost is shown as well: servers, memory,
CPU and network traffic per 1,000 queries.

**Servers.** About ten for a full run: 4 application servers (driver agent, plus the local cache), 3 for the shared store, 1 for a remote
proxy, 1 for the database with the tap, 1 to coordinate. More application servers can be simulated by running several agents with separate caches on
each machine. That is good for counting database queries, but not for speed. A small version on one machine, with added
network delay, is for development and CI.

**Clocks.** With several servers there is no single clock. The coordinator measures the offset of every agent before, during and after a run, and every age is
reported with that uncertainty. Checks that need exact times also run on one machine.

[csc]: https://valkey.io/topics/client-side-caching/

## Measures

- **Extra executions**: executions at the database divided by the fewest possible with this TTL.
- **Peak concurrency** at the database for one key, and in total.
- **Latency** p50, p99, p99.9 and maximum, per second as well as in total, by kind of query.
- **Damage**: database time spent on recomputing results that were pushed out, compared with the same run without the disturbance.
- **Time to recover**: from the end of the disturbance until latency and database load are back to normal; "never" is a possible value.
- **Age** of answers: distribution, the maximum, and how many exceeded the promised limit.
- **Memory** of the process, compared with the configured limit.
- **CPU** per query of the cache and of the driver itself.
- **Where answers came from**: local cache, shared store or database, with the latency of each.
- **Network traffic** per query, between which servers.
- **Disagreement**: how long application servers give different answers to the same query.

## Scenarios

*Check* gives pass or fail. *Measure* gives a curve or numbers.

### H: many clients miss at once
| | Scenario | Kind |
|---|---|---|
| H1 | One hot result expires; 10 to 5,000 clients; query takes 1 ms to 5 s | measure |
| H2 | Empty cache, all clients start together | measure |
| H3 | 10,000 results stored together expire together | measure |
| H4 | The client that runs the query disconnects, is killed, or reads slowly while others wait | check |
| H5 | The query fails: is it repeated by every waiter, and is the error stored? | check |
| H6 | The awaited result turns out not to be cacheable | measure |
| H7 | H1 through several proxies | measure |
| H8 | Clients lose interest: what is refreshed for nobody? | measure |
| H9 | The query takes longer than its result may live | measure |
| H10 | The database answers with errors for a while | check and measure |

### M: memory
| | Scenario | Kind |
|---|---|---|
| M1 | Steady popular load, then **one** result of 1% to 200% of the cache size | measure |
| M2 | The same with a stream of large results, once each and repeated | measure |
| M3 | A scan of results used once, during steady load | measure |
| M4 | Data larger than the cache; compared with simulated LRU and the best possible choice | measure |
| M5 | Cheap and expensive results compete; size and cost independent of each other | measure |
| M6 | Cache filled with long-lived useless results, then the real load | measure |
| M7 | Memory in use against the limit, with 50 slow readers of large results | measure |
| M8 | Popular set moves over time | measure |
| M9 | Many small results: memory really used, compared with the configured size | measure |
| M10 | Sizes from tens of bytes to a megabyte replace each other in a full cache, 10 times its size: does the process grow from round to round? | measure |
| M11 | Everything expires but one result in 20, spread over the memory | measure |
| M12 | Small results, then large ones, then small ones: memory cut for one size is of no use for another | measure |
| M13 | 5,000 connections: open, each used once, closed | measure |
| M14 | 50,000 statements with different texts, on a cache that is already full | measure |
| M15 | Light load with a large result now and then: what a small server pays | measure |
| M16 | Tens of GB: speed while filling, reads, half of it expires at once, new results | measure |

### C: correct data
| | Scenario | Kind |
|---|---|---|
| C1 | Age never above the promised limit, under load, refresh and restart | check |
| C2 | Read your own writes; never go back in time; one and several proxies | check, where promised |
| C3 | Slow read overlapping a write and an invalidation | check |
| C4 | Sessions with different time zone, `sql_mode`, character set, database, temporary tables | check |
| C5 | Users with different rights, views by user, revoked rights, account dropped | check |
| C6 | Result cut off by a kill or broken connection is never served | check |
| C7 | Text and prepared statements, warnings, several results, inside transactions | check |
| C8 | Random mix of all of these with random faults, for hours | check |

### F: failure and recovery
| | Scenario | Kind |
|---|---|---|
| F1 | Cache restarts under load, database sized for 5-50% of the load, clients retry or not | measure |
| F2 | Database slow for 10 s | measure |
| F3 | Shared tier down, slow, or frozen | measure |
| F4 | One of several proxies killed or paused while it refreshes | check |
| F5 | Clocks of the proxies differ | check |
| F6 | Load rises step by step past the capacity and comes back down | measure |

### D: distributed cache
All compare L4 with L3, and with the other layouts where useful.

| | Scenario | Kind |
|---|---|---|
| D1 | Local cache from 0 to 50% of the total memory; where is the best point? | measure |
| D2 | 1 to 32 application servers: database queries, herd (H1, H3), memory used for copies | measure |
| D3 | Result size, 1 kB to 4 MB: network traffic and latency | measure |
| D4 | Popularity from even to very uneven, and moving over time | measure |
| D5 | Network delay to the shared store: same rack, same zone, other zone | measure |
| D6 | An application server restarts, or ten are added at once: how fast is it useful, how much reaches the database? | measure |
| D7 | One node of the shared store fails; then all of it. Does the local cache carry the load? | measure |
| D8 | Disagreement and age across servers, including a client that changes server between requests | check, where promised |
| D9 | One very large result (M1): does it disturb the local caches, the shared store, or both? | measure |
| D10 | Application servers short of CPU or memory: what does the local cache take from the application? | measure |

### P: cost of the cache
| | Scenario | Kind |
|---|---|---|
| P1 | Hits: throughput and latency by result size, 1 row to 16 MB | measure |
| P2 | One hot result, 1 to all cores | measure |
| P3 | Added time when nothing is cached | measure |
| P4 | Mix of reads and writes, 0-50% writes | measure |

### A: hostile or unlucky queries
| | Scenario | Kind |
|---|---|---|
| A1 | Random values, only some of them repeated | measure |
| A2 | Endless new query patterns: memory and speed | measure |
| A3 | Queries for things that do not exist | measure |

## Default load

Popularity follows a Zipf distribution and shifts over time. Result sizes are log-normal, from 100 bytes to several MB, not one
fixed size. Query times are chosen independently of size. Clients have a timeout, and retries can be turned on. Everything
is set in one TOML file per scenario and uses a fixed random seed.

## Example: M1

1. 2,000 popular results fill 70% of a 256 MB cache. Load is steady at 60% of what the setup can do; nearly all are hits.
2. At 60 s, one client asks for one 200 MB result.
3. For the next 60 s, watch how many popular results are fetched again, the time the database spends on that, the p99 of the
   other clients and the memory of the process.
4. Repeat with 1% to 200% of the cache size, for a result asked for once and for one asked for every second.

A good cache shows no visible change for the first and serves the second from memory if that saves more than it costs.

## Output

Each run writes one JSON file with every setting, versions, the hardware and per-second data. `cache-bench report` turns a directory of runs into
a static HTML page. Runs are repeated at least three times, and differences within the noise are reported as such.

- **CI**: the checks and short herd tests against the simulated database, a few minutes.
- **Full run**: dedicated machines, with driver, cache and database apart from each other.

## Order of work

1. Tap, simulated database, driver, no cache and naive cache-aside. H1, H4, H6, M1, C1, C6: enough to show that the
   method works.
2. ProxySQL, MaxScale, FunCache and ReadySet (shallow); the rest of H and M; the first report.
3. Real servers, ReadySet (deep), C and F.
4. Agents on several servers, then D: FunCache and the Valkey reference first, MaxScale with Redis, and with Valkey if that works, for L3.
5. P on dedicated hardware.
6. PostgreSQL.

## Open questions

- Is Valkey as application-side cache a full participant, or only the reference? For the layouts (D) it is the best-known way to
  build a shared cache, so there it should be a full participant.
- Should defects we find be reported upstream before a report is published? We suggest yes, always for wrong data or data of other users.
- Which production traces of SQL queries could be used? The public Twitter traces have keys and sizes but no SQL.
