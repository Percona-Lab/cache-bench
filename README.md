# cache-bench

Benchmarks and stress tests for database query caches: caching proxies such as ProxySQL, MaxScale, ReadySet and
[FunCache](https://github.com/Percona-Lab/FunCache), and caching done in the application.

Most cache benchmarks measure how fast a hit is. This one is about what happens when things go wrong: a popular
result expires while a thousand clients want it, one huge result pushes out everything else, the cache restarts under
full load, or a client gets data that is too old or not its own.

> **Status: design, no code yet.** Comments are welcome as issues.
>
> **AI disclosure.** The research and design were done with an AI assistant (Claude) and have only been spot-checked by
> a person. They may contain mistakes. Please open an issue if you find one.
>
> **Interest.** FunCache comes from the same people as this benchmark. It gets the same tests as everything else, its known
> weak spots are listed too, and every product should run with its best settings. Corrections from the other projects are welcome.

MySQL and MariaDB come first, PostgreSQL later.

- [What can go wrong in a database cache](docs/challenges.md): the research, with sources
- [Design](docs/design.md): how we plan to test it

Licensed under [Apache 2.0](LICENSE).
