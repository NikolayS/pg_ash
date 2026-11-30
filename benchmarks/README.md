# pg_ash 2.0 overhead and saturation benchmarks

This writeup measures the CPU, throughput, latency, WAL, and disk cost of `pg_ash` under load. It includes an 8-core server saturated at 100 concurrent sessions and addresses [issue #226](https://github.com/NikolayS/pg_ash/issues/226).

## Takeaway and stated overhead budget

We ran all measurements on PostgreSQL 18.7 (`cron.log_run = off`) on 8 dedicated AMD EPYC-Milan vCPUs, 30.6 GiB RAM, and local NVMe:

- **CPU cost:** 1-second sampling used **0.225%** of host CPU under 100-session read-write saturation (`perf` flame graph). In isolated `pg_stat_statements` runs at 100 active sessions, `ash.run_take_sample()` averaged **16.4 ms/tick** (~0.20% of 8 cores; ~0.22% with `ash.run_rollup_minute()`).
- **Throughput budget:** Worst-case workload TPS drop across all 57 valid trials was **1.57%** (50-client TPC-B with `pg_stat_statements`). That sits within the ~1.5–2% run-to-run variance of OLTP writes. At 99.93% CPU saturation on 155k TPS read-only queries, 1-second sampling cost **0.70%** TPS.
- **Sampler reliability:** Every active trial recorded `skipped_samples = 0` and `missed_samples = 0`. In isolated 100-session runs, `ash.run_take_sample()` peaked at **19.74 ms** (with `insert_errors = 0`), well below the 500 ms `statement_timeout` safety cap.
- **WAL cost:** Steady-state `pg_ash` WAL ranged from **31.0 to 75.7 MiB/day** across 10–100 active sessions at 1s logged cadence (`376–918 B/s`). Switching to 15s cadence cut WAL to **14.9 MiB/day** (-80%). Using `ash.set_sample_persistence('unlogged')` at 1s cut WAL to **11.4 MiB/day** (-85%).
- **Operational warning (`cron.log_run`):** Leaving `pg_cron`'s default `cron.log_run = on` raised 100-session 1s WAL to **170.2 MiB/day** (`2,065 B/s`). That more than doubles total WAL (`+94.5 MiB/day` from `cron.job_run_details`).
- **Disk growth (100 active sessions, 5 wait events, 50 queries):** Raw samples grew at **45.95 MiB/day** at 1s. TRUNCATE rotation bounds raw storage to `(num_partitions - 1)` days (~92 MiB at default 3 partitions). `ash.rollup_1m` grew at **1.49 MiB/day/db** (~45 MiB for 30 days), and `ash.rollup_1h` grew at **88.0 KiB/day/db** (~31 MiB/year/db).

### Conditions for this budget

This budget holds on PostgreSQL 18.7, 8 dedicated vCPUs, `pg_cron` 1.6.8 in background-worker mode, and `cron.log_run = off`. It covers 10–100 concurrent sessions on `pg_ash` `main` commit `d962112` (`devel/sql/ash-install.sql`). Measure on target hardware if you run 1–2 vCPU instances, 500+ active sessions, high query-ID churn, or short checkpoint intervals.

## Recommendation: default-on vs opt-in

- **4+ vCPU instances:** Enable `pg_ash` by default at 1-second cadence and set `cron.log_run = off` (requires a PostgreSQL restart). Under 8-core saturation, sampler CPU stays near 0.22%, TPS stays within 2%, and steady-state WAL stays under 80 MiB/day at 100 active sessions.
- **1–2 vCPU instances or strict WAL budgets:** Start with **15-second cadence** (`select ash.start('15 seconds')`). It cuts sampler CPU and steady-state WAL by ~80–93% while keeping `ash.rollup_1m` and `ash.report()` usable. If you need 1-second detail on a WAL-sensitive primary without standby raw reads, call `select ash.set_sample_persistence('unlogged')` (-85% steady-state WAL; raw ring clears on crash).
- **Self-throttling follow-up:** Saturation at 100 active sessions on 8 cores produced zero skipped or missed samples and kept `ash.run_take_sample()` under 20 ms. No self-throttling blocker appeared in this regime. Revisit self-throttling if future testing covers 1–2 vCPU or 500+ session saturation.

## Test environment and configuration

- **Host:** Hetzner Cloud `ccx33` (`hel1`), AMD EPYC-Milan, 8 dedicated vCPUs (4 cores × 2 threads), 30.6 GiB RAM, local NVMe.
- **OS and software:** Ubuntu 24.04.5 LTS (`Linux 6.8.0-151-generic`, x86_64), PostgreSQL 18.7 (`18.7-1.pgdg24.04+5`), `postgresql-18-cron` 1.6.8 (`extversion 1.6`), `pg_ash` `devel/sql/ash-install.sql` at commit `d962112`.
- **PostgreSQL config:** `shared_buffers = 8GB`, `effective_cache_size = 24GB`, `work_mem = 16MB`, `max_connections = 250`, `max_wal_size = 16GB`, `checkpoint_timeout = 30min`, `synchronous_commit = on`, `cron.use_background_workers = on`, `cron.log_run = off`.
- **Workloads (`pgbench -s 100 -M prepared -j 16`, ~1.5 GiB dataset in RAM):**
  - `tpcb`: default read-write TPC-B-like transactions (row locks, updates, WAL writes), tested with `pg_stat_statements` both `on` and `off`.
  - `select-only` (`pgbench -S`): pure CPU saturation at ~99.9% host CPU and ~155k TPS (`pg_stat_statements = on`).
- **Trial protocol:** 8s warmup and 30s timed runs, 2 interleaved repeats per cell (`off, 1s, 15s` reversed on repeat 2). `pgbench --log --sampling-rate=0.1` recorded exact `p50`/`p95`/`p99` latencies. Every active cell passed the harness validity check (`sample_rows > 0` and accounted ticks verified).

## Workload throughput and latency matrix

Medians across 2 interleaved 30-second repeats per cell (`57/57` trials valid; `skipped_samples = 0` and `missed_samples = 0` everywhere). The 3 `select-only` unlogged cells ran 1 repeat each (`repeats = 1`).

### Read-write OLTP (`tpcb`, `pg_stat_statements = on`)

| Clients | Cadence | TPS (median) | TPS vs off | p50 (ms) | p95 (ms) | p99 (ms) | Host CPU | Ticks / 30s | Avg active observed |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 10 | off | 7,899 | — | 1.179 | 1.645 | 2.316 | 63.6% | 0 | — |
| 10 | 15s | 7,867 | -0.41% | 1.202 | 1.676 | 2.435 | 64.7% | 2.0 | 9.0 |
| 10 | 1s | 7,946 | +0.59% | 1.177 | 1.728 | 2.611 | 64.3% | 30.0 | 9.2 |
| 50 | off | 16,458 | — | 2.809 | 5.133 | 7.168 | 92.1% | 0 | — |
| 50 | 15s | 16,203 | -1.55% | 2.830 | 5.296 | 7.704 | 91.5% | 2.0 | 45.5 |
| 50 | 1s | 16,200 | -1.57% | 2.860 | 5.254 | 7.447 | 92.1% | 30.0 | 46.2 |
| 100 | off | 14,714 | — | 6.112 | 12.271 | 17.805 | 95.6% | 0 | — |
| 100 | 15s | 15,006 | +1.98% | 6.021 | 11.796 | 17.137 | 96.7% | 2.0 | 90.8 |
| 100 | 1s | 14,525 | -1.28% | 6.162 | 12.621 | 18.791 | 95.3% | 29.5 | 92.9 |

### Read-write OLTP (`tpcb`, `pg_stat_statements = off`)

| Clients | Cadence | TPS (median) | TPS vs off | p50 (ms) | p95 (ms) | p99 (ms) | Host CPU | Ticks / 30s | Avg active observed |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 10 | off | 8,397 | — | 1.138 | 1.510 | 1.880 | 65.2% | 0 | — |
| 10 | 15s | 8,516 | +1.41% | 1.128 | 1.490 | 1.852 | 65.3% | 2.0 | 9.5 |
| 10 | 1s | 8,740 | +4.08% | 1.106 | 1.464 | 1.837 | 65.7% | 30.0 | 9.3 |
| 50 | off | 17,149 | — | 2.745 | 4.857 | 6.407 | 94.0% | 0 | — |
| 50 | 15s | 17,158 | +0.05% | 2.742 | 4.869 | 6.388 | 93.8% | 2.0 | 48.8 |
| 50 | 1s | 17,184 | +0.20% | 2.758 | 4.824 | 6.331 | 94.4% | 30.0 | 45.0 |
| 100 | off | 15,746 | — | 5.765 | 11.072 | 15.756 | 97.4% | 0 | — |
| 100 | 15s | 15,611 | -0.86% | 5.822 | 11.189 | 15.937 | 97.2% | 2.0 | 89.8 |
| 100 | 1s | 15,898 | +0.96% | 5.726 | 11.185 | 15.945 | 97.4% | 29.5 | 91.5 |

### Pure CPU saturation (`select-only`, `pg_stat_statements = on`)

| Clients | Cadence | Persistence | TPS (median) | TPS vs off | p50 (ms) | p95 (ms) | p99 (ms) | Host CPU | Ticks / 30s |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 10 | off | logged | 153,369 | — | 0.052 | 0.117 | 0.140 | 99.96% | 0 |
| 10 | 15s | logged | 153,579 | +0.14% | 0.052 | 0.117 | 0.140 | 99.95% | 1.5 |
| 10 | 1s | logged | 154,831 | +0.95% | 0.051 | 0.116 | 0.137 | 99.94% | 26.0 |
| 10 | 1s | unlogged | 156,293 | +1.91% | — | — | — | — | 27.0 |
| 50 | off | logged | 155,053 | — | 0.303 | 0.421 | 0.503 | 99.94% | 0 |
| 50 | 15s | logged | 155,328 | +0.18% | 0.304 | 0.420 | 0.493 | 99.93% | 2.0 |
| 50 | 1s | logged | 154,246 | -0.52% | 0.305 | 0.425 | 0.515 | 99.93% | 27.5 |
| 50 | 1s | unlogged | 154,803 | -0.16% | — | — | — | — | 30.0 |
| 100 | off | logged | 155,061 | — | 0.601 | 0.760 | 0.868 | 99.91% | 0 |
| 100 | 15s | logged | 154,965 | -0.06% | 0.600 | 0.756 | 0.871 | 99.92% | 1.5 |
| 100 | 1s | logged | 153,972 | -0.70% | 0.601 | 0.764 | 0.904 | 99.93% | 26.0 |
| 100 | 1s | unlogged | 154,260 | -0.52% | — | — | — | — | 28.0 |

*Note on `select-only`:* At 99.93% CPU saturation and 155k TPS, logged 1s runs delivered 26.0–27.5 ticks per 30s (unlogged delivered 27–30). CPU scheduling delayed 2–4 ticks without triggering `skipped_samples` or `missed_samples`. Observed `avg_active` stayed at 2.2–2.8 because each 0.05–0.6 ms `SELECT` finishes quickly between client round-trips. In contrast, 100-client `tpcb` kept 91.5–92.9 sessions continuously active at 1s cadence (89.8–92.9 across 1s and 15s).

## CPU attribution (`perf` flame graphs + `pg_stat_statements`)

We captured system-wide `perf record -F 99 -a -g` profiles during the 100-client `tpcb` saturation runs (`pg_stat_statements = on`, ~95.5% host CPU):

- **Control (`off`):** [results/flamegraph_c100_off.svg](results/flamegraph_c100_off.svg)
- **Sampling (`1s`):** [results/flamegraph_c100_1s.svg](results/flamegraph_c100_1s.svg)

| Stack attribution (`perf` folded symbols) | Control (`off`) | `pg_ash` (`1s`, 100 clients) |
|---|---:|---:|
| `pg_cron` worker (`pg_cron`, `CronBackgroundWorker`) | 0.004% | **0.225%** |
| `plpgsql` execution | 0.000% | **0.145%** |
| `pg_stat_activity` snapshot (`pg_stat_get_activity`, `pgstat_fetch_stat_beentry`, `pgstat_read_current_status`) | 0.000% | **0.009%** |

Independent cross-check from `pg_stat_statements` during the isolated 60-second steady-state WAL runs (`pg_sleep` sessions, logged, `cron.log_run = off`):

| Active sessions | `ash.run_take_sample()` mean | `ash.run_take_sample()` max | `ash.run_rollup_minute()` (1/min) | Implied share of 8 vCPUs |
|---:|---:|---:|---:|---:|
| 10 | 15.9 ms | 17.2 ms | 79.5 ms | 0.21% |
| 50 | 16.1 ms | 18.7 ms | 77.6 ms | 0.22% |
| 100 | 16.4 ms | 18.8 ms | 78.5 ms | 0.22% |

Both measurements agree: 1s sampling at 100 active sessions uses ~**0.018 vCPU** (~0.22% of 8 cores, or ~1.7% of 1 core). Across all six active WAL cells (including 15s at 19.74 ms and unlogged at 18.81 ms), peak `ash.run_take_sample()` latency stayed below 20 ms.

## WAL generation and backup / replication delta

We isolated `pg_ash` WAL from workload writes and autovacuum using `benchmarks/run_wal_isolation.py`. Each cell held 10, 50, or 100 active `pg_sleep` sessions across 20 distinct query shapes (`autovacuum = off`). After a 10-second warmup, we measured a 60-second steady-state window containing 59–60 ticks (or 4 at 15s) plus one `ash.run_rollup_minute()` call. Every cell verified exact observed `avg_active` (`10.0`, `50.0`, `100.0`) and `insert_errors = 0`.

| Active sessions | Cadence | Persistence | `cron.log_run` | Steady-state WAL | WAL / day | `take_sample` WAL (60s) | `rollup_minute` WAL (1 call) | Mean sample row |
|---:|---|---|---|---:|---:|---:|---:|---:|
| 10 | off | logged | off | 17.5 B/s | 1.44 MiB/day | — | — | — |
| 10 | 1s | logged | off | 375.6 B/s | **30.95 MiB/day** | 17.0 KiB | 701 B | 105.9 B |
| 50 | 1s | logged | off | 714.5 B/s | **58.87 MiB/day** | 36.7 KiB | 991 B | 270.0 B |
| 100 | 1s | logged | off | 918.4 B/s | **75.67 MiB/day** | 48.4 KiB | 995 B | 470.0 B |
| 100 | 15s | logged | off | 181.3 B/s | **14.94 MiB/day** | 8.8 KiB | 847 B | 470.0 B |
| 100 | 1s | unlogged | off | 137.7 B/s | **11.35 MiB/day** | 3.5 KiB | 693 B | 470.0 B |
| 100 | 1s | logged | **on** | 2,065.1 B/s | **170.16 MiB/day** | 48.4 KiB | — | 470.0 B |

Key operational takeaways for replication and WAL archiving:

- Under 100-client `tpcb` (~30 MiB/s workload WAL), logged `pg_ash` at 1s adds `< 0.004%` to archive and replication traffic.
- On a quiet or read-mostly primary, `31–76 MiB/day` is the steady-state archive and replication delta. First writes after checkpoints add full-page images (~100–200 KiB per checkpoint interval, or ~15–60 MiB/day at 5–15 minute checkpoints).
- Setting `cron.log_run = off` (with a PostgreSQL restart) cuts combined `pg_ash` + `pg_cron` WAL by more than half. With `cron.log_run = on`, `cron.job_run_details` alone generated **53.7 KiB/min** (plus commit records), raising daily WAL to `170.2 MiB/day`.
- Calling `ash.set_sample_persistence('unlogged')` cuts steady-state `pg_ash` WAL by 85% (`75.67 -> 11.35 MiB/day`). Remaining WAL comes from logged `ash.rollup_1m` writes and config metadata updates.

## On-disk storage growth per day

We seeded 24 full hours of 1-second samples (86,400 rows, 100 active sessions, 5 wait events, 50 queries), ran `ash.rollup_minute()` and `ash.rollup_hour()` to completion, ran `VACUUM ANALYZE`, and measured `pg_total_relation_size()` (heap + indexes + TOAST):

| Tier | Seeded rows | Measured bytes / row (incl. indexes) | Daily growth (100 active sessions, 1 db) | Retained steady-state footprint (defaults) |
|---|---:|---:|---:|---:|
| Raw `ash.sample_*` (1s) | 86,400 | 557.7 B | **45.95 MiB/day** | ~92 MiB (3 partitions, 1-day rotation) |
| Raw `ash.sample_*` (15s) | — | 557.7 B | **3.06 MiB/day** | ~6.1 MiB (3 partitions, 1-day rotation) |
| `ash.rollup_1m` | 1,440 | 1,086.6 B | **1.49 MiB/day/db** | ~45 MiB/db (30-day retention) |
| `ash.rollup_1h` | 24 | 3,754.7 B *(1,192 B tuple)* | **88.0 KiB/day/db** | ~31 MiB/year/db (~157 MiB over 5 years) |

## Reproducing

Both scripts and the full machine-readable dataset live in this directory:

- [run_overhead_bench.py](run_overhead_bench.py) — parameterized `pgbench` matrix, optional `--vcpu` pinning, latency percentile extractor, 24-hour rollup disk sizing, and `perf` flame graph runner.
- [run_wal_isolation.py](run_wal_isolation.py) — isolated steady-state WAL and `pg_stat_statements` attribution runner with server-side backend cleanup and strict validity checks.
- [results/pg18-ccx33-2026-11-29.json](results/pg18-ccx33-2026-11-29.json) — complete raw JSON for all 57 trials, 7 zero-leak WAL cells, 24-hour rollup sizing, and `perf` sample counts.

Example invocation on Ubuntu 24.04 with PostgreSQL 18, `postgresql-18-cron`, `perf`, and `/opt/FlameGraph`:

```bash
python3 benchmarks/run_overhead_bench.py \
  --installer "$(python3 devel/scripts/ash_sql_chain.py fresh-install-path)" \
  --output-dir /tmp/pgash-bench \
  --scale 100 --shared-buffers 8GB \
  --duration 30 --warmup 8 --repeats 2 \
  --cadences off,1s,15s --clients 10,50,100 \
  --pgss-modes on,off --workloads tpcb,select-only \
  --cron-log-run off --flamegraph --include-unlogged-wal
```

## Limitations

- Measurements cover one hardware shape (8 dedicated AMD EPYC-Milan vCPUs, NVMe, 30.6 GiB RAM) on PostgreSQL 18.7. We did not test 1–2 vCPU instances or 500+ active-session bursts.
- Each OLTP cell ran two 30-second repeats (`select-only` unlogged cells ran one repeat). `tpcb` run-to-run variance is roughly ±1.5–2%, so small TPS deltas inside that band reflect noise.
- Steady-state WAL runs used warm `query_map` tables without mid-window checkpoints. High query-ID churn or frequent checkpoints add extra `query_map` inserts and full-page images.
