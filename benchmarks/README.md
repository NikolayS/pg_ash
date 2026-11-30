# pg_ash 2.0 overhead and saturation benchmarks

This writeup measures the CPU, throughput, latency, WAL, and disk cost of `pg_ash` under load, including an 8-core server saturated at 100 concurrent sessions. It addresses [issue #226](https://github.com/NikolayS/pg_ash/issues/226).

## Takeaway and stated overhead budget

On PostgreSQL 18.7 with 8 dedicated AMD EPYC-Milan vCPUs, 30.6 GiB RAM, and local NVMe (`cron.log_run = off`):

- **CPU cost:** `pg_ash` at 1-second sampling used **0.225%** of total host CPU under 100-session read-write saturation (`perf` flame graph), matching `pg_stat_statements` execution time of **17.3 ms/tick** (~0.21% of 8 cores).
- **Throughput budget:** Worst-case measured TPS drop across all 57 valid trials was **1.57%** (at 50 clients, TPC-B with `pg_stat_statements`, within ~1.5–2% OLTP run-to-run variance). At 99.93% CPU saturation on 155k TPS read-only queries, 1-second sampling cost **0.70%** TPS.
- **Sampler reliability:** `skipped_samples = 0`, `missed_samples = 0`, and `insert_errors = 0` across all 57 trials. Peak `ash.run_take_sample()` execution time at 100 active sessions was **19.1 ms** against the 500 ms `statement_timeout` safety cap.
- **WAL cost:** Steady-state `pg_ash` WAL was **32–81 MiB/day** across 10–100 active sessions at 1s logged cadence (`390–983 B/s`). Switching to 15s cadence dropped WAL to **17.6 MiB/day** (-78%), and `ash.set_sample_persistence('unlogged')` at 1s dropped WAL to **16.0 MiB/day** (-80%).
- **Operational warning (`cron.log_run`):** Leaving `pg_cron`'s default `cron.log_run = on` added **+89 MiB/day** (`2,065 B/s` total vs `983 B/s` with `cron.log_run = off`) — more WAL than `pg_ash` itself.
- **Disk growth (100 active sessions, 5 wait events, 50 queries):** Raw samples grew at **46.8 MiB/day** at 1s (bounded by TRUNCATE rotation to `(num_partitions - 1)` days, ~94 MiB at default 3 partitions); `ash.rollup_1m` grew at **2.81 MiB/day/db** (~84 MiB for 30 days).

### Conditions for this budget

These numbers hold under the tested conditions: PostgreSQL 18.7, 8 dedicated vCPUs, `pg_cron` 1.6.8 in background-worker mode, `cron.log_run = off`, 10–100 concurrent sessions, and `pg_ash` `2.0-rc3` (`d962112`). Workloads with hundreds of active sessions, high query churn hitting `query_map` inserts, frequent checkpoints generating full-page images, or 1–2 vCPU instances should measure on target hardware.

## Recommendation: default-on vs opt-in

- **4+ vCPU instances:** Enable `pg_ash` **by default at 1-second cadence** with `cron.log_run = off` (requires PostgreSQL restart). Under 8-core saturation, CPU cost stays near 0.22%, TPS stays within 2%, and steady-state WAL is under 85 MiB/day even at 100 active sessions.
- **1–2 vCPU instances or strict WAL budgets:** Start with **15-second cadence** (`select ash.start('15 seconds')`), which cuts sampler CPU and steady-state WAL by ~78–93% while keeping `ash.rollup_1m` and `ash.report()` usable. If 1-second detail is required on a WAL-sensitive primary without standby raw reads, use `select ash.set_sample_persistence('unlogged')` (cuts steady-state WAL by 80%; raw ring clears on crash).
- **Self-throttling follow-up:** Saturation at 100 active sessions on 8 dedicated cores produced zero skipped or missed samples and kept `take_sample()` under 20 ms. No immediate self-throttling blocker appeared in this regime; revisit if testing 1–2 vCPU or 500+ session saturation later.

## Test environment and configuration

- **Host:** Hetzner Cloud `ccx33` (`hel1`), AMD EPYC-Milan, 8 dedicated vCPUs (4 cores × 2 threads), 30.6 GiB RAM, local NVMe, Ubuntu 24.04.5 LTS (`Linux 6.8.0-151-generic`, x86_64).
- **Software:** PostgreSQL 18.7 (`18.7-1.pgdg24.04+5`), `postgresql-18-cron` 1.6.8 (`extversion 1.6`), `pg_ash` `d962112` (functionally identical to `2.0-rc3`).
- **PostgreSQL config:** `shared_buffers = 8GB`, `effective_cache_size = 24GB`, `work_mem = 16MB`, `max_connections = 250`, `max_wal_size = 16GB`, `checkpoint_timeout = 30min`, `synchronous_commit = on`, `cron.use_background_workers = on`, `cron.log_run = off` (plus one explicit `cron.log_run = on` WAL comparison).
- **Workloads (`pgbench -s 100 -M prepared -j 16`, ~1.5 GiB dataset in RAM):**
  - `tpcb`: default read-write TPC-B-like transactions (row locks, updates, WAL writes), tested with `pg_stat_statements` both loaded (`on`) and unloaded (`off`).
  - `select-only` (`pgbench -S`): pure CPU saturation at ~99.9% host CPU and ~155k TPS (`pg_stat_statements = on`).
- **Trial protocol:** 8s warmup + 30s timed measurement, 2 interleaved repeats per cell (`off, 1s, 15s` reversed on repeat 2 to cancel drift), `pgbench --log --sampling-rate=0.1` for exact `p50`/`p95`/`p99` latencies. Every active cell passed the harness validity check (`sample_rows > 0`, accounted ticks verified).

## Workload throughput and latency matrix

Medians across 2 interleaved 30-second repeats per cell (`57/57` trials valid; `skipped_samples = 0` and `missed_samples = 0` in every cell).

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

*Note on `select-only`:* At 99.93% CPU saturation and 155k TPS, `pg_cron` delivered 26–28 ticks per 30-second window (2–4 ticks delayed by CPU scheduling, with `skipped_samples = 0` and `missed_samples = 0`), and `avg_active` observed in `ash.sample` was 2.2–2.8 because each 0.05–0.6 ms `SELECT` finishes so fast that most sessions are in client round-trip between queries at any sample instant. By contrast, `tpcb` at 100 clients kept 91–93 sessions continuously active inside PostgreSQL.

## CPU attribution (`perf` flame graphs + `pg_stat_statements`)

We captured system-wide `perf record -F 99 -a -g` profiles during the 100-client `tpcb` saturation runs (`pg_stat_statements = on`, ~95.5% host CPU):

- **Control (`off`):** [results/flamegraph_c100_off.svg](results/flamegraph_c100_off.svg)
- **Sampling (`1s`):** [results/flamegraph_c100_1s.svg](results/flamegraph_c100_1s.svg)

| Stack attribution | Control (`off`) | `pg_ash` (`1s`, 100 clients) |
|---|---:|---:|
| `pg_cron` worker total | 0.004% | **0.225%** |
| `plpgsql` execution | 0.000% | **0.145%** |
| `pg_stat_activity` snapshot (`pgstat_*`) | 0.000% | **0.009%** |

Independent cross-check from `pg_stat_statements` over 60-second steady-state runs:

| Active sessions | `ash.run_take_sample()` mean | `ash.run_take_sample()` max | `ash.run_rollup_minute()` (1/min) | Implied share of 8 vCPUs |
|---:|---:|---:|---:|---:|
| 10 | 15.7 ms | 18.9 ms | 77.3 ms | 0.21% |
| 50 | 16.6 ms | 18.7 ms | 68.9 ms | 0.22% |
| 100 | 17.3 ms | 19.1 ms | 78.4 ms | 0.23% |

Both independent measurements agree: at 1s cadence with 100 active sessions, `pg_ash` consumes roughly **0.018 vCPU** (~0.22% of an 8-core server, or ~1.7% of a single core).

## WAL generation and backup / replication delta

To isolate `pg_ash` WAL from workload writes and autovacuum, we held 10, 50, and 100 active `pg_sleep` sessions across 20 distinct query shapes with `autovacuum = off` (control WAL with `pg_ash` off = 2.2 B/s), warmed up for 10 seconds, then measured a 60-second steady-state window covering 60 sampler ticks (or 4 at 15s) plus 1 `ash.run_rollup_minute()` call.

| Active sessions | Cadence | Persistence | `cron.log_run` | Steady-state WAL | WAL / day | `take_sample` WAL (60s) | `rollup_minute` WAL (1 call) | Mean sample row |
|---:|---|---|---|---:|---:|---:|---:|---:|
| 10 | 1s | logged | off | 390 B/s | **32.1 MiB/day** | 17.7 KiB | 853 B | 106 B |
| 50 | 1s | logged | off | 753 B/s | **62.0 MiB/day** | 39.5 KiB | 861 B | 276 B |
| 100 | 1s | logged | off | 983 B/s | **81.0 MiB/day** | 53.4 KiB | 789 B | 500 B |
| 100 | 15s | logged | off | 213 B/s | **17.6 MiB/day** | 11.0 KiB | 865 B | 570 B |
| 100 | 1s | unlogged | off | 194 B/s | **16.0 MiB/day** | 5.9 KiB | 1,021 B | 530 B |
| 100 | 1s | logged | **on** | 2,065 B/s | **170.2 MiB/day** | — | — | — |

Key operational takeaways for replication and WAL archiving:

- Under our 100-client `tpcb` workload generating `~30 MiB/s` of workload WAL, logged `pg_ash` at 1s adds `< 0.004%` to replication and archive traffic.
- On a quiet or read-mostly primary, `32–81 MiB/day` of steady-state WAL is the direct archive/replication delta. Full-page images (FPIs) on the first page write after each checkpoint add roughly 100–200 KiB per checkpoint interval (~15–60 MiB/day at 5–15 minute checkpoints).
- Setting `cron.log_run = off` (with PostgreSQL restart) cuts combined `pg_ash` + `pg_cron` WAL by more than half at 1s cadence.
- `ash.set_sample_persistence('unlogged')` cuts steady-state `pg_ash` WAL by 80% (`81.0 -> 16.0 MiB/day`); the remaining WAL comes from logged `ash.rollup_1m` writes and config metadata updates.

## On-disk storage growth per day

Measured with `pg_total_relation_size()` (heap + indexes + TOAST) after seeding 7,200 1-second samples (2 hours, 100 active sessions per tick, 5 wait events, 50 distinct queries) and running `ash.rollup_minute()`, `ash.rollup_hour()`, and `VACUUM ANALYZE`:

| Tier | Measured bytes / row (incl. indexes) | Daily growth (100 active sessions, 1 db) | Retained steady-state footprint (defaults) |
|---|---:|---:|---:|
| Raw `ash.sample_*` (1s) | 567.8 B | **46.8 MiB/day** | ~94 MiB (3 partitions, 1-day rotation) |
| Raw `ash.sample_*` (15s) | 567.8 B | **3.1 MiB/day** | ~6.2 MiB (3 partitions, 1-day rotation) |
| `ash.rollup_1m` | 2,048 B | **2.81 MiB/day/db** | ~84 MiB/db (30-day retention) |
| `ash.rollup_1h` | ~2–3 KiB/row *(64 KiB 1-row floor)* | ~50–75 KiB/day/db | ~18–27 MiB/year/db (~90–135 MiB over 5 years) |

## Reproducing

Both scripts and the full machine-readable dataset live in this directory:

- [run_overhead_bench.py](run_overhead_bench.py) — parameterized `pgbench` matrix, latency percentile extractor, rollup disk sizing, and `perf` flame graph runner.
- [run_wal_isolation.py](run_wal_isolation.py) — isolated steady-state WAL and `pg_stat_statements` attribution runner.
- [results/pg18-ccx33-2026-11-29.json](results/pg18-ccx33-2026-11-29.json) — complete raw JSON for all 57 trials, steady-state WAL, rollup sizing, and `perf` sample counts.

Example invocation on Ubuntu 24.04 with PostgreSQL 18, `postgresql-18-cron`, `perf`, and `/opt/FlameGraph`:

```bash
python3 benchmarks/run_overhead_bench.py \
  --installer sql/ash-install.sql \
  --output-dir /tmp/pgash-bench \
  --scale 100 --shared-buffers 8GB \
  --duration 30 --warmup 8 --repeats 2 \
  --cadences off,1s,15s --clients 10,50,100 \
  --pgss-modes on,off --workloads tpcb,select-only \
  --cron-log-run off --flamegraph --include-unlogged-wal
```

## Limitations

- Measurements come from one hardware shape (8 dedicated AMD EPYC-Milan vCPUs, NVMe, 30.6 GiB RAM) on PostgreSQL 18.7; 1–2 vCPU instances and 500+ active-session bursts were not tested.
- Each OLTP cell ran two 30-second repeats; `tpcb` run-to-run variance is roughly ±1.5–2%, so small positive/negative TPS deltas inside that band are noise, not speedups.
- Steady-state WAL measurements reflect warm `query_map` tables without mid-window checkpoints; high-churn workloads with volatile SQL comments or frequent checkpoints emit additional `query_map` inserts and full-page images.
