# pg_ash

[![CI](https://github.com/NikolayS/pg_ash/actions/workflows/test.yml/badge.svg)](https://github.com/NikolayS/pg_ash/actions/workflows/test.yml)
[![Postgres 14-19](https://img.shields.io/badge/Postgres-14--19-336791?logo=postgresql&logoColor=white)](https://github.com/NikolayS/pg_ash)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Pure SQL](https://img.shields.io/badge/Pure_SQL-no_C_extension-green)](https://github.com/NikolayS/pg_ash)

Active Session History for Postgres: lightweight wait-event sampling with zero bloat.

**The anti-extension.** Pure SQL and PL/pgSQL that runs on any Postgres 14 through 19, including RDS, Cloud SQL, AlloyDB, Supabase, Neon, and self-hosted clusters, with zero C extensions, zero `shared_preload_libraries`, zero provider approvals, and zero restarts. Run `\i sql/ash-install.sql` and start sampling.

<a id="watch-an-incident-investigation"></a>

![pg_ash 2.0 incident investigation demo](assets/ash_demo.gif)

*Four-query walkthrough of a real row-lock storm in Postgres 18 using `ash.chart()`, `ash.top()`, and `ash.compare()`. [Watch the MP4](assets/ash_demo.mp4) for pause and seek, or see [demos/README.md](demos/README.md) to reproduce every frame.*

## Why

Postgres ships great current-state views, but it keeps almost no session history. When something stalled ten minutes ago, `pg_stat_activity` is already empty and the evidence is gone.

`pg_ash` samples `pg_stat_activity` every second, packs the active backends into a tiny `integer[]` ring buffer inside Postgres, and folds older samples into 1-minute and 1-hour rollups. You query everything in plain SQL as **AAS** (Average Active Sessions). When three sessions wait throughout ten seconds, they contribute 30 backend-seconds, which equals 0.5 AAS over a 60-second window.

### How it compares

| | pg_ash | pg_wait_sampling | pgsentinel | External sampling |
|---|---|---|---|---|
| Install | `\i` (pure SQL) | `shared_preload_libraries` | `shared_preload_libraries` (compile/package) | Separate agent + store |
| Managed Postgres (RDS, Cloud SQL, Supabase, Neon) | Yes | Limited (Cloud SQL) | Rarely supported | Yes, with extra infra |
| Sampling rate | 1s default (1–60s via `pg_cron` or external scheduler) | 10ms (in-process) | 10ms (in-process) | 15–60s typical |
| Query with SQL | Yes | Yes | Yes | Outside Postgres only |
| Survives restart | Yes (logged default; optional unlogged raw ring) | No (memory ring) | No (memory ring) | Depends on setup |
| Storage | ~46 MiB/day raw at 100 active sessions + ~202 MiB/db for 5-year rollups | Memory only | Memory only | External store |
| Maintenance bloat | Zero (`TRUNCATE` partition rotation) | Zero | Zero | High |
| Requirements | Postgres 14–19 (`pg_cron` and `pg_stat_statements` optional) | C extension + restart | C extension + restart | Agent + storage |

If you control the host and need 10ms sub-second profiling, an in-process C sampler still fits better. `pg_ash` gives you durable, SQL-native ASH everywhere else, including locked-down managed databases.

## Quick start

This branch holds `2.0-rc4` (check out `v1.5` if you want the last 1.x release). Clone the release tag and install into the database that will store history:

```bash
git clone --branch v2.0-rc4 https://github.com/NikolayS/pg_ash.git
cd pg_ash
```

```sql
-- optional: enables query text in top('query_id') and samples()
create extension if not exists pg_stat_statements;

-- install (run outside an open transaction; works on RDS, Cloud SQL, AlloyDB, Supabase, Neon)
\i sql/ash-install.sql

-- start 1-second sampling (uses pg_cron when installed, otherwise prints external cron commands)
select ash.start('1 second');

-- after a few minutes of activity, inspect history
select * from ash.periods();
select * from ash.top('wait_event');
select * from ash.top('query_id');
select * from ash.chart(since => now() - interval '15 minutes', color => true);

-- stop sampling
select ash.stop();

-- uninstall (drops the ash schema and removes pg_cron jobs)
select ash.uninstall('yes');
```

From the shell, you can also install with `psql -X -v ON_ERROR_STOP=1 -d mydb -f sql/ash-install.sql`. Apps embedding `pg_ash` through a database driver without `psql` can execute the plain-SQL standalone installer [`sql/ash-install-standalone.sql`](sql/ash-install-standalone.sql) in autocommit mode (see [Installing through a database driver](docs/REFERENCE.md#installing-through-a-database-driver-no-psql)).

`ash.start()` enables sampling in `ash.config` and registers `pg_cron` jobs when `pg_cron` is present, so if you do not run `pg_cron`, wire an [external scheduler](#scheduling-without-pg_cron) before expecting history. Want to try `pg_ash` in two minutes on a disposable Docker container with a pre-built lock incident? Run the [before/after lock lab](examples/README.md#beforeafter-lock-lab).

### Sampling intervals

`ash.start(interval)` accepts whole-second intervals from `'1 second'` through `'60 seconds'`. Omitting the argument resumes the configured interval (`'1 second'` on a fresh install).

To keep historical AAS math honest, `pg_ash` refuses cadence changes while any raw, 1-minute, or 1-hour history remains. If you need a new cadence after exporting existing history, stop external schedulers, clear the three tiers, and restart inside one transaction:

```sql
select ash.stop();
begin;
truncate ash.sample, ash.rollup_1m, ash.rollup_1h;
update ash.config set last_rollup_1m_ts = null, last_rollup_1h_ts = null;
select ash.start('15 seconds');
commit;
```

### Privileges

For full cross-user visibility, the role running sampling (`ash` schema owner or `pg_cron` job owner) should be a superuser or a member of `pg_read_all_stats`. Without it, `pg_stat_activity` hides other users' `query_id` and session details, which skews query attribution.

```sql
-- grant full statistics visibility to the sampling role
grant pg_read_all_stats to ash_owner;
```

On managed platforms, the primary admin role (`rds_superuser`, `cloudsqlsuperuser`, Supabase `postgres`) already has `pg_read_all_stats`. Verify with `select pg_has_role(current_user, 'pg_read_all_stats', 'MEMBER');`.

Key privilege rules in 2.0:

- **Default reader access:** the installer grants the monitoring-reader bundle to `pg_monitor` when available. Opt out with `select ash.revoke_reader('pg_monitor');` (re-run after upgrades or installer re-applies, which restore defaults).
- **Custom monitoring roles:** call `select ash.grant_reader('grafana');`. This grants only read-only routines and never grants admin calls or `pg_read_all_stats`.
- **Query text lookup:** monitoring roles that want `query_text` from `pg_stat_statements` also need `pg_monitor` or `pg_read_all_stats`, plus `USAGE` on the schema containing `pg_stat_statements`.
- **Lifecycle ownership:** `ash.start()`, `ash.stop()`, `ash.rebuild_partitions()`, and `ash.uninstall()` must run as the `ash` schema owner (use `SET ROLE` first if you connect as another superuser).

<a id="upgrade-to-20-rc-1"></a>
<a id="upgrade-to-20-rc-2"></a>
<a id="upgrade-to-20-rc-3"></a>
<a id="upgrade-to-20-rc-4"></a>
<a id="rc-upgrade-safety"></a>

### Upgrade

2.0 replaces the 1.x reader surface with the unified AAS API, and upgrade scripts are cumulative, so apply any missing `1.x` migrations in order before running `sql/migrations/ash-1.5-to-2.0.sql`. From `1.5` or any earlier `2.0` prerelease (`2.0-alpha1` through `2.0-rc3`), run only `ash-1.5-to-2.0.sql`, which is also safe to reapply to `2.0-rc4`.

```sql
\i sql/migrations/ash-1.0-to-1.1.sql
\i sql/migrations/ash-1.1-to-1.2.sql
\i sql/migrations/ash-1.2-to-1.3.sql
\i sql/migrations/ash-1.3-to-1.4.sql
\i sql/migrations/ash-1.4-to-1.5.sql
\i sql/migrations/ash-1.5-to-2.0.sql

select * from ash.status() where metric = 'version';
-- version | 2.0-rc4
```

Test upgrades on a disposable copy first and keep a verified backup. SQL downgrades are unsupported, and you should never use `ash.uninstall()` as a rollback because it deletes collected history.

| Removed 1.x reader | 2.0 replacement |
|---|---|
| `top_waits`, `top_by_type` | `ash.top('wait_event')`, `ash.top('wait_event_type')` |
| `top_queries`, `top_queries_with_text` | `ash.top('query_id')` |
| `wait_timeline` | `ash.timeline(...)` |
| `timeline_chart` | `ash.chart(...)` |
| `activity_summary` | `ash.summary(...)` |
| `query_waits(q)` | `ash.top('wait_event', query_id => q)` |
| `event_queries(e)` | `ash.top('query_id', wait_event => e)` |
| `samples_by_database` | `ash.top('database')` |

Full migration notes and dependent-view guidance live in [docs/REFERENCE.md](docs/REFERENCE.md#upgrade-to-20-rc-4) and [blueprints/AAS_EXAMPLES.md](blueprints/AAS_EXAMPLES.md).

## Function reference

<a id="reader-api"></a>

### Readers

Every 2.0 aggregate reader uses named parameters without `p_` prefixes, works on relative or absolute `timestamptz` windows, and automatically selects the finest retained tier (`raw`, `rollup_1m`, `rollup_1h`, or `rollup_1h_flat` when minute detail is incomplete).

| Function | Purpose |
|---|---|
| `ash.periods([until])` | Trailing overview across `1m`, `5m`, `1h`, `1d`, `1w`, `1mo` with source tier, avg, peak, and p99 AAS |
| `ash.aas(since, until, [filters...], [bucket])` | Scalar AAS (`avg_aas`, `peak_aas`, `p99_aas`, `backend_seconds`) for one window |
| `ash.timeline(since, until, [bucket], [filters...])` | Typed AAS time series for dashboards, SQL joins, and agents |
| `ash.top(dimension, since, until, [filters...], [n], [bucket], [order_by])` | Ranked breakdown by `wait_event`, `wait_event_type`, `query_id`, or `database` |
| `ash.compare(since_1, until_1, since_2, until_2, [dimension], [n], [filters...], [bucket])` | Side-by-side baseline vs incident diff (`avg_aas_1`, `avg_aas_2`, `avg_delta`, `pct_2`) |
| `ash.samples(since, until, [n], [filters...])` | Decoded raw samples with timestamps and best-effort query text |
| `ash.report(since, until, [vcpus], [n])` | Machine-readable `jsonb` summary for LLMs, alerts, and incident artifacts |
| `ash.chart(since, until, [bucket], [n], [width], [color])` | Stacked ASCII / 24-bit ANSI color AAS chart right inside `psql` |
| `ash.summary(since, until)` | Single-call key/value incident summary (peak AAS, top waits, top queries) |

Consistent optional filters across readers:

- `wait_event_type => 'Lock'`
- `wait_event => 'Lock:transactionid'`
- `query_id => -6796648778530205384`
- `database => 'appdb'`

In `ash.top()`, set `order_by => 'peak'` during incidents to surface short spikes that averages hide (options: `'avg'`, `'peak'`, `'p99'`). Filtering by `query_id` or combining `top('query_id')` with a wait filter needs retained raw history; unfiltered `top('query_id')` also reads compacted rollups.

<a id="admin-api"></a>

### Admin

Only `ash.rebuild_partitions` and `ash.uninstall` require the exact `'yes'` confirmation token.

| Function | Description |
|---|---|
| `ash.start([every])` | Enable sampling (1–60 whole seconds, default `'1 second'`) and schedule `pg_cron` jobs when available |
| `ash.stop()` | Disable sampling and remove managed `pg_cron` jobs |
| `ash.status()` | Version, cadence, partition ring, retention, rollup watermarks, recovery state, and error counters (reader-safe) |
| `ash.take_sample()` | Capture one `pg_stat_activity` snapshot (called by the scheduler) |
| `ash.rotate()` | Roll up endangered raw samples, then `TRUNCATE` and advance the ring slot |
| `ash.rebuild_partitions(num_partitions, 'yes')` | Resize the raw ring to `num_partitions` partitions (3–32); drops raw samples while keeping rollups and reader grants |
| `ash.set_sample_persistence(mode)` | Switch raw `ash.sample_*` partitions between `'logged'` (default) and `'unlogged'` |
| `ash.rollup_minute([batch_limit])` | Aggregate raw samples into `ash.rollup_1m` (default batch: 60 minutes) |
| `ash.rollup_hour()` | Aggregate completed minutes into `ash.rollup_1h` |
| `ash.rollup_cleanup()` | Delete expired rollup rows per retention config (preserves minutes pending hourly rollup) |
| `ash.set_debug_logging([enabled])` | Toggle `RAISE LOG` output per sampled session in `take_sample()`; call with no argument to inspect state |
| `ash.grant_reader(role)` / `ash.revoke_reader(role)` | Grant or revoke the least-privilege monitoring reader bundle |
| `ash.uninstall('yes')` | Drop the `ash` schema and unschedule managed `pg_cron` jobs |

### Maintenance procedures (`CALL`)

Every scheduled routine has a matching admin-only procedure so read/write routers and connection poolers can route `CALL` statements to the primary reliably:

| Function | Procedure form |
|---|---|
| `ash.take_sample()` | `call ash.run_take_sample();` |
| `ash.rotate()` | `call ash.run_rotate();` |
| `ash.rollup_minute([batch_limit])` | `call ash.run_rollup_minute();` or `call ash.run_rollup_minute(batch_limit);` |
| `ash.rollup_hour()` | `call ash.run_rollup_hour();` |
| `ash.rollup_cleanup()` | `call ash.run_rollup_cleanup();` |

`ash.start()` schedules these `CALL` forms automatically in `pg_cron`.

### Helpers and self-documenting catalog

| Function | Description |
|---|---|
| `ash.epoch()` | Base timestamp (`2026-01-01 00:00:00+00`) for `int4` sample offsets |
| `ash.current_slot()` | Active raw ring-buffer partition slot |
| `ash.ts_from_timestamptz(timestamptz)` / `ash.ts_to_timestamptz(int4)` | Convert between `timestamptz` and internal `int4` epoch seconds |
| `ash.decode_sample(integer[], smallint)` | Decode a packed `ash.sample.data` array for a given slot |
| `ash.decode_sample(int4)` / `ash.decode_sample_at(timestamptz)` | Decode all `ash.sample` rows at a given timestamp into `(datid, wait_event, query_id, count)` |

Every public function and schema carries catalog comments so humans and AI agents can discover signatures and semantics directly inside Postgres:

```sql
select obj_description('ash'::regnamespace);
select proname, pg_get_function_arguments(oid), obj_description(oid)
from pg_proc
where pronamespace = 'ash'::regnamespace and proname not like '\_%'
order by proname;
```

## Usage

### Check status and multi-horizon triage

Start with `ash.status()` to verify collection and retention, then call `ash.periods()` to check every time horizon from one minute to one month in a single query:

```sql
select metric, value
from ash.status()
where metric in ('version', 'sampling_enabled', 'sample_interval', 'samples_total', 'raw_retention', 'pg_cron_available');

select period, source, buckets_with_data, avg_aas, peak_aas, p99_aas
from ash.periods();
```

![ash.periods() multi-horizon triage](assets/periods.svg)

Here `1m` and `5m` sit near 2 AAS while `1h` shows `peak_aas = 13.00`. Something spiked inside the last hour and has already calmed down.

### Spot the spike with `ash.chart()`

`ash.chart()` draws stacked Average Active Sessions directly in `psql`, using both 24-bit wait-class colors and distinct block characters (`█`, `▓`, `░`, `▒`, `·`) so charts stay readable even in monochrome terminals.

```sql
\set since '2026-12-04 19:36:00-08'
\set until '2026-12-04 20:00:00-08'

select to_char(bucket_start, 'HH24:MI') as bucket, to_char(aas, '90.00') as aas, rtrim(chart) as chart
from ash.chart(since => :'since', until => :'until', bucket => '2 minutes', n => 5, width => 66, color => true) :color
```

![ash.chart() stacked AAS timeline with ANSI colors](assets/chart.svg)

**Enabling ANSI color in `psql`:** turn colors on per call (`color => true`) or per session (`set ash.color = on;`). Because `psql`'s aligned table formatter escapes ANSI bytes, add a reusable `:color` macro to `~/.psqlrc`:

```sql
-- ~/.psqlrc (psql 16+; fast unaligned passthrough)
\set color '\\g (format=unaligned fieldsep=''  '')'

-- or pipe through sed + less for aligned borders on any psql version
-- \set color '\\g | sed ''s/\\\\x1B/\\x1b/g'' | less -R'

-- usage
select to_char(bucket_start, 'HH24:MI') as bucket, to_char(aas, '90.00') as aas, rtrim(chart) as chart
from ash.chart(since => now() - interval '30 minutes', color => true) :color
```

Colors match standard wait classes (green = `CPU*`, red = `Lock`, blue = `IO`, pink = `LWLock`, cyan = `IPC`, yellow = `Client`, orange = `Timeout`, teal = `BufferPin`, purple = `Activity`, light yellow = `IdleTx`, plus native Postgres 19 `Buffer` waits). See [docs/COLOR_SCHEME.md](docs/COLOR_SCHEME.md).

**Note on `CPU*`:** when `wait_event_type` and `wait_event` are both `NULL` for an active backend, Postgres is either executing on CPU or inside an uninstrumented code path, and the asterisk marks that ambiguity (see [gaps.wait.events](https://gaps.wait.events) for uninstrumented wait events across Postgres versions).

<a id="sql-tools-for-the-investigation"></a>

### Drill into waits, queries, and baselines

Once `ash.chart()` locates the spike (`19:44` to `19:49`), narrow the window and drill down in three queries:

```sql
\set storm_since '2026-12-04 19:44:00-08'
\set storm_until '2026-12-04 19:49:00-08'

-- 1. Rank wait events during the spike
select key, avg_aas, peak_aas, p99_aas, pct
from ash.top('wait_event', since => :'storm_since', until => :'storm_until', n => 6);
```

![ash.top('wait_event') during lock storm](assets/top_event.svg)

```sql
-- 2. Find which statements hit the dominant wait
select key, left(query_text, 52) as query_text, avg_aas, pct
from ash.top(
  'query_id',
  since => :'storm_since', until => :'storm_until',
  wait_event => 'Lock:transactionid', n => 3
);
```

![ash.top('query_id') filtered by Lock:transactionid](assets/top_query.svg)

```sql
-- 3. Compare the spike against the preceding calm baseline
\set base_since '2026-12-04 19:36:00-08'
\set base_until '2026-12-04 19:44:00-08'

select key, avg_aas_1, avg_aas_2, avg_delta, pct_2
from ash.compare(
  :'base_since', :'base_until', :'storm_since', :'storm_until',
  dimension => 'wait_event', n => 5
);
```

![ash.compare() incident vs baseline](assets/compare.svg)

Want all headline metrics, top waits, and top queries in one table? Call `ash.summary()`:

```sql
select metric, value
from ash.summary(since => :'storm_since', until => :'storm_until');
```

![ash.summary() one-call incident summary](assets/summary.svg)

### Browse raw samples and export CSV

Inspect individual decoded samples or dump an incident window to CSV through `ash.samples()`:

```sql
-- inspect the latest 20 raw samples in a window
select sample_time, database_name, active_backends, wait_event, query_id, left(query_text, 60) as query_text
from ash.samples(since => :'storm_since', until => :'storm_until', n => 20);

-- export a full incident window from psql (literal timestamps; \copy does not expand :'var')
\copy (select * from ash.samples(since => '2026-12-04 19:44:00-08', until => '2026-12-04 19:49:00-08', n => 1000000)) to '/tmp/incident.csv' csv header
```

Use `\copy` in `psql` rather than server-side `COPY ... TO` on managed services where the Postgres server cannot write to local `/tmp`.

<a id="investigation-flow"></a>
<a id="investigate-an-incident"></a>
<a id="investigate-an-incident-with-an-agent"></a>

## LLM-assisted investigation

`pg_ash 2.0` is built for how an AI agent or DBA investigates an incident: start broad, spot the window, rank waits, map to statements, and compare against a baseline. Every function is self-documented in `pg_proc`, and `ash.report()` returns a single structured JSON payload when you want offline analysis.

![pg_ash 2.0 multi-horizon triage and machine JSON report](assets/ash_overview.gif)

*Triage from `ash.periods()` through zoomed 1-minute `ash.chart()`, `ash.summary()`, and `ash.report()` JSON. [Watch the MP4](assets/ash_overview.mp4).*

### How an agent walks through an incident

**Prompt:** *"There was a performance issue about 10 minutes ago. Investigate."*

**Step 1: Check horizons and locate the spike**

```sql
select period, source, buckets_with_data, avg_aas, peak_aas, p99_aas
from ash.periods();
```

```text
 period |  source   | buckets_with_data | avg_aas | peak_aas | p99_aas
--------+-----------+-------------------+---------+----------+---------
 1m     | raw       |                 1 |    1.92 |     1.92 |    1.92
 5m     | raw       |                 5 |    1.88 |     1.92 |    1.92
 1h     | rollup_1h |                28 |    1.89 |    13.00 |   13.00
```

*"Load is back to ~1.9 AAS now, but `1h` hit a 13.00 peak. Let's inspect the timeline to isolate the exact spike window."*

```sql
select bucket_start, aas, detail
from ash.chart(since => now() - interval '30 minutes', bucket => '2 minutes', color => false);
```

*"The spike ran from 19:44 to 19:49 (13.00 AAS peak vs 1.75–1.92 calm 2-minute baseline), dominated by `Lock:transactionid` and `Lock:tuple`."*

**Step 2: Rank wait events inside the spike window**

```sql
select key, avg_aas, peak_aas, p99_aas, pct
from ash.top('wait_event', since => :'storm_since', until => :'storm_until', order_by => 'peak', n => 6);
```

```text
        key         | avg_aas | peak_aas | p99_aas |  pct
--------------------+---------+----------+---------+-------
 Lock:transactionid |    8.10 |     9.17 |    9.15 | 62.39
 Lock:tuple         |    2.90 |     5.50 |    5.39 | 22.34
 CPU*               |    1.05 |     1.17 |    1.16 |  8.09
 IO:DataFileRead    |    0.28 |     0.58 |    0.57 |  2.18
```

*"85% of active session time went to row-level lock waits (`Lock:transactionid` 62.39% + `Lock:tuple` 22.34%). Multiple sessions queued on overlapping rows."*

**Step 3: Find which statements experienced the lock waits**

```sql
select key, left(query_text, 52) as query_text, avg_aas, pct
from ash.top(
  'query_id',
  since => :'storm_since', until => :'storm_until',
  wait_event => 'Lock:transactionid', order_by => 'peak', n => 5
);
```

```text
         key          |                      query_text                      | avg_aas |  pct
----------------------+------------------------------------------------------+---------+--------
 -6796648778530205384 | UPDATE pgbench_accounts SET abalance = abalance + $1 |    8.10 | 100.00
```

*"One normalized statement (`UPDATE pgbench_accounts SET abalance = abalance + $1`) accounts for 100% of the `Lock:transactionid` wait time."*

**Step 4: Compare the incident against the preceding calm baseline**

```sql
select key, avg_aas_1, avg_aas_2, avg_delta, pct_2
from ash.compare(
  :'base_since', :'base_until', :'storm_since', :'storm_until',
  dimension => 'wait_event', n => 5
);
```

```text
        key         | avg_aas_1 | avg_aas_2 | avg_delta | pct_2
--------------------+-----------+-----------+-----------+-------
 Lock:transactionid |           |      8.10 |      8.10 | 62.39
 Lock:tuple         |           |      2.90 |      2.90 | 22.34
 CPU*               |      1.76 |      1.05 |     -0.71 |  8.09
```

**Step 5: Agent's conclusion**

> **Observed mechanism:** Severe row-lock contention between 19:44 and 19:49 (`Lock:transactionid` +8.10 AAS, `Lock:tuple` +2.90 AAS) while active CPU work fell from 1.76 to 1.05 AAS. Concurrent `UPDATE pgbench_accounts SET abalance = abalance + $1` transactions waited on each other for the same hot rows.
>
> **Next checks & fixes:**
> 1. Inspect transaction scope around this `UPDATE` and move any network or client work outside the transaction so row locks release immediately.
> 2. If this runs from queue workers, use `select ... for update skip locked` or partition workers by key range.
> 3. Because ASH records waiting statements rather than the lock holder, check live `pg_locks` / `pg_blocking_pids()` or slow-transaction logs if a different statement held the row open.

<a id="machine-report"></a>

### Machine-readable report (`ash.report()`)

When an agent has no direct SQL connection, export one `jsonb` document with `ash.report()`:

```sql
select jsonb_pretty(ash.report(since => :'storm_since', until => :'storm_until', vcpus => 8, n => 2));
```

![ash.report() machine-readable JSON output](assets/report.svg)

*Preview trims `vcpus`, `p999`, and `worst1m` keys for display height; the SQL call above returns the complete document.*

`ash.report()` summarizes `aas_avg`, `aas_p99`, `aas_p999`, and `aas_worst1m` across all six classes (`cpu`, `io`, `ipc`, `lock`, `lwlock`, and Postgres 19 `buffer`), per-class `top_events_*` and raw-backed `top_queryids_*` for the five non-CPU classes (`io`, `ipc`, `lock`, `lwlock`, and `buffer`), and exact `coverage` bounds. `pg_ash` makes zero outbound LLM calls, and `ash.report()` emits only query IDs rather than SQL text; review query text from `ash.top()` or `ash.samples()` before sharing it outside your environment.

### Copy-paste agent prompt, blind trial, and lock lab

Give this prompt to any coding or DBA agent with read-only `psql` access:

```text
Investigate the Postgres incident between <since with tz> and <until with tz>
using read-only SQL (statement_timeout = '30s'). Discover installed ash reader
arguments and comments from pg_proc if needed.

Start with ash.status() and ash.periods() or ash.chart() to locate the spike,
then drill down with ash.top() (use order_by => 'peak') and ash.compare() against
a calm baseline. Return the exact SQL run, key metrics, observed wait mechanism,
affected statements, and the next concrete check (remembering that waiters may
differ from blockers and missing minutes may reflect idle time or scheduler gaps).
```

- **Full prompts & deterministic script:** [examples/llm-prompt.md](examples/llm-prompt.md) (including the offline evidence contract) and [examples/llm-investigation.sql](examples/llm-investigation.sql).
- **Blind agent trial:** five fresh Sol 6.1 agents investigated five separate Postgres containers with only SQL access and docs; all five identified the exact wait mechanism (transaction-ID locks, relation locks, client reads, CPU execution, and `pg_sleep`) in **64–94 seconds**. Read the [scoring summary](https://github.com/NikolayS/pg_ash/issues/285#issuecomment-6327804037) and [reproducible harness (PR #288)](https://github.com/NikolayS/pg_ash/pull/288).
- **Before/after lock lab:** a disposable two-minute Docker lab that moves client work outside a transaction and confirms sampled lock-wait observations drop from **24 to 0** across equal committed work. See [examples/README.md](examples/README.md#beforeafter-lock-lab).

## How it works

### Sampling and packed array encoding

Every tick, `ash.take_sample()` acquires an advisory lock, calls `pg_stat_clear_snapshot()`, and reads `pg_stat_activity` once into PL/pgSQL arrays so the sample row, dictionary registration, and optional debug log share one consistent snapshot. It groups active backends by `(state, wait_event_type, wait_event)` and packs one row per active database into an `integer[]`:

```text
{-5, 3, 101, 102, 103, -1, 2, 104, 105, -8, 1, 106}
 │   │  │              │  │  │           │  │  │
 │   │  └─ query_ids   │  │  └─ qids     │  │  └─ qid
 │   └─ count=3        │  └─ count=2     │  └─ count=1
 └─ wait_event_id=5    └─ weid=1         └─ weid=8
```

Negative integers mark wait-event IDs, followed by the backend count and that many mapped `query_id` entries. Six active backends across three wait events fit in one 12-element array (~106 bytes total tuple size), and the encoding version lives once in `ash.config` with zero per-row overhead.

### Dictionary and rollup tables

| Table | Purpose |
|---|---|
| `ash.wait_event_map` | Maps `(state, wait_event_type, wait_event)` to small integer IDs (~600 entries max across Postgres versions) |
| `ash.query_map_0..{N-1}` | Per-slot dictionary mapping `query_id` to integer IDs, truncated cleanly with its sample partition (capped at 50k entries/slot) |
| `ash.rollup_1m` | Per-minute wait and query aggregates (default retention: 30 days) |
| `ash.rollup_1h` | Per-hour aggregates with per-minute peak/p99 fidelity (default retention: 5 years) |

Readers decode packed arrays inline with `generate_subscripts()` and direct subscript access, avoiding per-row PL/pgSQL function overhead. `ash.top()`, `ash.compare()`, and `ash.samples()` batch `pg_stat_statements` lookups into one query over distinct `(datid, query_id)` keys.

### Ring-buffer rotation (zero bloat)

Raw samples live in a Skytools PGQ-style N-partition ring buffer (default `N = 3`, configurable from 3 to 32 via `ash.rebuild_partitions(N, 'yes')`). On rotation, `ash.rotate()` first runs `ash.rollup_minute()` so endangered raw samples are preserved in rollups, then runs `TRUNCATE` on the retired slot: zero dead tuples, zero bloat, and no `VACUUM` churn on raw sample tables.

```text
┌──────────┐  ┌───────────┐  ┌──────────┐    ┌───────────────┐
│ sample_0 │  │ sample_1  │  │ sample_2 │    │ sample_{N-1}  │
│ (today)  │  │(yesterday)│  │ (empty)  │... │  (readable)   │
│ writing  │  │ readable  │  │  next    │    │               │
└──────────┘  └───────────┘  └──────────┘    └───────────────┘
                              ↑ TRUNCATE + rotate
```

### Optional unlogged raw ring

Raw `ash.sample_*` partitions are **logged** by default so history survives crashes and replicates to standbys. If you need lower primary WAL volume and accept losing raw history on an unclean shutdown, switch to unlogged raw partitions:

```sql
select ash.set_sample_persistence('unlogged');
-- restore default:
select ash.set_sample_persistence('logged');
```

Rollup tables (`rollup_1m` and `rollup_1h`) always stay logged. On a crash or replica promotion, unlogged raw partitions start empty while logged rollups survive.

### Primary-only writes and physical standbys

`pg_ash` writes only on the primary and replicates to physical standbys through streaming replication:

- On a server in recovery, scheduled routines (`take_sample`, `rotate`, `rollup_minute`, `rollup_hour`, `rollup_cleanup` and their `CALL` procedures) emit a `NOTICE` and return cleanly so leftover `pg_cron` jobs never spam errors after demotion.
- Administrative entrypoints (`start`, `stop`, `rebuild_partitions`, `set_sample_persistence`, `uninstall`, and state-changing `set_debug_logging`) raise SQLSTATE `25006` on a standby.
- With the default **logged** ring, every reader works on a standby. With an **unlogged** ring, aggregate readers (`periods`, `aas`, `timeline`, `top`, `compare`, `report`, `chart`, `summary`, `status`) automatically serve from logged rollups while raw-only drills (`samples`, `decode_sample*`, and `query_id` filters) raise SQLSTATE `55000` with the remedy.

<a id="retention-and-storage"></a>

## Storage and overhead

We measured `pg_ash 2.0` on an 8-vCPU dedicated AMD EPYC-Milan server running Postgres 18.7 (`cron.log_run = off`, 30.6 GiB RAM, local NVMe) across 10–100 active sessions, including 99.93% CPU saturation at 155k TPS. **Takeaway:** 1-second sampling uses ~0.22% of 8 cores, keeps workload TPS within 2% of control, drops zero samples, and writes 31–76 MiB/day of WAL.

- **Host CPU (`perf` flame graph + `pg_stat_statements`):** **0.225%** of host CPU under 100-session read-write saturation; `ash.run_take_sample()` averaged **16.4 ms/tick** (max **19.7 ms**, well under the 500 ms safety timeout).
- **Throughput impact:** worst-case workload TPS delta across 57 valid trials was **-1.57%** (50-client TPC-B); at 99.93% CPU saturation on 155k TPS read-only queries, 1-second sampling cost **-0.70%** TPS.
- **Sampler reliability:** `skipped_samples = 0`, `missed_samples = 0`, and `insert_errors = 0` in every active trial.

### WAL and disk growth (Postgres 18.7, isolated measurement)

| Active sessions | Cadence | Raw persistence | `cron.log_run` | Steady-state WAL / day | Mean sample row |
|---:|---|---|---|---:|---:|
| 10 | 1s | logged | off | **31.0 MiB/day** | 106 B |
| 50 | 1s | logged | off | **58.9 MiB/day** | 270 B |
| 100 | 1s | logged | off | **75.7 MiB/day** | 470 B |
| 100 | 15s | logged | off | **14.9 MiB/day** (-80%) | 470 B |
| 100 | 1s | unlogged | off | **11.4 MiB/day** (-85%) | 470 B |
| 100 | 1s | logged | **on** | **170.2 MiB/day** (+94.5 MiB from `pg_cron`) | 470 B |

At 100 active sessions (1s sampling), raw table growth is **46.0 MiB/day** (capped at `(num_partitions - 1)` days by `TRUNCATE`, or ~92 MiB at default `N = 3`). Rollups stay compact: `ash.rollup_1m` grows at **1.49 MiB/day/db** (~45 MiB for 30 days) and `ash.rollup_1h` grows at **88 KiB/day/db** (~31 MiB/year/db).

**Recommended defaults:** run 1-second sampling with `cron.log_run = off` on 4+ vCPU servers, or start at 15 seconds (`select ash.start('15 seconds');`) or unlogged raw partitions on 1–2 vCPU servers and tight WAL budgets. See [benchmarks/README.md](benchmarks/README.md) for the full matrix, `perf` flame graphs, and reproducible scripts.

<a id="requirements"></a>

## Requirements and configuration

Postgres 14 through 19 is supported. Neither `pg_cron` nor `pg_stat_statements` is required to install or analyze wait events:

| `pg_cron` | `pg_stat_statements` | Behavior |
|---|---|---|
| Present | Present | Built-in scheduling; query IDs and best-effort SQL text |
| Present | Absent | Built-in scheduling; query IDs work, `query_text` is `NULL` |
| Absent | Present | External scheduling; query IDs and best-effort SQL text |
| Absent | Absent | External scheduling; wait analysis and query IDs without SQL text |

If `query_id` comes back `NULL` in `pg_stat_activity` (the default `compute_query_id = auto` only enables it when `pg_stat_statements` is preloaded), enable it with a reload:

```sql
alter system set compute_query_id = 'on';
select pg_reload_conf();
```

### Configuration defaults

Settings live in the singleton `ash.config` table:

| Setting | Default | Description |
|---|---|---|
| `sample_interval` | `1 second` | Whole-second cadence (1–60s) |
| `rotation_period` | `1 day` | Partition rotation interval (whole days, min 1 day) |
| `num_partitions` | `3` | Raw sample partitions (3–32) |
| `sample_unlogged` | `false` | Raw ring persistence (`ash.set_sample_persistence()`) |
| `include_bg_workers` | `false` | Include autovacuum, logical replication, and parallel workers |
| `debug_logging` | `false` | `RAISE LOG` per sampled session (`ash.set_debug_logging()`) |
| `rollup_1m_retention_days` | `30` | Retention for 1-minute rollups |
| `rollup_1h_retention_days` | `1825` | Retention for 1-hour rollups (5 years) |
| `rollup_min_backend_seconds` | `3` | Minimum backend-seconds for a query to enter rollup query counts |

### Configurable raw retention

Default 3 partitions keep 1 full day of raw samples plus the active day (`(N - 2) * rotation_period`). To keep 7 full days of raw samples:

```sql
select ash.stop();
select ash.rebuild_partitions(9, 'yes'); -- drops raw samples; rollups survive
select ash.start();
```

Minute rollups must outlive the retired raw partition: `(num_partitions - 1) * rotation_period <= rollup_1m_retention_days`. `ash.rebuild_partitions()` and config updates reject unsafe geometry automatically.

<a id="scheduling"></a>

### Scheduling without `pg_cron`

When `pg_cron` is absent, call `select ash.start('1 second');` to enable collection, then drive `call ash.run_take_sample();` from a persistent client loop anchored to a wall-clock deadline with `set statement_timeout = '500ms';`. Schedule maintenance against the primary:

```cron
0 0 * * * psql -X -v ON_ERROR_STOP=1 -d mydb -c "call ash.run_rotate();"
* * * * * psql -X -v ON_ERROR_STOP=1 -d mydb -c "call ash.run_rollup_minute();"
1 * * * * psql -X -v ON_ERROR_STOP=1 -d mydb -c "call ash.run_rollup_hour();"
0 3 * * * psql -X -v ON_ERROR_STOP=1 -d mydb -c "call ash.run_rollup_cleanup();"
```

When using `pg_cron`, install `pg_ash` in the database named by `cron.database_name` (it still observes activity across every database in the cluster). Also disable `pg_cron`'s unbounded run-history table to avoid +94 MiB/day of extra WAL:

```sql
alter system set cron.log_run = off; -- requires Postgres restart
```

### Debug logging

Toggle `RAISE LOG` output per sampled session in `ash.take_sample()` when diagnosing connection-pooler mapping or sampler behavior:

```sql
select ash.set_debug_logging();     -- check current state
select ash.set_debug_logging(true); -- enable
select ash.set_debug_logging(false);
```

<a id="known-limits"></a>

## Known limitations

- **Sampling resolution:** 1-second sampling can miss sub-second bursts and cannot prove event ordering inside a second.
- **Waiters vs blockers:** ASH records which statements waited on a lock; use `pg_locks` or `pg_blocking_pids()` to identify the blocking session or conflicting rows.
- **Query text:** `pg_ash` stores `query_id`, and `query_text` comes from current `pg_stat_statements` entries (best-effort; evicted queries return `NULL` text while keeping their `query_id`).
- **Primary-only observation:** `pg_ash` samples the primary's `pg_stat_activity` and does not observe read queries routed directly to physical standbys (tracked in [#227](https://github.com/NikolayS/pg_ash/issues/227)).
- **Idle minutes vs outages:** idle ticks write zero rows, so empty minutes look identical to a stopped scheduler; monitor your scheduler separately.
- **Dictionary & epoch bounds:** `query_map` is capped at 50k entries per slot, and `int4` epoch offsets run through ~2094 (`ash.status()` reports remaining seconds).
- **Advisory-lock squat DoS:** roles that can hold `pg_ash`'s advisory locks can stall collection; see [SECURITY.md](SECURITY.md#advisory-lock-squat-dos).

For deep reader contracts, edge cases, and release procedures, see [docs/REFERENCE.md](docs/REFERENCE.md) and [docs/RELEASE_PROCESS.md](docs/RELEASE_PROCESS.md).

## License

[Apache 2.0](LICENSE). `pg_ash` is part of SAMO: self-driving Postgres.
