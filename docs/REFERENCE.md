# pg_ash reference

Installation, reader semantics, and operations for this checkout.
Start with an [agent-led incident investigation](../README.md#investigate-an-incident-with-an-agent).

- [Reader API](#reader-api) and [machine report](#machine-report)
- [Admin API](#admin-api) and [scheduling](#scheduling)
- [Retention](#retention-and-storage) and [privileges](#privileges)
- [Requirements](#requirements) and [known limits](#known-limits)
- [Installing through a database driver (no `psql`)](#installing-through-a-database-driver-no-psql)
- [Upgrade from an existing installation](#upgrade-to-20-rc-5)

## Reader API

Start with `ash.periods()`, then drill down with `ash.timeline()` and `ash.top()`.
Typed aggregate readers report `raw`, `rollup_1m`, `rollup_1h`,
`rollup_1h_flat`, or `none`; `ash.compare()` reports `source_1` / `source_2`,
`ash.report()` embeds provenance in JSON coverage, and `ash.summary()` includes
separate headline and wait/query drill source/bounds metrics. `ash.samples()`
is raw-only, and `ash.chart()` emits a planning `NOTICE` when hour grain widens
the request. `rollup_1h_flat` means a
minute-capable plan encountered legacy/incomplete detail and degraded honestly
to hour grain.

| Function | Use it for |
|---|---|
| `ash.periods([until])` | Standard trailing windows: 1m, 5m, 1h, 1d, 1w, 1mo |
| `ash.aas(since, until, filters..., [bucket])` | Scalar AAS for one window |
| `ash.timeline(since, until, [bucket], filters...)` | AAS time series |
| `ash.top(dimension, since, until, filters..., [n], [bucket], [order_by])` | Top waits, queries, databases, or wait classes |
| `ash.compare(since_1, until_1, since_2, until_2, [dimension], filters...)` | Before/after diff |
| `ash.samples(since, until, [n], filters...)` | Decoded raw samples |
| `ash.report(since, until, [vcpus], [n])` | Machine-readable JSON report |
| `ash.chart(since, until, [bucket], [n], [width], [color])` | Human ASCII AAS chart |
| `ash.summary(since, until)` | Human key/value summary |

Filters are consistent where they apply:

- `wait_event_type => 'IO'`
- `wait_event => 'IO:DataFileRead'`
- `query_id => 8231004856741017`
- `database => 'appdb'`

`ash.top()` dimensions are:

- `wait_event_type`
- `wait_event`
- `query_id`
- `database`

`order_by` is `avg`, `peak`, or `p99`. During incidents, `order_by => 'peak'`
is usually the right first cut because it surfaces short spikes that averages
hide. When retained grain is coarser than the requested bucket, peak/p99 are
NULL instead of being filled with an hour average. Hour-only partial-window
drills snap outward and disclose effective bounds/bucket; plain
`top('database')` keeps minute precision through per-database `minute_counts`.

Every explicit `query_id` filter and every query breakdown with a wait filter
needs the raw wait-to-query link. If older rollup history covers the requested
pre-raw interval, pg_ash raises with the retention boundary. Unfiltered
`ash.top('query_id')` can use compacted rollups, where a NULL key accounts for
unpreserved attribution and participates in the top `n` rows.

<a id="investigation-flow"></a>

<a id="llm-assisted-investigation"></a>

## Agent-led investigation

Give a tool-enabled agent the [self-contained incident task](../README.md#investigate-an-incident-with-an-agent).
The [SQL walkthrough](../README.md#sql-tools-for-the-investigation) illustrates
the available tools; the agent chooses its next query from observed evidence.
The [executable psql example](../examples/llm-investigation.sql) is a separate,
deterministic five-step replay, not an autonomous agent. It selects its drill
window from actual results and needs an existing installation with recent activity:

```bash
psql -X -v ON_ERROR_STOP=1 -d mydb -f examples/llm-investigation.sql
```

For an older incident, pass explicit bounds, including the time zone:

```bash
psql -X -v ON_ERROR_STOP=1 -d mydb \
  -v since='2026-09-04T14:00:00+00' -v until='2026-09-04T14:10:00+00' \
  -f examples/llm-investigation.sql
```

The [captured run](../examples/README.md#captured-run) shows the script's actual
output and supported conclusion. For offline analysis, supply the
[evidence contract](../examples/llm-prompt.md#evidence-contract) with the results
or an `ash.report()` payload. pg_ash makes no calls to an LLM service.
Review SQL text before sharing it outside your environment.

## Chart rendering

`ash.chart()` is for humans. `ash.timeline()` is the typed-data companion.

```sql
select bucket_start, aas, detail, chart
from ash.chart(
  since => now() - interval '5 minutes',
  bucket => '1 minute',
  n => 4,
  width => 50
);
```

Enable ANSI color per call:

```sql
select *
from ash.chart(
  since => now() - interval '1 hour',
  color => true
);
```

Enable ANSI colors for the session:

```sql
set ash.color = on;
```

Series order is stable across every bucket: `CPU*` is pinned first as a left-anchored baseline when present in the legend, followed by wait events in descending order of window total (alphabetical tie-breaker), with `Other` last.
The chart uses glyphs as well as colors, but glyphs repeat when there are more than four series.
Use the legend and typed `ash.top()` results when color or repeated glyphs make a series hard to distinguish.

psql's aligned formatter escapes ANSI bytes. Add this to `.psqlrc` for colored
terminal output:

```sql
\set color '\\g | sed ''s/\\\\x1B/\\x1b/g'' | less -R'
```

Then run:

```sql
select * from ash.chart(since => now() - interval '1 hour', color => true) :color
```

## Machine report

`ash.report()` returns one JSONB payload for monitoring and incident analysis.
The function rejects inverted bounds. Otherwise, it rounds both endpoints down
to UTC minute boundaries. Equal or ordered same-minute bounds expand to one
minute, unless the integer timestamp limit prevents this.

The effective interval is half-open: `[coverage.from, coverage.to)`.
For example, `10:00:20` through `10:01:20` reads `[10:00:00, 10:01:00)`.
Equal bounds at `10:00:20` read that same minute.
Use the returned coverage bounds to compare results, not the original fractional endpoints.

Example:

```sql
select ash.report(
  since => now() - interval '1 day',
  vcpus => 16
);
```

| Field | Meaning |
|---|---|
| `aas_avg`, `aas_worst1m`, `aas_p99`, `aas_p999` | Average, maximum, and percentiles of the one-minute series over activity-bearing rollup minutes |
| `cpu`, `io`, `ipc`, `lock`, `lwlock`, `buffer` | CPU*, IO, IPC, Lock, LWLock, and PostgreSQL 19 native Buffer classes respectively; CPU* is not measured CPU utilization. On older servers `buffer` is zero; `BufferPin` remains outside the report's selected classes |
| `total` in each AAS object | The sum of those six classes in each minute; other captured classes are excluded |
| `top_events_*` | Events for each non-CPU class's own extreme minute or percentile-minute set; parenthesized AAS rounds to one decimal |
| `top_queryids_*` | Query IDs for raw-covered extreme minutes, with optional class keys; these objects do not contain SQL text |
| `top_queryids_available` | Whether at least one extreme-minute attribution key is available; independent of pg_stat_statements |
| `coverage` | Effective `from`, `to`, `source`, `minutes_expected`, `minutes_with_data`, and `raw_retention_start` |
| `vcpus` | Optional caller-supplied core count, echoed unchanged; no scoring is performed |
| `cluster_name` | Included when the Postgres `cluster_name` setting is nonempty; echoed unchanged |

Class maxima can occur at different times. They are not a decomposition of the
total peak and must not be added together. Parenthesized event/query AAS
rounds to one decimal and need not match or sum to class AAS rounded to two
decimals. Use a timeline and a common drill
window to compare classes at the same time. AAS divided by vCPUs is a load
ratio, not CPU utilization or an automatic health verdict; lock contention can
hurt a workload even at low ratios.

`minutes_with_data` counts activity-bearing rollup minutes, not sampler
heartbeats. Missing observations can mean idle activity, missed sampling, or
expired history; verify scheduler evidence separately. The report's averages
and percentiles use those stored minutes, so they need not equal a full-window
`ash.aas()` result. `raw_retention_start` is a logical planning boundary;
physical raw availability determines whether extreme minutes can be attributed.
A true `top_queryids_available` does not promise complete attribution for every
class or every selected minute.

Base metrics and top events read `ash.rollup_1m`. Top query IDs additionally
read raw samples for eligible extreme minutes. If a requested window exists
only in raw samples or `ash.rollup_1h`, it returns SQL `NULL` and emits a NOTICE
naming that alternate source; it does not synthesize minute-rollup metrics.

The payload contract is stable for the 2.0 minor line: keys may be added, not
renamed or removed. Consumers must tolerate additional keys and optional
query-attribution keys. Use the [evidence contract](../examples/llm-prompt.md#evidence-contract) to
explain these semantics to an LLM.

## Admin API

| Function | Purpose |
|---|---|
| `ash.start([every])` | Resume sampling at the configured cadence, or set an explicit 1–60 whole-second cadence when all history tiers are empty |
| `ash.stop()` | Disable sampling and unschedule pg_cron jobs |
| `ash.status()` | Configuration, stored-activity observations, retention, scheduler, and rollup state |
| `ash.take_sample()` | Take one sample manually; normally called by the scheduler |
| `ash.rotate()` | Rotate raw partitions and roll up endangered samples |
| `ash.rebuild_partitions(n, 'yes')` | Recreate raw partitions; destructive for raw samples |
| `ash.set_sample_persistence(mode)` | Set raw partitions to `logged` or `unlogged`; `unlogged` means a crash leaves the raw ring **empty** on recovery, and each conversion takes ACCESS EXCLUSIVE and rewrites the partitions |
| `ash.rollup_minute([batch])` | Fold raw samples into `rollup_1m` |
| `ash.rollup_hour()` | Fold minute rollups into `rollup_1h` |
| `ash.rollup_cleanup()` | Delete expired rollup rows |
| `ash.set_debug_logging([bool])` | Toggle sampler debug logging |
| `ash.grant_reader(role)` | Grant the monitoring-reader bundle |
| `ash.revoke_reader(role)` | Revoke the monitoring-reader bundle |
| `ash.uninstall('yes')` | Drop pg_ash and unschedule jobs |

pg_ash 2.0 requires `start()`, `stop()`, `rebuild_partitions()`,
and `uninstall()` to run as the `ash` schema owner, including when another
superuser administers the installation. Use `SET ROLE` to the owner first.
The installer grants these administrative privileges to the current schema owner, without grant options:

- `select`, `insert`, `update`, `delete`, and `truncate` on existing tables.
- `usage`, `select`, and `update` on existing sequences.
- `execute` on all pg_ash routines, including private admin helpers.

These grants do not transfer object ownership or grant table `trigger` or `references` privileges.
A different role may run the installer while another role owns the `ash` schema.
The schema owner can then call `take_sample()`, `start()`, `stop()`, `rotate()`, and `status()`.
Rotation truncates tables as the caller. It restarts a caller-owned dictionary identity with caller privileges.
Otherwise, a private owner-privileged helper restarts only the validated query-map identity sequence.
Re-apply restores schema `usage` for the helper owner, including after schema ownership transfers.
The restart, truncation, and slot update roll back together if rotation fails.
Dictionary ownership must match the schema owner, the private helper's owner, or the persistent `ash.config` table's owner.
The config owner preserves the original installation identity when a different administrator upgrades pg_ash.
A truncate trigger must not repopulate the query dictionary. Rotation rejects that case and rolls back instead of resetting behind inserted rows.
Ownership and trigger errors raise exceptions. Check the scheduler error log; these exceptions do not increment `consecutive_rotate_failures`.
These grants cover existing objects. Re-apply the installer after another role adds objects that these calls need.
Install as the schema owner when that role must also perform ownership-dependent DDL, such as rebuilding partitions.
These grants do not replace the documented Postgres monitoring or pg_cron privileges.
Reader delegation also needs object ownership or the required grant options; routine execution alone does not confer delegation rights.
Changing schema ownership does not revoke existing explicit grants. Review and revoke the former owner's grants during an ownership transfer.
Re-apply the installer for the new owner. Re-apply can restore operational privileges that an administrator previously revoked.
A failed lifecycle call rolls back its configuration, job and DDL changes.
`stop()` reports only jobs actually removed, with their real IDs. A successful
rebuild leaves sampling disabled until an explicit `start()`.

Explicit `start()` reactivates local managed jobs and migrates recognized
commands to `CALL`, while preserving custom command strings. An ordinary
schema owner can repeat start and reactivate jobs without `cron.alter_job`
privileges; reactivating an inactive job may allocate a new job ID. The pg_cron
administrator must configure working scheduler connection defaults.
Each `start()` recreates the three rollup jobs. It preserves their custom
commands, but replaces their per-job connection settings with scheduler defaults
and the permitted socket adjustment. Do not rely on custom rollup endpoints
after `start()`. Managed names owned by the same role but targeting another
database cause an error before changes. Visible managed jobs owned by another role in this database
also block start/teardown; resolve that ownership conflict deliberately before
retrying.


Only `ash.rebuild_partitions` and `ash.uninstall` require the exact `'yes'` confirmation token.

### Primary-only writes and standby behavior

pg_ash writes only on a primary. Physical standbys receive the `ash` schema
and its stored history through streaming replication, but do not sample or
roll up their own local activity.

On a server in recovery, the five scheduler-facing routines
`ash.take_sample()`, `ash.rotate()`, `ash.rollup_minute()`,
`ash.rollup_hour()`, and `ash.rollup_cleanup()` emit an actionable NOTICE and
return their neutral value (`0` or explicit recovery-skip text). This keeps a
pg_cron job left behind after demotion from producing recurring errors. The
explicit administrative entrypoints `ash.start()`, `ash.stop()`,
`ash.rebuild_partitions()`, `ash.set_sample_persistence()`, `ash.uninstall()`,
and state-changing `ash.set_debug_logging()` calls raise SQLSTATE `25006`;
run them on the primary. Calling `ash.set_debug_logging(NULL)` remains a read.

The installer likewise refuses to run on a standby: install pg_ash on the
primary and let streaming replication carry it to replicas.

With the default **logged** ring, every reader works on a standby. With an
**unlogged** ring the samples are physically unreadable during recovery, and
readers split into two groups there:

- **Answer from the rollups**: `ash.aas()`, `ash.timeline()`, `ash.top()`,
  `ash.periods()`, `ash.report()`, `ash.chart()`, `ash.summary()`, and
  `ash.status()`. These degrade to rollup granularity rather than failing.
  `ash.status()` reports the raw-sample rows as
  `unknown (unlogged ring, in recovery)` — never as zero or "no samples",
  since the samples do exist on the primary.
- **Cannot answer, and say so**: `ash.samples()`, `ash.decode_sample()`,
  `ash.decode_sample_at()`, and any exact per-query drill (passing
  `query_id`, which forces raw attribution). These raise SQLSTATE `55000`
  with a message naming the cause and the remedy — run it on the primary, or
  switch the ring back with `ash.set_sample_persistence('logged')`.
`ash.status()` reports `in_recovery = true` and warns that
`sampling_enabled` is the primary's replicated configuration, not evidence of
local sampling.

### Starting a new collection cadence

Keep the configured cadence while retained history is needed. An explicit
cadence change with history raises SQLSTATE `55000`; contention raises `55P03`
so the operator can retry. Invalid interval shapes return an `error` row from
`ash.start()`.

After exporting the history you want to keep, the installation owner can
**deliberately delete all raw and rollup history** and start a new collection:

```sql
select ash.stop();
begin;
truncate ash.sample, ash.rollup_1m, ash.rollup_1h;
update ash.config
set last_rollup_1m_ts = null, last_rollup_1h_ts = null;
select ash.start('5 seconds');
commit;
```

Stop external schedulers before this reset and restart them at the same
configured cadence afterwards. The reset is optional and destructive; an
ordinary `ash.start()` preserves the current cadence and retained history.

### CALL-able maintenance procedures

Each **scheduled** collection or maintenance function has an admin-only
procedure form for schedulers and automation. The interactive administrative
entrypoints (`ash.start()`, `ash.stop()`, `ash.rebuild_partitions()`,
`ash.uninstall()`) remain functions — a human runs those, not a scheduler:

| Function | Procedure form |
|---|---|
| `ash.take_sample()` | `call ash.run_take_sample();` |
| `ash.rotate()` | `call ash.run_rotate();` |
| `ash.rollup_minute([batch])` | `call ash.run_rollup_minute();` or `call ash.run_rollup_minute(batch);` |
| `ash.rollup_hour()` | `call ash.run_rollup_hour();` |
| `ash.rollup_cleanup()` | `call ash.run_rollup_cleanup();` |

This surface exists for routers and load balancers that route by statement
kind. Such a router can classify `select ash.take_sample()` as a read, send it
to a replica, and bypass the intended primary write path. `CALL` gives a router a distinct statement form to configure for the primary;
routing is router-specific and must be verified. It also expresses that these
routines are invoked for their side effects. If a maintenance call still reaches a physical standby, the
procedure inherits the function's safe recovery no-op. The procedures are
admin-only, are not included in the `ash.grant_reader()` bundle, and should
receive only explicit minimal grants; do not grant schema-wide `EXECUTE`
privileges.

### Load-balanced blind spot

On an installation that routes reads to replicas, pg_ash observes writes,
post-write sticky reads, and background jobs that use the default consistency
route because those sessions reach the primary. It does not observe ordinary
read queries served by replicas: `ash.take_sample()` reads only the primary's
local `pg_stat_activity`, while sampling on a standby is intentionally a
no-op.

The recorded workload mix is therefore write-skewed. Slow reads and replica
saturation — the most common incident class in a load-balanced deployment —
are precisely the activity pg_ash cannot show. Account for this blind spot
when interpreting every chart, report, and top-query list. Per-replica
coverage requires a different collection design and is tracked as a future
item in [issue #227](https://github.com/NikolayS/pg_ash/issues/227).

Both `ash.start()` and installer re-apply update recognized command text
pg_ash scheduled. Customized commands are preserved with a notice naming the
recommended form.

## Scheduling

`ash.start()` starts no process. It enables `ash.config.sampling_enabled`,
records the sampling interval, and registers jobs when pg_cron is available.
Calling it again does not duplicate the owned jobs. Omitting the interval
resumes the configured cadence (one second on a fresh installation). pg_cron
jobs persist across
normal restarts, so restarting Postgres does not require another `ash.start()`.

External schedulers also need sampling enabled: `ash.stop()` disables the
switch, and subsequent `ash.take_sample()` calls return 0 and increment
`skipped_samples`. A successful idle tick can also return 0. In `ash.status()`,
`sampling_enabled` is configuration, `last_sample_ts` is the newest stored
activity sample, and `missed_samples` counts interrupted calls. None is a
sampler heartbeat; the metric names remain available for compatibility.

pg_cron is optional. For pg_cron scheduling, install pg_ash in the database
named by `cron.database_name`; it still observes activity from every database.
With pg_cron installed, `ash.start('1 second')` schedules sampling, daily raw
rotation checks, minute and hour rollups, and rollup cleanup.

Without pg_cron, call `ash.start('1 second')` and configure an external
scheduler to invoke the sampler at that cadence. Use a persistent connection
and deadlines anchored to a clock; a loop that sleeps one second after each
query adds execution time to every interval. Monitor late or skipped ticks,
and do not issue a burst of catch-up samples for timestamps already missed.
A scheduler tick can execute:

```sql
set statement_timeout = '500ms';
call ash.run_take_sample();
```

Also schedule maintenance, with the connection routed to the primary:

```cron
0 0 * * * psql -X -v ON_ERROR_STOP=1 -d mydb -c "call ash.run_rotate();"
* * * * * psql -X -v ON_ERROR_STOP=1 -d mydb -c "call ash.run_rollup_minute();"
1 * * * * psql -X -v ON_ERROR_STOP=1 -d mydb -c "call ash.run_rollup_hour();"
0 3 * * * psql -X -v ON_ERROR_STOP=1 -d mydb -c "call ash.run_rollup_cleanup();"
```

New sampling intervals must be whole seconds from 1 to 60 seconds.
Explicit interval changes are refused while raw or rollup history exists, so
changing configuration cannot reweight historical AAS. Per-sample cadence
persistence remains tracked in [#137](https://github.com/NikolayS/pg_ash/issues/137).

pg_cron can add a `cron.job_run_details` row per invocation and has no automatic
retention for this table. Monitor its growth, configure cleanup, or disable
run logging:

```sql
alter system set cron.log_run = off;
```

This requires a restart because `cron.log_run` is postmaster-context. Keep
another source of scheduler-health evidence if run logging is disabled.

## Retention and storage

Raw samples use a PGQ-style ring of partitions. Defaults:

- `num_partitions = 3`
- `rotation_period = '1 day'` (whole days only; minimum 1 day)
- readable raw retention is roughly `(num_partitions - 2) * rotation_period`
- `rollup_1m` retention is 30 days
- `rollup_1h` retention is 5 years

Cleanup retains expired minutes needed by pending hourly aggregation.
Those rows remain until hourly aggregation completes or their destination hour expires.
With default retention, a stopped hourly job can retain that backlog for up to five years.
Monitor `last_rollup_1h_ts` and rollup row counts in `ash.status()`.
An absent `last_rollup_1h_ts` means hourly aggregation has not completed.
`rollup_1m_oldest` shows the oldest retained minute.

`ash.start()` checks rotation once a day. Multi-day periods work because early
checks skip until at least 90% of `rotation_period` has elapsed; sub-day and
fractional-day periods are rejected. The minute rollup must outlive the raw slot that rotation
is about to truncate:

```text
(num_partitions - 1) * rotation_period <= rollup_1m_retention_days
```

Configuration changes and `ash.rebuild_partitions()` reject unsafe geometry
with the full arithmetic and name the knobs to adjust. For example, 32
one-day partitions require at least 31 days of `rollup_1m` retention; the
default 30-day retention supports at most 31 partitions.

Increase raw retention:

```sql
select ash.stop();
select ash.rebuild_partitions(9, 'yes');
select ash.start();
```

`rebuild_partitions()` drops all raw samples and recreates the query-map view
and raw sample/query-map partitions. Rollups survive. Complete
`ash.grant_reader()` bundles are preserved automatically across the rebuild,
including the installer-default `pg_monitor` bundle.

Historical 1.x sizing estimates at 1-second sampling are shown below. Treat
them as rough planning inputs and measure the 2.0 payload on the target
workload:

| Active backends | Raw storage/day | Default raw on disk |
|---:|---:|---:|
| 10 | 11 MiB | 22 MiB |
| 50 | 30 MiB | 60 MiB |
| 100 | 50 MiB | 100 MiB |
| 500 | 245 MiB | 490 MiB |

### Reducing raw-sample WAL with unlogged partitions

The raw `ash.sample_N` ring is logged by default. Operators who accept weaker
raw-history durability can reduce its WAL with:

```sql
select ash.set_sample_persistence('unlogged');
```

The setting survives rotation, partition rebuilds, and installer re-apply.
Changing a populated ring rewrites each partition whose persistence differs;
matching partitions are left untouched. Restore the default with
`select ash.set_sample_persistence('logged');`. `ash.status()` reports the
configured mode as `sample_unlogged`.

**Durability and operations trade-offs:**

- A crash or immediate shutdown **TRUNCATES every unlogged partition**. The
  raw ring is empty exactly when an incident post-mortem wants it. A clean
  restart preserves the data. This is why the default is logged.
- A promoted replica starts with an empty sample ring. Logged rollups survive,
  so history continuity is kept at rollup granularity but not raw granularity.
- Unlogged tables are not readable on standbys at all, so raw-sample readers cannot answer there. See the standby section above for which readers degrade to rollups and which raise.
- Backups do **NOT** shrink: `pg_dump` without
  `--no-unlogged-table-data` dumps unlogged contents.
- Rollup tables stay logged always.

Reducing sampling frequency is the alternative lever for the same WAL and
storage problem and costs no durability, although it provides less temporal
detail. For a new installation with no retained history, for example, use
`ash.start('5 seconds')` before collecting samples.

The corresponding historical rollup estimate was about 120 MiB per database
for 5 years of trend data.

## Privileges

The installing role needs permission to create the `ash` schema and its
objects in the target database. For cross-role query attribution, an
authorized administrator can grant the sampling role access to statistics:

```sql
grant pg_read_all_stats to ash_owner;
```

Statistics visibility depends on role membership and privileges. Superusers
and roles with `pg_read_all_stats` can inspect all sessions. Without access to
another session's state or query details, its activity can be omitted or lose
query attribution; do not assume that all other users remain represented as
unattributed load.

The installer grants reader access to `pg_monitor` by default when possible.
To opt out, run `select ash.revoke_reader('pg_monitor');`.
Repeat this opt-out after each upgrade or installer re-apply, which restores the default grant.

For another monitoring role:

```sql
create role grafana login password '...';
select ash.grant_reader('grafana');
```

`ash.grant_reader()` deliberately does not grant admin functions, and it does
not grant `pg_read_all_stats`. Monitoring roles that need `query_text` from
`pg_stat_statements` usually need membership in `pg_monitor` or
`pg_read_all_stats` too.

Query-text lookup derives the source database from ASH rows when it is unique.
Unsafe cross-database attribution returns NULL. A `database` filter resolves
cross-database ambiguity.
Reading another role's SQL still requires the appropriate statistics privileges.

SQL-text lookup finds the `pg_stat_statements` schema on each call.
Installing or relocating the extension does not require a helper call.

Readers also need `usage` on the schema that contains `pg_stat_statements`.
An administrator must grant this privilege when the extension uses a restricted schema.
Without schema access, query text can remain NULL despite statistics-role membership.

## Catalog docs

pg_ash documents itself in the database:

```sql
select obj_description('ash'::regnamespace);
select obj_description(
  'ash.top(text,timestamptz,timestamptz,text,text,bigint,name,int,interval,text)'::regprocedure
);
```

This is intentional: agents and monitoring tools can discover the reader
surface from the catalog alone.

## Requirements

Postgres 14+ and the [installation privileges](#privileges). Neither optional
integration is required for installation or wait analysis:

| pg_cron | pg_stat_statements | Behavior |
|---|---|---|
| Present | Present | Built-in scheduling; query IDs and best-effort current SQL text from `ash.top()` and `ash.samples()` |
| Present | Absent | Built-in scheduling; query IDs remain, while `query_text` is NULL |
| Absent | Present | External scheduling; query IDs and best-effort current SQL text |
| Absent | Absent | External scheduling; wait analysis and query IDs, without SQL text |

Query IDs come from `pg_stat_activity`, subject to `compute_query_id` and
statistics visibility. pg_stat_statements supplies current text, not historical
SQL captured by pg_ash. `ash.report()` returns IDs without text in every mode;
its attribution flag describes available raw history, not extension presence.
Managed services expose different extension and scheduling options; both
external scheduling and missing pg_stat_statements are supported paths.

`compute_query_id` must be `on` (or `auto` when a preloaded module such as
`pg_stat_statements` enables query-ID calculation) for useful query attribution:

```sql
alter system set compute_query_id = 'on';
select pg_reload_conf();
```

### Choosing a sampling interval

One second is the default starting point. Fifteen seconds reduces collection
frequency but can miss short bursts. One minute can miss an entire short
incident and is useful only when that loss of detail is acceptable. Even
one-second sampling cannot reliably establish the order of subsecond waits;
that requires tracing or other evidence.

Coarser sampling also makes minute extrema estimates sensitive to bucket
boundaries. Two observations weighted at 59 seconds can contribute 118
backend-seconds to one minute (1.97 AAS) even with one active backend. Bounding
the interval does not remove this aliasing; one-second sampling reduces it.
This remains part of [#137](https://github.com/NikolayS/pg_ash/issues/137).

Measure sampler latency, WAL, storage growth, and scheduler lateness on the
target workload, especially when the server is already saturated. Volume
depends on active sessions, query diversity, and database distribution, not
just database size. See [benchmarks/README.md](../benchmarks/README.md) for
PostgreSQL 18.7 measurements across 10–100 active sessions, `perf` flame
graphs, WAL deltas, and cadence recommendations.

## Compared to alternatives

| | pg_ash | pg_wait_sampling / pgsentinel | External sampling |
|---|---|---|---|
| Install | `\i` SQL | C extension + restart | Agent and storage |
| Managed Postgres | Yes | Usually no | Yes, with effort |
| History survives restart | Yes (logged default) | No | Depends |
| Query with SQL | Yes | Yes | Usually no |
| Storage | In database | Memory ring | External |
| Sampling frequency | Usually 1s | Usually 10ms | Usually 15-60s |

pg_ash is not a replacement for in-process 10ms samplers when you control the
server and need sub-second detail. It is for durable, portable ASH on managed
Postgres.

## Known limits

- Primary only: pg_ash writes sample and rollup rows.
- It samples one database installation but sees activity from all databases.
- `query_text` is best-effort through `pg_stat_statements`; pg_ash stores
  `query_id`, not historical SQL text.
- The query map is capped at 50k entries per slot; volatile SQL comments can
  exhaust it faster on older Postgres versions.
- With `include_bg_workers` enabled, sampled parallel workers share the
  leader query ID and count individually. By default only client backends
  are sampled.
- Sampling accepts 1–60 whole seconds. `ash.start()` without an interval resumes
  the configured cadence; a fresh installation defaults to 1 second. Changing
  cadence through `ash.start(interval)` or a direct config update is refused
  while **any** raw, minute-rollup, or hour-rollup history remains. Start a new
  cadence only after explicitly archiving and removing all retained history;
  pg_ash never clears it automatically. Changes require a `READ COMMITTED`
  transaction and fail promptly if a sampler or history writer is active.
  Commit promptly: a successful cadence change blocks history writers until
  its transaction ends; use a short transaction or an autocommit statement.
- Older samples do not record their cadence. The guard prevents new cadence
  changes from reweighting history, but cannot repair mixed-cadence history
  collected before this guard. Installer re-apply preserves legacy data and
  config. If its cadence is outside 1–60 whole seconds, sampling skips and AAS
  readers raise an actionable error; raw evidence and `ash.status()` remain
  available; `sample_interval_supported = false` and `skipped_samples` expose
  the stopped collection. Archive and explicitly remove all three history tiers before
  selecting a supported cadence. External schedulers must actually run at
  the configured interval; this guard cannot measure their timing. Minute
  extrema remain sampling estimates: for example, exact 59-second sampling
  can place two observations in one minute and temporarily overstate its AAS.
  Persisted weighted time is still needed for a complete cadence solution.
- When a stale minute rollup is the best available partial source, aggregate
  readers keep that source and its values. If newer completed raw observations
  in the requested window lack corresponding minute-rollup rows, they emit a
  NOTICE with SQLSTATE `01000` and prefix `pg_ash partial source:` explaining
  the omission and naming the watermark. Surface this diagnostic in clients
  and preserve it with exported results; clients can suppress NOTICEs, and
  the returned source label is **not** machine-readable proof of completeness.
  Wait for rollup catch-up or narrow the window to inspect recent raw activity.
  Source composition remains open in [issue #122](https://github.com/NikolayS/pg_ash/issues/122).
- Successful idle sampler ticks write no row. `data_points`,
  `buckets_with_data`, and report `minutes_with_data` describe
  facts derived from stored activity, not verified sampling coverage; a
  sampled-idle minute and a sampler outage are indistinguishable. Monitor
  scheduler health independently. The `ash.timeline()` catalog comment describes
  these buckets as “no stored observation”; the function returns `NULL` AAS and
  does not store heartbeats.
- Sampling generates WAL (measured at 31–76 MiB/day across 10–100 active
  sessions at 1-second logged cadence on PostgreSQL 18.7 with
  `cron.log_run = off`; see [benchmarks/README.md](../benchmarks/README.md)).
  Measure WAL on your target workload.
- `sample_ts` is `int4` seconds since 2026-01-01 UTC; the horizon is around
  2094. `ash.status()` exposes remaining epoch seconds.
- Advisory-lock squat DoS is possible for roles that can intentionally hold
  pg_ash's advisory locks. See
  [SECURITY.md](../SECURITY.md#advisory-lock-squat-dos).

## Installing through a database driver (no `psql`)

Applications that embed pg_ash and run SQL through a database driver (ActiveRecord, `psycopg`, `pgx`, JDBC) can use the generated plain-SQL standalone installer instead of `ash-install.sql`.

- **Path:** `sql/ash-install-standalone.sql` (published in `v2.0-rc4` and later; byte-identical to `devel/sql/ash-install-standalone.sql` at release stamps).
- **Zero `psql` meta-commands:** contains no `\set`, `\gset`, `\if`, `\else`, `\endif`, or `\unset` lines and produces the exact same catalog objects as `ash-install.sql`.
- **Autocommit required:** the script owns its own `BEGIN` / `COMMIT`. Configure autocommit outside any caller transaction (`disable_ddl_transaction!` in Rails migrations; `autocommit=True` in `psycopg`). A preflight guard checks `pg_current_xact_id_if_assigned()` and raises `SQLSTATE 25001` if a caller transaction with prior writes is open (an empty read-only `BEGIN` without an assigned xid cannot be distinguished portably across simple and extended query protocols, so always configure autocommit).
- **Execution protocol:** send the entire file as one multi-statement simple-protocol query (`PQexec` / `connection.execute`), or split statements with a dollar-quote-aware SQL parser (compatible with both simple and extended query protocols).
- **Not for `psql` migrations:** `sql/migrations/ash-1.5-to-2.0.sql` includes `ash-install.sql` via `\ir`. For `psql` installs and upgrades, keep using `sql/ash-install.sql`. If you run the standalone file via `psql`, pass `-X -v ON_ERROR_STOP=1 -v ON_ERROR_ROLLBACK=off`.

Example (Python `psycopg` 3):

```python
from pathlib import Path
import psycopg

sql = Path("sql/ash-install-standalone.sql").read_text(encoding="utf-8")
with psycopg.connect(conninfo, autocommit=True) as conn:
    conn.execute(sql)
```

<a id="upgrade-to-20-rc-1"></a>
<a id="upgrade-to-20-rc-2"></a>
<a id="upgrade-to-20-rc-3"></a>
<a id="upgrade-to-20-rc-4"></a>
<a id="upgrade-to-20-rc-5"></a>
## Upgrade to 2.0

Test upgrades on a disposable instance first.
Keep a verified backup before upgrading.
There is no supported SQL downgrade.
Restore the backup to a separate instance with the previous application/API version.
Do not use `ash.uninstall()` as rollback; it removes collected data.
The [archived RC1 rehearsal](https://github.com/NikolayS/pg_ash/blob/v2.0-rc1/docs/RC1_TEST_GUIDE.md) includes scheduler-isolation and restore checks.

2.0 is a breaking reader-API release. Upgrade scripts are cumulative; run the
missing scripts in order. From 1.5 or an earlier 2.0 prerelease, including
`2.0-beta1`, `2.0-rc1`, `2.0-rc2`, `2.0-rc3`, `2.0-rc4`, and `2.0-rc5`, run only `sql/migrations/ash-1.5-to-2.0.sql`.
The same migration is safe to reapply to `2.0`.

```sql
\i sql/migrations/ash-1.0-to-1.1.sql
\i sql/migrations/ash-1.1-to-1.2.sql
\i sql/migrations/ash-1.2-to-1.3.sql
\i sql/migrations/ash-1.3-to-1.4.sql
\i sql/migrations/ash-1.4-to-1.5.sql
\i sql/migrations/ash-1.5-to-2.0.sql

select * from ash.status() where metric = 'version';
-- version | 2.0
```

The old root-level upgrade paths, such as `sql/ash-1.5-to-2.0.sql`, are kept as
compatibility wrappers. New docs and scripts should use `sql/migrations/`.

### Dependent views and functions

The `2.0` installer preserves unchanged function identities and their
dependent views and SQL functions. Earlier `2.0-beta1` and `2.0-rc1` payloads
lacked this preservation; use the `2.0` checkout for the upgrade.

Some historical signatures must change. Beta1's `ash.aas()`, `ash.top()`, and
`ash.compare()` gain result columns. RC2 also adds `datid` to the internal
`ash._grain_by()` result. Older 1.x and alpha readers have additional
signature changes. Dependencies on incompatible signatures still block the
upgrade. The transaction rolls back; the existing objects and data remain.

For a blocked upgrade, save the dependent objects' definitions and grants.
Drop only those user objects, in dependency order, without `cascade`.
Run the upgrade again. Adapt the saved definitions to the new result columns.
Recreate the objects and restore their grants. Test their queries before
resuming consumers. Unchanged beta1, rc1, rc2, rc3, rc4, and rc5 readers, such as `timeline()`
and `samples()`, do not need this procedure with the `2.0` installer.

The old 1.x reader functions are gone in 2.0:

| 1.x | 2.0 |
|---|---|
| `top_waits`, `top_by_type` | `top('wait_event')`, `top('wait_event_type')` |
| `top_queries`, `top_queries_with_text` | `top('query_id')` |
| `wait_timeline` | `timeline(...)` |
| `timeline_chart` | `chart(...)` |
| `activity_summary` | `summary(...)` |
| `query_waits(q)` | `top('wait_event', query_id => q)` |
| `event_queries(e)` | `top('query_id', wait_event => e)` |
| `samples_by_database` | `top('database')` |

Full mapping: [`blueprints/AAS_EXAMPLES.md`](../blueprints/AAS_EXAMPLES.md).

## Development

CI discovers install and upgrade paths from the repository:

```bash
python3 devel/scripts/ash_sql_chain.py fresh-install-path
python3 devel/scripts/ash_sql_chain.py full-upgrade-chain
```

Reproduce and inspect the documentation assets:

```bash
make -C demos all
make -C demos check
```

## License

[Apache 2.0](../LICENSE)

pg_ash is part of SAMO: self-driving Postgres.
