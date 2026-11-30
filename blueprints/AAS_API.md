# pg_ash 2.0 — Reader / Analysis API

Decided design for the 2.0 reader surface. Supersedes the per-function growth
of v1.x and the intermediate `aas_*` drafts (PR #106, PR #112 first iteration).
Design discussion: issue #113. User stories: [AAS_USER_STORIES.md](AAS_USER_STORIES.md).

**2.0 is a breaking release.** The reader API is redesigned; v1.x readers are
removed (see §8). Parameter names across surviving functions also dropped the
`p_` prefix, and 2.0 changes cadence guards, rollup return semantics, optional
unlogged raw storage, primary-only replica guards, `CALL`-able maintenance
procedures, and lifecycle ownership rules (see [docs/REFERENCE.md](../docs/REFERENCE.md)).

> **2.0 cadence and coverage limitation.** Sampling cadence and successful
> idle ticks are not persisted. Every AAS reader weights historical
> appearances with the current `ash.config.sample_interval`, so changing it
> rescales raw and rollup history. In this document, “data” and
> `minutes_with_data` are derived from stored activity, not verified sampler
> coverage: an idle minute, a sampler outage, and a retention gap can have the
> same stored representation. Keep cadence fixed and monitor the scheduler
> independently. At intervals greater than one minute, the full tick weight
> lands in one minute, so minute extrema can exceed observed concurrency.
> Persisted cadence and heartbeats are tracked in issue #137.
> The `ash.timeline()` catalog comment describes these buckets as “no stored
> observation”; the function returns `NULL` AAS and does not make idle time
> distinguishable from an outage.

---

## 1. Principles

1. **AAS is the only load unit.** Aggregate data readers report `avg_aas`,
   `peak_aas`, and `p99_aas` (numeric, in average active sessions). `aas` and
   `top` also include `backend_seconds` as a secondary absolute column;
   `periods` and `timeline` omit `backend_seconds`; `compare` returns paired
   per-window AAS columns; `samples` returns decoded raw rows; `report` returns
   JSONB; `chart` and `summary` are human render helpers. The v1.x units
   `samples` and bare `backend_seconds`-as-primary disappear.
2. **One time convention.** Reader windows are `[since, until)`. With only
   `until`, `since` defaults to `until - interval '1 hour'`; with neither bound,
   the default is the last hour (`report` alone defaults to the last day).
   Explicit `since > until` raises before the overflow-safe empty-window clamp.
   The `f(interval)` / `f_at(start, end)` twin pattern is dropped — that alone
   halves the surface. "Last 24 hours" is `since => now() - interval '24 hours'`.
3. **Dimensions are parameters, not function names.** Group-by is an argument
   of `top`; filters (`wait_event_type`, `wait_event`, `query_id`,
   `database`) are uniform named parameters across all readers.
4. **Data ≠ presentation.** Data functions return typed columns only. ASCII
   bars/charts/colors live in exactly two human helpers (§5).
5. **Source honesty (the trust property).** Aggregate readers auto-select their
   data source by window (raw → `rollup_1m` → `rollup_1h`). `periods`, `aas`,
   `timeline`, and `top` report it in `source`; `compare` reports
   `source_1` / `source_2`; `report` embeds it in `coverage.source`; and the
   presentation-only `chart` emits a `NOTICE` when hour grain widens its plan.
   `samples` is raw-only by definition, while `summary` includes separate
   headline and wait/query drill provenance metrics. `rollup_1h_flat` marks
   legacy/incomplete detail only when a minute-capable plan must degrade to
   hour grain. When a request *cannot* be answered exactly (an explicit
   `query_id` filter or an event↔query tie needs raw samples, while a coarser
   source holds earlier history), the reader raises a clear exception naming
   the boundary — never a silent empty result or an omitted query reported as
   zero.
6. **Self-describing.** Every function carries a catalog `comment` stating the
   unit, the column contract, and the recommended next call, so an AI agent
   can navigate via `\df+` / `obj_description()` alone.
7. **No redundant prefixes.** The schema already says `ash.`; function names
   don't repeat the domain (`ash.top`, not `ash.aas_top`). The name `aas`
   survives only on the one function whose job is to return the metric
   itself: `ash.aas()`.

## 2. The surface

Seven data functions, two render helpers. (v1.5 shipped ~25 readers × 2 forms.)

| # | Function | Question answered |
|---|---|---|
| 1 | `ash.periods` | "Is it bad right now? Spike or sustained?" — triage entry point |
| 2 | `ash.aas` | "How much load in this window?" — scalar summary |
| 3 | `ash.timeline` | "When did it spike?" — time series |
| 4 | `ash.top` | "What is it? Who is it?" — breakdown / drill-down |
| 5 | `ash.compare` | "Did the deploy change load?" — two-window diff |
| 6 | `ash.samples` | "Show me the raw evidence." |
| 7 | `ash.report` | Machine ingest: one JSON load report for external monitoring / health platforms |
| 8 | `ash.chart` | Human: stacked ASCII timeline (replaces `timeline_chart`) |
| 9 | `ash.summary` | Human: key/value overview (replaces `activity_summary`) |

### Common parameters (uniform everywhere they appear)

```
since           timestamptz default null   -- null → until - '1 hour', else reader default
until           timestamptz default null   -- null → now()
wait_event_type text        default null   -- filter, e.g. 'IO', 'Lock', 'CPU*'
wait_event      text        default null   -- filter, e.g. 'DataFileRead'
query_id        bigint      default null   -- filter
database        name        default null   -- filter
bucket          interval    default '1 minute'  -- sub-bucket grain for peak/p99
```

`peak_aas` = max per-`bucket` AAS over the window; `p99_aas` =
`percentile_cont(0.99)` over the same per-bucket AAS values, **zero-filled**
for stored buckets with no matching activity. When retained grain is coarser
than the requested `bucket`, both extrema are **NULL** rather than presenting
an hour average as a minute peak/percentile. A missing stored row does not say
why it is missing: `take_sample()` writes no row when no backend qualifies, so
a sampled-idle minute and an uncovered minute are indistinguishable until
sampling cadence/coverage is persisted by issue #137.

### 2.1 `ash.periods(until timestamptz default null)`

One row per standard trailing window (1m, 5m, 1h, 1d, 1w, 1mo) requested to
end at `until` (default `now()`). The zero-argument "start here" call.

Returns:
`(period text, period_start timestamptz, period_end timestamptz, source text,
bucket interval, buckets_with_data bigint, avg_aas numeric, peak_aas numeric,
p99_aas numeric)`

`period_start` / `period_end` are the effective returned bounds. They normally
match the requested trailing window, but an hour-only plan snaps them outward,
so `period_end` can be later than `until`. `buckets_with_data` (renamed from
`minutes_with_data`, to match `aas()`) counts activity-bearing buckets at the
effective grain named by `bucket`, not successful sampler ticks. Genuine
`rollup_1h.minute_counts` keeps unfiltered reads at one minute. If a
minute-capable plan encounters legacy/incomplete detail, the row reports
`source = 'rollup_1h_flat'`, `bucket = '1 hour'`, and NULL sub-hour extrema
instead of synthesizing 60 measured minutes.

### 2.2 `ash.aas(since, until, wait_event_type, wait_event, query_id, database, bucket)`

Scalar load summary for one effective window, optionally filtered. This is
also the US-4 "leaf summary":
`ash.aas(wait_event => 'DataFileRead')` returns that event's avg/peak/p99.

Returns one row:
`(period_start timestamptz, period_end timestamptz, source text,
effective_bucket interval,
buckets_expected bigint, buckets_with_data bigint,
avg_aas numeric, peak_aas numeric, p99_aas numeric, backend_seconds numeric)`

The per-`bucket` peak/p99 buckets are **calendar-aligned** (§2.3): floored to
`bucket` on UTC/epoch boundaries, not anchored to `since`. `effective_bucket`
reports the bucket actually used after retained-grain widening. A bucket that
is not a whole multiple of retained grain is rounded **up** to the next
multiple, so the effective bucket is never finer than the request. On
`rollup_1h`, wait-filtered reads have only hour arrays; partial bounds snap
outward to complete hours and are disclosed by `period_start` /
`period_end`. Their average/backend seconds are exact for that disclosed
effective window, while
peak/p99 requested below one hour are NULL. Unfiltered/database-only reads use
per-`(ts, datid)` `minute_counts` when valid. Legacy/incomplete detail reports
`rollup_1h_flat` and follows the honest hour-grain behavior.

Every explicit `query_id` filter forces raw samples because compacted
`query_counts` cannot prove an exact count or zero. A query-only filter raises
only when ordinary planning selects a rollup that has retained coverage in the
requested pre-raw slice. If a young/post-reset installation has only raw data,
or its first rollup covers only raw's first retained minute, the request reads
its available raw rows even when the requested left edge predates the first
sample. A wait+query tie keeps the raw-retention guard described in §2.4.

### 2.3 `ash.timeline(since, until, bucket interval default null, filters…)`

Time series. `bucket => null` auto-selects grain by span (≤ 6 h → 1 minute,
≤ 7 d → 1 hour, else 1 day) and is always safely bounded. Emits a row for
**every** effective bucket in the window. `data_points = 0` with NULL AAS
means there is no stored observation. It cannot distinguish sampled-idle from
uncovered time because both states store no row; issue #137 tracks the
coverage/cadence architecture needed to do that. When ranking buckets to find
a spike, use `order by peak_aas desc nulls last` — no-observation buckets carry
NULL `peak_aas`, which sorts first under a bare `desc` and would hide the spike. An **explicit**
`bucket` that would emit more than 100 000 buckets (e.g. `'1 minute'` over a
year) raises rather than materialize an unbounded result — pass `null` for
auto-grain or a coarser bucket.

An explicit bucket that is not a whole multiple of retained grain widens to
the next multiple (for example, 90 seconds over minute data becomes 2
minutes); it never rounds down to a finer bucket.

**Calendar-aligned buckets.** `bucket_start` is floored to `bucket` on
UTC/epoch boundaries — a 1-minute bucket starts on the minute, a 1-hour bucket
on the hour, a 1-day bucket on the UTC day — **not** anchored to `since`.
Consequences: the same absolute window returns the **same** `bucket_start`
labels on every call (reproducible plots, stable joins); the first
`bucket_start` may **precede** `since`; and edge buckets clipped by the window
average over their **in-window coverage only** (raw- and `rollup_1m`-backed
reads of one window therefore agree on the bucketed peak).

Returns:
`(bucket_start timestamptz, source text, data_points bigint,
avg_aas numeric, peak_aas numeric, p99_aas numeric)`

`peak_aas` and `p99_aas` stay per-minute on a `rollup_1h`-backed window only
when valid `minute_counts` preserves that detail. Wait-filtered reads and
legacy/incomplete `rollup_1h_flat` reads have hour grain. Their partial bounds
and sub-hour buckets widen outward to complete hours instead of falling
through to unavailable `rollup_1m`; both extrema are NULL when the requested
bucket is finer than that retained grain. `data_points` counts retained-grain
rows contributing to the effective bucket (for example, about 60 minute rows
in a covered one-hour bucket), not one-second samples.

Explicit `query_id` filters follow the exact-raw rule from §2.2.

### 2.4 `ash.top(dimension text, since, until, filters…, n int default 10, bucket, order_by text default 'avg')`

The single vertical drill. `dimension` ∈
`'wait_event_type' | 'wait_event' | 'query_id' | 'database'`.
Filters compose with the dimension, giving every v1.x drill as one grammar:

```sql
select * from ash.top('wait_event_type');                                   -- L1
select * from ash.top('wait_event', wait_event_type => 'IO');             -- L2
select * from ash.top('query_id');                                          -- top queries
select * from ash.top('wait_event', query_id => 123456789);               -- query → waits
select * from ash.top('query_id', wait_event => 'DataFileRead');          -- US-4 leaf
```

Returns:
`(key text, query_text text, source text,
period_start timestamptz, period_end timestamptz, effective_bucket interval,
avg_aas numeric, peak_aas numeric, p99_aas numeric,
backend_seconds numeric, pct numeric)`

- Every row carries exact avg/backend seconds and `pct`, plus effective bounds
  and bucket. `peak_aas` / `p99_aas` are NULL when retained grain exceeds the
  requested bucket.
- **`order_by` ∈ `'avg' | 'peak' | 'p99'` (default `'avg'`)** picks the
  ranking metric applied **before** the `n` cut. This is how you surface a
  spiky-but-low-average row: `order_by => 'peak'` ranks by the per-bucket
  spike, so a query that spiked for one minute outranks steady background rows
  that a mean would keep on top (the spike-first triage recipe). If the
  requested extreme is unavailable, ordering falls back to average/total
  rather than ranking on an undisclosed hourly surrogate. An unknown value
  raises `ash.top: unknown order_by <v>; use avg|peak|p99`.
- `query_text` is non-null only for `dimension = 'query_id'` with
  pg_stat_statements present **and** a caller that can read other roles'
  pgss text — i.e. holding `pg_read_all_stats` (e.g. via `pg_monitor`
  membership). A plain `grant_reader` role without it sees null even with
  pgss installed, because pgss restricts query text to the owning role.
  Degrades to null, never errors.
- For `dimension = 'query_id'`, unattributed load has a **NULL `key`** (not the
  literal string `'unknown'`). On raw reads it is activity whose `query_id`
  was not captured (client not reporting a queryid, truncated, or utility /
  idle-in-transaction work). On rollup reads, `query_counts` is deliberately
  compacted: low-volume query IDs may be omitted and hourly rows retain only a
  top set. The NULL row is therefore the exact non-negative residual between
  total wait counts and preserved named-query attribution. It combines
  uncaptured and compacted-away attribution so `backend_seconds` and the
  percentage denominator reconcile to total load. It enters ranking before
  the `n` cut, `compare()` pairs it across windows, and `summary()` renders it
  as `(other / unattributed)`.
- Every explicit `query_id` filter is answerable **only from raw samples**;
  compacted rollups cannot prove either its exact count or its absence. A
  `query_id` breakdown combined with `wait_event`/`wait_event_type` likewise
  needs the raw event↔query association. When coarser retained history would
  be lost, the function raises and the message splits by how the window sits
  against the boundary:
  - **Window entirely past raw retention** — exact attribution is
    unrecoverable and narrowing cannot help; the message points at an
    unfiltered aggregate read: *"…needs exact raw query attribution … is
    entirely outside raw retention … narrowing it will not help. Use the
    untied aggregate readers instead: remove query_id …"*
  - **Partial overlap** (window end still inside retention) — the message names
    the exact boundary to move to: *"…raw retention starts at `<ts>` but the
    requested window starts at `<ts>`. Narrow the window to start at or after
    `<ts>` … or remove query_id."*
  - **No coarser history** — a query-only filter on a young install reads
    available raw rows without raising merely because the requested left edge
    predates its first sample, including when the first rollup covers only the
    same retained minute as raw. The event↔query tie uses the landed
    logical/physical boundary split from #163/#189.
- On a `rollup_1h`-backed window, wait/query dimensions and any database
  breakdown carrying a wait filter have hour grain. Partial bounds snap
  outward, and minute-requested extrema are NULL. Plain
  `dimension = 'database'` is the exception: `minute_counts` is stored per
  `(ts, datid)`, so it retains minute precision. Legacy/incomplete database
  detail reports `rollup_1h_flat`. Explicit query filters never use this path;
  they force raw.

### 2.5 `ash.compare(since_1, until_1, since_2, until_2, dimension text default null, n int default 10, filters…, bucket)`

Before/after (US-7). With `dimension => null`: one overall row. With a
dimension: top rows by `abs(avg_delta)` (full outer across the two windows —
a wait/query present in only one window still appears).

Returns:
`(key text, query_text text, source_1 text, source_2 text,
period_start_1 timestamptz, period_end_1 timestamptz,
period_start_2 timestamptz, period_end_2 timestamptz,
effective_bucket_1 interval, effective_bucket_2 interval,
avg_aas_1 numeric, avg_aas_2 numeric, avg_delta numeric,
peak_aas_1 numeric, peak_aas_2 numeric,
p99_aas_1 numeric, p99_aas_2 numeric,
pct_1 numeric, pct_2 numeric)`

(With `dimension => null` the single row's `key` is `overall`.)

- **No-source-row honesty.** A window with no stored activity-bearing source row
  (for example, entirely past retention) reports **NULL** on its side and a
  **NULL `avg_delta`** — never a fake `0.00` baseline that would read as “no
  change” — plus a `NOTICE` naming the empty window and pointing at
  `ash.status()`. The same representation can also result from sampled idle
  time or a sampler outage. This is consistent across both modes: the overall
  row and every per-dimension row. Within a window with recorded activity, an
  absent key is represented as zero relative to that recorded activity (not
  proof of continuous sampling or true inactivity).
- **Grain visibility.** `source_1` / `source_2`, effective bounds, and
  `effective_bucket_1` / `_2` are constant per window. If the two retained
  read grains differ, both peak values and both p99 values are NULL as
  incomparable — even when an explicit coarse request makes the two effective
  bucket labels equal. Exact averages and `avg_delta` remain available.
  Different physical sources can still be comparable — for example valid
  `rollup_1h.minute_counts` and `rollup_1m` are both minute grain.
- **Query attribution.** An explicit `query_id` filter makes both sides raw
  and inherits the same coarser-history guard as `aas` / `top`. An unfiltered
  `dimension => 'query_id'` comparison may use rollups; each side includes its
  compacted-attribution NULL residual, and the full outer join pairs those
  NULL keys safely.
- **Validation from `compare`'s own frame.** An unknown `dimension` raises
  `ash.compare: unknown dimension <v>; use wait_event_type|wait_event|query_id|database (or null for one overall row)` —
  named `ash.compare`, not `ash.top`.

### 2.6 `ash.samples(since, until, n int default 100, filters…)`

Decoded raw sample rows, newest first. Role unchanged from v1.x `samples`,
re-parameterized to the 2.0 conventions.

### 2.7 `ash.report(...)` — see §4.

## 3. Wait-class taxonomy

pg_ash records active-with-no-wait-event samples with the literal
`wait_event_type = 'CPU*'` — a convention shared by other wait-event
samplers, so external consumers need no mapping layer.
**The asterisk is load-bearing and must never be "cleaned
up" to `CPU`:** such a sample is *either* genuine on-CPU work *or* an
uninstrumented code path in Postgres (a wait that Postgres does not report).
`CPU*` is the
user-facing spelling everywhere — function outputs, filters, chart legends,
catalog comments. Only the `report` JSON payload uses a fixed
lowercase key `cpu` (§4), and its docs carry the same caveat.

For `report` (and documented for all readers):

- **Classes:** `cpu` = `CPU*`, `io` = `IO`, `ipc` = `IPC`, `lock` = `Lock`,
  `lwlock` = `LWLock`, `buffer` = `Buffer` (native PostgreSQL 19 wait class;
  `0.00` / `[]` on PostgreSQL 14–18).
- **`total` combines those selected classes** (`cpu + io + ipc + lock + lwlock + buffer`).
  For an **average** this is unambiguous — the sum of per-class averages
  equals the average of the summed series — so `aas_avg.total` is that sum.
  For an **extreme** (`aas_worst1m` / `aas_p99` / `aas_p999`) the sum of each
  class's *independent* worst minute would describe a minute that never
  occurred; instead `total` is the extreme of the **summed per-minute series**
  (its own worst minute / percentile). This matches how `top_queryids_*.total`
  is computed and how downstream consumers derive a total-load series.
  `Activity`, `Client`, `Timeout`, `Extension`, `BufferPin`, and `IdleTx` are
  *excluded from `total`* by report scope, but remain queryable through
  `top('wait_event_type')`, which reports every recorded type.

## 4. `ash.report` — machine-readable load report (JSON)

```
ash.report(
  since  timestamptz default null,
  until  timestamptz default null,
  vcpus int         default null,   -- optional; normalization is the platform's job
  n   int         default 3       -- top-N events/queryids per window
) returns jsonb
```

With neither bound, `report` uses the last day. With only `until`, it uses the
preceding hour. Explicit `since > until` raises before the empty-window clamp.

Returns one self-contained `jsonb` load report for the window — designed so
an external monitoring or health-assessment platform can ingest pg_ash as a
data source with a single call and no further queries.

Shape produced:

```json
{
  "vcpus": 96,                          // only when vcpus given
  "cluster_name": "main",               // current_setting('cluster_name'), omitted if empty
  "aas_avg":     {"total": N, "cpu": N, "io": N, "ipc": N, "lock": N, "lwlock": N, "buffer": N},
  "aas_worst1m": {"total": N, "cpu": N, "io": N, "ipc": N, "lock": N, "lwlock": N, "buffer": N},
  "aas_p99":     {"total": N, "cpu": N, "io": N, "ipc": N, "lock": N, "lwlock": N, "buffer": N},
  "aas_p999":    {"total": N, "cpu": N, "io": N, "ipc": N, "lock": N, "lwlock": N, "buffer": N},
  "top_events_worst1m": {"io": ["DataFileRead(89.0)", "…"], "ipc": [], "lock": [], "lwlock": [], "buffer": []},
  "top_events_p99":     {"io": [], "ipc": [], "lock": [], "lwlock": [], "buffer": []},
  "top_events_p999":    {"io": [], "ipc": [], "lock": [], "lwlock": [], "buffer": []},
  "top_queryids_worst1m": {"total": ["123456789(12.3)", "…"], "io": [], "ipc": [], "lock": [], "lwlock": [], "buffer": []},
  "top_queryids_p99":     {"…": []},
  "top_queryids_p999":    {"…": []},
  "top_queryids_available": true,       // ALWAYS present — branch on this, not on key absence
  "coverage": {
    "from": "2026-07-04T00:00:00+00:00",
    "to":   "2026-07-05T00:00:00+00:00",
    "source": "rollup_1m",              // base metrics and top_events_* read rollup_1m; top_queryids_* read raw samples when retained
    "minutes_expected": 1440,
    "minutes_with_data": 1438,
    "raw_retention_start": "2026-07-04T18:11:00+00:00"
  }
}
```

The `top_queryids_*` objects are present only when they attributed at least one
key (consumers MUST treat them as optional), so a scraper reads
`top_queryids_available` — additive and **always present** — instead of probing
for key absence. `coverage` (also additive, always present) lets a consumer
reconcile the payload against `ash.aas()` / `ash.top()` for the same window and
detect incomplete activity-bearing rollups
(`minutes_with_data < minutes_expected`). `minutes_with_data` does not verify
sampler heartbeats: a shortfall can reflect idle time, sampler outage,
retention, or delayed rollup.
`raw_retention_start` is the reusable, minute-aligned raw loss/planning
boundary (the older of configured ring capacity and retained evidence), not
the physical query-attribution cutoff; use `top_queryids_available` and the
optional `top_queryids_*` keys for attribution.

**Boundary:** pg_ash is **only the data source**. Consumer-side scoring —
thresholds, health zoning, normalization against vCPU counts, display labels,
ingestion pipelines — is entirely the consumer's concern. pg_ash emits unscored
AAS numbers in the payload shape above and knows nothing about how they are
scored. This payload contract is frozen per 2.0 minor line: keys are only
ever added, never renamed or removed.

Semantics:

- **1-minute resolution.** All per-class series are per-minute AAS,
  zero-filled across activity-bearing `rollup_1m` timestamps; hence the
  `…1m` key names. Minutes without source rows do not enter the series.
  At the recommended seconds-grade cadence, pg_ash can preserve peaks that
  coarse-scrape (for example, 5-minute) monitoring pipelines miss. This does
  not apply to pg_ash intervals greater than one minute, whose full tick weight
  can overstate one-minute extrema as described above.
- `aas_worst1m.<class>` = max per-minute AAS of that class;
  `aas_p99` / `aas_p999` = `percentile_cont(0.99 / 0.999)` over the
  zero-filled per-minute series. Per-class extremes are computed
  independently (each class's own worst minute).
- `top_events_*`: per class, top-`n` wait events **at that class's
  extreme minute(s)** — worst1m: the single worst minute; p99/p999: minutes
  at or above that percentile. Entries are pre-formatted strings
  `"<event>(<aas>)"`, AAS rounded to 1 decimal. **No `cpu` key** (`CPU*` has
  no per-event breakdown by definition) and **no `total` key**.
- `top_queryids_*`: same windows, entries `"<query_id>(<aas>)"` with
  `query_id` rendered as text (int64-safe). Keys: `total` + the five
  non-cpu classes (`io`, `ipc`, `lock`, `lwlock`, `buffer`). Requires the event↔query tie → **raw samples**, and
  attribution is now decided **per extreme minute**, not by the window start: a
  `top_queryids` key appears when raw samples still cover **that class's**
  worst / percentile minute(s), *even if the window start predates raw
  retention* (the default 1-day window typically starts right at the boundary
  while the worst minute is well inside it — dropping attribution wholesale used
  to throw away exactly the answer the report exists to give). Percentile sets
  attribute over their **raw-covered subset**. `top_queryids_available`
  (boolean, **always present**) says whether any attribution was possible —
  branch on it, not on key absence.
- `coverage` (always present): `{from, to, source, minutes_expected,
  minutes_with_data, raw_retention_start}`. `source` is always `rollup_1m`
  (base metrics and `top_events_*` read `rollup_1m` at 1-minute resolution;
  optional `top_queryids_*` read retained raw samples).
  `minutes_with_data` counts activity-bearing rollup timestamps, not successful
  sampler ticks.
  `raw_retention_start` is the minute-aligned planning/loss boundary; it can
  predate the oldest physical sample after a fresh install or sampler outage.
- Never raises for missing data: classes with no samples report `0`; if
  the whole window has no activity-bearing rollup row, returns `null`
  (consumers should skip ingestion for the period; the cause is not encoded).
- Callable by the `grant_reader` role; degrades without pg_stat_statements
  (query ids still come from samples; only `query_text` is pgss-dependent and
  is not part of this payload anyway).

`vcpus` is a pass-through convenience only (echoed into the payload);
pg_ash never uses it in computation.

## 5. Human render helpers

- `ash.chart(since, until, bucket default null, n int default 3, width int default 40, color boolean default false)` —
  the stacked per-bucket AAS chart (v1.x `timeline_chart`, rebuilt on the 2.0
  internals and time convention). Returns a composite/set, so **`select *` is
  required** — a bare `select ash.chart(...)` collapses every column into one
  composite `chart` column. The legend/series is the window-wide top-`n`
  wait events **UNION any event that is top-1 in at least one bucket**, plus
  `Other` — so a single-bucket spike culprit always appears in the legend even
  if it never makes the window-wide top-N. Buckets are calendar-aligned exactly
  like `ash.timeline()` (§2.3). When only hour arrays can answer a partial
  window, the chart snaps the bounds outward and the bucket up to hour grain,
  then emits a `NOTICE` with the effective source, bounds, and bucket instead
  of silently falling through to missing minute data.
- `ash.summary(since, until)` — key/value overview (v1.x `activity_summary`,
  AAS units, plus top waits/queries), the human companion to `periods`.
  `period_start` / `period_end` / `source` describe the headline `aas()` plan;
  `drill_period_start` / `drill_period_end` / `drill_source` /
  `drill_effective_bucket` separately describe the shared wait/query `top()`
  plan. On `rollup_1h`, the headline can retain an exact partial-hour window
  through `minute_counts` while the dimensional drills honestly widen to
  complete hours.

Both are presentation-only: they may format, color, truncate. No data
function does any of that.

## 6. Source selection & retention metadata

- **Aggregate readers** (`aas`, `timeline`, `periods`, and unfiltered `top` /
  `chart`) prefer `rollup_1m` for any window wider than ~1 hour that
  starts at or after the earliest `rollup_1m` row — even when that window is
  still within raw retention. Rollups are far cheaper for wide windows and
  just as accurate at minute grain, so triage never pays the cost of decoding
  raw samples. The separate end-watermark/completeness gap remains tracked by
  #122. `raw` is used for narrow (≤ ~1 h) windows, where it is both cheap and
  freshest, and for windows whose start rollups cannot reach.
- **Exact query drills** — every explicit `query_id` filter, any query
  breakdown that also filters `wait_event`/`wait_event_type`, and `samples`
  force `raw`. Rollups compact query attribution and do not preserve the
  event↔query association. When ordinary planning selects a rollup with
  coverage in the requested pre-raw slice, these calls raise (§1 rule 5)
  rather than return a false zero. A young query filter remains usable when
  the first rollup covers only raw's first retained minute. Unfiltered
  `top('query_id')` stays a fast rollup read and exposes unpreserved
  attribution in its NULL residual.
- Typed aggregate readers report `source`
  (`raw` | `rollup_1m` | `rollup_1h` | `rollup_1h_flat` | `none`);
  `compare` reports `source_1` / `source_2`, `report` uses JSON coverage,
  `summary` uses separate headline and drill key/value provenance,
  `samples` is raw-only, and `chart` discloses hour-grain widening by
  `NOTICE`. `rollup_1h_flat` is a
  conservative window-level marker for a minute-capable plan: at least one
  contributing legacy or incomplete hour lacks trustworthy minute detail.
  Scalar readers and `top` pick a single source/effective grain per result
  (never mixing grains under one undisclosed label). A typed aggregate window
  with no covered rows keeps its planned source and reports
  `buckets_with_data = 0`; `source = 'none'` means all aggregate source tables
  are globally empty, not merely that this particular window is uncovered.
- `ash.status()` gains rows for `raw_retention_start`,
  `rollup_1m_retention_start`, `rollup_1h_retention_start` so callers can
  plan windows before querying.

## 7. Cross-cutting requirements

Unchanged from [AAS_USER_STORIES.md §6](AAS_USER_STORIES.md) except:

- **Time addressing (revised):** the `f(interval)` + `f_at(start, end)` twin
  convention is **replaced** by the single `since`/`until` convention above.
  2.0 breaks compat; consistency-with-v1.x is no longer a constraint.
- **Named args dropped the `p_` prefix.** Every function parameter is now
  spelled bare: `p_from` → `since`, `p_to` → `until`, `p_limit`/`p_top` → `n`,
  `ash.start(p_interval => …)` → `ash.start(every => …)`, and the remaining
  filters lose their prefix too (`p_wait_event` → `wait_event`, `p_query_id`
  → `query_id`, …). Positional calls are unaffected; only callers passing
  named arguments need to update. This is a breaking change for v1.x named-arg
  callers.
- **Performance expectations:** This blueprint does not guarantee a portable
  2.0 latency budget. Measure rollup and raw-drill read latency on the target
  workload and data volume.

## 8. Removed in 2.0

All of these are dropped by the 1.5 → 2.0 upgrade script (and absent from the
fresh installer). Replacements:

| Removed (incl. `_at` twin where it existed) | Replacement |
|---|---|
| `top_waits`, `top_by_type` | `top('wait_event')`, `top('wait_event_type')` |
| `top_queries`, `top_queries_with_text` | `top('query_id')` |
| `query_waits(q)` | `top('wait_event', query_id => q)` |
| `event_queries(e)` | `top('query_id', wait_event => e)` |
| `wait_timeline` | `timeline(...)` (+ `top` on the spike window) |
| `timeline_chart` | `ash.chart` |
| `activity_summary` | `ash.summary` |
| `samples_by_database` | `top('database')` |
| `minute_waits`, `hourly_queries`, `daily_peak_backends` | `timeline` / `top` with auto source |
| `samples_at` | `samples(since, until)` |
| draft `aas_at`, `aas_timeline(_at)`, `aas_wait_types(_at)`, `aas_wait_events(_at)`, `aas_queryids(_at)`, `aas_periods(until, bucket)` | §2 equivalents |

`decode_sample*` (debug) and all admin/lifecycle functions remain.

## 9. Traceability

| Story (AAS_USER_STORIES.md) | 2.0 function(s) |
|---|---|
| US-1 Triage | `periods` |
| US-2 Locate | `timeline` |
| US-3 Drill (avg+peak+p99 per row) | `top` |
| US-4 Leaf (event → queries) | `aas(wait_event=>…)` + `top('query_id', wait_event=>…)` |
| US-5 Programmatic honesty | `source` column + retention rows in `status()` + exception rule |
| US-6 Capacity | `timeline` (auto `rollup_1h`, per-bucket peak/p99) |
| US-7 Before/after | `compare` |
| US-8 Machine load-report ingest | `report` |
