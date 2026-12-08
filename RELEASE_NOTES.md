# pg_ash 2.0 release notes

`pg_ash 2.0` is generally available alongside the plain-SQL standalone
installer (`sql/ash-install-standalone.sql`). Fresh `psql` installs use
`\i sql/ash-install.sql`; apps installing through a database driver without
`psql` execute `sql/ash-install-standalone.sql` in autocommit mode. Upgrades
from 1.5 or any earlier 2.0 prerelease (`2.0-alpha1` through `2.0-rc5`) use
`\i sql/migrations/ash-1.5-to-2.0.sql` after applying any missing 1.x
migrations. The same migration is safe to reapply to `2.0`. Root-level
`sql/ash-X.Y-to-A.B.sql` wrappers remain for compatibility.

The 2.0 line introduces a breaking reader API and removes parameter-name
prefixes. It also adds cadence safeguards, optional unlogged raw partitions,
primary-only replica guards, `CALL`-able maintenance procedures, full PostgreSQL
14–19 GA support, a plain-SQL driver installer, and explicit
lifecycle ownership behavior as described below. The 1.x reader surface has been
replaced by the AAS-oriented 2.0 API:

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

## Changes since 2.0 rc 5

- **Atomic fail-fast legacy migrations (`1.0`–`1.3`).** Wrapped
  `sql/migrations/ash-1.0-to-1.1.sql`, `ash-1.1-to-1.2.sql`, and
  `ash-1.2-to-1.3.sql` with `ON_ERROR_ROLLBACK off`, `ON_ERROR_STOP on`, and
  `BEGIN; ... COMMIT;` (and added `ON_ERROR_ROLLBACK off` / `ON_ERROR_STOP on`
  to `ash-1.3-to-1.4.sql`), with regression coverage in
  `devel/tests/legacy_migration_atomicity.sh`. (Fixes [#124](https://github.com/NikolayS/pg_ash/issues/124))
- **Bespoke README visuals and adoption list.** Added `assets/aas_concept.svg`
  and `assets/architecture.svg`, replaced monochrome terminal stills with
  copyable Markdown tables and `jq`-formatted JSON, and added a `Who uses pg_ash`
  section. ([PR #332](https://github.com/NikolayS/pg_ash/pull/332))

## Changes since 2.0 rc 4

### Stable `CPU*`-first `ash.chart()` series ordering

- **`CPU*` pinned first and deterministic wait ordering.** `ash.chart()` now
  pins `CPU*` to series position 1 (left-anchored baseline) whenever `CPU*` is
  in the selected legend (`wtop ∪ btop`), orders remaining wait events by window
  total descending with locale-independent tie-breaking (`ev collate "C"` across
  `wtop`, `btop`, and `series`), and keeps `Other` last. This prevents bursty
  wait events from shifting the `CPU*` baseline mid-chart and keeps related wait
  classes adjacent across buckets. Added regression tests covering `CPU*`-first
  ordering, no-`CPU*` windows, `collate "C"` tie-breaking, and tiny `CPU*`
  outside `wtop ∪ btop`, and refreshed the chart still and both Retina demo
  reels. ([PR #330](https://github.com/NikolayS/pg_ash/pull/330))

### Tighter landing-page `README.md` with ASH/AAS concepts

- **Concept-first README (~60% shorter).** Trimmed `README.md` from 666 to 263
  lines and added `## What are ASH and AAS?` directly under the hero demo to
  introduce ASH, AAS (with vCPU intuition distinguishing OS CPU run-queue
  saturation under `CPU*` from wait contention), `CPU*` / `IdleTx` wait labels,
  and three-tier retention. Consolidated the duplicate incident walkthrough,
  aligned the read-only agent prompt with `pg_read_all_stats` visibility and
  the no-heartbeat contract, and preserved all legacy HTML anchors.
  ([PR #329](https://github.com/NikolayS/pg_ash/pull/329))

## Changes since 2.0 rc 3 (included in 2.0 rc 4)

### Plain-SQL standalone installer for database drivers

- **Published `sql/ash-install-standalone.sql` (zero `psql` meta-commands).**
  Applications embedding `pg_ash` through ActiveRecord, `psycopg`, `pgx`, or
  JDBC can send `sql/ash-install-standalone.sql` directly as plain SQL without
  stripping `\set`, `\gset`, `\if`, `\else`, `\endif`, or `\unset` lines. The
  deterministic generator (`devel/scripts/build_standalone_installer.py`)
  verifies zero stray backslash meta-commands or `psql` variable interpolations
  and produces catalog-identical objects to `sql/ash-install.sql` across
  PostgreSQL 14–19 (verified via raw `libpq` `PQexec` and `PQexecParams`).
- **Open-write-transaction guard (`SQLSTATE 25001`).** Before `BEGIN`, the
  standalone installer checks `pg_current_xact_id_if_assigned() is not null` and
  raises `SQLSTATE 25001` if a caller transaction with prior writes is already
  open, while avoiding Extended Query Protocol false positives in autocommit
  mode. See `docs/REFERENCE.md#installing-through-a-database-driver-no-psql`.
  (issue #323; [PR #325](https://github.com/NikolayS/pg_ash/pull/325))

### QA gate fixes (issue #326)

- **Non-superuser `ash.start()` when `pg_cron` is preloaded cluster-wide.**
  `ash.start()` now wraps `current_setting('cron.database_name', true)` in an
  `EXCEPTION WHEN insufficient_privilege` handler so a non-superuser schema
  owner holding only `pg_read_all_stats` (without `pg_read_all_settings`) no
  longer crashes when `pg_cron` is preloaded in `shared_preload_libraries` for
  another database.
- **Coalesced `ash.rollup_minute()` gap warnings.** Multi-minute gaps now emit a
  single summarized `WARNING` per call instead of one warning per missing minute
  (single-minute gaps keep the exact existing warning wording).
- **Clean stock re-apply warnings.** Installer re-apply now emits the
  reader-bundle restoration `WARNING` only for preserved reader roles whose
  table `SELECT` or schema `USAGE` privileges were actually narrowed, keeping
  stock `pg_monitor` re-applies quiet while preserving narrowed-role disclosure.
- **Complete public function catalog docs & accurate WAL hint.** Added
  `COMMENT ON FUNCTION` (`obj_description`) for `ash.epoch()`,
  `ash.current_slot()`, `ash.ts_from_timestamptz(timestamptz)`, and
  `ash.ts_to_timestamptz(int4)` (all 35 public routines now self-document), and
  updated `ash.start()`'s `cron.log_run` notice to report `~95 MiB/day of WAL at 1s`
  matching PostgreSQL 18 benchmarks. ([PR #327](https://github.com/NikolayS/pg_ash/pull/327))

### Documentation and Retina demo reels

- **Rebuilt single-page 2.0 manual `README.md` and dual Retina demo reels.**
  `README.md` now presents the complete 2.0 quickstart, function reference,
  step-by-step incident walkthrough, LLM agent investigation example, and
  measured PG 18 overhead/WAL figures. Both `assets/ash_demo.gif` (`1510x811`)
  and `assets/ash_overview.gif` (`1510x976`) now render at Retina 2x with full
  4.6–6.7s reading holds, externalized `demos/scenes/overview.tsv`, and a
  fail-closed anti-clipping gate. ([PR #324](https://github.com/NikolayS/pg_ash/pull/324))

## Changes since 2.0 rc 2 (included in 2.0 rc 3)

All SQL fixes below landed in [PR #319](https://github.com/NikolayS/pg_ash/pull/319).

### Sampler snapshot consistency and batched query-text lookups

- **Single fresh `pg_stat_activity` snapshot in `ash.take_sample()`.** After
  acquiring the sampler advisory lock, the sampler calls
  `pg_stat_clear_snapshot()` and reads `pg_stat_activity` once into PL/pgSQL
  arrays. The sample row, `wait_event_map` registration, `query_map`
  registration, and optional debug logging all read that same snapshot,
  preventing cross-read mismatches and stale outer snapshots. (issue #317)
- **Batched `pg_stat_statements` lookups in readers.** `ash.top()`,
  `ash._samples()`, and `ash.compare()` use the template returned by
  `ash._pgss_query_text_sql()` to run one batched `pg_stat_statements` query
  over all distinct `(datid, query_id)` keys instead of querying per row.
  Database-scoped attribution, restricted-role visibility, and NULL fallback
  on cross-database ambiguity stay unchanged. (issue #318)

### Reader, rollup, decoder, and portability fixes

- **Removed redundant scans across readers, status, and decoder.**
  `ash._grain_counts()`, `ash._grain_by()`, `ash.report()`, `ash.chart()`,
  `ash.summary()`, `ash.aas()`, `ash.status()`, `ash.decode_sample()`,
  `ash.top()`, and `ash.compare()` eliminate duplicate scans and repeated
  `pg_stat_statements`, ring-slot, or `ash._raw_ring_readable()` probes.
  Standby readers also skip unnecessary raw-ring work when `sample_unlogged`
  is enabled.
- **UTC alignment in rollups and periods.** `ash.rollup_minute()`,
  `ash.rollup_hour()`, and `ash.periods()` now use PostgreSQL's 3-argument UTC
  truncation (`date_trunc('minute', ..., 'UTC')` and
  `date_trunc('hour', ..., 'UTC')`). Non-UTC and fractional-hour session time
  zones no longer shift rollup or horizon boundaries.
- **Boundary and encoding hardening.** `ash._bar()` is now safe on `SQL_ASCII`
  databases, `ash.rollup_minute()` guards against `INT4_MIN` overflow, and
  `rollup_1h` minute-array indexing guards against `int4` horizon overflows.
  `ash.decode_sample()` preserves the position-specific warning on NULL packed
  array elements (issue #143).
- **Least-privilege partial grant restore.** Upgrading or re-applying the
  installer now restores `EXECUTE` on `ash._pgss_query_text_sql()` for roles
  holding partial manual grants that include `ash.compare()`.
- **Pinned demo renderer dependencies.** `.github/workflows/demo.yml` now pins
  `fonttools==4.68.0` and `brotli==1.2.1` so CI SVG rendering stays
  reproducible across runner updates.

## PostgreSQL 19 GA support (included in 2.0 rc 2)

- **Full PostgreSQL 14–19 GA test matrix.** CI and the local Docker release
  gate now run against official PostgreSQL 14, 15, 16, 17, 18, and 19 GA images
  with official `postgresql-19-cron` (`1.6.8`) and `pg_stat_statements`.
  `cron=on` jobs now require real `pg_cron` scheduling on every supported major.
  ([PR #315](https://github.com/NikolayS/pg_ash/pull/315))
- **Native PostgreSQL 19 `Buffer` wait class in `ash.report()` and charts.**
  `ash.report()` adds a `buffer` key to `aas_*`, `top_events_*`, and
  `top_queryids_*`. Native `Buffer` waits (`BufferShared`,
  `BufferShareExclusive`, `BufferExclusive`, `BufferCleanup`) now count toward
  `total` metrics and query attribution. Existing `lwlock` keys stay unchanged.
  On PostgreSQL 14–18, `buffer` is `0.00` or `[]`, and legacy `BufferPin` stays
  excluded from `total`. `ash._wait_color()` renders `Buffer:*` in teal,
  matching `BufferPin:*`. Consumers must accept additive keys per the 2.0
  report contract.
- **Upgrade compatibility with `pg_attver` metadata.**
  `sql/migrations/ash-1.5-to-2.0.sql` now allows PostgreSQL's server-owned
  `pg_attver=[0-9]+` column metadata (PostgreSQL 19 and patched 14–18). Custom
  column storage options such as `n_distinct` still fail atomically.

## Changes since 2.0 rc 1 (included in 2.0 rc 2)

### Correctness, security, and lifecycle fixes

- **Split schema/object owner lifecycle and rotation privileges.** When another
  role installs `pg_ash` into an owner's `ash` schema, the installer grants
  that schema owner the exact DML, sequence, and routine privileges required
  for `SECURITY INVOKER` lifecycle calls. It does not grant `TRIGGER`,
  `REFERENCES`, or reader/PUBLIC access. `ash.rotate()` keeps caller privileges
  for truncation and triggers while restarting validated dictionary identity
  sequences transactionally for both caller-owned and installer-owned tables.
  Re-apply keeps schema-owner admin access and removes legacy admin-helper
  grants from ordinary readers. (issues #308, #314;
  [PR #312](https://github.com/NikolayS/pg_ash/pull/312))
- **Dimensional `ash.compare()` bucket validation.** `ash.compare()` now
  validates aligned bucket spans for minute and hourly dimensional grains
  before `int4` conversion. Oversized spans raise clear validation errors
  instead of bare `integer out of range` failures. (issue #307;
  [PR #310](https://github.com/NikolayS/pg_ash/pull/310))
- **Oversized reader buckets and `NULL` dimension rejection.** Reader functions
  raise clear validation errors for oversized bucket intervals, including
  overflow during grain alignment. `ash.top(NULL)` now rejects the invalid
  dimension explicitly. (issues #177, #293)
- **Preserved reader OIDs and dependent views/functions on upgrade.**
  Upgrading or re-applying `2.0-rc2` preserves unchanged reader routine OIDs
  and their dependent views and SQL functions. Incompatible return-type changes
  still fail atomically via `DROP RESTRICT`. Re-apply also removes historical
  legacy admin-helper grants cleanly. (issue #290)
- **Database-scoped query text attribution.** Query text lookups now match
  source `datid` and handle missing `pg_stat_statements` rows or restricted
  privileges accurately. Ambiguous cross-database attribution returns `NULL`.
  (issue #279)
- **Effective-window coverage in `ash.compare()`.** Comparison deltas now use
  effective windows and per-side coverage. Uncovered windows return `NULL`
  deltas with a notice instead of misleading changes. (issue #278)
- **Sampler timestamps taken after acquiring the lock.** `ash.take_sample()`
  reads the wall clock after acquiring the sampler advisory lock instead of
  using transaction start time. (issue #276)
- **Pending hourly rollup input preserved during cleanup.**
  `ash.rollup_cleanup()` retains `rollup_1m` rows that pending `rollup_hour()`
  aggregation still requires. (issue #275)
- **Reader performance and invariant hoisting.** Readers hoist invariant global
  helper lookups, reuse the trusted `pg_stat_statements` schema once per call,
  and share one `pg_stat_statements` text template. Filtered raw readers and
  `ash._hr_top_queryids()` now select active slots once per call instead of
  once per scanned row. (issue #269;
  [PR #305](https://github.com/NikolayS/pg_ash/pull/305))
- **Restricted `pg_cron` RLS visibility hints.** `ash.status()` now explains
  hidden `cron.job` rows under row-level security for non-superuser owners and
  monitoring roles. (issue #299)

### Documentation, demos, and release tooling

- **Incident-first README and verified blind-agent examples.** README now leads
  with an incident investigation walkthrough backed by executable SQL scripts,
  the reference guide, a before/after lock lab, and a reproducible blind-agent
  evaluation harness. (issues #283, #285)
- **Reliable demo captures and asset freshness verification.** Demo tuning
  reduces background storm writers so both lock waits stay in the top-5 chart.
  The harness also suppresses psql startup banners and aligns stacked bars. A
  SHA-256 asset freshness manifest (`demos/fixtures/assets.json`) with clear
  invalid-manifest diagnostics and 3-seed live CI checks guard against drift.
  (issues #291, #302; [PR #313](https://github.com/NikolayS/pg_ash/pull/313))
- **Release-gate and discovery hardening.** `devel/scripts/release_gate.sh` now
  isolates child `stdin` and verifies that every selected CI step actually
  executed (issue #309; [PR #311](https://github.com/NikolayS/pg_ash/pull/311)).
  `devel/scripts/ash_sql_chain.py` accepts a byte-identical final-release
  baseline overlay while requiring a connected migration for any changed
  development SQL (issue #289). Historical upgrade tests now rehearse actual
  `v2.0-alpha*` installers (issue #296).

## 2.0 highlights

- **AAS-first readers.** `periods`, `aas`, `timeline`, `top`, `compare`,
  `samples`, `report`, `chart`, and `summary` share named filters where
  supported. Each reader discloses data provenance: `source` on `periods`,
  `aas`, `timeline`, and `top`; `source_1` and `source_2` on `compare`;
  `coverage.source` in `report`; headline and drill metrics in `summary`; a
  widening `NOTICE` on `chart`; and raw-only rows in `samples`.
- **Rollup and retention honesty.** Hour-grain `rollup_1h` reads widen partial
  windows outward to complete UTC hours, disclose effective bounds, and return
  `NULL` for sub-hour extrema. Minute-capable `rollup_1h` plans report
  `rollup_1h_flat` when legacy or incomplete `minute_counts` force hour grain.
  Compacted rollup query breakdowns include a `NULL` residual instead of
  claiming an exact total. `raw_retention_start` ignores the excluded ring
  slot, and config checks enforce `rollup_1m_retention_days` against retained
  raw partitions.
- **Machine-readable report.** `ash.report()` returns a stable JSONB payload for
  incident automation, dashboards, and AI/database copilots. The 2.0 minor line
  may add keys (such as `buffer` for PostgreSQL 19), but existing keys are not
  renamed or removed.
- **Upgrade convergence.** The 1.5-to-2.0 wrapper replays the 2.0 release-candidate
  installer, removes stale 1.x and earlier draft reader functions, preserves
  unchanged reader identities and their dependent objects, and restores eligible
  explicit reader-function grants. Roles that held the full reader-function
  bundle receive the full current reader bundle; the installer warns that this
  can re-grant operator-narrowed table privileges.
- **Default monitoring access.** Fresh installs and upgrades grant the reader
  bundle to `pg_monitor` on a best-effort basis; opt out with
  `select ash.revoke_reader('pg_monitor');`. Repeat this opt-out after each
  upgrade or installer re-apply.
- **PostgreSQL 14–19 GA support.** Tested across official PostgreSQL 14, 15,
  16, 17, 18, and 19 GA images with `pg_cron` and `pg_stat_statements`, plus
  degraded modes without either or both extensions.
- **Docs refreshed.** README and reference examples use the 2.0 named-argument API.

## Changes since 2.0 beta 1 (included in 2.0 rc 1)

- **Filtered raw readers avoid repeated slot selection.** Each helper selects retained slots once per call, rather than once per scanned row. (#269)
  [Dedicated-fixture measurements](https://github.com/NikolayS/pg_ash/pull/267#issuecomment-6282719259) show 23x faster custom plans and 12x faster generic plans.
  These results do not establish general production throughput.

- **Aggregate boundaries use UTC minute floors.** Readers floor fractional endpoints before timestamp conversion.
  Reports use the same UTC boundaries for retained raw-query attribution, including second-resolution session offsets. (#267)

- A schema owner with `pg_monitor` can start libpq-backed pg_cron jobs without
  write access to `cron.job`. Without that permission, the administrator manages
  connection defaults. Reactivation through `alter_job` preserves sampler and
  rotation connection settings. Without `alter_job`, the fallback recreates
  inactive sampler and rotation jobs with the same permitted socket adjustment
  as new jobs.
  Minute scheduling supports pg_cron versions with named jobs but no optional
  `alter_job` API. (#260)

- Lifecycle operations now require the exact `ash` schema owner, including
  when invoked by another superuser; use `SET ROLE` to the owner. Failed
  start/stop/rebuild/uninstall calls roll back jobs, config and DDL together.
  `stop()` returns real job IDs only for actual removals. A successful rebuild
  leaves sampling disabled. (#203)
- Explicit start reactivates local jobs while preserving custom commands and
  migrating recognized commands to `CALL`. Non-superuser owners can repeat
  start without `cron.alter_job` privileges; an inactive job may receive a new
  ID when recreated. Cross-database managed-name collisions and visible
  foreign-owner same-database jobs fail before changes. (#250)

- **Partial aggregate sources disclose omitted raw observations.** When the
  best available minute rollup is stale and lacks newer completed raw grains
  in the requested window, aggregate readers emit a `01000` NOTICE prefixed
  `pg_ash partial source:` with catch-up/narrow-window guidance. Returned
  values and source labels are unchanged and describe selected rollup rows;
  clients must surface/preserve the advisory diagnostic. This does not add
  source composition or machine-readable completeness metadata; #122 stays open.

- **Cadence changes can no longer reweight retained history.** New sampling
  intervals must be 1–60 whole seconds; `ash.start()` without an interval
  resumes the configured cadence. Explicit interval changes and direct config
  updates are refused while raw or either rollup tier retains history, with
  no automatic deletion. Commit a successful change promptly: its locks block
  history writers until transaction end. Unsupported legacy cadence/config/data survive
  upgrade, but sampling skips and AAS weighting raises until the operator
  explicitly archives/resets history and selects a supported cadence. This
  contains issue #137; it does not infer or repair older mixed-cadence data.

- **Raw sample WAL can be reduced with an opt-in unlogged ring.**
  `ash.set_sample_persistence('unlogged')` converts only raw `sample_N`
  partitions and is preserved by rotation, partition rebuilds, and installer
  re-apply; the default remains logged and rollups always stay logged. A crash
  or immediate shutdown truncates unlogged raw history, promoted replicas
  start with an empty raw ring, and standbys cannot read it. (issue #224)
- **Primary-only operation is explicit on physical standbys.** Scheduled
  sampling, rotation, and rollup routines now emit an actionable notice and
  return a neutral value without writing when the server is in recovery.
  Administrative entrypoints and the installer fail with SQLSTATE `25006`,
  reader functions remain available, and `ash.status()` reports the node's
  recovery state while explaining replicated `sampling_enabled`. (issue #222)
- **Maintenance routines now have a `CALL` surface.** Admins and schedulers
  can invoke `run_take_sample`, `run_rotate`, `run_rollup_minute`,
  `run_rollup_hour`, and `run_rollup_cleanup` as procedures. This prevents
  statement-kind routers from treating a side-effecting `SELECT` as a read
  and sending it to a read-only replica. pg_cron jobs use the procedure forms;
  installer re-apply migrates the known legacy commands — including the
  uppercase `SELECT` forms scheduled by 1.0 and 1.1 — while preserving custom
  commands, cadence, job IDs, and active state. `ash.start()` honours the same
  contract: it re-syncs only command text pg_ash itself scheduled, and leaves
  a customised command alone with a notice naming the recommended form. The procedures are admin-only
  and excluded from `ash.grant_reader()`. (issue #221)

### Fixes

- **Reader windows and diagnostics are now explicit.** Reader functions reject
  inverted windows and anchor an `until`-only call to the preceding hour.
  Installer re-apply, report coverage, and pg_cron availability messages now
  describe their actual behavior. (issues #165, #170, #171, #172, #173, #174)
- **Malformed decoder input is rejected consistently.** `ash.decode_sample()`
  now returns zero rows with a position-specific warning when a packed sample
  array contains a NULL wait marker, count, or query-map id, matching the
  storage validator instead of emitting a fabricated row or raising an
  internal PL/pgSQL error. (issue #143)
- **Installer failures now roll back partial schemas.** The fresh installer
  enables `ON_ERROR_STOP` and owns a transaction; the 1.3-to-1.4,
  1.4-to-1.5, and 1.5-to-2.0 paths inherit that behavior when they delegate to
  it. The three earlier legacy migration legs remain unchanged. Invoking the
  installer with `\i` inside an existing transaction commits the caller's outer
  work when the installer reaches its final `COMMIT`. (issue #124)
- **Reader upgrades remove a legacy admin-helper grant.** Reapplying or
  upgrading intentionally revokes reader-role `EXECUTE` on
  `ash._admin_funcs()` (including delegated grants), because it is an
  administrative implementation detail used by `grant_reader()` and
  `revoke_reader()`. Other reader-function grants remain preserved, and
  complete reader bundles still gain newly introduced reader helpers.
  (issue #166; [PR #181](https://github.com/NikolayS/pg_ash/pull/181))
- **Rollup return values now count time grains.** `ash.rollup_minute()` and
  `ash.rollup_hour()` return processed minutes and hours rather than
  per-database rows upserted, so activity from multiple databases no longer
  inflates scheduler-visible results. (issue #191)
- **Wide aggregate readers now reject stale rollup coverage without losing the
  fast path.** When raw is the canonical source for a wide window, readers fall
  back to it if `rollup_1m` has not reached the requested end, clamped at the
  latest complete-minute boundary; a dashboard `until` rounded up to the next
  minute no longer makes a healthy rollup fall back to raw. Completeness when a
  window starts before physical raw coverage remains tracked by issue #122.
  ([PR #199](https://github.com/NikolayS/pg_ash/pull/199))
- **Report windows now floor subsecond endpoints before epoch conversion.**
  `ash.report()` no longer shifts a request made in the final half-second of a
  minute into the next minute, so its coverage bounds and data-bearing minute
  count remain aligned with the documented minute floor.
  ([PR #192](https://github.com/NikolayS/pg_ash/pull/192))

## Retired tooling

- **The unmaintained pre-2.0 benchmark suite has been removed.** Several
  entrypoints referenced the nonexistent `sql/ash--1.0.sql` path, queried
  obsolete storage objects and readers absent from 2.0, and could report
  completion after SQL errors. No maintained 2.0 performance harness replaces
  it yet; validate capacity and WAL on the target workload. (issue #139)

## Known limitations

- **Historical cadence and idle coverage are not persisted.** The cadence
  guard prevents future changes from reweighting retained history, but cannot
  repair mixed-cadence data from older installations or verify external
  scheduler timing. Coarse subminute cadence can still overstate minute extrema
  through bucket placement (for example, two 59-second observations in one
  minute); this containment does not replace persisted weighted time. Successful idle sampler ticks write no row;
  `data_points`, `buckets_with_data`, and report `minutes_with_data` describe
  stored activity, not successful sampler heartbeats. Idle periods and
  scheduler outages remain indistinguishable; monitor scheduler health
  independently. (issues #137 and #175)

Known security limitation: advisory-lock squat DoS remains possible for roles
that can intentionally hold pg_ash advisory locks. See
[SECURITY.md](SECURITY.md#advisory-lock-squat-dos).

---

> **Historical release notes (1.x line).** Sections below describe tagged 1.x
> releases at their publication time. The 1.x reader functions and paths they
> name were replaced in 2.0; check out the corresponding `v1.x` tag if you need
> a historical README or installer.

# pg_ash 1.5 release notes

This is a bug-fix release: no new user-facing feature set, just correctness,
safety, and release-process hardening. Upgrade from 1.4:
`\i sql/ash-1.4-to-1.5.sql`. Fresh install or upgrade from any version:
`\i sql/ash-install.sql`.

Thanks to @r314tive for the sustained bug-reporting work behind this release:
issues #81, #83, and #87-#91, plus the original PRs behind the rollup/rotation
and raw-retention fixes ([PR #86](https://github.com/NikolayS/pg_ash/pull/86),
[PR #85](https://github.com/NikolayS/pg_ash/pull/85)).

## Fixes

- **`wait_event_map` cap enforcement fixed.** `_register_wait()` now checks the exact 32,000th dictionary row instead of trusting stale `pg_class.reltuples`, so the hard cap fires immediately after `TRUNCATE` / restore and increments `register_wait_cap_hits` as documented. (issue #90; [PR #92](https://github.com/NikolayS/pg_ash/pull/92))
- **Raw samples are protected during rollup/rotation races.** `rollup_minute()` no longer advances its watermark while a sampler is in flight, and `rotate()` refuses to truncate an endangered raw partition unless pre-truncation rollup succeeds and covers the raw groups in that slot. (issue #81; [PR #86](https://github.com/NikolayS/pg_ash/pull/86))
- **Raw readers honor rebuilt partition retention.** `_active_slots_for()` and `_active_slots_for_at()` now enumerate every retained raw slot after `rebuild_partitions(N, 'yes')` instead of only current plus previous slot. (issue #83; [PR #85](https://github.com/NikolayS/pg_ash/pull/85))
- **pg_stat_statements readers ignore spoofed relations and avoid duplicate top-query rows.** pgss-aware readers now require the real `pg_stat_statements` extension before reading query text/metrics, and `top_queries*` aggregates pgss rows by `queryid` so one ASH query cannot fan out into multiple rows. (issue #87; [PR #97](https://github.com/NikolayS/pg_ash/pull/97))
- **`daily_peak_backends.avg_backends` now reports average active backends.** The value is derived from hourly backend-seconds divided by sample count instead of averaging hourly peak values. (issue #88; [PR #98](https://github.com/NikolayS/pg_ash/pull/98))
- **Reader and input-validation edge cases fixed.** `top_waits()` now treats `p_limit` as a hard output row limit including `Other`, zero timeline buckets raise explicit validation errors, `ash.start(NULL)` returns a clear error row, and `ash.grant_reader()` no longer grants EXECUTE on internal mutating helper `_register_wait()` (issue #91; [PR #99](https://github.com/NikolayS/pg_ash/pull/99)). `ash.start()` also rejects fractional-second and oversized intervals without rounding or integer-overflow errors (issue #141; [PR #142](https://github.com/NikolayS/pg_ash/pull/142)).
- **Malformed raw sample payloads are rejected.** `ash.sample.data` now uses a packed-array validator CHECK constraint, preventing rows whose declared wait count exceeds the available query-id payload from making raw readers report impossible totals. (issue #89; [PR #100](https://github.com/NikolayS/pg_ash/pull/100))

## Release process

- **Development SQL is staged outside released SQL.** Between releases, new SQL
  lives under `devel/sql/`; release stamping promotes it into `sql/` only when
  cutting the next tag. ([PR #94](https://github.com/NikolayS/pg_ash/pull/94))
- **CI discovers SQL chains from files.** The test workflow uses
  `devel/scripts/ash_sql_chain.py` instead of hardcoded version paths, so future
  version bumps require adding/moving files, not rewriting CI. ([PR #94](https://github.com/NikolayS/pg_ash/pull/94))

---

# pg_ash 1.4 release notes

38 commits since v1.3. Upgrade from 1.3: `\i sql/ash-1.3-to-1.4.sql`. Fresh install or upgrade from any version: `\i sql/ash-install.sql`. The upgrade script is idempotent and safe to re-run.

Reference style: bare issue refs are written as `issue #N`; implementation PR refs are written as `PR #N` and linked where a separate PR exists. Consolidation happened in [PR #76](https://github.com/NikolayS/pg_ash/pull/76).

## Breaking changes

### `rebuild_partitions()` now requires a `'yes'` confirmation token

`ash.rebuild_partitions(N)` drops every raw sample partition and is irreversible. To prevent accidental data loss, the function takes a second argument and refuses to proceed unless it equals `'yes'`. Wording mirrors `ash.uninstall('yes')`.

```sql
-- before: silently destructive
select ash.rebuild_partitions(9);

-- now: explicit confirmation required
select ash.rebuild_partitions(9, 'yes');
```

Calling `ash.rebuild_partitions(N)` without the `'yes'` token raises an error and changes nothing — `sampling_enabled`, pg_cron jobs, and partition tables are all left untouched. The argument-validation runs before any destructive action. (issue #53; [PR #59](https://github.com/NikolayS/pg_ash/pull/59))

## What's new

### Long-term storage: rollup tables

Two new tables — `ash.rollup_1m` (per-minute) and `ash.rollup_1h` (per-hour) — aggregate raw samples into compact summaries that survive raw-partition rotation. Watermark-based functions populate them:

- `ash.rollup_minute()` — incrementally rolls up new raw samples into `rollup_1m`
- `ash.rollup_hour()` — rolls minutes into hours, using a custom `_int4_array_cat_agg` / `_int8_array_cat_agg` to handle minutes with different-length wait/query arrays
- `ash.rollup_cleanup()` — enforces `rollup_1m_retention_days` (default 30) and `rollup_1h_retention_days` (default 1825 = ~5 years)

New rollup readers expose the data: `ash.minute_waits`, `ash.minute_waits_at`, `ash.hourly_queries`, `ash.hourly_queries_at`, `ash.daily_peak_backends`, `ash.daily_peak_backends_at`.

`ash.start()` schedules `rollup_minute` (every minute), `rollup_hour` (every hour), and `rollup_cleanup` (daily at 3am) alongside the sampler when pg_cron is available.

### Configurable N partitions

`ash.config.num_partitions` is now configurable in `[3, 32]`. Default is 3 (unchanged). `ash.rebuild_partitions(N, 'yes')` rebuilds the raw `sample_*` and `query_map_*` partition tables; `take_sample()` and `rotate()` use dynamic SQL that walks `num_partitions` instead of the hardcoded 3.

### Privilege hardening (REVOKE from PUBLIC)

Every reader function gets a `SET search_path = pg_catalog, ash, public[, <pgss_schema>]` guard that resists shadow attacks via session search_path. Every `ash.*` function has `EXECUTE` revoked from `PUBLIC`; every reader table has `SELECT` revoked. Helpers `ash._pgss_schema()` and `ash._apply_pgss_search_path()` detect the schema where `pg_stat_statements` lives and fold it into the search_path of pgss-aware readers. Hardcoded utilities (`ash.epoch()`, `ash.ts_from_timestamptz()`, `ash.ts_to_timestamptz()`) are re-granted to `PUBLIC` since they don't access sample data. ([PR #45](https://github.com/NikolayS/pg_ash/pull/45))

#### Privilege provisioning helpers

`ash.grant_reader(role)` and `ash.revoke_reader(role)` provision a monitoring role (Grafana, Datadog, etc.) with the minimum privileges to call every public reader. Owner-only, idempotent, symmetric undo. (issue #52; [PR #60](https://github.com/NikolayS/pg_ash/pull/60))

```sql
create role grafana login;
select ash.grant_reader('grafana');
-- ...later
select ash.revoke_reader('grafana');
```

The admin function set is centralized in `ash._admin_funcs()` — a single source of truth for the REVOKE-from-PUBLIC hardening block and the grant/revoke helpers. (issue #67; [PR #71](https://github.com/NikolayS/pg_ash/pull/71))

> **Note:** `ash.rebuild_partitions(N, 'yes')` preserves complete reader bundles automatically across the recreated query-map view and partition tables, including the installer-default `pg_monitor` bundle.

### Decoded-sample convenience overloads

`ash.decode_sample(p_sample_ts int4)` and `ash.decode_sample_at(p_ts timestamptz)` decode every row at a given timestamp without requiring the caller to fetch the packed `data` array first. The original `decode_sample(integer[], smallint)` is unchanged. (issue #54; [PR #58](https://github.com/NikolayS/pg_ash/pull/58))

### NOTICE on out-of-window queries (relative AND absolute)

When the requested time range falls outside the retained window (older than `2 * rotation_period`, or in the future), readers emit a `NOTICE` and return empty:

- Relative-interval readers (`top_waits`, `top_queries`, etc.) — via `ash._active_slots_for(p_interval)`
- Absolute-time `_at` readers (`top_waits_at`, `samples_at`, etc.) — via the new `ash._active_slots_for_at(p_start, p_end)` helper, mirroring the relative-interval behavior. (issue #69; [PR #72](https://github.com/NikolayS/pg_ash/pull/72))

### New observability counters

Three new bigint columns on `ash.config`, all surfaced by `ash.status()`:

- `missed_samples` — bumped when `take_sample()` catches `query_canceled` (statement_timeout or pg_cancel_backend). The sampler emits a `WARNING` and returns `-1` so callers can observe the miss. (issues #27 and #28; [PR #41](https://github.com/NikolayS/pg_ash/pull/41))
- `insert_errors` — bumped when `take_sample()`'s inner `EXCEPTION WHEN OTHERS` swallows a non-cancel insert error instead of silently dropping data. (M-BUG-4)
- `register_wait_cap_hits` — bumped when `_register_wait` skips a new `(state, type, event)` because `wait_event_map` has hit its 32,000-row cap. The counter reveals silently dropped wait registrations. (M-BUG-6 / H-SEC-3)

`status()` also reports `epoch_seconds_remaining` and the year-2094 horizon when `sample_ts` (int4 epoch offset) overflows — sampling hard-fails with `integer out of range` past that point, NOT silently wraps. (issue #37)

### Misc

- `sampling_enabled` flag and `skipped_samples` counter on `ash.config`
- `ts_from_timestamptz()` / `ts_to_timestamptz()` epoch ↔ int4 helpers
- `start()` validates the interval shape before branching on pg_cron availability, re-syncs `cron.job.schedule` on re-invocation, and defends against malformed `pg_cron` extversion strings (H-BUG-1, H-BUG-2, M-BUG-8)
- Pre-truncation rollup in `rotate()` so the slot we're about to discard contributes to `rollup_1m` first
- Advisory lock protocol around `take_sample()` ↔ `rotate()` to prevent overlapping samples landing in a slot mid-rotation
- Documented the advisory-lock squat DoS limitation and mitigation in [SECURITY.md](SECURITY.md#advisory-lock-squat-dos)

## Fixes

- **No more `integer out of range` on absurd reader inputs.** Both the relative-interval readers (`top_waits('1000 years')`, etc.) and the absolute-timestamp `_at` readers (`top_waits_at('1000-01-01', …)`, etc.) now return empty rows cleanly via clamps in the readers and in `ts_from_timestamptz`. (issues #51 and #63; [PR #57](https://github.com/NikolayS/pg_ash/pull/57), [PR #65](https://github.com/NikolayS/pg_ash/pull/65))
- **`sample_data_check` constraint aligned across upgrade paths.** Installs upgraded from 1.0 had a looser `array_length(data, 1) >= 2` check that 1.1 silently failed to tighten because of `create table if not exists`. An idempotent DO block in install.sql now drops and re-adds the `>= 3` form. (issue #49; [PR #56](https://github.com/NikolayS/pg_ash/pull/56))
- **`ash.status()` no longer errors for non-superuser monitoring roles when pg_cron is loaded.** A nested `EXCEPTION WHEN insufficient_privilege` substitutes a fallback row pointing at the missing `GRANT USAGE ON SCHEMA cron`. (issue #61; [PR #62](https://github.com/NikolayS/pg_ash/pull/62))

## CI / infra

- End-to-end pg_cron firing test passes on every PG 14–18 cron-enabled job. Provisions a `root` PG role + database to satisfy peer auth in the GHA service container; asserts via `ash.sample` row growth with a real `pg_sleep` workload. (issue #46; [PR #73](https://github.com/NikolayS/pg_ash/pull/73))
- Schema-equivalence CI now diffs `pg_constraint` between fresh-install and chain-upgrade snapshots — catches the class of divergence behind issue #49. (issue #66; [PR #70](https://github.com/NikolayS/pg_ash/pull/70))
- **Hot-path performance** improvements in `query_waits` / `query_waits_at` (window-based dedup via `named_hits` CTE), `rotate()` (single-statement `truncate ash.sample_N, ash.query_map_N restart identity`), and the `query_map` cap probe (`offset 49999 limit 1` replacing stale `pg_class.reltuples`). ([PR #42](https://github.com/NikolayS/pg_ash/pull/42))
- **Supply-chain hardening** for CI: third-party actions pinned to 40-char commit SHAs and least-privilege `permissions:` blocks. ([PR #40](https://github.com/NikolayS/pg_ash/pull/40))

## Demo

The v1.4 README used a [short animated GIF](demos/) of pg_ash investigating a row-lock spike on Postgres 18. The harness remains reproducible in `demos/` (now via `make -C demos all` / `demo`), and the 2.0 README embeds the updated 2.0 animation. ([PR #64](https://github.com/NikolayS/pg_ash/pull/64), [PR #68](https://github.com/NikolayS/pg_ash/pull/68))

## Functions

This release added a substantial number of functions; see the README at tag `v1.4` for the canonical v1.4 function table. Highlights:

| New function | Purpose |
|---|---|
| `ash.rebuild_partitions(N, p_confirm)` | Reconfigure to N raw partitions (destructive — requires `'yes'`) |
| `ash.rollup_minute()` / `rollup_hour()` / `rollup_cleanup()` | Long-term rollup pipeline |
| `ash.minute_waits` / `hourly_queries` / `daily_peak_backends` (+ `_at`) | Read rollup data |
| `ash.grant_reader(role)` / `ash.revoke_reader(role)` | Provision monitoring roles |
| `ash.decode_sample(int4)` / `decode_sample_at(timestamptz)` | Convenience overloads |
| `ash._admin_funcs()` | Canonical admin function list |
| `ash._active_slots_for_at(start, end)` | Helper for `_at` reader retention warnings |
| `ash.ts_from_timestamptz` / `ts_to_timestamptz` / `epoch` | Epoch helpers (granted to PUBLIC) |
| `ash._pgss_schema()` / `_apply_pgss_search_path()` | pgss-schema-aware search_path management |

---

# pg_ash 1.3 release notes

32 commits since v1.2. Upgrade from 1.2: `\i sql/ash-1.2-to-1.3.sql`. Fresh install or upgrade from any version: `\i sql/ash-install.sql`.

## What changed

### New: pg_cron now optional

`ash.start()` works without pg_cron — records the interval and prints `NOTICE` instructions for external scheduling (system cron, systemd timer, psql `\watch`, Python loop). `ash.stop()` reminds you to stop your external scheduler. `ash.status()` shows `no (use external scheduler)` when pg_cron is absent. (#7)

### New: set_debug_logging()

`ash.set_debug_logging(true)` enables installation-wide sampler `RAISE LOG` output for subsequent `take_sample()` calls — each sampled backend emits a log line with pid, state, wait event, backend type, and query_id. Useful for diagnosing connection pooler behavior. Goes to server log only, independent of `client_min_messages`. (#8, refs #4)

### New: pgss-dependent functions fail fast

`top_queries_with_text()`, `event_queries()`, and `event_queries_at()` now raise a clear `EXCEPTION` with a `HINT` when `pg_stat_statements` is not installed, instead of silently returning NULLs. (#14, refs #10)

### New: pgss-optional functions warn

`top_queries()`, `top_queries_at()`, `samples()`, and `samples_at()` emit a `WARNING` when `pg_stat_statements` is missing — query_text returns NULL but the function still returns sample data. (#17)

### Fixed: Azure compatibility

`cron.alter_job()` API used instead of direct `UPDATE cron.job` — works on Azure Flexible Server where the table is read-only. Nodename update skipped when unnecessary (background workers mode or socket connection). (#6, fixes #3)

### Fixed: minute and hour intervals

`ash.start('5 minutes')` and `ash.start('6 hours')` now work. Sub-minute still requires pg_cron ≥ 1.5. Non-round intervals (e.g. 90 seconds) and intervals exceeding 23 hours are rejected with clear errors. (fixes #2)

### Fixed: Azure pg_cron version strings

pg_cron version `'4-1'` (Azure format) is now parsed correctly via `regexp_replace`. Previously caused a version check failure.

### Improved: take_sample() optimization

Removed `DISTINCT` from the Read 1 `pg_stat_activity` scan. Wait event dedup uses an in-memory `text[]` seen-set instead of per-row existence checks. (#8)

### Improved: schema parity

Upgrade script (`ash-1.2-to-1.3.sql`) re-creates all 38 functions, ensuring identical function bodies between fresh install and upgrade path. CI schema equivalence test validates this on every push. (#9, #13)

### Improved: CI

PG18 added to standard test matrix (dropped pgxn-tools workaround). `pg_stat_statements` loaded in CI for pgss-dependent testing. Degraded mode tests (without pgss, without pg_cron). Shell-level `WARNING` verification via stderr capture. SQL keywords lowercased in test file. (#14, #15, #17, #18)

## Functions (38 total)

| Function | Description |
|---|---|
| `set_debug_logging(bool)` | **New** — enable/disable installation-wide sampler `RAISE LOG` output in `take_sample()` |

All other functions unchanged from 1.2. See the README at tag `v1.3` for the full v1.3 reference.

---

# pg_ash 1.2 release notes

51 commits since v1.1. Upgrade from 1.1: `\i sql/ash-1.1-to-1.2.sql`. Fresh install or upgrade from any version: `\i sql/ash-install.sql`.

## What changed

### New: event_queries

`event_queries()` and `event_queries_at()` — find queries observed in a specific wait event. Flexible matching: `'Lock:tuple'` (exact event), `'IO'` (all events of a type), or `'CPU*'` (synthetic). Includes bar column.

```sql
-- which queries were observed in Lock:tuple?
select * from ash.event_queries('Lock:tuple', '1 hour');

-- all IO-related queries in a time window
select * from ash.event_queries_at('IO', '2026-02-17 14:00', '2026-02-17 14:05');
```

### New: session-level color toggle

Enable ANSI colors for the whole session without passing `p_color` to every call:

```sql
set ash.color = on;
select * from ash.top_waits('1 hour');
select * from ash.timeline_chart('1 hour');
```

Uses a custom GUC — works on any Postgres 9.2+ without `postgresql.conf` changes. `ash.status()` now shows the current color state.

### New: bar visualization on all wait-showing functions

Every function that shows `pct` now has a `bar` column — `query_waits`, `top_by_type`, `event_queries` (plus all `_at` variants). Bar width controlled by `p_width` (default 20), colors by `p_color` or `set ash.color = on`.

### Changed: waits_by_type renamed to top_by_type

Consistent naming with `top_waits`, `top_queries`. The old name is dropped on install/upgrade.

### Changed: top_queries_with_text columns

`mean_time_ms` renamed to `mean_exec_time_ms`. New column `total_exec_time_ms` added.

### Improved: pspg-compatible bar alignment

ANSI color escapes are zero-padded to uniform 19-byte length (`\033[38;2;080;250;123m` not `\033[38;2;80;250;123m`). The `_bar()` helper pads the full bar string to a fixed raw byte length, preventing right-border misalignment in pspg and similar tools.

### Improved: timeline_chart shows empty buckets

Quiet periods now show rows with `active = 0` instead of being omitted, so you can see the full time range.

### Improved: observer-effect protection

The sampler pg_cron command now includes `SET statement_timeout = '500ms'` to prevent `take_sample()` from becoming a problem on overloaded servers. The 500ms cap gives 10× headroom over normal ~50ms execution. Existing cron jobs are updated automatically on upgrade.

### Improved: version tracking

`ash.config` now has a `version` column. `ash.status()` shows it as the first metric. The install and migration files set it automatically.

### Improved: dynamic overload cleanup

`ash-install.sql` discovers and drops all stale function overloads by name, making it safe to run on any prior version without "function is not unique" errors.

### Fixed: event_queries crash without pg_stat_statements

Both `event_queries()` and `event_queries_at()` would crash on Postgres instances without `pg_stat_statements` loaded — the table reference was validated at plan time even in the `false` branch. Split into two `RETURN QUERY` branches.

### Fixed: IdleTx color in top_by_type

`top_by_type()` passed `'IdleTx:*'` to `_wait_color()` which used exact match. Changed to `LIKE 'IdleTx%'`.

### Fixed: upgrade path completeness

`start()` and `status()` are now re-created in the 1.1→1.2 migration, ensuring upgraded installs get the statement_timeout protection and color/version metrics.

### Security: admin functions restricted

`start()`, `stop()`, `uninstall()`, `rotate()`, and `take_sample()` are now `REVOKE`d from PUBLIC and `GRANT`ed only to the schema owner. Reader functions remain PUBLIC.

### Security: uninstall confirmation guard

`ash.uninstall()` now requires a confirmation parameter: `ash.uninstall('yes')`. Calling without the argument raises an error with usage instructions.

### Fixed: status() missing SET jit = off

`status()` was the only reader function without JIT protection. Fixed.

## Functions (37 total)

| Function | Description |
|---|---|
| `event_queries(event, interval, limit, width, color)` | **New** — top queries for a wait event |
| `event_queries_at(event, start, end, limit, width, color)` | **New** — absolute-time variant |
| `_bar(event, pct, max_pct, width, color)` | **New** — shared bar rendering helper |
| `_color_on(color)` | **New** — resolve effective color state (param or session GUC) |
| `top_by_type(interval, width, color)` | **Renamed** from `waits_by_type` — now with bar |
| `top_by_type_at(start, end, width, color)` | **Renamed** from `waits_by_type_at` — now with bar |
| `query_waits(query_id, interval, width, color)` | **Enhanced** — added bar column |
| `query_waits_at(query_id, start, end, width, color)` | **Enhanced** — added bar column |
| `top_queries_with_text(interval, limit)` | **Enhanced** — renamed/added columns |
| `start(interval)` | **Enhanced** — statement_timeout in cron command |
| `status()` | **Enhanced** — shows version, color state |

All other functions unchanged from 1.1. See the README at tag `v1.2` for the full v1.2 reference.

---

# pg_ash 1.1 release notes

Upgrade from 1.0: `\i sql/ash-1.1.sql` — safe to run on top of a running 1.0 installation.

## What changed

### New: timeline chart

`timeline_chart()` and `timeline_chart_at()` — stacked bar chart of wait events over time, showing average active sessions per bucket. Each rank gets a distinct character — `█` (rank 1), `▓` (rank 2), `░` (rank 3), `▒` (rank 4+), `·` (Other) — so the breakdown is visible without color. ANSI colors are available as an experimental feature via `p_color => true` — green = CPU\*, blue = IO, red = Lock, pink = LWLock, cyan = IPC, yellow = Client, orange = Timeout, teal = BufferPin, purple = Activity, light purple = Extension, light yellow = IdleTx. Colors are aligned with PostgresAI monitoring. Note: psql's table formatter escapes ANSI codes; colors work in pgcli, DataGrip, unaligned mode, or piped output.

```sql
select * from ash.timeline_chart('1 hour', '5 minutes');
select * from ash.timeline_chart_at('2026-02-14 19:50', '2026-02-14 20:10', '1 minute', 5, 50);
```

Output: 4 columns — `bucket_start | active | detail | chart`. First row is a legend. `p_top` controls how many events get individual bars (the rest roll into "Other"). Default `p_top = 3`.

### Changed: histogram folded into top_waits

`histogram()` and `histogram_at()` removed. The `bar` column is now part of `top_waits()` and `top_waits_at()`, controlled by the `p_width` parameter (default 40). Same visualization, fewer functions.

### Changed: ANSI colors (experimental, off by default)

Color scheme aligned with PostgresAI monitoring: green = CPU\*, blue = IO, red = Lock, pink = LWLock, cyan = IPC, yellow = Client, orange = Timeout, teal = BufferPin, purple = Activity, light purple = Extension, light yellow = IdleTx. All colors use 24-bit RGB escape codes for consistent rendering across terminal themes.

### Fixed: pg_cron version comparison

Version check now uses `string_to_array()::int[]` comparison instead of lexicographic string comparison. The old code would incorrectly reject pg_cron 1.10+.

### Fixed: check constraint tightened

Minimum valid encoded array is 3 elements (`[-wid, count, qid]`), not 2. The CHECK constraint and sampler guard now enforce `array_length >= 3`.

### Improved: direct function coverage

CI expanded from 16 assertions to 151. All 32 functions are directly tested across Postgres 14–18.

## Functions (32 total)

| Function | Description |
|---|---|
| `timeline_chart(interval, bucket, top, width, color)` | **New** — stacked bar chart (ANSI colors opt-in) |
| `timeline_chart_at(start, end, bucket, top, width)` | **New** — absolute-time variant |
| `_wait_color(event, color)` | **New** — ANSI color mapper (experimental) |
| `top_waits(interval, limit, width)` | Top wait events with bar chart (was without `width` in 1.0) |
| `top_waits_at(start, end, limit, width)` | Absolute-time variant with bar chart |

All other functions unchanged from 1.0. See the README at tag `v1.1` for the full v1.1 reference.

---

# pg_ash 1.0 release notes

The first release of pg_ash — active session history for Postgres.

## What it does

pg_ash samples `pg_stat_activity` every second via pg_cron and stores wait events, query IDs, and session state in a compact encoded format. The data is queryable with plain SQL through 17 built-in reader functions covering daily review, incident investigation, and trend analysis.

## Design philosophy

**The anti-extension.** pg_ash is pure SQL + PL/pgSQL — no C code, no `shared_preload_libraries`, no restart required. Install with `\i sql/ash-1.0.sql` on any Postgres 14+ instance with pg_cron 1.5+, including managed providers: RDS, Cloud SQL, AlloyDB, Supabase, Neon.

Key design decisions:

- **Skytools PGQ-style 3-partition ring buffer** — TRUNCATE-based rotation, zero bloat, zero vacuum overhead on sample data
- **Partitioned query_map** — three per-partition dictionary tables that TRUNCATE in lockstep with sample partitions, eliminating all GC logic
- **Encoded integer arrays** — wait events and query IDs packed into `integer[]` columns (~106 bytes per row for 6 active backends), with TOAST LZ4 compression
- **Inline SQL decode** — reader functions use `generate_subscripts` and array subscript access instead of plpgsql loops, which the retired v1.0 harness measured at roughly 30 ms on its one-hour fixture
- **Per-function `set jit = off`** — prevents 10x overhead from JIT compilation on OLTP servers without affecting other workloads

## Reader functions

17 functions organized into relative-time (interval) and absolute-time (timestamptz range) variants:

| Function | Description |
|---|---|
| `top_waits(interval, limit)` | Top wait events with "Other" rollup row |
| `top_queries(interval, limit)` | Top queries by wait sample count |
| `top_queries_with_text(interval, limit)` | Same, with query text from pg_stat_statements |
| `query_waits(query_id, interval)` | Wait event profile for a specific query |
| `waits_by_type(interval)` | Wait event type distribution |
| `wait_timeline(interval, bucket)` | Time-bucketed wait event breakdown |
| `samples_by_database(interval)` | Per-database sample counts |
| `activity_summary(interval)` | One-call overview — peak backends, top waits, top queries |
| `histogram(interval, limit, width)` | Visual bar chart of wait event distribution |
| `samples(interval, limit)` | Fully decoded raw sample browser |

Absolute-time variants (`_at` suffix): `top_waits_at`, `top_queries_at`, `query_waits_at`, `waits_by_type_at`, `wait_timeline_at`, `histogram_at`, `samples_at`.

## Examples

```sql
-- what happened overnight?
select * from ash.activity_summary('8 hours');
```

```
        metric        |            value
----------------------+------------------------------
 time_range           | 08:00:00
 total_samples        | 28800
 avg_active_backends  | 16.4
 peak_active_backends | 25
 peak_time            | 2026-02-14 03:17:42+00
 databases_active     | 3
 top_wait_1           | CPU* (35.00%)
 top_wait_2           | Lock:tuple (20.00%)
 top_wait_3           | LWLock:WALWrite (13.00%)
 top_query_1          | 1234567890 (36.00%)
 top_query_2          | 9876543210 (22.00%)
 top_query_3          | 5555555555 (19.00%)
```

```sql
-- visual wait event distribution
select * from ash.top_waits('1 hour');
```

```
     wait_event       | samples |  pct  |                    bar
----------------------+---------+-------+-------------------------------------------
 CPU*                 |   18900 | 35.00 | █████████████████████████████████████ 35.00%
 Lock:tuple           |   10800 | 20.00 | █████████████████████ 20.00%
 LWLock:WALWrite      |    7020 | 13.00 | ██████████████ 13.00%
 IO:DataFileWrite     |    5940 | 11.00 | ████████████ 11.00%
 IO:DataFileRead      |    4590 |  8.50 | █████████ 8.50%
 Client:ClientRead    |    2700 |  5.00 | █████ 5.00%
 Timeout:PgSleep      |    1890 |  3.50 | ████ 3.50%
 LWLock:BufferIO      |    1080 |  2.00 | ██ 2.00%
 Lock:transactionid   |     648 |  1.20 | █ 1.20%
 Other                |     432 |  0.80 | █ 0.80%
```

```sql
-- decoded raw samples with query text
select * from ash.samples('10 minutes', 20);
```

```
       sample_time        | database_name | active_backends |   wait_event    |  query_id  |                query_text
--------------------------+---------------+-----------------+-----------------+------------+------------------------------------------
 2026-02-14 20:40:10+00   | mydb          |              12 | CPU*            | 1234567890 | select * from orders where created_at > ...
 2026-02-14 20:40:10+00   | mydb          |              12 | IO:DataFileRead | 9876543210 | update inventory set quantity = quantit...
 2026-02-14 20:40:10+00   | mydb          |              12 | Lock:tuple      | 5555555555 | insert into events (type, payload) valu...
```

## Lifecycle functions

| Function | Description |
|---|---|
| `start(interval)` | Start sampling — creates pg_cron jobs |
| `stop()` | Stop sampling — removes pg_cron jobs |
| `status()` | Show configuration, slot state, and storage metrics |
| `uninstall()` | Stop sampling and drop the ash schema |

## Storage characteristics

Historical v1.0 measurements from the now-retired harness — not 2.0 sizing or WAL guidance (see [issue #1](https://github.com/NikolayS/pg_ash/issues/1)):

- **Row size:** ~106 bytes for 6 active backends (measured with `pg_column_size`)
- **Daily storage:** ~30 MiB for typical workloads at 1-second sampling
- **Production max:** ~60 MiB active (2 partitions x 30 MiB/day for 50 backends)
- **WAL:** ~29 KiB per sample steady state (~2.4 GiB/day), dominated by full-page writes

## Encoding format

Each sample row contains an `integer[]` column with the format:

```
[-wait_id, count, qid, qid, ..., -next_wait_id, count, qid, ...]
```

Negative values are wait event dictionary IDs (markers), followed by a backend count, then query_map IDs for each backend in that wait state. The encoding version is tracked in `ash.config.encoding_version`.

## Synthetic wait types

- **`CPU*`** — active backend with no wait event reported. The asterisk signals ambiguity: either genuine CPU work or an uninstrumented code path. See [gaps.wait.events](https://gaps.wait.events) for details.
- **`IdleTx`** — idle-in-transaction backend with no wait event. These hold locks and block vacuum — always sampled.

## Requirements

- Postgres 14+ (requires `query_id` in `pg_stat_activity`)
- pg_cron 1.5+ for sub-minute scheduling (most managed providers ship this)
- Optional: pg_stat_statements for `top_queries_with_text()`
- `compute_query_id = on` (default since Postgres 14)

## Schema

All objects live in the `ash` schema:

- `ash.config` — singleton configuration table
- `ash.wait_event_map` — wait event dictionary; seed size varies by PostgreSQL release and current releases hard-cap it at 32,000 rows
- `ash.query_map_0`, `query_map_1`, `query_map_2` — per-partition query ID dictionaries
- `ash.query_map_all` — unified view (planner eliminates non-matching partitions)
- `ash.sample` — partitioned sample table (3 partitions, ring buffer)
- Indexes on `sample_ts` per partition for time-range queries

## Design documents

Detailed design blueprints are in the [`blueprints/`](blueprints/) directory:

- **[SPEC.md](blueprints/SPEC.md)** — full specification: goals, problem statement, design decisions, encoding format, sampling strategy
- **[STORAGE_BRAINSTORM.md](blueprints/STORAGE_BRAINSTORM.md)** — storage format benchmarks comparing 8 approaches (flat rows, JSONB, hstore, `smallint[]`, `integer[]`, and more) with measured bytes/row on Postgres 17
- **[PARTITIONED_QUERYMAP_DESIGN.md](blueprints/PARTITIONED_QUERYMAP_DESIGN.md)** — per-partition query_map design: why single-table GC was replaced with lockstep TRUNCATE, edge cases, trade-offs
- **[ROLLUP_DESIGN.md](blueprints/ROLLUP_DESIGN.md)** — two-level aggregation design (per-minute 30-day, per-hour 5-year) for long-term trend analysis — planned for v1.1

Benchmark results are published in [issue #1](https://github.com/NikolayS/pg_ash/issues/1).

## What is not in 1.0

- **Rollup tables** — per-minute and per-hour aggregation for long-term trends (designed in `blueprints/ROLLUP_DESIGN.md`, implementation planned for 1.1)
- **Cross-database query text** — sampling covers all databases (via `pg_stat_activity.datid`), but `top_queries_with_text()` can only resolve query text from pg_stat_statements in the database where pg_ash is installed
- **Parallel query attribution** — parallel workers are sampled but not linked to their leader
