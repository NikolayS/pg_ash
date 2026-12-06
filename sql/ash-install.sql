/*
 * pg_ash: Active Session History for Postgres
 * Version: 2.0 rc 5
 * Fresh install: \i sql/ash-install.sql
 * Upgrade from 1.0: \i sql/migrations/ash-1.0-to-1.1.sql, then \i sql/migrations/ash-1.1-to-1.2.sql, then \i sql/migrations/ash-1.2-to-1.3.sql, then \i sql/migrations/ash-1.3-to-1.4.sql, then \i sql/migrations/ash-1.4-to-1.5.sql, then \i sql/migrations/ash-1.5-to-2.0.sql
 * Upgrade from 1.1: \i sql/migrations/ash-1.1-to-1.2.sql, then \i sql/migrations/ash-1.2-to-1.3.sql, then \i sql/migrations/ash-1.3-to-1.4.sql, then \i sql/migrations/ash-1.4-to-1.5.sql, then \i sql/migrations/ash-1.5-to-2.0.sql
 * Upgrade from 1.2: \i sql/migrations/ash-1.2-to-1.3.sql, then \i sql/migrations/ash-1.3-to-1.4.sql, then \i sql/migrations/ash-1.4-to-1.5.sql, then \i sql/migrations/ash-1.5-to-2.0.sql
 * Upgrade from 1.3: \i sql/migrations/ash-1.3-to-1.4.sql, then \i sql/migrations/ash-1.4-to-1.5.sql, then \i sql/migrations/ash-1.5-to-2.0.sql
 * Upgrade from 1.4: \i sql/migrations/ash-1.4-to-1.5.sql, then \i sql/migrations/ash-1.5-to-2.0.sql
 * Upgrade from 1.5: \i sql/migrations/ash-1.5-to-2.0.sql
 *
 * Transaction behavior: when invoked directly, this entrypoint disables
 * ON_ERROR_ROLLBACK, enables ON_ERROR_STOP, and owns its transaction.
 * ON_ERROR_ROLLBACK would reduce statement failures to savepoint rollbacks
 * and permit a partial install to be committed. When invoked directly with
 * \i inside an existing transaction, the final COMMIT also commits the
 * caller's outer work.
 *
 * The current cumulative migration sets an internal transaction-local token
 * to its transaction ID so it can include this installer inside the
 * migration's wider transaction. The installer accepts include mode only
 * when that token matches the current assigned transaction ID; an ambient
 * setting (for example, one supplied through PGOPTIONS) cannot suppress the
 * installer's transaction boundaries. The decision is cached in a psql
 * variable through the footer so later SQL cannot change transaction
 * ownership mid-install. This keeps the 2.0 stamp and the migration's physical
 * convergence work atomic.
 */

\set ON_ERROR_ROLLBACK off
\set ON_ERROR_STOP on
select case
  when nullif(
    pg_catalog.current_setting(
      'pg_ash.install_in_migration_transaction',
      true
    ),
    ''
  ) = pg_catalog.pg_current_xact_id_if_assigned()::text then 'true'
  else 'false'
end as pg_ash_install_in_migration_transaction
\gset
\if :pg_ash_install_in_migration_transaction
\else
begin;
\endif

do $$
begin
  /*
   * ash._in_recovery() is not defined this early in the installer, so use
   * the catalog predicate directly before any installation writes.
   */
  if pg_catalog.pg_is_in_recovery() then
    raise exception using
      errcode = '25006',
      message = 'cannot install pg_ash on a standby: pg_ash installs on the '
        'primary and reaches replicas through streaming replication';
  end if;
end $$;

/*
 * Preserve function EXECUTE grants across required drop/recreate below (#107).
 * DROP FUNCTION destroys ACLs that CREATE OR REPLACE would keep, so a
 * monitoring role configured via ash.grant_reader() (or a manual GRANT)
 * would silently lose access on every upgrade or installer re-apply.
 * Snapshot every explicit non-owner EXECUTE grant on ash.* functions into
 * a temp table now; the matching block at the very end of this script
 * re-applies them after routine definitions and drops the snapshot. The
 * argument signature is captured alongside the name so the restore can put
 * the grant back on the exact same overload. Required new dependencies are
 * handled explicitly by the restore below.
 * PUBLIC (grantee oid 0, which has no pg_roles row) is intentionally
 * excluded: the hardening block below re-applies the REVOKE-from-PUBLIC
 * posture on every install.
 */
do $$
begin
  drop table if exists pg_temp._ash_install_func_acl;
  create temp table _ash_install_func_acl (
    proname   name not null,
    args      text not null,
    grantee   name not null,
    grantable bool not null
  );
  insert into pg_temp._ash_install_func_acl (proname, args, grantee, grantable)
  select distinct
    proc.proname,
    pg_catalog.pg_get_function_identity_arguments(proc.oid),
    grantee_role.rolname,
    acl.is_grantable
  from pg_proc as proc
  join pg_namespace as nsp on proc.pronamespace = nsp.oid
  cross join lateral aclexplode(proc.proacl) as acl
  join pg_roles as grantee_role on grantee_role.oid = acl.grantee
  where nsp.nspname = 'ash'
    and proc.prokind in ('f', 'a')
    and acl.privilege_type = 'EXECUTE'
    and acl.grantee <> proc.proowner;

  /*
   * Reader-role detection. The exact-signature restore at the end of this
   * script can only replay grants on functions that existed BEFORE the
   * upgrade, so a reader role would be left without EXECUTE on helpers
   * introduced by THIS version (e.g. 2.0's _pgss_query_text and the
   * retention helpers) and every reader call would then die mid-function.
   * A role that held EXECUTE on the full pre-upgrade reader bundle (every
   * non-admin ash.* function — exactly what ash.grant_reader() hands out)
   * is recorded here and re-run through ash.grant_reader() during the
   * restore, which grants the complete current closure. Detection uses the
   * snapshotted explicit aclitems, not has_function_privilege(), so
   * superusers and role-membership shortcuts never qualify; roles holding
   * only partial manual FUNCTION grants keep the exact-signature restore
   * path and are not widened. Table ACLs are not snapshotted: a role with
   * the full function bundle is classified as a reader even if an operator
   * narrowed its table access, so the full-bundle restore below re-grants
   * that access and emits a WARNING. ash._admin_funcs() may not exist yet
   * (fresh install, or upgrade from a version predating the #45 hardening —
   * which also predates grant_reader, so there are no reader bundles to
   * detect).
   */
  drop table if exists pg_temp._ash_install_reader_roles;
  create temp table _ash_install_reader_roles (rolname name primary key);
  if to_regproc('ash._admin_funcs') is not null then
    insert into pg_temp._ash_install_reader_roles (rolname)
    select func_acl.grantee
    from pg_temp._ash_install_func_acl as func_acl
    -- The schema owner is an administrator, not a preserved reader.
    where func_acl.grantee <> (
      select pg_catalog.pg_get_userbyid(nsp.nspowner)
      from pg_catalog.pg_namespace as nsp
      where nsp.nspname = 'ash'
    )
    group by func_acl.grantee
    having not exists (
      select 1
      from pg_proc as proc
      join pg_namespace as nsp on proc.pronamespace = nsp.oid
      where nsp.nspname = 'ash'
        and proc.prokind = 'f'
        and proc.proname::text <> all (ash._admin_funcs())
        and not exists (
          select 1
          from pg_temp._ash_install_func_acl as other_grant
          where other_grant.grantee = func_acl.grantee
            and other_grant.proname = proc.proname
            and other_grant.args =
              pg_catalog.pg_get_function_identity_arguments(proc.oid)
        )
    );
  end if;
end $$;

/*
 * Drop removed readers and incompatible historical signatures only (#290).
 * CREATE OR REPLACE preserves unchanged OIDs and their user dependencies.
 * Incompatible signatures still use DROP RESTRICT: never remove user objects.
 */
do $$
declare
  func_row record;
begin
  /*
   * 2.0 drops the p_ prefix from every function parameter (p_from -> since,
   * p_wait_event -> wait_event, ...). CREATE OR REPLACE cannot rename an
   * input parameter, so every param-bearing function surviving from a
   * pre-rename install must be dropped first (grants are preserved by the
   * ACL snapshot/restore around this script, #107).
   *
   * _sample_data_is_valid needs special handling: the sample_data_check
   * constraint depends on it, so the constraint is dropped first (only when
   * the function still carries the old p_data parameter name) and re-added
   * by the constraint-migration block further down, which treats a missing
   * constraint as "needs rewrite".
   */
  if exists (
    select from pg_proc as proc
    join pg_namespace as nsp on proc.pronamespace = nsp.oid
    where nsp.nspname = 'ash'
      and proc.proname = '_sample_data_is_valid'
      and proc.proargnames[1] = 'p_data'
  ) then
    if to_regclass('ash.sample') is not null then
      alter table ash.sample drop constraint if exists sample_data_check;
    end if;
    drop function ash._sample_data_is_valid(integer[]);
  end if;

  for func_row in
    select proc.oid::regprocedure as sig
    from pg_proc as proc
    join pg_namespace as nsp on proc.pronamespace = nsp.oid
    where nsp.nspname = 'ash'
      and (
        -- Removed 1.x readers and renamed 2.0 draft functions.
        proc.proname in (
          'top_waits', 'top_waits_at',
          'histogram', 'histogram_at', 'timeline_chart',
          'timeline_chart_at', 'query_waits', 'query_waits_at',
          'top_by_type', 'top_by_type_at', 'waits_by_type',
          'waits_by_type_at', 'event_queries', 'event_queries_at',
          'top_queries_with_text', '_validate_data', 'debug_logging',
          'top_queries', 'top_queries_at', 'wait_timeline',
          'wait_timeline_at', 'activity_summary', 'samples_at',
          'samples_by_database', 'samples_by_database_at', 'minute_waits',
          'minute_waits_at', 'hourly_queries', 'hourly_queries_at',
          'daily_peak_backends', 'daily_peak_backends_at', '_to_sample_ts',
          '_pick_rollup_source', 'aas_at', 'aas_periods',
          'aas_series', 'aas_by', 'aas_compare',
          'health_report', 'aas_timeline', 'aas_timeline_at',
          'aas_wait_types', 'aas_wait_types_at', 'aas_wait_events',
          'aas_wait_events_at', 'aas_queryids', 'aas_queryids_at',
          'aas_summary', 'aas_summary_at', 'aas_waits',
          'aas_waits_at', 'aas_queries', 'aas_queries_at'
        )
        or (
          -- CREATE OR REPLACE cannot rename historical input parameters.
          proc.proargnames[1] like 'p\_%'
          and proc.proname in (
            '_active_slots_for', '_active_slots_for_at', '_bar',
            '_color_on', '_exact_query_uses_coarser', '_grain_by',
            '_grain_counts', '_hr_top_events', '_hr_top_queryids',
            '_merge_query_counts', '_merge_wait_counts', '_minute_counts_valid',
            '_pgss_query_text', '_pick_source', '_pick_source_agg',
            '_raise_tie_retention', '_register_wait', '_reset',
            '_rollup_1h_has_flat', '_truncate_pairs', '_wait_color',
            'aas', 'chart', 'compare',
            'decode_sample', 'decode_sample_at', 'grant_reader',
            'periods', 'rebuild_partitions', 'report',
            'revoke_reader', 'rollup_minute', 'samples',
            'set_debug_logging', 'start', 'summary',
            'timeline', 'top', 'ts_from_timestamptz',
            'ts_to_timestamptz', 'uninstall'
          )
        )
        -- Draft top() lacked order_by; 1.x readers had different inputs.
        or (proc.proname = 'top' and proc.pronargs <> 10)
        or (proc.proname in ('aas', 'samples') and proc.pronargs <> 7)
        -- These TABLE results gained columns without changing input types.
        or (proc.proname in ('aas', 'top')
            and not ('effective_bucket' = any(proc.proargnames)))
        or (proc.proname = 'compare'
            and not ('effective_bucket_1' = any(proc.proargnames)))
        or (proc.proname = 'periods'
            and not ('buckets_with_data' = any(proc.proargnames)
                     and 'bucket' = any(proc.proargnames)))
        or (proc.proname = '_grain_by'
            and not ('datid' = any(proc.proargnames)))
      )
  loop
    execute format('drop function if exists %s', func_row.sig);
  end loop;
end $$;

--------------------------------------------------------------------------------
-- STEP 1: Core schema and infrastructure
--------------------------------------------------------------------------------

-- Create schema
create schema if not exists ash;

/*
 * Epoch function: 2026-01-01 00:00:00 UTC.
 * WARNING: This value must NEVER change after installation. All sample_ts
 * values are seconds since this epoch. Changing it corrupts all timestamps.
 *
 * OVERFLOW HORIZON (issue #37 INFO): sample_ts is stored as int4 seconds
 * since 2026-01-01 UTC. int4 max is 2,147,483,647 seconds (~68.1 years), so
 * this counter is exhausted at roughly 2094-01-19 03:14:07 UTC. Past that
 * point, the `::int4` cast in ash.take_sample() raises `ERROR: integer out
 * of range` and sampling hard-fails — it does NOT silently wrap. ash.status()
 * surfaces the remaining seconds as `epoch_seconds_remaining` for
 * observability. Before ~2090, a bigint migration of the sample_ts column
 * (and all readers) is required to keep sampling working. Do NOT change
 * ash.epoch() to buy time — that corrupts every historical sample. The fix
 * is a column-type migration.
 */
create or replace function ash.epoch()
returns timestamptz
language sql
immutable
parallel safe
set search_path = pg_catalog, ash
as $$
  select '2026-01-01 00:00:00+00'::timestamptz
$$;

comment on function ash.epoch() is
  'Returns the fixed UTC epoch (2026-01-01 00:00:00+00) used by ash.sample.sample_ts and rollup timestamps. Never change this on an existing installation.';

-- Configuration singleton table
create table if not exists ash.config (
  singleton                  bool primary key default true check (singleton),
  current_slot               smallint not null default 0,
  num_partitions             smallint not null default 3
                               check (num_partitions between 3 and 32),
  sampling_enabled           bool not null default true,
  skipped_samples            int4 not null default 0,
  missed_samples             bigint not null default 0,
  sample_interval            interval not null default '1 second',
  -- Keep this predicate aligned with _validate_rotation_period() below.
  rotation_period            interval not null default '1 day'
                               constraint config_rotation_period_day_check
                               check (
                                 rotation_period >= interval '1 day'
                                 and extract(year from rotation_period) = 0
                                 and extract(month from rotation_period) = 0
                                 and extract(epoch from rotation_period)
                                   % 86400 = 0
                               ),
  include_bg_workers         bool not null default false,
  debug_logging              bool not null default false,
  encoding_version           smallint not null default 1,
  version                    text not null default '2.0-rc5',
  rotated_at                 timestamptz not null default clock_timestamp(),
  installed_at               timestamptz not null default clock_timestamp(),
  rollup_1m_retention_days   smallint not null default 30
                               check (rollup_1m_retention_days >= 1),
  rollup_1h_retention_days   smallint not null default 1825
                               check (rollup_1h_retention_days >= 1),
  rollup_min_backend_seconds smallint not null default 3,
  last_rollup_1m_ts          int4,
  last_rollup_1h_ts          int4,
  -- M-BUG-4: rows silently dropped by take_sample()'s inner exception handler.
  insert_errors              bigint not null default 0,
  -- M-BUG-6 / H-SEC-3: _register_wait dictionary-cap hit counter.
  register_wait_cap_hits     bigint not null default 0,
  -- Consecutive rotate() failure returns; reset by a successful rotation.
  consecutive_rotate_failures bigint not null default 0,
  /*
   * Keep raw samples logged by default: a crash truncates unlogged tables,
   * destroying exactly the ASH history an incident post-mortem needs.
   * Operators must opt in knowingly with set_sample_persistence().
   */
  sample_unlogged            bool not null default false
);

-- Insert initial row if not exists.
insert into ash.config (singleton) values (true) on conflict do nothing;

comment on column ash.config.sample_interval is
$$Nominal sampler cadence: 1 to 60 whole seconds. Changing it is refused while any raw, minute-rollup, or hour-rollup history remains, because stored appearances have no per-row cadence. ash.start() without an interval resumes this value. The guard does not repair older mixed-cadence history; legacy values outside the supported range are preserved on upgrade but sampling and AAS readers refuse them. Successful idle ticks write no sample row, so activity-row availability cannot distinguish idle sampling from an outage (issues #137 and #175).$$;

/*
 * Migration: add v1.4 columns if upgrading from pre-1.4. Must run before any
 * code reads these columns. Uses per-column IF NOT EXISTS so the block is
 * safe when some columns (e.g. missed_samples from the PR #29 upgrade) were
 * already added. Also idempotent on fresh installs (the columns are already
 * present from the `create table if not exists` above with matching defaults).
 */
alter table ash.config
  add column if not exists num_partitions smallint not null default 3
    check (num_partitions between 3 and 32),
  add column if not exists sampling_enabled bool not null default true,
  add column if not exists skipped_samples int4 not null default 0,
  add column if not exists missed_samples bigint not null default 0,
  add column if not exists rollup_1m_retention_days smallint not null default 30,
  add column if not exists rollup_1h_retention_days smallint not null default 1825,
  add column if not exists rollup_min_backend_seconds smallint not null default 3,
  add column if not exists last_rollup_1m_ts int4,
  add column if not exists last_rollup_1h_ts int4,
  -- M-BUG-4: track rows silently dropped by take_sample()'s exception handler.
  add column if not exists insert_errors bigint not null default 0,
  /*
   * M-BUG-6 / H-SEC-3: track how often _register_wait hits the dictionary cap
   * and has to skip a new (state,type,event). Non-zero means wait-event
   * registrations are being silently dropped for that sample (those sessions
   * won't appear in encoded data for this tick). Surfaced by ash.status().
   */
  add column if not exists register_wait_cap_hits bigint not null default 0,
  add column if not exists consecutive_rotate_failures bigint not null
    default 0,
  /*
   * Logged remains the upgrade default. ADD COLUMN IF NOT EXISTS preserves
   * an operator's existing opt-in when this installer is re-applied.
   */
  add column if not exists sample_unlogged bool not null default false;

/*
 * Keep the day-granularity error reusable and actionable. The explicit call
 * before ADD CONSTRAINT makes upgrades from a formerly accepted sub-day value
 * fail with remediation text instead of PostgreSQL's generic CHECK message.
 */
create or replace function ash._validate_rotation_period(
  rotation_period interval
)
returns void
language plpgsql
immutable
set search_path = pg_catalog, ash
as $$
begin
  -- This predicate mirrors both the declarative CHECKs below.
  if rotation_period < interval '1 day'
     or extract(year from rotation_period) <> 0
     or extract(month from rotation_period) <> 0
     or extract(epoch from rotation_period) % 86400 <> 0 then
    raise exception using
      errcode = '23514',
      message = format(
        'pg_ash: rotation_period must be a whole number of days '
        '(minimum 1 day); sub-day and fractional-day rotation are '
        'unsupported because ash.rotate() is scheduled daily; got %s; '
        'set ash.config.rotation_period to a whole-day interval '
        '(for example, 1 day) before retrying',
        rotation_period
      );
  end if;
end;
$$;

/*
 * Ensure retention CHECK constraints exist for both fresh and upgrade paths.
 * ADD COLUMN IF NOT EXISTS above doesn't apply CHECKs to pre-existing columns,
 * so add them explicitly here (guarded by a not-exists probe for idempotency).
 * The rotation-period CHECK is installed at the end so a legacy invalid value
 * reaches the actionable validator before PostgreSQL can emit a generic CHECK
 * error. The file-level transaction rolls the attempted upgrade back; after
 * correcting the legacy value, the operator re-runs the installer.
 */
do $$
begin
  if not exists (
    select from pg_constraint
    where conname = 'config_rollup_1m_retention_days_check'
      and conrelid = 'ash.config'::regclass
  ) then
    alter table ash.config
      add constraint config_rollup_1m_retention_days_check
      check (rollup_1m_retention_days >= 1);
  end if;
  if not exists (
    select from pg_constraint
    where conname = 'config_rollup_1h_retention_days_check'
      and conrelid = 'ash.config'::regclass
  ) then
    alter table ash.config
      add constraint config_rollup_1h_retention_days_check
      check (rollup_1h_retention_days >= 1);
  end if;
end $$;

/*
 * Validate the ring geometry whenever one of its three knobs changes.
 * This is deliberately an UPDATE-OF trigger rather than a cross-column CHECK:
 * an existing 32-slot / 30-day install must be able to re-apply this installer
 * and use rotate()'s expired-data escape hatch. The next attempted knob change
 * is rejected until the geometry is safe.
 */
create or replace function ash._validate_rotation_config(
  num_partitions int,
  rotation_period interval,
  rollup_1m_retention_days int
)
returns void
language plpgsql
immutable
set search_path = pg_catalog, ash
as $$
declare
  v_geometry interval;
begin
  perform ash._validate_rotation_period(rotation_period);

  v_geometry := (num_partitions - 1) * rotation_period;
  if v_geometry >
     rollup_1m_retention_days * interval '1 day' then
    raise exception using
      errcode = '23514',
      message = format(
        'pg_ash: invalid retention geometry: '
        '(num_partitions - 1) * rotation_period = '
        '(%s - 1) * %s = %s exceeds '
        'rollup_1m_retention_days = %s; increase '
        'rollup_1m_retention_days or reduce num_partitions or '
        'rotation_period',
        num_partitions,
        rotation_period,
        v_geometry,
        rollup_1m_retention_days
          || case
               when rollup_1m_retention_days = 1 then ' day'
               else ' days'
             end
      );
  end if;
end;
$$;

create or replace function ash._validate_config_update()
returns trigger
language plpgsql
set search_path = pg_catalog, ash
as $$
begin
  perform ash._validate_rotation_config(
    new.num_partitions,
    new.rotation_period,
    new.rollup_1m_retention_days
  );
  return new;
end;
$$;

drop trigger if exists config_validate_rotation on ash.config;
create trigger config_validate_rotation
before insert or update of
  num_partitions,
  rotation_period,
  rollup_1m_retention_days
on ash.config
for each row
execute function ash._validate_config_update();

comment on column ash.config.rotation_period is
$$Whole-day partition rotation period (minimum 1 day). ash.start() checks for rotation daily; sub-day and fractional-day values are unsupported.$$;

comment on column ash.config.rollup_1m_retention_days is
$$Minute-rollup retention in days. Must cover the endangered raw-slot age: (num_partitions - 1) * rotation_period.$$;

comment on function ash._validate_rotation_config(int, interval, int) is
$$Internal validator for day-granular rotation_period and safe raw-ring/minute-rollup retention geometry.$$;

comment on function ash._validate_rotation_period(interval) is
$$Internal validator for the whole-day rotation_period contract; raises an actionable check-violation message.$$;

comment on function ash._validate_config_update() is
$$Internal trigger enforcing rotation and retention geometry whenever its ash.config knobs change.$$;

/*
 * Stamp the version on both fresh installs and upgrades. On an existing
 * install the `create table if not exists` above keeps the old row and column
 * default, so set them here explicitly (mirrors the released installer
 * convention). This also keeps the column default schema-identical between a
 * fresh 2.0 install and an upgrade chain landing on 2.0 (the CI
 * schema-equivalence check).
 */
update ash.config set version = '2.0-rc5' where singleton;
alter table ash.config alter column version set default '2.0-rc5';

/*
 * Wait event dictionary.
 * M-BUG-6 / H-SEC-3: id stays smallint (matches legacy upgrade scripts; a
 * widened type would require a separate, coordinated migration because
 * `create or replace function` cannot change the return type of
 * ash._register_wait on a re-apply). DoS mitigation happens via the hard
 * row cap enforced in _register_wait (same pattern as query_map).
 */
create table if not exists ash.wait_event_map (
  id    smallint primary key generated always as identity (start with 1),
  state text not null,
  type  text not null,
  event text not null,
  unique (state, type, event)
);

/*
 * Query ID dictionaries — one per sample partition, TRUNCATE together.
 * Each has its own identity sequence (explicit, not LIKE INCLUDING ALL,
 * because PG14-15 shares sequences with LIKE INCLUDING ALL).
 * Created dynamically based on num_partitions (default 3).
 */
do $$
declare
  v_n int;
begin
  select num_partitions into v_n from ash.config where singleton;

  for i in 0 .. v_n - 1 loop
    execute format(
      'create table if not exists ash.query_map_%s ('
      '  id       int4 primary key generated always as identity (start with 1),'
      '  query_id int8 not null unique'
      ')', i
    );
  end loop;
end $$;

/*
 * Rebuild query_map_all view dynamically for N partitions.
 * Called by rebuild_partitions() after creating/dropping partition tables.
 */
create or replace function ash._rebuild_query_map_view()
returns void
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_n int;
  v_sql text := '';
begin
  select num_partitions into v_n
  from ash.config
  where singleton;

  for i in 0 .. v_n - 1 loop
    if i > 0 then
      v_sql := v_sql || ' union all ';
    end if;

    v_sql := v_sql || format(
      'select %s::smallint as slot, id, query_id from ash.query_map_%s',
      i, i
    );
  end loop;

  execute 'create or replace view ash.query_map_all as ' || v_sql;
end;
$$;

/*
 * Unified view for readers — planner eliminates non-matching partitions when
 * slot is a constant (which it is, from sample_row.slot in reader queries).
 * Built dynamically to support N partitions.
 */
select ash._rebuild_query_map_view();

/*
 * Drop all sample partitions and query_map tables (catalog-based).
 * Uses pg_inherits/pg_class instead of trusting num_partitions config,
 * catching orphaned tables from prior failed rebuilds.
 */
create or replace function ash._drop_all_partitions()
returns void
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_rec record;
begin
  -- Drop sample partitions (children of ash.sample).
  for v_rec in
    select rel.relname
    from pg_inherits as inh
    join pg_class as rel on rel.oid = inh.inhrelid
    join pg_namespace as nsp on nsp.oid = rel.relnamespace
    where inh.inhparent = 'ash.sample'::regclass
      and nsp.nspname = 'ash'
  loop
    execute format('drop table if exists ash.%I', v_rec.relname);
  end loop;

  -- Drop query_map tables by naming pattern.
  for v_rec in
    select rel.relname
    from pg_class as rel
    join pg_namespace as nsp on nsp.oid = rel.relnamespace
    where nsp.nspname = 'ash'
      and rel.relname ~ '^query_map_[0-9]+$'
      and rel.relkind = 'r'
  loop
    execute format('drop table if exists ash.%I', v_rec.relname);
  end loop;
end;
$$;

-- Current slot function
create or replace function ash.current_slot()
returns smallint
language sql
stable
parallel safe
set search_path = pg_catalog, ash
as $$
  select current_slot from ash.config where singleton
$$;

comment on function ash.current_slot() is
  'Returns the active raw partition slot index from ash.config (0 to num_partitions - 1).';

/*
 * Validate the packed ash.sample.data representation.
 *
 * Layout: one or more groups of:
 *   - negative wait-id marker
 *   - positive backend count N
 *   - exactly N non-negative query_map ids, where 0 means NULL query_id
 *
 * Kept as a standalone immutable helper so both fresh installs and upgrades
 * can use one table CHECK expression. The function intentionally performs
 * shape validation only; wait/query dictionary lookups stay in readers.
 */
create or replace function ash._sample_data_is_valid(data integer[])
returns boolean
language plpgsql
immutable
strict
parallel safe
set search_path = pg_catalog
as $$
declare
  v_len int;
  v_idx int := 1;
  v_count int;
  v_qid_idx int;
begin
  v_len := array_length(data, 1);
  if v_len is null or array_ndims(data) <> 1 or array_lower(data, 1) <> 1
     or v_len < 3 or v_len > 100000 then
    return false;
  end if;

  while v_idx <= v_len loop
    if data[v_idx] is null or data[v_idx] >= 0 then
      return false;
    end if;
    v_idx := v_idx + 1;

    if v_idx > v_len then
      return false;
    end if;
    v_count := data[v_idx];
    if v_count is null or v_count <= 0 then
      return false;
    end if;
    v_idx := v_idx + 1;

    if v_count > v_len - v_idx + 1 then
      return false;
    end if;

    for v_qid_idx in 1..v_count loop
      if data[v_idx] is null or data[v_idx] < 0 then
        return false;
      end if;
      v_idx := v_idx + 1;
    end loop;
  end loop;

  return true;
end;
$$;

-- Sample table (partitioned by slot)
create table if not exists ash.sample (
  sample_ts    int4 not null,
  datid        oid not null,
  active_count smallint not null,
  data         integer[] not null
         check (ash._sample_data_is_valid(data)),
  slot         smallint not null default ash.current_slot()
) partition by list (slot);

/*
 * Reconcile existing raw-ring partitions with the configured persistence.
 * CREATE TABLE IF NOT EXISTS never changes an existing table, so both the
 * installer and rebuild_partitions() call this after their creation loops.
 * Catalog enumeration guarantees that only ash.sample's numeric children
 * are touched; the partitioned parent and logged rollups are never altered.
 */
create or replace function ash._apply_sample_persistence()
returns int
language plpgsql
set search_path = pg_catalog, ash
/*
 * ALTER TABLE ... SET LOGGED/UNLOGGED takes ACCESS EXCLUSIVE and rewrites the
 * partition. On a live installation the sampler inserts every second and
 * readers scan the ring, so a blocked ALTER would queue behind them and then
 * block everything arriving behind itself — converting a routine setting
 * change into a stall of the whole ring. Fail fast instead. Reconciliation is
 * idempotent and per-partition, so a timed-out conversion leaves a
 * partially-converted ring that the next call finishes.
 */
set lock_timeout = '5s'
as $$
declare
  v_converted int := 0;
  v_mode text;
  v_rec record;
  v_sample_unlogged bool;
  v_target "char";
begin
  v_sample_unlogged := coalesce((
    select sample_unlogged from ash.config where singleton
  ), false);
  v_target := case when v_sample_unlogged then 'u' else 'p' end;
  v_mode := case when v_sample_unlogged then 'unlogged' else 'logged' end;

  for v_rec in
    select rel.relname
    from pg_inherits as inh
    join pg_class as rel on rel.oid = inh.inhrelid
    join pg_namespace as nsp on nsp.oid = rel.relnamespace
    where inh.inhparent = 'ash.sample'::regclass
      and nsp.nspname = 'ash'
      and rel.relname ~ '^sample_[0-9]+$'
      and rel.relpersistence <> v_target
    order by rel.relname
  loop
    execute format('alter table ash.%I set %s', v_rec.relname, v_mode);
    v_converted := v_converted + 1;
  end loop;

  return v_converted;
end;
$$;

comment on function ash._apply_sample_persistence() is
$$Internal admin helper: reconciles only the numeric ash.sample_N partitions with ash.config.sample_unlogged and returns the number converted. Existing partitions are altered only when pg_class.relpersistence differs, so a matching ring is a no-op. Never alters the partitioned ash.sample parent or the always-logged rollup tables. Runs with lock_timeout = 5s: the ALTER takes ACCESS EXCLUSIVE and rewrites the partition, so it fails fast rather than stalling the sampler; reconciliation is idempotent so the next call finishes a timed-out conversion.$$;

-- Create partitions and indexes dynamically based on num_partitions.
do $$
declare
  v_n int;
  v_sample_unlogged bool;
begin
  select num_partitions into v_n from ash.config where singleton;
  /*
   * COALESCE keeps the first installer pass safe if the singleton row does
   * not exist yet; logged is the conservative bootstrap default.
   */
  v_sample_unlogged := coalesce((
    select sample_unlogged from ash.config where singleton
  ), false);

  for i in 0 .. v_n - 1 loop
    execute format(
      'create %stable if not exists ash.sample_%s '
      'partition of ash.sample for values in (%s)',
      case when v_sample_unlogged then 'unlogged ' else '' end,
      i,
      i
    );

    -- (sample_ts) for time-range reader queries
    execute format(
      'create index if not exists sample_%s_ts_idx '
      'on ash.sample_%s (sample_ts)', i, i
    );

    -- (datid, sample_ts) for per-database time-range queries
    execute format(
      'create index if not exists sample_%s_datid_ts_idx '
      'on ash.sample_%s (datid, sample_ts)', i, i
    );
  end loop;

  perform ash._apply_sample_persistence();
end $$;

/*
 * Migration (issues #49, #89): align sample.data check across upgrade paths.
 * v1.0 shipped `array_length(data, 1) >= 2`; v1.1 tightened it to `>= 3`;
 * v1.5 validates the full packed shape so impossible wait counts are rejected
 * at INSERT time. Detect and fix in place. Idempotent: only rewrites when the
 * current definition is missing or not using the validator helper. Drops on
 * the partitioned parent cascade to all partitions; ADD CONSTRAINT on the
 * parent propagates back to children.
 */
do $$
declare
  v_def text;
  v_valid boolean;
  v_invalid bigint;
begin
  select pg_get_constraintdef(con.oid), con.convalidated
    into v_def, v_valid
  from pg_constraint as con
  where con.conrelid = 'ash.sample'::regclass
    and con.conname  = 'sample_data_check';

  if v_def is null or v_def !~ '_sample_data_is_valid' then
    select count(*) into v_invalid
    from ash.sample
    where not ash._sample_data_is_valid(data);

    if v_invalid > 0 then
      create table if not exists ash.sample_malformed_1_5 (
        sample_ts int4 not null,
        datid oid not null,
        active_count smallint not null,
        data integer[] not null,
        slot smallint not null,
        quarantined_at timestamptz not null default clock_timestamp()
      );

      insert into ash.sample_malformed_1_5 (
        sample_ts, datid, active_count, data, slot
      )
      select sample_ts, datid, active_count, data, slot
      from ash.sample
      where not ash._sample_data_is_valid(data);

      raise warning
        'pg_ash upgrade: quarantined and deleted % malformed ash.sample '
        'row(s) rejected by the v1.5 data-shape validator',
        v_invalid;
      delete from ash.sample
      where not ash._sample_data_is_valid(data);
    end if;

    if v_def is not null then
      alter table ash.sample drop constraint sample_data_check;
    end if;
    alter table ash.sample
      add constraint sample_data_check
      check (ash._sample_data_is_valid(data));
  elsif not v_valid then
    alter table ash.sample validate constraint sample_data_check;
  end if;
end $$;

/*
 * Convert timestamptz to int4 epoch offset.
 *
 * Clamp to [0, INT4_MAX] so absurd inputs (pre-epoch dates,
 * post-2094-horizon dates) do not raise `integer out of range`. sample_ts is
 * a non-negative int4 by construction, so:
 *   * pre-epoch  -> 0           (no matching samples; readers return empty)
 *   * post-INT4  -> 2147483647  (no matching samples; readers return empty)
 * This centralizes the same-class clamp pattern used by the interval readers
 * (#51 / PR #57) so every _at variant inherits the safety net (#63).
 */
create or replace function ash.ts_from_timestamptz(ts timestamptz)
returns int4
language sql
immutable
parallel safe
set search_path = pg_catalog, ash
as $$
  select greatest(
           least(
             extract(epoch from ts - ash.epoch()),
             2147483647  -- int4 max; sample_ts can't exceed this without overflow
           ),
           0             -- sample_ts can't be negative; pre-epoch -> 0
         )::int4
$$;

comment on function ash.ts_from_timestamptz(timestamptz) is
  'Converts a timestamptz into integer seconds since ash.epoch(), clamped to [0, 2147483647] so sample_ts arithmetic cannot overflow.';

-- Convert int4 epoch offset to timestamptz
create or replace function ash.ts_to_timestamptz(ts int4)
returns timestamptz
language sql
immutable
parallel safe
set search_path = pg_catalog, ash
as $$
  select ash.epoch() + ts * interval '1 second'
$$;

comment on function ash.ts_to_timestamptz(int4) is
  'Converts an integer second offset since ash.epoch() (as stored in ash.sample.sample_ts and rollups) back into a timestamptz.';

comment on table ash.sample is
$$Packed wait-event samples. One row per (sample_ts, datid). Do not join directly — use ash.samples(since, until) for decoded rows, or ash.decode_sample(data, slot) if you need a single sample's contents.$$;

comment on column ash.sample.data is
$$Packed int4[] encoding the sample's wait events and their query_map ids. Layout: groups of (-wait_id, count, query_map_id_1, ..., query_map_id_count). A negative marker starts each group; wait_id is negated for the marker so a positive count cannot be mistaken for a group boundary. Decode via ash.samples(since, until) or ash.decode_sample(data, slot).$$;

/*
 * Register wait event function (upsert, returns id).
 * M-BUG-6 / H-SEC-3: signature intentionally preserved (returns smallint).
 * Widening the return type would break `create or replace` on top of any
 * legacy upgrade script that shipped the smallint signature (PG raises
 * `cannot change return type of existing function`), breaking the
 * re-apply / idempotent-install path. DoS is prevented by a hard row cap
 * below (mirrors the query_map 50 000 pattern but sized to stay within
 * smallint's 32 767 range). When the cap is hit we skip the INSERT and
 * return NULL — callers (take_sample() via PERFORM) ignore the return
 * value, and the later per-datid snapshot JOIN on wait_event_map simply
 * excludes sessions whose (state,type,event) is not registered. The
 * register_wait_cap_hits counter in ash.config surfaces the drop so
 * ash.status() can alert operators instead of silently mis-attributing
 * events to whatever row happened to be id=1.
 */
create or replace function ash._register_wait(state text, type text, event text)
returns smallint
language plpgsql
set search_path = pg_catalog, ash
as $$
/*
 * Parameters share names with wait_event_map columns, so inside queries the
 * parameter side is always function-qualified (_register_wait.state, ...) and
 * the column side alias-qualified; use_column keeps the bare ON CONFLICT
 * column list below unambiguous.
 */
#variable_conflict use_column
declare
  v_id     smallint;
  v_at_cap boolean;
begin
  -- Try to get existing.
  select event_map.id into v_id
  from ash.wait_event_map as event_map
  where event_map.state = _register_wait.state
    and event_map.type  = _register_wait.type
    and event_map.event = _register_wait.event;

  if v_id is not null then
    return v_id;
  end if;

  /*
   * Enforce dictionary size cap before inserting. 32 000 stays well below
   * smallint's 32 767 ceiling while still leaving room for genuine event
   * diversity (real wait-event inventories measure in the hundreds).
   * Use an exact existence probe for the 32 000th row instead of
   * pg_class.reltuples: reltuples can be -1 or stale immediately after
   * TRUNCATE/restore, which bypasses a hard cap until ANALYZE catches up.
   */
  select exists (
    select 1 from ash.wait_event_map offset 31999 limit 1
  ) into v_at_cap;

  if v_at_cap then
    /*
     * Bump the cap-hit counter so ash.status() can surface the drop.
     * Note: counts *registration drops* here — not the number of sampled
     * backends observed for this (state,type,event). Many concurrent
     * backends blocked on the same dropped event only bump it once per tick.
     * Wrap in an inner block: if the UPDATE itself fails (e.g. config row
     * missing mid-uninstall), we still want the outer WARNING to fire and
     * the function to return NULL without aborting take_sample().
     */
    begin
      update ash.config set register_wait_cap_hits = register_wait_cap_hits + 1
        where singleton;
    exception when others then
      null;  -- counter bump is best-effort
    end;
    raise warning
      'ash._register_wait: wait_event_map at cap (>= 32 000 rows); '
      'skipping (state=%, type=%, event=%) — see ash.status()',
      state, type, event;
    return null;  -- caller PERFORMs this; snapshot JOIN drops the session
  end if;

  -- Insert new entry.
  insert into ash.wait_event_map (state, type, event)
  values (_register_wait.state, _register_wait.type, _register_wait.event)
  on conflict (state, type, event) do nothing
  returning id into v_id;

  -- If insert succeeded, return it.
  if v_id is not null then
    return v_id;
  end if;

  -- Race condition: another session inserted, fetch it.
  select event_map.id into v_id
  from ash.wait_event_map as event_map
  where event_map.state = _register_wait.state
    and event_map.type  = _register_wait.type
    and event_map.event = _register_wait.event;

  return v_id;
end;
$$;

-- (_register_query removed — bulk registration in take_sample() handles
-- query_map inserts directly via per-partition INSERT ON CONFLICT)

--------------------------------------------------------------------------------
-- STEP 2: Sampler and decoder
--------------------------------------------------------------------------------

create or replace function ash._in_recovery()
returns bool
language sql
stable
parallel safe
set search_path = pg_catalog
as $$
  select pg_catalog.pg_is_in_recovery()
$$;

comment on function ash._in_recovery() is
  'Reports whether this server is in recovery (a physical standby).';

/*
 * Can this backend read the raw sample ring at all?
 *
 * PostgreSQL refuses to read an UNLOGGED relation during recovery
 * ("cannot access temporary or unlogged relations during recovery",
 * SQLSTATE 55000). So on a standby, an installation that opted into an
 * unlogged ring has raw samples that are physically unreadable here — while
 * the always-logged rollups remain perfectly readable.
 *
 * Readers consult this before probing the ring, so that a standby degrades
 * to rollup-backed answers instead of erroring out. Without it, opting into
 * unlogged on the primary silently breaks every reader on every replica,
 * including ash.status() — the one place an operator looks to find out why.
 */
create or replace function ash._raw_ring_readable()
returns bool
language sql
stable
set search_path = pg_catalog, ash
as $$
  /*
   * Derived from pg_class, not from ash.config.sample_unlogged. The config
   * flag is the operator's intent; relpersistence is the physical truth, and
   * the two can drift — which is exactly the drift _apply_sample_persistence()
   * exists to repair. Trusting the flag would make this guard return "readable"
   * against partitions that are still unlogged, putting the 55000 straight
   * back. Same cost, cannot drift.
   */
  select not (
    ash._in_recovery()
    and exists (
      select
      from pg_catalog.pg_inherits as inh
      join pg_catalog.pg_class as rel on rel.oid = inh.inhrelid
      where inh.inhparent = 'ash.sample'::pg_catalog.regclass
        and rel.relpersistence = 'u'
    )
  )
$$;

comment on function ash._raw_ring_readable() is
  'False when this backend cannot read ash.sample: an unlogged ring on a server in recovery. Readers fall back to the always-logged rollups instead of raising SQLSTATE 55000.';

/*
 * Some reads cannot be answered from the rollups at all — raw sample decoding
 * and any exact per-query drill need the ring itself. On a standby with an
 * unlogged ring those cannot work, and the honest thing is to say so in
 * pg_ash's own words. Without this the caller gets either a bare
 * "cannot access temporary or unlogged relations during recovery", which names
 * neither pg_ash nor the setting, or — worse — a retention error claiming the
 * data does not exist and the drill is unrecoverable, when it exists and is
 * perfectly recoverable on the primary.
 */
create or replace function ash._require_raw_ring(what text)
returns void
language plpgsql
stable
set search_path = pg_catalog, ash
as $$
begin
  if ash._raw_ring_readable() then
    return;
  end if;

  raise exception using
    errcode = '55000',
    message = format(
      '%s needs the raw sample ring, which is UNLOGGED on this installation '
      'and therefore unreadable while this server is in recovery',
      what
    ),
    hint = 'Run it on the primary. The rollup-backed readers (aas, timeline, '
      'top, periods, report, chart, summary without query_id) work here. To '
      'make the raw ring readable on standbys, run '
      'ash.set_sample_persistence(''logged'') on the primary.';
end;
$$;

comment on function ash._require_raw_ring(text) is
  'Raises a pg_ash-authored SQLSTATE 55000 naming the cause and the remedy when a read needs the raw ring but the ring is unlogged and this server is in recovery. Used by readers that cannot fall back to the rollups.';

-- Core sampler function (no hstore dependency)
create or replace function ash.take_sample()
returns int
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_sample_ts int4;
  v_include_bg bool;
  v_debug_logging bool;
  v_sampling_enabled bool;
  v_sample_seconds numeric;
  v_pids integer[];
  v_datids oid[];
  v_states text[];
  v_wait_types text[];
  v_wait_events text[];
  v_backend_types text[];
  v_query_ids bigint[];
  v_nonnull_qids bigint[];
  v_idx integer;
  v_wait_key text;
  v_datid_rec record;
  v_data integer[];
  v_active_count smallint;
  v_current_slot smallint;
  v_rows_inserted int := 0;
  v_missed_count bigint;
  v_seen_waits text[] := '{}';
begin
  if ash._in_recovery() then
    raise notice
      'ash.take_sample: server is in recovery (standby); '
      'pg_ash writes only on a primary';
    return 0;
  end if;

  -- Get config (single read for all settings).
  select sampling_enabled, include_bg_workers, debug_logging,
    extract(epoch from sample_interval)
  into v_sampling_enabled, v_include_bg, v_debug_logging, v_sample_seconds
  from ash.config where singleton;

  if not v_sampling_enabled then
    update ash.config
    set skipped_samples = skipped_samples + 1
    where singleton;

    return 0;
  end if;

  if v_sample_seconds is null or v_sample_seconds < 1 or v_sample_seconds > 60
     or v_sample_seconds <> trunc(v_sample_seconds) then
    update ash.config set skipped_samples = skipped_samples + 1 where singleton;
    raise warning
      'ash.take_sample: unsupported legacy sample_interval; sampling skipped. '
      'Archive retained history and choose 1 to 60 whole seconds.';
    return 0;
  end if;

  /*
   * Acquire participation lock (xact-level, auto-releases on commit/rollback).
   * All ash advisory locks share classid = hashtext('pg_ash')::int4 with a
   * per-kind objid. The sampler kind is dedicated so it does NOT contend
   * with rollup_minute / rollup_hour / rollup_cleanup — a long catch-up
   * rollup no longer silently bumps skipped_samples on every tick.
   * rebuild_partitions() polls pg_locks for ANY ash lock to drain in-flight
   * operations.
   */
  if not pg_try_advisory_xact_lock(
       hashtext('pg_ash')::int4,
       hashtext('pg_ash_sampler')::int4
     ) then
    update ash.config
    set skipped_samples = skipped_samples + 1
    where singleton;

    return 0;
  end if;

  -- Read the clock after the lock; the transaction may predate a completed minute.
  v_sample_ts := extract(epoch from clock_timestamp() - ash.epoch())::int4;
  v_current_slot := ash.current_slot();

  /*
   * Sampler: single pg_stat_activity read per tick (#317).
   *   Postgres caches PgBackendStatus (state, query_id, datid) on the first
   *   pg_stat_activity scan in a transaction, while wait_event_type and
   *   wait_event are read live from PGPROC on every scan. Multiple scans in
   *   one transaction therefore pair stale state from the first read with
   *   newer live wait events from later reads (e.g. active + Client:ClientRead
   *   after a short query finishes, or idle in transaction + Lock/WAL waits).
   *
   *   Clearing the transaction-local stats snapshot and capturing all sampled
   *   columns in one bare scan eliminates cross-read skew, guarantees every
   *   captured wait event and query_id is registered before encoding, and
   *   avoids temp-table catalog churn.
   *
   * CPU* means the backend is active with no wait event reported. This is
   * either genuine CPU work or an uninstrumented code path in Postgres.
   * The asterisk signals this ambiguity. See https://gaps.wait.events
   */
  perform pg_stat_clear_snapshot();

  select
    array_agg(activity.pid),
    array_agg(coalesce(activity.datid, 0::oid)),
    array_agg(activity.state),
    array_agg(coalesce(activity.wait_event_type,
      case
        when activity.state = 'active'                   then 'CPU*'
        when activity.state like 'idle in transaction%'  then 'IdleTx'
      end
    )),
    array_agg(coalesce(activity.wait_event,
      case
        when activity.state = 'active'                   then 'CPU*'
        when activity.state like 'idle in transaction%'  then 'IdleTx'
      end
    )),
    array_agg(activity.backend_type),
    array_agg(activity.query_id)
  into
    v_pids,
    v_datids,
    v_states,
    v_wait_types,
    v_wait_events,
    v_backend_types,
    v_query_ids
  from pg_stat_activity as activity
  where activity.state in (
      'active', 'idle in transaction', 'idle in transaction (aborted)'
    )
    and (activity.backend_type = 'client backend'
     or (v_include_bg and activity.backend_type in (
       'autovacuum worker', 'logical replication worker',
       'parallel worker', 'background worker'
     )))
    and activity.pid <> pg_backend_pid();

  if v_pids is null then
    return 0;
  end if;

  /*
   * Register new wait events and optionally log each sampled session from the
   * single captured snapshot. Wait event registration skips duplicates via a
   * seen-set (text[] + ANY check) to avoid repeated lookups.
   *
   * Debug logging (when v_debug_logging = true):
   *   Uses RAISE LOG — goes to server log only, never to the client.
   *   Independent of log_min_messages and client_min_messages.
   *   Enable:  select ash.set_debug_logging(true);
   *   Disable: select ash.set_debug_logging(false);
   */
  for v_idx in 1..array_length(v_pids, 1) loop
    v_wait_key :=
      v_states[v_idx] || '|' || v_wait_types[v_idx] || '|' || v_wait_events[v_idx];
    if not (v_wait_key = any(v_seen_waits)) then
      v_seen_waits := v_seen_waits || v_wait_key;
      if not exists (
        select from ash.wait_event_map
        where state = v_states[v_idx]
          and type = v_wait_types[v_idx]
          and event = v_wait_events[v_idx]
      ) then
        perform ash._register_wait(
          v_states[v_idx], v_wait_types[v_idx], v_wait_events[v_idx]
        );
      end if;
    end if;

    if v_debug_logging then
      raise log
        'ash.take_sample: pid=% state=% wait_type=% wait_event=% '
        'backend_type=% query_id=%',
        v_pids[v_idx], v_states[v_idx], v_wait_types[v_idx], v_wait_events[v_idx],
        v_backend_types[v_idx], coalesce(v_query_ids[v_idx]::text, '(null)');
    end if;
  end loop;

  -- Register query_ids from the captured snapshot into current slot's query_map.
  /*
   * Partitioned query_map: TRUNCATE resets on rotation, but between rotations
   * PG14-15 volatile SQL comments can flood query_map. 50k hard cap per
   * partition prevents unbounded growth. PG16+ normalizes comments.
   * Dynamic SQL: single query template, bug fixes apply once (not N×).
   * Existence probe at the 50000th row: one index lookup, and — unlike
   * pg_class.reltuples — immediately accurate after TRUNCATE (reltuples
   * can remain stale or be -1 until autovacuum/ANALYZE catches up).
   */
  v_nonnull_qids := array_remove(v_query_ids, null);
  if v_nonnull_qids <> '{}' then
    execute format(
      'insert into ash.query_map_%1$s (query_id) '
      'select distinct q.query_id '
      'from unnest($1::bigint[]) as q(query_id) '
      'where not exists (select 1 from ash.query_map_%1$s offset 49999 limit 1) '
      'on conflict (query_id) do nothing',
      v_current_slot
    ) using v_nonnull_qids;
  end if;

  -- Per-database encoding from the captured snapshot. Build and insert encoded
  -- arrays — one per database. Uses CTEs instead of temp tables to avoid
  -- catalog churn.
  for v_datid_rec in
    select distinct d.datid
    from unnest(v_datids) as d(datid)
  loop
    begin
      -- Single query: snapshot → group by wait → encode → flatten.
      with snapshot as (
        select
          event_map.id as wait_id,
          coalesce(query_map.id, 0) as map_id
        from unnest(
          v_datids, v_states, v_wait_types, v_wait_events, v_query_ids
        ) as activity(datid, state, wait_type, wait_event, query_id)
        join ash.wait_event_map as event_map
          on event_map.state = activity.state
         and event_map.type = activity.wait_type
         and event_map.event = activity.wait_event
        left join ash.query_map_all as query_map
          on query_map.slot = v_current_slot
         and query_map.query_id = activity.query_id
        where activity.datid = v_datid_rec.datid
      ),
      groups as (
        select
          row_number() over (order by snapshot.wait_id) as gnum,
          array[(-snapshot.wait_id)::integer, count(*)::integer]
            || array_agg(snapshot.map_id::integer) as group_arr
        from snapshot
        group by snapshot.wait_id
      ),
      flat as (
        select array_agg(elems.el order by grouped.gnum, elems.ord) as data
        from groups as grouped
        cross join lateral unnest(grouped.group_arr)
          with ordinality as elems(el, ord)
      ),
      backend_count as (
        select count(*)::smallint as cnt from snapshot
      )
      select flat.data, backend_count.cnt into v_data, v_active_count
      from flat
      cross join backend_count;

      if v_data is not null and array_length(v_data, 1) >= 3 then
        insert into ash.sample (sample_ts, datid, active_count, data, slot)
        values (
          v_sample_ts, v_datid_rec.datid, v_active_count, v_data, v_current_slot
        );
        v_rows_inserted := v_rows_inserted + 1;
      end if;

    exception when others then
      /*
       * M-BUG-4: previously a CHECK violation on ash.sample.data (or any
       * other INSERT-time error) was silently swallowed with just a WARNING,
       * dropping a row of observability data without any durable signal.
       * Bump insert_errors so ash.status() can surface the count, and keep
       * the warning so live log watchers still see it.
       *
       * Nested BEGIN/EXCEPTION around the counter UPDATE: the outer
       * `exception when others` is a terminal handler, but the UPDATE
       * itself can fail (e.g. config row absent mid-uninstall, lock
       * timeout) and propagate out of this block. Before widening this
       * handler to do bookkeeping, no propagation path existed — preserve
       * that property so a flaky UPDATE never aborts the whole sampler.
       */
      begin
        update ash.config set insert_errors = insert_errors + 1
        where singleton;
      exception when others then
        null;  -- counter bump is best-effort; don't let it abort take_sample()
      end;
      raise warning
        'ash.take_sample: error inserting sample for datid % [%]: %',
        v_datid_rec.datid, sqlstate, sqlerrm;
    end;
  end loop;

  return v_rows_inserted;

exception when query_canceled then
  /*
   * statement_timeout (or pg_cancel_backend) fired — record the miss.
   * NOTE: query_canceled catches both statement_timeout AND explicit
   * pg_cancel_backend() signals. PG provides no way to distinguish them.
   * This is intentional: either way, the sample was interrupted and the
   * gap should be observable. If you need to hard-cancel take_sample(),
   * use pg_terminate_backend() instead.
   */
  update ash.config set missed_samples = missed_samples + 1
    where singleton
    returning missed_samples into v_missed_count;
  if v_missed_count is null then
    raise warning
      'ash.take_sample: interrupted '
      '(config row missing — missed_samples not tracked)';
  else
    raise warning 'ash.take_sample: interrupted (missed_samples = %)', v_missed_count;
  end if;
  return -1;
end;
$$;

/*
 * Decode sample function.
 * slot: when provided, look up query_ids from that partition only.
 * When NULL (default), search all partitions via query_map_all view.
 *
 * M-BUG-9: validate the entire array shape before emitting ANY rows.
 * Previously the function interleaved validation with `return next`, so a
 * malformed trailing segment still produced one or more valid-looking rows
 * followed by a WARNING. Callers saw silently truncated, partially correct
 * output. Now: walk once to verify shape, then walk again to emit — on
 * validation failure raise a single warning and return zero rows.
 */
create or replace function ash.decode_sample(data integer[], slot smallint default null)
returns table (
  wait_event text,
  query_id int8,
  count int
)
language plpgsql
stable
set search_path = pg_catalog, ash
as $$
declare
  v_len int;
  v_idx int;
  v_count int;
  v_qid_idx int;
begin
  -- Basic validation.
  if data is null or array_length(data, 1) is null then
    return;
  end if;

  v_len := array_length(data, 1);

  /*
   * Reject pathologically large arrays. Real ash.sample.data arrays are
   * bounded by pg_stat_activity row count (a few hundred entries even on
   * a busy database) plus the packed query_map_id payload — the largest
   * legitimate data we ever see is well under 10 000 elements. A larger
   * array passed by a malicious caller would force the validator and
   * decoder to walk it twice, sustaining backend memory pressure.
   */
  if v_len > 100000 then
    raise warning 'ash.decode_sample: data array too large (% > 100000)', v_len;
    return;
  end if;

  -- Basic structure check: 1D 1-based array starting with a negative wait_id.
  -- Keep data[1] is null for Pass 1 so NULL markers report position 1 (#143).
  if array_ndims(data) <> 1 or array_lower(data, 1) <> 1
     or v_len < 3 or data[1] >= 0 then
    raise warning 'ash.decode_sample: invalid data array';
    return;
  end if;

  /*
   * Pass 1: validate shape only, emit nothing. Reuses the same walker logic
   * the old code had, but exits with a single warning and RETURN (no partial
   * rows) if anything is wrong.
   */
  v_idx := 1;
  while v_idx <= v_len loop
    if data[v_idx] is null or data[v_idx] >= 0 then
      raise warning
        'ash.decode_sample: expected negative wait_id at position %', v_idx;
      return;
    end if;
    v_idx := v_idx + 1;

    if v_idx > v_len then
      raise warning
        'ash.decode_sample: unexpected end of array at position % '
        '(missing count)', v_idx;
      return;
    end if;
    v_count := data[v_idx];
    if v_count is null or v_count <= 0 then
      raise warning
        'ash.decode_sample: non-positive count % at position %',
        v_count, v_idx;
      return;
    end if;
    v_idx := v_idx + 1;

    if v_count > v_len - v_idx + 1 then
      raise warning
        'ash.decode_sample: not enough query_ids for count % at position %',
        v_count, v_idx;
      return;
    end if;
    for v_qid_idx in 1..v_count loop
      if data[v_idx] is null or data[v_idx] < 0 then
        raise warning
          'ash.decode_sample: expected non-negative query_id at position %',
          v_idx;
        return;
      end if;
      v_idx := v_idx + 1;
    end loop;
  end loop;

  -- Pass 2: emit rows in one set-based query (shape is known good).
  if slot is not null then
    return query
    with elems as (
      select
        data_idx,
        backend.n as backend_n,
        -(data[data_idx]::bigint) as wait_id,
        data[data_idx + 2 + backend.n] as map_id
      from generate_subscripts(data, 1) as data_idx
      cross join lateral generate_series(0, data[data_idx + 1] - 1) as backend(n)
      where data[data_idx] < 0
    )
    select
      case
        when event_map.event = event_map.type then event_map.event
        else event_map.type || ':' || event_map.event
      end as wait_event,
      query_map.query_id,
      1 as count
    from elems
    left join ash.wait_event_map as event_map
      on event_map.id = elems.wait_id
    left join ash.query_map_all as query_map
      on query_map.slot = decode_sample.slot
     and query_map.id = elems.map_id
     and elems.map_id <> 0
    order by elems.data_idx, elems.backend_n;
  else
    /*
     * No slot context — search all partitions (less efficient).
     * WARNING: after rotation, the same id may exist in multiple
     * partitions with different query_ids (independent sequences).
     * Result is nondeterministic. Always pass slot when available.
     */
    return query
    with elems as (
      select
        data_idx,
        backend.n as backend_n,
        -(data[data_idx]::bigint) as wait_id,
        data[data_idx + 2 + backend.n] as map_id
      from generate_subscripts(data, 1) as data_idx
      cross join lateral generate_series(0, data[data_idx + 1] - 1) as backend(n)
      where data[data_idx] < 0
    )
    select
      case
        when event_map.event = event_map.type then event_map.event
        else event_map.type || ':' || event_map.event
      end as wait_event,
      query_map.query_id,
      1 as count
    from elems
    left join ash.wait_event_map as event_map
      on event_map.id = elems.wait_id
    left join lateral (
      select qm.query_id
      from ash.query_map_all as qm
      where qm.id = elems.map_id
      limit 1
    ) as query_map on elems.map_id <> 0
    order by elems.data_idx, elems.backend_n;
  end if;

  return;
end;
$$;

/*
 * Convenience overload: decode every ash.sample row whose sample_ts matches.
 * Walks all datids/slots and returns decoded rows annotated with datid so the
 * caller can distinguish them. Implemented as a SQL LATERAL JOIN over the
 * 2-arg decode_sample(data, slot) SRF (passes slot for unambiguous lookup,
 * avoiding the "search-all-partitions" branch that can return stale ids
 * after rotation).
 */
/*
 * plpgsql rather than sql so the raw-ring guard can short-circuit before the
 * query runs. decode_sample_at() delegates here, so guarding this overload
 * covers both.
 */
create or replace function ash.decode_sample(sample_ts int4)
returns table (
  datid      oid,
  wait_event text,
  query_id   int8,
  count      int
)
language plpgsql
stable
set search_path = pg_catalog, ash
as $$
begin
  perform ash._require_raw_ring('ash.decode_sample()');

  return query

  select sample_row.datid, decoded.wait_event, decoded.query_id, decoded.count
  from ash.sample as sample_row
  cross join lateral
    ash.decode_sample(sample_row.data, sample_row.slot) as decoded
  /*
   * function-qualified: in a SQL-language body a bare sample_ts would resolve
   * to the sample_row.sample_ts column (columns take precedence), not the
   * parameter
   */
  where sample_row.sample_ts = decode_sample.sample_ts;
end;
$$;

/*
 * Wall-clock convenience: convert timestamptz to the matching sample_ts via
 * ts_from_timestamptz() and delegate to decode_sample(int4). Same return
 * shape. Named decode_sample_at() (matching the samples_at / top_waits_at
 * naming convention) so we don't create a decode_sample(unknown) ambiguity
 * between int4 and timestamptz overloads.
 *
 * Intentionally NOT routed through _active_slots_for_at() (#69): unlike the
 * range-scan _at readers, decode_sample_at is a point-lookup keyed by an
 * exact sample_ts. Restricting to the helper's "now() - 2*rotation_period
 * .. now()" active-slots window would hide rows the caller can prove exist
 * (matching sample_ts in any partition). The silent ts_from_timestamptz()
 * int4 clamp from #63 is sufficient: absurd timestamps still don't error,
 * they just miss every partition.
 */
create or replace function ash.decode_sample_at(ts timestamptz)
returns table (
  datid      oid,
  wait_event text,
  query_id   int8,
  count      int
)
language sql
stable
set search_path = pg_catalog, ash
as $$
  select decoded.datid, decoded.wait_event, decoded.query_id, decoded.count
  from ash.decode_sample(ash.ts_from_timestamptz(ts)) as decoded
$$;

comment on function ash.decode_sample(integer[], smallint) is
$$Decodes a single ash.sample.data array into (wait_event, query_id, count) rows. Pass slot (ash.sample.slot) to resolve query_ids unambiguously; omitting it searches all query_map partitions and may return a stale id after rotation.$$;

comment on function ash.decode_sample(int4) is
$$Convenience overload: decodes every ash.sample row whose sample_ts equals sample_ts (across all datids/slots) and returns (datid, wait_event, query_id, count). Internally calls decode_sample(data, slot) with the row's slot, so query_id resolution is unambiguous.$$;

comment on function ash.decode_sample_at(timestamptz) is
$$Wall-clock convenience: same as decode_sample(int4) but accepts timestamptz, converting via ts_from_timestamptz() to find the matching sample_ts. Named with the _at suffix to avoid an unknown-typed decode_sample(123) literal matching both the int4 and timestamptz overloads.$$;


--------------------------------------------------------------------------------
-- STEP 3: Rotation function
--------------------------------------------------------------------------------

/*
 * Record a returned rotate() failure without letting observability
 * bookkeeping replace the operation's stable text result. rotate() sets a
 * short lock_timeout before touching partitions; a concurrent config writer
 * can therefore make this counter update time out too.
 */
create or replace function ash._record_rotate_failure()
returns void
language plpgsql
set search_path = pg_catalog, ash
set lock_timeout = '250ms'
as $$
begin

  update ash.config
  set consecutive_rotate_failures = consecutive_rotate_failures + 1
  where singleton;
exception when lock_not_available then
  raise warning
    'ash.rotate: config row locked; could not record rotate failure';
end;
$$;

comment on function ash._record_rotate_failure() is
$$Internal best-effort increment for consecutive_rotate_failures; config-row lock timeout must not mask rotate()'s failure result.$$;

/*
 * Rotate partitions: advance current_slot, truncate the old previous
 * partition and its matching query_map partition (lockstep TRUNCATE — zero
 * bloat everywhere). Uses dynamic SQL with modulo-N for configurable
 * partition count.
 */
/*
 * Only identity restart needs owner rights during split-owner rotation.
 * Keep table truncation and all other rotation work under caller privileges.
 * ALTER SEQUENCE RESTART is transactional; setval() would break rollback.
 */
create or replace function ash._restart_query_map_identity(slot int)
returns void
language plpgsql
security definer
set search_path = pg_catalog, pg_temp
as $$
declare
  v_schema name;
  v_sequence name;
  v_definer oid := (select oid from pg_catalog.pg_roles where rolname = current_user);
begin
  -- ash.config constrains the ring to 3..32 partitions.
  if slot is null or slot < 0 or slot > 31 then
    raise exception using errcode = '22023',
      message = 'ash._restart_query_map_identity: slot must be between 0 and 31';
  end if;

  -- Resolve the real identity dependency, including renamed sequences.
  -- The persistent config owner anchors upgrades by a different installer.
  -- Read catalog ownership only; never run config data or user expressions.
  select seq_nsp.nspname, seq.relname
  into v_schema, v_sequence
  from pg_catalog.pg_class as tbl
  join pg_catalog.pg_namespace as nsp on nsp.oid = tbl.relnamespace
  join pg_catalog.pg_class as config
    on config.relnamespace = nsp.oid and config.relname = 'config'
      and config.relkind = 'r'
  join pg_catalog.pg_attribute as col
    on col.attrelid = tbl.oid and col.attname = 'id'
      and col.attnum > 0 and not col.attisdropped
      and col.attidentity in ('a', 'd')
  join pg_catalog.pg_depend as dep
    on dep.refclassid = 'pg_catalog.pg_class'::regclass
      and dep.refobjid = tbl.oid and dep.refobjsubid = col.attnum
      and dep.classid = 'pg_catalog.pg_class'::regclass
      and dep.deptype = 'i'
  join pg_catalog.pg_class as seq on seq.oid = dep.objid
  join pg_catalog.pg_namespace as seq_nsp on seq_nsp.oid = seq.relnamespace
  where nsp.nspname = 'ash'
    and tbl.relname = format('query_map_%s', slot)
    and tbl.relkind = 'r'
    and seq.relkind = 'S'
    and seq.relnamespace = tbl.relnamespace
    and seq.relowner = tbl.relowner
    and tbl.relowner in (v_definer, nsp.nspowner, config.relowner);

  if not found then
    raise exception using errcode = '42501',
      message = format('ash._restart_query_map_identity: unsupported identity for slot %s', slot);
  end if;

  execute format('alter sequence %I.%I restart', v_schema, v_sequence);
end;
$$;

revoke all on function ash._restart_query_map_identity(int) from public;

comment on function ash._restart_query_map_identity(int) is
  'Private owner-privileged identity restart for one validated query-map slot. No table operations or reader access.';

create or replace function ash.rotate()
returns text
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_old_slot smallint;
  v_new_slot smallint;
  v_truncate_slot smallint;
  v_num_partitions smallint;
  v_rotation_period interval;
  v_rollup_1m_retention_days smallint;
  v_rollup_1m_cutoff int4;
  v_rotated_at timestamptz;
  v_rotation_minutes int;
  v_rollup_result int;
  v_endangered_rows bigint;
  v_unrolled_groups bigint;
  v_dictionary_repopulated bool;
  v_identity_schema name;
  v_identity_sequence name;
begin
  if ash._in_recovery() then
    raise notice
      'ash.rotate: server is in recovery (standby); '
      'pg_ash writes only on a primary';
    return 'skipped: server is in recovery (standby); '
      'pg_ash writes only on a primary';
  end if;

  /*
   * Advisory lock prevents concurrent rotation from pg_cron overlap.
   * Xact-level: auto-releases on commit/rollback — no leak risk with pg_cron
   * connection reuse. rotate() is REVOKE'd from PUBLIC — only schema owner.
   * Two-arg form so rebuild_partitions's drain poll (which keys on classid)
   * can see this lock; was a single-arg form in 1.4 betas but that put rotate
   * in a different lock namespace and rebuild couldn't drain it.
   */
  if not pg_try_advisory_xact_lock(
       hashtext('pg_ash')::int4,
       hashtext('pg_ash_rotate')::int4
     ) then
    return 'skipped: another rotation in progress';
  end if;

  begin
    -- Get current config.
    select
      current_slot,
      num_partitions,
      rotation_period,
      rollup_1m_retention_days,
      rotated_at
    into
      v_old_slot,
      v_num_partitions,
      v_rotation_period,
      v_rollup_1m_retention_days,
      v_rotated_at
    from ash.config
    where singleton;

    -- Check if we rotated too recently (within 90% of rotation_period).
    if now() - v_rotated_at < v_rotation_period * 0.9 then
      return 'skipped: rotated too recently at ' || v_rotated_at::text;
    end if;

    -- Calculate new slot dynamically (0 -> 1 -> ... -> N-1 -> 0).
    v_new_slot := (v_old_slot + 1) % v_num_partitions;

    -- The partition to truncate is the one after the new slot.
    v_truncate_slot := (v_new_slot + 1) % v_num_partitions;
    v_rollup_1m_cutoff := ash.ts_from_timestamptz(
      now() - v_rollup_1m_retention_days * interval '1 day'
    );

    -- Set lock timeout to avoid blocking on long-running queries.
    set local lock_timeout = '2s';

    /*
     * Pre-truncation rollup: process endangered minutes before they are lost.
     * For minutes still promised by rollup_1m retention, this is no longer
     * best-effort: if we cannot prove they are represented in rollup_1m,
     * skip rotation rather than deleting the only copy (#81). Older minutes
     * are outside the configured rollup contract and must not deadlock the
     * raw ring after rollup_cleanup() has intentionally deleted them (#162).
     */
    execute format(
      'select count(*) '
      'from ash.sample_%s '
      'where (sample_ts / 60) * 60 >= $1',
      v_truncate_slot
    )
    into v_endangered_rows
    using v_rollup_1m_cutoff;

    /*
     * Every truncate must serialize with rollup_minute(), even when the
     * target contains only expired rows. Otherwise rotate() can lock config
     * and wait for rollup's sample-table lock while rollup waits for config,
     * creating a deadlock on the cleanup/rotation escape path (#162).
     */
    if not pg_try_advisory_xact_lock(
         hashtext('pg_ash')::int4,
         hashtext('pg_ash_rollup')::int4
       ) then
      perform ash._record_rotate_failure();
      return format(
        'failed: pre-truncation rollup busy; slot %s not truncated',
        v_truncate_slot
      );
    end if;

    if v_endangered_rows > 0 then
      v_rotation_minutes :=
        greatest(extract(epoch from v_rotation_period)::int / 60, 1);

      begin
        select ash.rollup_minute(v_rotation_minutes) into v_rollup_result;
      exception when undefined_function then
        perform ash._record_rotate_failure();
        return format(
          'failed: rollup_minute() unavailable; slot %s not truncated',
          v_truncate_slot
        );
      when others then
        raise warning 'ash.rotate: rollup_minute failed [%]: %',
          sqlstate, sqlerrm;
        perform ash._record_rotate_failure();
        return format(
          'failed: pre-truncation rollup failed [%s]; slot %s not truncated',
          sqlstate,
          v_truncate_slot
        );
      end;

      execute format(
        'with raw as ('
        '  select (sample_ts / 60) * 60 as ts, datid,'
        '         count(distinct sample_ts)::smallint as samples,'
        '         max(active_count)::smallint as peak_backends'
        '  from ash.sample_%1$s'
        '  where (sample_ts / 60) * 60 >= $1'
        '  group by 1, 2'
        ') '
        'select count(*) '
        'from raw '
        'left join ash.rollup_1m as rollup_min '
        '  on rollup_min.ts = raw.ts and rollup_min.datid = raw.datid '
        'where rollup_min.ts is null '
        '   or rollup_min.samples < raw.samples '
        '   or rollup_min.peak_backends < raw.peak_backends',
        v_truncate_slot
      )
      into v_unrolled_groups
      using v_rollup_1m_cutoff;

      if v_unrolled_groups > 0 then
        perform ash._record_rotate_failure();
        return format(
          'failed: pre-truncation rollup incomplete for %s group(s) '
          'in slot %s; slot not truncated',
          v_unrolled_groups,
          v_truncate_slot
        );
      end if;
    end if;

    -- Advance current_slot first (before truncate).
    update ash.config
    set current_slot = v_new_slot,
      rotated_at = now(),
      consecutive_rotate_failures = 0
    where singleton;

    /*
     * Lockstep TRUNCATE: sample partition + matching query_map partition.
     * Zero bloat everywhere — no DELETE, no dead tuples, no GC needed.
     * TRUNCATE runs as the caller, including any table triggers.
     * Restart the validated identity as its owner: caller or private helper.
     * Both operations and the slot update roll back together on failure.
     */
    execute format(
      'truncate ash.sample_%1$s, ash.query_map_%1$s',
      v_truncate_slot
    );
    -- AFTER TRUNCATE triggers run before the separate identity restart.
    -- Never reset behind rows that a user trigger inserted into the dictionary.
    execute format('select exists(select from ash.query_map_%s)', v_truncate_slot)
    into v_dictionary_repopulated;
    if v_dictionary_repopulated then
      raise exception using errcode = '55000',
        message = 'ash.rotate: a truncate trigger repopulated the query dictionary; rotation rolled back';
    end if;
    -- A replacement dictionary can belong to the caller, not the definer.
    -- Validate the same identity shape before restarting with caller rights.
    select seq_nsp.nspname, seq.relname
    into v_identity_schema, v_identity_sequence
    from pg_catalog.pg_class as tbl
    join pg_catalog.pg_namespace as nsp on nsp.oid = tbl.relnamespace
    join pg_catalog.pg_class as config
      on config.relnamespace = nsp.oid and config.relname = 'config'
        and config.relkind = 'r'
    join pg_catalog.pg_attribute as col
      on col.attrelid = tbl.oid and col.attname = 'id'
        and col.attnum > 0 and not col.attisdropped
        and col.attidentity in ('a', 'd')
    join pg_catalog.pg_depend as dep
      on dep.refclassid = 'pg_catalog.pg_class'::regclass
        and dep.refobjid = tbl.oid and dep.refobjsubid = col.attnum
        and dep.classid = 'pg_catalog.pg_class'::regclass
        and dep.deptype = 'i'
    join pg_catalog.pg_class as seq on seq.oid = dep.objid
    join pg_catalog.pg_namespace as seq_nsp on seq_nsp.oid = seq.relnamespace
    join pg_catalog.pg_proc as helper
      on helper.oid = 'ash._restart_query_map_identity(int)'::regprocedure
    where nsp.nspname = 'ash'
      and tbl.relname = format('query_map_%s', v_truncate_slot)
      and tbl.relkind = 'r'
      and seq.relkind = 'S'
      and seq.relnamespace = tbl.relnamespace
      and seq.relowner = tbl.relowner
      and tbl.relowner = (select oid from pg_catalog.pg_roles where rolname = current_user)
      and tbl.relowner in (helper.proowner, nsp.nspowner, config.relowner);

    if found then
      execute format('alter sequence %I.%I restart',
                     v_identity_schema, v_identity_sequence);
    else
      perform ash._restart_query_map_identity(v_truncate_slot::int);
    end if;

    return format(
      'rotated: slot %s -> %s, truncated slot %s (sample + query_map)',
      v_old_slot, v_new_slot, v_truncate_slot);

  exception when lock_not_available then
    perform ash._record_rotate_failure();
    return 'failed: lock timeout on partition truncate, will retry next cycle';
  when others then
    raise;
  end;
end;
$$;


/*
 * Rebuild partitions: destructive admin function to change partition count.
 * All raw sample data is lost. Rollup tables survive.
 * Failures roll back config, jobs, privileges and DDL together. A successful
 * rebuild leaves sampling disabled; verify the rebuilt ring then call start().
 */
create or replace function ash.rebuild_partitions(
  num_partitions int,
  confirm text default null
)
returns text
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_old_n int;
  v_new_n int;
  v_rec record;
  v_rotation_period interval;
  v_rollup_1m_retention_days int;
  v_sample_unlogged bool;
  v_schema_owner text;
begin
  if ash._in_recovery() then
    raise exception using
      errcode = '25006',
      message = 'cannot administer pg_ash on a standby: server is in '
        'recovery; pg_ash must be administered on the primary';
  end if;

  select owner_role.rolname
  into v_schema_owner
  from pg_catalog.pg_namespace as nsp
  join pg_catalog.pg_roles as owner_role on owner_role.oid = nsp.nspowner
  where nsp.nspname = 'ash';
  if current_user <> v_schema_owner then
    raise exception using
      errcode = 'insufficient_privilege',
      message = format(
        'ash.rebuild_partitions must be called as ash schema owner %I; '
        'current role is %I. Use SET ROLE %I and retry.',
        v_schema_owner,
        current_user,
        v_schema_owner
      );
  end if;

  /*
   * Destructive: drops all raw sample partitions. Require explicit
   * confirmation BEFORE touching any state (sampling_enabled, pg_cron jobs,
   * partitions).
   */
  if confirm is distinct from 'yes' then
    raise exception 'rebuild_partitions is destructive — all raw sample data '
      'will be lost. To proceed, call: '
      'select ash.rebuild_partitions(%, ''yes'')', num_partitions;
  end if;

  select
    config_row.num_partitions,
    config_row.rotation_period,
    config_row.rollup_1m_retention_days
  into
    v_old_n,
    v_rotation_period,
    v_rollup_1m_retention_days
  from ash.config as config_row
  where config_row.singleton;
  v_new_n := coalesce(rebuild_partitions.num_partitions, v_old_n);
  /*
   * COALESCE also keeps this creation path safe if the singleton row is
   * unexpectedly absent; logged is the conservative bootstrap default.
   */
  v_sample_unlogged := coalesce((
    select sample_unlogged from ash.config where singleton
  ), false);

  if v_new_n < 3 or v_new_n > 32 then
    raise exception 'num_partitions must be between 3 and 32, got: %', v_new_n;
  end if;

  /*
   * Reject unsafe geometry before disabling sampling, changing cron jobs, or
   * touching partitions. The endangered slot is (num_partitions - 1)
   * rotation periods old, so its minute rollups must still be retained.
   */
  perform ash._validate_rotation_config(
    v_new_n,
    v_rotation_period,
    v_rollup_1m_retention_days
  );

  -- Step 1: mark sampling disabled. take_sample() checks this and returns
  -- early.
  update ash.config set sampling_enabled = false where singleton;

  -- Step 2: stop pg_cron jobs if available.
  if ash._pg_cron_available() then
    perform ash.stop();
  end if;

  /*
   * Step 3: acquire rebuild exclusive lock (two-key xact-level form).
   * All ash advisory locks share classid = hashtext('pg_ash')::int4. Each
   * kind gets its own objid. This makes the (classid, objid) pair
   * ash-specific and harder for an unrelated extension or a hostile session
   * to squat (using literal classid 0/1 was vulnerable). Xact-level:
   * auto-releases on commit/rollback — no manual unlock needed.
   */
  if not pg_try_advisory_xact_lock(
       hashtext('pg_ash')::int4,
       hashtext('pg_ash_rebuild')::int4
     ) then
    update ash.config set sampling_enabled = true where singleton;
    raise exception 'rebuild_partitions: could not acquire lock — '
      'another rebuild is in progress';
  end if;

  /*
   * Step 4: drain — wait up to 5s for in-flight take_sample / rollup_* /
   * rotate to release their ash advisory locks. STRICT drain: if anyone is
   * still holding a lock at the end of the budget, raise an exception
   * rather than proceeding to drop partitions out from under them. The
   * caller can retry. Drains every ash lock kind (sampler / rollup /
   * rotate) — anything that touches raw sample partitions OR rollup
   * tables we'd be about to invalidate.
   */
  declare
    v_drained boolean := false;
  begin
    for i in 1 .. 10 loop
      if not exists (
        select from pg_locks
        where locktype = 'advisory'
          and classid = hashtext('pg_ash')::int4::oid
          and objid in (
            hashtext('pg_ash_sampler')::int4::oid,
            hashtext('pg_ash_rollup')::int4::oid,
            hashtext('pg_ash_rotate')::int4::oid
          )
          and granted
          and pid <> pg_backend_pid()
      ) then
        v_drained := true;
        exit;
      end if;

      perform pg_sleep(0.5);
    end loop;

    if not v_drained then
      update ash.config set sampling_enabled = true where singleton;
      raise exception 'rebuild_partitions: drain timeout — in-flight '
        'sampler / rollup / rotate operations did not release within 5 s. '
        'Retry after they complete (or call ash.stop() first to halt the '
        'sampler).';
    end if;
  end;

  /*
   * Reuse the installer's #107 reader-bundle snapshot/replay mechanism
   * around this second drop/recreate path. Detect only complete, explicit
   * bundles: schema USAGE, per-overload EXECUTE, and SELECT on every reader
   * relation. Inherited privileges (including members of pg_monitor),
   * function-only manual grants, and superuser bypass must not be widened
   * into direct grants. Replaying pg_monitor itself restores access for all
   * of its members.
   */
  drop table if exists pg_temp._ash_install_reader_roles;
  create temp table _ash_install_reader_roles (
    rolname name primary key
  );
  insert into pg_temp._ash_install_reader_roles (rolname)
  select grantee_role.rolname
  from pg_catalog.pg_roles as grantee_role
  where exists (
    select
    from pg_catalog.pg_proc as proc
    join pg_catalog.pg_namespace as nsp on proc.pronamespace = nsp.oid
    cross join lateral aclexplode(proc.proacl) as acl
    where nsp.nspname = 'ash'
      and proc.prokind = 'f'
      and acl.privilege_type = 'EXECUTE'
      and acl.grantee = grantee_role.oid
      and acl.grantee <> proc.proowner
  )
    and exists (
      select
      from pg_catalog.pg_namespace as nsp
      cross join lateral aclexplode(nsp.nspacl) as acl
      where nsp.nspname = 'ash'
        and acl.privilege_type = 'USAGE'
        and acl.grantee = grantee_role.oid
        and acl.grantee <> nsp.nspowner
    )
    and not exists (
      select
      from pg_catalog.pg_proc as proc
      join pg_catalog.pg_namespace as nsp on proc.pronamespace = nsp.oid
      where nsp.nspname = 'ash'
        and proc.prokind = 'f'
        and proc.proname::text <> all (ash._admin_funcs())
        and not exists (
          select
          from aclexplode(proc.proacl) as acl
          where acl.privilege_type = 'EXECUTE'
            and acl.grantee = grantee_role.oid
            and acl.grantee <> proc.proowner
        )
    )
    and not exists (
      select
      from pg_catalog.pg_class as rel
      join pg_catalog.pg_namespace as nsp on rel.relnamespace = nsp.oid
      where nsp.nspname = 'ash'
        and (
          rel.relname in (
            'sample', 'query_map_all', 'config', 'wait_event_map',
            'rollup_1m', 'rollup_1h'
          )
          or rel.relname ~ '^query_map_[0-9]+$'
          or rel.relname ~ '^sample_[0-9]+$'
        )
        and not exists (
          select
          from aclexplode(rel.relacl) as acl
          where acl.privilege_type = 'SELECT'
            and acl.grantee = grantee_role.oid
            and acl.grantee <> rel.relowner
        )
    );

  -- Step 5: drop the query_map_all view first (depends on query_map tables).
  drop view if exists ash.query_map_all;

  -- Drop ALL existing sample partitions and query_maps.
  -- Uses catalog enumeration to catch orphaned tables.
  perform ash._drop_all_partitions();

  -- Step 6: update config.
  update ash.config
  set num_partitions = v_new_n,
    current_slot = 0,
    rotated_at = now()
  where singleton;

  -- Step 7: create new partitions.
  for i in 0 .. v_new_n - 1 loop
    /*
     * No `if not exists` here, unlike the installer's loop: step 6 dropped
     * every partition, so a name that still exists is a leftover NON-partition
     * table. Skipping it silently would leave the slot unattached to
     * ash.sample and surface much later as "no partition of relation sample
     * found for row" during take_sample(). Fail here instead.
     */
    execute format(
      'create %stable ash.sample_%s '
      'partition of ash.sample for values in (%s)',
      case when v_sample_unlogged then 'unlogged ' else '' end,
      i,
      i
    );

    execute format(
      'create table ash.query_map_%s ('
      '  id       int4 primary key generated always as identity (start with 1),'
      '  query_id int8 not null unique'
      ')', i
    );

    execute format(
      'create index sample_%s_ts_idx on ash.sample_%s (sample_ts)', i, i
    );

    execute format(
      'create index sample_%s_datid_ts_idx on ash.sample_%s (datid, sample_ts)',
      i, i
    );
  end loop;

  /*
   * IF NOT EXISTS does not change an existing table's persistence. Reconcile
   * every numeric child after creation so rebuilds cannot drift from config.
   */
  perform ash._apply_sample_persistence();

  -- Step 8: rebuild the query_map_all view.
  perform ash._rebuild_query_map_view();

  /*
   * Restore each complete reader bundle only after the view and every child
   * table exist, so grant_reader() covers the entire replacement object set.
   */
  for v_rec in
    select reader_role.rolname
    from pg_temp._ash_install_reader_roles as reader_role
    join pg_catalog.pg_roles as role_row
      on role_row.rolname = reader_role.rolname
    order by reader_role.rolname
  loop
    perform ash.grant_reader(v_rec.rolname);
  end loop;
  drop table pg_temp._ash_install_reader_roles;

  /*
   * Step 9: leave sampling DISABLED. User must explicitly call ash.start() to
   * resume. Prevents accidental data collection into a partially-built schema.
   */
  return format(
    'rebuilt: %s -> %s partitions. all raw data cleared. '
    'call ash.start() to resume sampling.',
    v_old_n, v_new_n
  );
end;
$$;


--------------------------------------------------------------------------------
-- STEP 4: Start/stop/uninstall functions
--------------------------------------------------------------------------------

-- Check if pg_cron extension is available
/*
 * Single source of truth for pg_cron job command text: every spelling pg_ash
 * has ever scheduled, and the canonical form each should become.
 *
 * Two places need this and must never disagree — ash.start()'s
 * already-exists branches and the installer re-apply migration. Encoding it
 * twice is how they drift, and the drift is user-visible: one path preserving
 * an operator's customised command while the other silently overwrites it.
 *
 * Anything NOT listed here is, by definition, operator-customised and must be
 * left alone.
 */
create or replace function ash._job_command_map()
returns table (
  jobname           text,
  legacy_command    text,
  canonical_command text
)
language sql
immutable
parallel safe
set search_path = pg_catalog
as $$
  values
    -- v1.0/v1.1 scheduled these in uppercase; only the sampler was ever
    -- normalized by a released migration (ash-1.1-to-1.2.sql).
    ('ash_sampler', 'SELECT ash.take_sample()',
     'set statement_timeout = ''500ms''; call ash.run_take_sample()'),
    ('ash_sampler',
     'set statement_timeout = ''500ms''; select ash.take_sample()',
     'set statement_timeout = ''500ms''; call ash.run_take_sample()'),
    ('ash_sampler',
     'set statement_timeout = ''500ms''; call ash.run_take_sample()',
     'set statement_timeout = ''500ms''; call ash.run_take_sample()'),
    ('ash_rotation', 'SELECT ash.rotate()', 'call ash.run_rotate()'),
    ('ash_rotation', 'select ash.rotate()', 'call ash.run_rotate()'),
    ('ash_rotation', 'call ash.run_rotate()', 'call ash.run_rotate()'),
    ('ash_rollup_1m', 'select ash.rollup_minute()',
     'call ash.run_rollup_minute()'),
    ('ash_rollup_1m', 'call ash.run_rollup_minute()',
     'call ash.run_rollup_minute()'),
    ('ash_rollup_1h', 'select ash.rollup_hour()', 'call ash.run_rollup_hour()'),
    ('ash_rollup_1h', 'call ash.run_rollup_hour()',
     'call ash.run_rollup_hour()'),
    ('ash_rollup_gc', 'select ash.rollup_cleanup()',
     'call ash.run_rollup_cleanup()'),
    ('ash_rollup_gc', 'call ash.run_rollup_cleanup()',
     'call ash.run_rollup_cleanup()')
$$;

comment on function ash._job_command_map() is
  'Every pg_cron command string pg_ash has ever scheduled, mapped to its canonical current form. A stored command absent from this map is operator-customised and must never be rewritten. Shared by ash.start() and the installer re-apply migration so the two cannot drift.';

/*
 * The canonical command for a job whose stored text pg_ash recognises, or
 * NULL when the operator has customised it (leave it alone) or the job name
 * is not one of ours.
 */
create or replace function ash._canonical_job_command(
  jobname text,
  stored_command text
)
returns text
language sql
stable
set search_path = pg_catalog, ash
as $$
  select command_map.canonical_command
  from ash._job_command_map() as command_map
  where command_map.jobname = _canonical_job_command.jobname
    and command_map.legacy_command = _canonical_job_command.stored_command
  limit 1
$$;

comment on function ash._canonical_job_command(text, text) is
  'Returns the canonical pg_cron command for a recognised pg_ash job command, or NULL when the stored text is operator-customised and must be preserved.';

create or replace function ash._pg_cron_available()
returns boolean
language sql
stable
set search_path = pg_catalog, ash
as $$
  select exists (
    select from pg_extension where extname = 'pg_cron'
  )
$$;

/* Omitted start() intervals resume the existing installation, including after stop(). */
create or replace function ash._configured_sample_interval()
returns interval
language sql
stable
set search_path = pg_catalog, ash
as $$
  select sample_interval from ash.config where singleton
$$;

comment on function ash._configured_sample_interval() is
  'Internal default for ash.start(): preserve the configured cadence; fresh installations default to one second.';

-- Start sampling: create pg_cron jobs.
create or replace function ash.start(
  every interval default ash._configured_sample_interval()
)
returns table (job_type text, job_id bigint, status text)
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_sampler_job bigint;
  v_rotation_job bigint;
  v_cron_version text;
  v_seconds_exact numeric;
  v_seconds int;
  v_schedule text;
  v_skip_nodename_update boolean := false;
  v_can_alter_job boolean := false;
  v_job_was_inactive boolean := false;
  v_debug_logging boolean := false;
  v_pg_cron_available boolean;
  v_cron_database text;
  v_cron_db_restricted boolean := false;
  v_stored_command text;
  v_canonical_command text;
  v_unscheduled boolean;
  v_schema_owner text;
  v_cross_database_jobs text;
  v_foreign_jobs text;
begin
  if ash._in_recovery() then
    raise exception using
      errcode = '25006',
      message = 'cannot administer pg_ash on a standby: server is in '
        'recovery; pg_ash must be administered on the primary';
  end if;

  select owner_role.rolname
  into v_schema_owner
  from pg_catalog.pg_namespace as nsp
  join pg_catalog.pg_roles as owner_role on owner_role.oid = nsp.nspowner
  where nsp.nspname = 'ash';
  if current_user <> v_schema_owner then
    raise exception using
      errcode = 'insufficient_privilege',
      message = format(
        'ash.start must be called as ash schema owner %I; '
        'current role is %I. Use SET ROLE %I and retry.',
        v_schema_owner,
        current_user,
        v_schema_owner
      );
  end if;

  if ash._pg_cron_available() then
    select string_agg(format('%I (jobid %s, database %I)',
      jobname, jobid, database), ', ' order by jobname, jobid)
    into v_cross_database_jobs
    from cron.job
    where username = current_user
      and database <> current_database()
      and jobname = any(array['ash_sampler', 'ash_rotation', 'ash_rollup_1m',
                             'ash_rollup_1h', 'ash_rollup_gc']);
    if v_cross_database_jobs is not null then
      raise exception using
        errcode = 'object_not_in_prerequisite_state',
        message = format(
          'ash.start: managed job name(s) already target another database: '
          '%s. Rename or unschedule them deliberately before retrying; '
          'pg_cron job names are unique per role across databases.',
          v_cross_database_jobs
        );
    end if;
  end if;


  if ash._pg_cron_available() then
  select string_agg(
    format(
      '%I (jobid %s, owner %I)',
      cron_job.jobname,
      cron_job.jobid,
      cron_job.username
    ),
    ', ' order by cron_job.jobname, cron_job.username, cron_job.jobid
  )
  into v_foreign_jobs
  from cron.job as cron_job
  where cron_job.jobname = any(array[
    'ash_sampler',
    'ash_rotation',
    'ash_rollup_1m',
    'ash_rollup_1h',
    'ash_rollup_gc'
  ])
    and cron_job.database = current_database()
    and cron_job.username <> v_schema_owner;
  if v_foreign_jobs is not null then
    raise exception using
      errcode = 'object_not_in_prerequisite_state',
      message = format(
        'ash.start: managed pg_cron job(s) owned by another role still '
        'target this database: %s. Unschedule them as their owning role(s) '
        'before retrying.',
        v_foreign_jobs
      );
  end if;
  end if;

  /*
   * Read debug_logging flag so we can trace the pg_cron detection /
   * scheduling path when ash.start() appears to no-op. Treat an error here as
   * "debug off" so ash.start() still works in half-installed / upgrading
   * states.
   */
  begin
    select debug_logging into v_debug_logging from ash.config where singleton;
  exception when others then
    v_debug_logging := false;
  end;

  -- Validate interval.
  if every is null then
    job_type := 'error';
    job_id := null;
    status := 'interval must not be null';
    return next;
    return;
  end if;

  v_seconds_exact := extract(epoch from every);
  if v_seconds_exact < 1 then
    job_type := 'error';
    job_id := null;
    status := format('interval must be at least 1 second, got %s', every);
    return next;
    return;
  end if;

  /*
   * pg_cron schedules whole seconds. Validate the exact numeric epoch before
   * converting to int: PostgreSQL rounds numeric-to-int casts, which used to
   * accept e.g. 0.6s/59.6s while storing the fractional interval in config.
   * That made the real schedule disagree with the cadence used by AAS math.
   */
  if v_seconds_exact <> trunc(v_seconds_exact) then
    job_type := 'error';
    job_id := null;
    status := format(
      'interval must be an exact whole number of seconds, got %s', every);
    return next;
    return;
  end if;

  /* Check the upper bound before the int cast so huge intervals stay errors. */
  if v_seconds_exact > 60 then
    job_type := 'error';
    job_id := null;
    status := format(
      'interval exceeds maximum 60 seconds; use 1 to 60 whole seconds, got %s',
      every);
    return next;
    return;
  end if;

  v_seconds := v_seconds_exact::int;

  -- At 60 seconds the calendar schedule has no uneven boundary gap.
  if v_seconds < 60 then
    v_schedule := v_seconds || ' seconds';
  else
    v_schedule := '*/1 * * * *';
  end if;

  /*
   * Privilege check: without pg_read_all_stats (or superuser), query_id is
   * hidden for activity owned by other roles and collapses to the sentinel 0,
   * silently skewing ash.top('query_id') and every query-attributed reader
   * (ash.samples, ash.report top_queryids_*).
   */
  begin
    if not (
      (select rolsuper from pg_roles where rolname = current_user)
      or pg_has_role(current_user, 'pg_read_all_stats', 'MEMBER')
    ) then
      raise notice
        'warning: role % is not a superuser and not a member of '
        'pg_read_all_stats.', current_user;
      raise notice
        '  query_id will be NULL for activity owned by other roles and '
        'bucketed under 0,';
      raise notice
        '  skewing ash.top(''query_id'') / ash.top(''wait_event'', '
        'query_id => ...). Fix: grant pg_read_all_stats to %;', current_user;
    end if;
  exception when others then
    -- Don't let the privilege probe block ash.start(), but surface the failure.
    raise notice 'privilege probe failed: %', sqlerrm;
  end;

  v_pg_cron_available := ash._pg_cron_available();
  if v_debug_logging then
    raise log 'ash.start: pg_cron_available=% interval=% seconds=%',
      v_pg_cron_available, every, v_seconds;
  end if;

  /*
   * If pg_cron is not available, just record the interval and advise on
   * external scheduling.
   */
  if not v_pg_cron_available then
    update ash.config
    set sample_interval = every,
      sampling_enabled = true,
      skipped_samples = 0
    where singleton;

    job_type := 'sampler';
    job_id := null;
    status := format(
      'interval set to %s — schedule externally with CALL ash.run_take_sample() '
      '(pg_cron not available in this database)',
      every);
    return next;

    job_type := 'rotation';
    job_id := null;
    status := format(
      'rotation_period is %s — schedule CALL ash.run_rotate() externally',
      (select rotation_period from ash.config where singleton));
    return next;

    job_type := 'rollup';
    job_id := null;
    status :=
      'schedule CALL ash.run_rollup_minute() every minute, CALL ash.run_rollup_hour() '
      'at minute 1 every hour, CALL ash.run_rollup_cleanup() daily';
    return next;

    raise notice
      'pg_cron is not available in this database. To sample, execute '
      'CALL ash.run_take_sample() from an external scheduler:';
    begin
      v_cron_database :=
        nullif(current_setting('cron.database_name', true), '');
    exception when insufficient_privilege then
      v_cron_database := null;
      v_cron_db_restricted := true;
    end;
    if v_cron_db_restricted then
      raise notice
        '  hint: cannot inspect cron.database_name without pg_read_all_settings; '
        'if pg_cron is configured for another database, install pg_ash there '
        'or use the external scheduler below.';
    elsif v_cron_database is null then
      raise notice
        '  hint: current_setting(''cron.database_name'', true) is not set; '
        'configure pg_cron for this database or use the external scheduler below';
    elsif v_cron_database <> current_database() then
      raise notice
        '  hint: current_setting(''cron.database_name'', true) = %; install '
        'pg_ash in that database to use pg_cron scheduling.',
        v_cron_database;
    else
      raise notice
        '  hint: current_setting(''cron.database_name'', true) = % names this '
        'database, but pg_cron is unavailable here; install or configure '
        'pg_cron here, or use the external scheduler below.',
        v_cron_database;
    end if;
    raise notice
      '  system cron:    * * * * * psql -qAtX -c '
      '"call ash.run_take_sample()" (for per-second, use a loop)';
    raise notice '  psql:           CALL ash.run_take_sample() \watch %', v_seconds;
    raise notice
      '  any language:   execute "CALL ash.run_take_sample()" in a loop '
      'at exactly % second intervals; a different cadence makes AAS inaccurate',
      v_seconds;
    raise notice
      'Also schedule CALL ash.run_rotate() at the rotation_period '
      'interval (default: daily).';
    raise notice
      'Schedule rollup: CALL ash.run_rollup_minute() every minute, '
      'CALL ash.run_rollup_hour() at minute 1 every hour, '
      'CALL ash.run_rollup_cleanup() daily.';

    return;
  end if;

  -- Check pg_cron version (need >= 1.5 for sub-minute scheduling).
  select extversion into v_cron_version
  from pg_extension where extname = 'pg_cron';

  /*
   * M-BUG-8: defend against malformed extversion. If regexp_replace() strips
   * everything (e.g. extversion is 'dev', empty, or starts with '.'),
   * string_to_array(...)::int[] raises 'invalid input syntax for type
   * integer' and bubbles up as a crash. Require a leading MAJOR.MINOR pattern
   * before parsing; if it doesn't match, assume a modern pg_cron (>= 1.5)
   * rather than failing the call.
   */
  if v_cron_version ~ '^\d+\.\d+' then
    begin
      if string_to_array(
           regexp_replace(v_cron_version, '[^0-9.]', '', 'g'), '.'
         )::int[] < '{1,5}'::int[] then
        if v_seconds < 60 then
          job_type := 'error';
          job_id := null;
          status := format(
            'pg_cron version %s too old for sub-minute scheduling '
            '(need >= 1.5). Use external scheduler or upgrade pg_cron.',
            v_cron_version);
          return next;
          return;
        end if;
      end if;
    exception when others then
      -- Unparseable version — assume modern pg_cron (>= 1.5) and proceed.
      raise notice
        'ash.start: could not parse pg_cron version "%" — '
        'assuming modern (>= 1.5)', v_cron_version;
    end;
  else
    raise notice
      'ash.start: unrecognized pg_cron version "%" — '
      'assuming modern (>= 1.5)', v_cron_version;
  end if;

  /*
   * Validate the cadence change before creating/replacing any scheduler jobs.
   * The config trigger serializes against the sampler and all retained tiers.
   * Any later scheduling failure still rolls this update back atomically.
   */
  update ash.config
  set sample_interval = every
  where singleton;

  /*
   * pg_cron 1.3 has named scheduling but no alter_job. Probe its optional
   * signature as an OID so an absent function yields NULL, not an error.
   */
  v_can_alter_job := coalesce(pg_catalog.has_function_privilege(
    pg_catalog.to_regprocedure(
      'cron.alter_job(bigint,text,text,text,text,boolean)'
    ), 'EXECUTE'
  ), false);

  /*
   * Only adjust connection fields when the configured libpq transport needs
   * it. Background workers and existing socket defaults need no UPDATE.
   */
  begin
    v_skip_nodename_update :=
      coalesce(current_setting('cron.use_background_workers', true), '') = 'on'
      or coalesce(current_setting('cron.host', true), 'localhost') = ''
      or coalesce(current_setting('cron.host', true), 'localhost') like '/%';
  exception when insufficient_privilege then
    v_skip_nodename_update := true;
    raise notice
      'ash.start: keeping pg_cron connection defaults; this role cannot '
      'inspect cron host settings. The pg_cron administrator must configure '
      'working connection defaults for scheduled jobs.';
  end;

  /*
   * Settings visibility (including pg_monitor) does not imply job writes.
   * Column-only UPDATE grants are sufficient for this one adjustment.
   */
  if not v_skip_nodename_update
     and not pg_catalog.has_column_privilege('cron.job', 'nodename', 'UPDATE') then
    v_skip_nodename_update := true;
    raise notice
      'ash.start: keeping pg_cron connection defaults; this role cannot '
      'update cron.job.nodename. The pg_cron administrator must configure '
      'working connection defaults for scheduled jobs.';
  end if;

  /*
   * (schedule string v_schedule already built above, before the pg_cron
   * availability branch — see H-BUG-1 fix.)
   */

  -- Check for existing sampler job (idempotent).
  /*
   * cron.job is cluster-wide, so an unfiltered jobname lookup finds another
   * database's sampler. The rotation lookup below has always filtered; this
   * one did not, and now that the branch re-syncs `command` as well as
   * `schedule` an unfiltered match would rewrite a different database's job
   * while this database still ends up with no sampler at all.
   */
  select jobid into v_sampler_job
  from cron.job
  where jobname = 'ash_sampler'
    and username = current_user
    and database = current_database();

  if v_sampler_job is not null then
    /*
     * H-BUG-2: re-sync the pg_cron schedule when the job already exists.
     * Previously ash.start(new_interval) updated ash.config.sample_interval
     * (further below) but never touched cron.job.schedule, so pg_cron kept
     * firing at the old cadence — a silent behavioral divergence between
     * configured and actual sampling rate. Re-sync the command for the same
     * reason: otherwise an upgraded installation keeps the legacy SELECT
     * writer until an operator recreates the job.
     */
    /*
     * Re-sync the command ONLY when the stored text is one pg_ash itself has
     * scheduled. Rewriting unconditionally would destroy an operator's
     * customised command — e.g. a longer statement_timeout — and would
     * contradict the installer migration below, which deliberately preserves
     * custom text. start() is re-entrant by design and runbooks call it, so
     * "customise after the last start()" is not a contract anyone can hold.
     */
    select cron_job.command into v_stored_command
    from cron.job as cron_job
    where cron_job.jobid = v_sampler_job;
    v_canonical_command :=
      ash._canonical_job_command('ash_sampler', v_stored_command);

    if v_canonical_command is null then
      if v_can_alter_job then
        perform cron.alter_job(
          job_id := v_sampler_job, schedule := v_schedule, active := true
        );
      else
        -- pg_cron grants named schedule/unschedule to ordinary job owners,
        -- but reserves alter_job. Upsert active jobs; replace only an inactive
        -- job so explicit start can reactivate it without privileged grants.
        v_job_was_inactive := not (
          select active from cron.job where jobid = v_sampler_job
        );
        if v_job_was_inactive then
          begin
            select cron.unschedule(v_sampler_job) into v_unscheduled;
            if v_unscheduled is distinct from true then
              raise exception 'cron.unschedule returned false for jobid %',
                v_sampler_job;
            end if;
          exception when others then
            raise exception using errcode = sqlstate,
              message = format('ash.start: could not replace %s (jobid %s): %s',
                'ash_sampler', v_sampler_job, sqlerrm);
          end;
        end if;
        select cron.schedule('ash_sampler', v_schedule,
          coalesce(v_canonical_command, v_stored_command)) into v_sampler_job;
        if v_job_was_inactive and not v_skip_nodename_update then
          update cron.job set nodename = '' where jobid = v_sampler_job;
        end if;
      end if;
      raise notice
        'ash.start: ash_sampler has a customised command; preserving it. '
        'pg_ash writes through CALL now — if that command still uses '
        '"select ash.take_sample()" a read-routing proxy may send it to a '
        'replica. Recommended: %',
        'set statement_timeout = ''500ms''; call ash.run_take_sample()';
      status := format(
        'already exists — schedule updated to %s; custom command preserved',
        v_schedule);
    else
      if v_can_alter_job then
        perform cron.alter_job(
          job_id := v_sampler_job,
          schedule := v_schedule,
          command := v_canonical_command,
          active := true
        );
      else
        -- pg_cron grants named schedule/unschedule to ordinary job owners,
        -- but reserves alter_job. Upsert active jobs; replace only an inactive
        -- job so explicit start can reactivate it without privileged grants.
        v_job_was_inactive := not (
          select active from cron.job where jobid = v_sampler_job
        );
        if v_job_was_inactive then
          begin
            select cron.unschedule(v_sampler_job) into v_unscheduled;
            if v_unscheduled is distinct from true then
              raise exception 'cron.unschedule returned false for jobid %',
                v_sampler_job;
            end if;
          exception when others then
            raise exception using errcode = sqlstate,
              message = format('ash.start: could not replace %s (jobid %s): %s',
                'ash_sampler', v_sampler_job, sqlerrm);
          end;
        end if;
        select cron.schedule('ash_sampler', v_schedule,
          coalesce(v_canonical_command, v_stored_command)) into v_sampler_job;
        if v_job_was_inactive and not v_skip_nodename_update then
          update cron.job set nodename = '' where jobid = v_sampler_job;
        end if;
      end if;
      status := format(
        'already exists — schedule updated to %s; command re-synced',
        v_schedule);
    end if;
    job_type := 'sampler';
    job_id := v_sampler_job;
    return next;
  else
    -- Create sampler job.
    select cron.schedule(
      'ash_sampler',
      v_schedule,
      'set statement_timeout = ''500ms''; call ash.run_take_sample()'
    ) into v_sampler_job;

    /*
     * Clear nodename so pg_cron uses Unix socket instead of TCP.
     * cron.schedule() sets nodename from cron.host GUC (default 'localhost'),
     * which forces TCP and fails when pg_hba.conf only allows sockets.
     * Skipped when cron.use_background_workers = on (no libpq connections)
     * or cron.host is already '' / a socket path (already correct).
     */
    if not v_skip_nodename_update then
      update cron.job set nodename = '' where jobid = v_sampler_job;
    end if;

    if v_debug_logging then
      raise log
        'ash.start: scheduled ash_sampler jobid=% schedule=% '
        'skip_nodename_update=%',
        v_sampler_job, v_schedule, v_skip_nodename_update;
    end if;

    job_type := 'sampler';
    job_id := v_sampler_job;
    status := 'created';
    return next;
  end if;

  -- Check for existing rotation job (idempotent)
  select jobid into v_rotation_job
  from cron.job
  where jobname = 'ash_rotation'
    and username = current_user
    and database = current_database();

  if v_rotation_job is not null then
    /*
     * The supported rotation contract is day-granular. Repair any manually
     * drifted or legacy sub-day cron expression on every idempotent start.
     * As with H-BUG-2 above, also re-sync the command so an existing job does
     * not silently keep the legacy SELECT writer after an installer upgrade.
     */
    -- Same contract as the sampler branch: never overwrite custom text.
    select cron_job.command into v_stored_command
    from cron.job as cron_job
    where cron_job.jobid = v_rotation_job;
    v_canonical_command :=
      ash._canonical_job_command('ash_rotation', v_stored_command);

    if v_canonical_command is null then
      if v_can_alter_job then
        perform cron.alter_job(
          job_id := v_rotation_job,
          schedule := '0 0 * * *',
          active := true
        );
      else
        -- pg_cron grants named schedule/unschedule to ordinary job owners,
        -- but reserves alter_job. Upsert active jobs; replace only an inactive
        -- job so explicit start can reactivate it without privileged grants.
        v_job_was_inactive := not (
          select active from cron.job where jobid = v_rotation_job
        );
        if v_job_was_inactive then
          begin
            select cron.unschedule(v_rotation_job) into v_unscheduled;
            if v_unscheduled is distinct from true then
              raise exception 'cron.unschedule returned false for jobid %',
                v_rotation_job;
            end if;
          exception when others then
            raise exception using errcode = sqlstate,
              message = format('ash.start: could not replace %s (jobid %s): %s',
                'ash_rotation', v_rotation_job, sqlerrm);
          end;
        end if;
        select cron.schedule('ash_rotation', '0 0 * * *',
          coalesce(v_canonical_command, v_stored_command)) into v_rotation_job;
        if v_job_was_inactive and not v_skip_nodename_update then
          update cron.job set nodename = '' where jobid = v_rotation_job;
        end if;
      end if;
      raise notice
        'ash.start: ash_rotation has a customised command; preserving it. '
        'Recommended: %', 'call ash.run_rotate()';
      status :=
        'already exists — schedule reset to 0 0 * * *; '
        'custom command preserved';
    else
      if v_can_alter_job then
        perform cron.alter_job(
          job_id := v_rotation_job,
          schedule := '0 0 * * *',
          command := v_canonical_command,
          active := true
        );
      else
        -- pg_cron grants named schedule/unschedule to ordinary job owners,
        -- but reserves alter_job. Upsert active jobs; replace only an inactive
        -- job so explicit start can reactivate it without privileged grants.
        v_job_was_inactive := not (
          select active from cron.job where jobid = v_rotation_job
        );
        if v_job_was_inactive then
          begin
            select cron.unschedule(v_rotation_job) into v_unscheduled;
            if v_unscheduled is distinct from true then
              raise exception 'cron.unschedule returned false for jobid %',
                v_rotation_job;
            end if;
          exception when others then
            raise exception using errcode = sqlstate,
              message = format('ash.start: could not replace %s (jobid %s): %s',
                'ash_rotation', v_rotation_job, sqlerrm);
          end;
        end if;
        select cron.schedule('ash_rotation', '0 0 * * *',
          coalesce(v_canonical_command, v_stored_command)) into v_rotation_job;
        if v_job_was_inactive and not v_skip_nodename_update then
          update cron.job set nodename = '' where jobid = v_rotation_job;
        end if;
      end if;
      status :=
        'already exists — schedule reset to 0 0 * * *; command re-synced';
    end if;
    job_type := 'rotation';
    job_id := v_rotation_job;
    return next;
  else
    -- Create rotation job (daily at midnight UTC).
    select cron.schedule(
      'ash_rotation',
      '0 0 * * *',
      'call ash.run_rotate()'
    ) into v_rotation_job;

    if not v_skip_nodename_update then
      update cron.job set nodename = '' where jobid = v_rotation_job;
    end if;

    job_type := 'rotation';
    job_id := v_rotation_job;
    status := 'created';
    return next;
  end if;

  -- Schedule rollup cron jobs (idempotent: unschedule first).
  -- rollup_minute: every minute.
  /*
   * Preserve a customised command here too. These three are recreated with
   * unschedule+schedule rather than alter_job, which would otherwise silently
   * replace an operator's text — the same contract the sampler and rotation
   * branches above now honour.
   */
  select cron_job.command into v_stored_command
  from cron.job as cron_job
  where cron_job.jobname = 'ash_rollup_1m'
    and cron_job.username = current_user
    and cron_job.database = current_database();
  if v_stored_command is not null
     and ash._canonical_job_command('ash_rollup_1m', v_stored_command) is null then
    v_canonical_command := v_stored_command;
    raise notice
      'ash.start: ash_rollup_1m has a customised command; preserving it. '
      'Recommended: %', 'call ash.run_rollup_minute()';
  else
    v_canonical_command := 'call ash.run_rollup_minute()';
  end if;

  select jobid into v_rotation_job
  from cron.job
  where jobname = 'ash_rollup_1m'
    and username = current_user
    and database = current_database();
  if v_rotation_job is not null then
    begin
      select cron.unschedule(v_rotation_job) into v_unscheduled;
      if v_unscheduled is distinct from true then
        raise exception 'cron.unschedule returned false for existing jobid %',
          v_rotation_job;
      end if;
    exception when others then
      raise exception using
        errcode = sqlstate,
        message = format(
          'ash.start: could not replace pg_cron job "%s" (jobid %s): %s',
          'ash_rollup_1m', v_rotation_job, sqlerrm
        );
    end;
  end if;

  select cron.schedule(
    'ash_rollup_1m',
    '* * * * *',
    v_canonical_command
  ) into v_rotation_job; -- reuse variable for job id

  if not v_skip_nodename_update then
    update cron.job set nodename = '' where jobid = v_rotation_job;
  end if;

  job_type := 'rollup_1m';
  job_id := v_rotation_job;
  status := 'created';
  return next;

  -- rollup_hour: every hour at minute 1; its blocking shared lock sequences it
  -- after any in-flight minute rollup before it checks the minute watermark.
  /*
   * Preserve a customised command here too. These three are recreated with
   * unschedule+schedule rather than alter_job, which would otherwise silently
   * replace an operator's text — the same contract the sampler and rotation
   * branches above now honour.
   */
  select cron_job.command into v_stored_command
  from cron.job as cron_job
  where cron_job.jobname = 'ash_rollup_1h'
    and cron_job.username = current_user
    and cron_job.database = current_database();
  if v_stored_command is not null
     and ash._canonical_job_command('ash_rollup_1h', v_stored_command) is null then
    v_canonical_command := v_stored_command;
    raise notice
      'ash.start: ash_rollup_1h has a customised command; preserving it. '
      'Recommended: %', 'call ash.run_rollup_hour()';
  else
    v_canonical_command := 'call ash.run_rollup_hour()';
  end if;

  select jobid into v_rotation_job
  from cron.job
  where jobname = 'ash_rollup_1h'
    and username = current_user
    and database = current_database();
  if v_rotation_job is not null then
    begin
      select cron.unschedule(v_rotation_job) into v_unscheduled;
      if v_unscheduled is distinct from true then
        raise exception 'cron.unschedule returned false for existing jobid %',
          v_rotation_job;
      end if;
    exception when others then
      raise exception using
        errcode = sqlstate,
        message = format(
          'ash.start: could not replace pg_cron job "%s" (jobid %s): %s',
          'ash_rollup_1h', v_rotation_job, sqlerrm
        );
    end;
  end if;

  select cron.schedule(
    'ash_rollup_1h',
    '1 * * * *',
    v_canonical_command
  ) into v_rotation_job;

  if not v_skip_nodename_update then
    update cron.job set nodename = '' where jobid = v_rotation_job;
  end if;

  job_type := 'rollup_1h';
  job_id := v_rotation_job;
  status := 'created';
  return next;

  -- rollup_cleanup: daily at 03:00 UTC
  /*
   * Preserve a customised command here too. These three are recreated with
   * unschedule+schedule rather than alter_job, which would otherwise silently
   * replace an operator's text — the same contract the sampler and rotation
   * branches above now honour.
   */
  select cron_job.command into v_stored_command
  from cron.job as cron_job
  where cron_job.jobname = 'ash_rollup_gc'
    and cron_job.username = current_user
    and cron_job.database = current_database();
  if v_stored_command is not null
     and ash._canonical_job_command('ash_rollup_gc', v_stored_command) is null then
    v_canonical_command := v_stored_command;
    raise notice
      'ash.start: ash_rollup_gc has a customised command; preserving it. '
      'Recommended: %', 'call ash.run_rollup_cleanup()';
  else
    v_canonical_command := 'call ash.run_rollup_cleanup()';
  end if;

  select jobid into v_rotation_job
  from cron.job
  where jobname = 'ash_rollup_gc'
    and username = current_user
    and database = current_database();
  if v_rotation_job is not null then
    begin
      select cron.unschedule(v_rotation_job) into v_unscheduled;
      if v_unscheduled is distinct from true then
        raise exception 'cron.unschedule returned false for existing jobid %',
          v_rotation_job;
      end if;
    exception when others then
      raise exception using
        errcode = sqlstate,
        message = format(
          'ash.start: could not replace pg_cron job "%s" (jobid %s): %s',
          'ash_rollup_gc', v_rotation_job, sqlerrm
        );
    end;
  end if;

  select cron.schedule(
    'ash_rollup_gc',
    '0 3 * * *',
    v_canonical_command
  ) into v_rotation_job;

  if not v_skip_nodename_update then
    update cron.job set nodename = '' where jobid = v_rotation_job;
  end if;

  job_type := 'rollup_gc';
  job_id := v_rotation_job;
  status := 'created';
  return next;

  -- Update sample_interval, enable sampling, reset skip counter.
  update ash.config
  set sample_interval = every,
    sampling_enabled = true,
    skipped_samples = 0
  where singleton;

  /*
   * Warn about pg_cron run history overhead.
   * At 1s sampling, cron.job_run_details adds ~95 MiB/day of WAL and grows
   * unbounded. pg_cron has no built-in purge — only cron.log_run = off
   * (disables entirely).
   */
  begin
    if current_setting('cron.log_run', true)::bool then
      raise notice
        'hint: pg_cron logs every sample to cron.job_run_details '
        '(~95 MiB/day of WAL at 1s).';
      raise notice
        'to disable: alter system set cron.log_run = off; '
        'then restart Postgres (cron.log_run is restart-only).';
      raise notice
        'or schedule periodic cleanup: delete from cron.job_run_details '
        'where end_time < now() - interval ''1 day'';';
    end if;
  exception when others then
    null; -- GUC not available
  end;

  return;
end;
$$;

-- Stop sampling: remove pg_cron jobs, disable sampling.
create or replace function ash.stop()
returns table (job_type text, job_id bigint, status text)
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_job record;
  v_unscheduled boolean;
  v_schema_owner text;
  v_cross_database_jobs text;
  v_foreign_jobs text;
begin
  if ash._in_recovery() then
    raise exception using
      errcode = '25006',
      message = 'cannot administer pg_ash on a standby: server is in '
        'recovery; pg_ash must be administered on the primary';
  end if;

  select owner_role.rolname
  into v_schema_owner
  from pg_catalog.pg_namespace as nsp
  join pg_catalog.pg_roles as owner_role on owner_role.oid = nsp.nspowner
  where nsp.nspname = 'ash';
  if current_user <> v_schema_owner then
    raise exception using
      errcode = 'insufficient_privilege',
      message = format(
        'ash.stop must be called as ash schema owner %I; '
        'current role is %I. Use SET ROLE %I and retry.',
        v_schema_owner,
        current_user,
        v_schema_owner
      );
  end if;

  if ash._pg_cron_available() then
    select string_agg(format('%I (jobid %s, database %I)',
      jobname, jobid, database), ', ' order by jobname, jobid)
    into v_cross_database_jobs
    from cron.job
    where username = current_user
      and database <> current_database()
      and jobname = any(array['ash_sampler', 'ash_rotation', 'ash_rollup_1m',
                             'ash_rollup_1h', 'ash_rollup_gc']);
    if v_cross_database_jobs is not null then
      raise exception using
        errcode = 'object_not_in_prerequisite_state',
        message = format(
          'ash.stop: managed job name(s) already target another database: '
          '%s. Rename or unschedule them deliberately before retrying; '
          'pg_cron job names are unique per role across databases.',
          v_cross_database_jobs
        );
    end if;
  end if;


  -- Mark sampling as disabled.
  update ash.config set sampling_enabled = false where singleton;

  -- If pg_cron is not available, just remind about external scheduler.
  if not ash._pg_cron_available() then
    job_type := 'info';
    job_id := null;
    status :=
      'pg_cron is not available in this database — stop your external scheduler '
      '(cron, systemd timer, loop script, etc.)';
    return next;
    return;
  end if;

  /*
   * A superuser schema owner can see jobs created by another role through an
   * older ash.start() or a manual scheduler call. Refuse to declare this
   * installation stopped while any such same-database managed-name row
   * survives. Non-superuser owners cannot see another role's cron.job rows,
   * so ash.start() is owner-bound above to prevent creating that state.
   */
  select string_agg(
    format(
      '%I (jobid %s, owner %I)',
      cron_job.jobname,
      cron_job.jobid,
      cron_job.username
    ),
    ', ' order by cron_job.jobname, cron_job.username, cron_job.jobid
  )
  into v_foreign_jobs
  from cron.job as cron_job
  where cron_job.jobname = any(array[
    'ash_sampler',
    'ash_rotation',
    'ash_rollup_1m',
    'ash_rollup_1h',
    'ash_rollup_gc'
  ])
    and cron_job.database = current_database()
    and cron_job.username <> v_schema_owner;
  if v_foreign_jobs is not null then
    raise exception using
      errcode = 'object_not_in_prerequisite_state',
      message = format(
        'ash.stop: managed pg_cron job(s) owned by another role still '
        'target this database: %s. Unschedule them as their owning role(s) '
        'before retrying.',
        v_foreign_jobs
      );
  end if;

  /*
   * Resolve absence before calling cron.unschedule(): pg_cron raises the same
   * generic error for an absent name that it uses for other lookup failures,
   * so an exception handler cannot safely distinguish idempotency from a real
   * failure. Scope every lookup to pg_cron's named-job uniqueness domain (the
   * current role), remove the exact jobid, and report a row only after a real
   * deletion.
   */
  for v_job in
    select
      managed.job_type,
      managed.job_name,
      cron_job.jobid
    from (
      values
        (1, 'sampler'::text, 'ash_sampler'::text),
        (2, 'rotation'::text, 'ash_rotation'::text),
        (3, 'rollup_1m'::text, 'ash_rollup_1m'::text),
        (4, 'rollup_1h'::text, 'ash_rollup_1h'::text),
        (5, 'rollup_gc'::text, 'ash_rollup_gc'::text)
    ) as managed(ordinal, job_type, job_name)
    left join cron.job as cron_job
      on cron_job.jobname = managed.job_name
     and cron_job.username = current_user
     and cron_job.database = current_database()
    order by managed.ordinal
  loop
    if v_job.jobid is null then
      continue;
    end if;

    begin
      select cron.unschedule(v_job.jobid) into v_unscheduled;
      if v_unscheduled is distinct from true then
        raise exception
          'cron.unschedule returned false for existing jobid %',
          v_job.jobid;
      end if;
    exception when others then
      raise exception using
        errcode = sqlstate,
        message = format(
          'ash.stop: could not unschedule pg_cron job "%s" '
          '(jobid %s): %s',
          v_job.job_name,
          v_job.jobid,
          sqlerrm
        );
    end;

    job_type := v_job.job_type;
    job_id := v_job.jobid;
    status := 'removed';
    return next;
  end loop;

  return;
end;
$$;

/*
 * Enable or disable debug logging in take_sample().
 * When enabled, every sampled session emits a RAISE LOG message:
 *   ash.take_sample: pid=NNN state=active wait_type=Client
 *   wait_event=ClientRead ...
 *
 * RAISE LOG goes to the server log only — never to the client.
 * It is independent of log_min_messages and client_min_messages.
 *
 * Usage:
 *   select ash.set_debug_logging(true);   -- enable
 *   select ash.set_debug_logging(false);  -- disable
 *   select ash.set_debug_logging();       -- show current state
 */
create or replace function ash.set_debug_logging(enabled bool default null)
returns text
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_current bool;
begin
  /*
   * NULL only reports the replicated setting and remains safe on a standby;
   * non-NULL arguments change state and must be run on the primary.
   */
  if enabled is not null and ash._in_recovery() then
    raise exception using
      errcode = '25006',
      message = 'cannot administer pg_ash on a standby: server is in '
        'recovery; pg_ash must be administered on the primary';
  end if;

  select debug_logging into v_current from ash.config where singleton;

  if enabled is null then
    return 'debug_logging = ' || v_current::text;
  end if;

  update ash.config set debug_logging = enabled where singleton;

  if enabled then
    return 'debug_logging enabled — each sampled session will emit RAISE LOG';
  else
    return 'debug_logging disabled';
  end if;
end;
$$;

/*
 * Change raw-ring persistence without ever altering the partitioned parent
 * or the logged rollup tables. Validation precedes the config update so an
 * invalid mode cannot change the operator's current setting.
 */
create or replace function ash.set_sample_persistence(mode text)
returns text
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_converted int;
  v_mode text := lower(btrim(set_sample_persistence.mode));
  v_summary text;
begin
  if v_mode is null or v_mode not in ('logged', 'unlogged') then
    raise exception using
      errcode = '22023',
      message = format(
        'ash.set_sample_persistence: mode must be logged or unlogged; got %L',
        set_sample_persistence.mode
      );
  end if;

  if ash._in_recovery() then
    raise exception using
      errcode = '25006',
      message = 'cannot administer pg_ash on a standby: server is in '
        'recovery; pg_ash must be administered on the primary';
  end if;

  update ash.config
  set sample_unlogged = (v_mode = 'unlogged')
  where singleton
    and sample_unlogged is distinct from (v_mode = 'unlogged');

  v_converted := ash._apply_sample_persistence();
  v_summary := format(
    'sample persistence: %s; %s partitions converted. Converting populated '
    'partitions rewrites them; in unlogged mode the raw sample ring will be '
    'empty after a crash or immediate shutdown.',
    v_mode,
    v_converted
  );

  raise notice '%', v_summary;
  return v_summary;
end;
$$;

-- Uninstall: stop jobs and drop schema.
create or replace function ash.uninstall(confirm text default null)
returns text
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_rec record;
  v_jobs_removed int := 0;
  v_schema_owner text;
begin
  if ash._in_recovery() then
    raise exception using
      errcode = '25006',
      message = 'cannot administer pg_ash on a standby: server is in '
        'recovery; pg_ash must be administered on the primary';
  end if;

  select owner_role.rolname
  into v_schema_owner
  from pg_catalog.pg_namespace as nsp
  join pg_catalog.pg_roles as owner_role on owner_role.oid = nsp.nspowner
  where nsp.nspname = 'ash';
  if current_user <> v_schema_owner then
    raise exception using
      errcode = 'insufficient_privilege',
      message = format(
        'ash.uninstall must be called as ash schema owner %I; '
        'current role is %I. Use SET ROLE %I and retry.',
        v_schema_owner,
        current_user,
        v_schema_owner
      );
  end if;

  if confirm is distinct from 'yes' then
    raise exception 'to uninstall pg_ash, call: select ash.uninstall(''yes'')';
  end if;

  -- Stop pg_cron jobs first.
  for v_rec in select * from ash.stop() loop
    if v_rec.status = 'removed' then
      v_jobs_removed := v_jobs_removed + 1;
    end if;
  end loop;

  -- Drop the schema.
  drop schema ash cascade;

  return format(
    'uninstalled: removed %s pg_cron jobs, dropped ash schema', v_jobs_removed);
end;
$$;


--------------------------------------------------------------------------------
-- STEP 5: Reader and diagnostic functions
--------------------------------------------------------------------------------

-- Helper to get every raw slot retained by the configured partition ring.
create or replace function ash._active_slots()
returns smallint[]
language sql
stable
set search_path = pg_catalog, ash
as $$
  select array(
    select
      ((config_row.current_slot - slot_offset.i
        + config_row.num_partitions) % config_row.num_partitions)::smallint
    from generate_series(
      0, config_row.num_partitions - 2
    ) as slot_offset(i)
    order by slot_offset.i
  )
  from ash.config as config_row
  where singleton
$$;

/*
 * Helper used by reader functions that accept a user-supplied interval.
 * Returns every raw slot still retained by the configured N-partition ring.
 * For intervals beyond (num_partitions - 2) * rotation_period, returns an
 * empty array so reader `slot = any(...)` JOINs naturally yield zero rows —
 * honoring the NOTICE's "older samples not available" promise (and avoiding
 * the int4-epoch underflow that would otherwise raise `integer out of
 * range`). A single NOTICE is emitted per transaction in that case so callers
 * get a clear signal instead of a silent empty set.
 * Deduplication uses a transaction-scoped GUC (ash.notice_oversized) so
 * multi-query readers (e.g. activity_summary) don't spam the log with one
 * NOTICE per partition/sub-query.
 *
 * NB: distinct name (not an overload of ash._active_slots()) because the
 * upgrade scripts re-create the zero-arg form on idempotent re-apply; an
 * overloaded pair would make bare ash._active_slots() ambiguous.
 */
create or replace function ash._active_slots_for(lookback interval)
returns smallint[]
language plpgsql
stable
set search_path = pg_catalog, ash
as $$
declare
  v_current_slot smallint;
  v_num_partitions smallint;
  v_rotation_period interval;
  v_raw_retention interval;
  v_already text;
begin
  select current_slot, num_partitions, rotation_period
    into v_current_slot, v_num_partitions, v_rotation_period
  from ash.config
  where singleton;

  v_raw_retention := (v_num_partitions - 2) * v_rotation_period;

  -- Negative interval is meaningless and would underflow `now() - lookback`
  -- past the int4 horizon downstream. Treat as out-of-window.
  if lookback is not null and lookback < interval '0' then
    v_already := current_setting('ash.notice_oversized', true);
    if v_already is null or v_already = '' then
      raise notice
        'requested interval % is negative; nothing to retrieve.',
        lookback;
      perform set_config('ash.notice_oversized', '1', true);
    end if;
    return array[]::smallint[];
  end if;

  if lookback is not null and lookback > v_raw_retention then
    -- Suppress duplicate NOTICEs within the same transaction. The GUC is
    -- set local to the current transaction and auto-resets on commit/rollback.
    v_already := current_setting('ash.notice_oversized', true);
    if v_already is null or v_already = '' then
      raise notice
        'requested interval % exceeds raw retention (%); only % completed '
        'partition(s) plus the current partial partition are retained. '
        'Shorten the interval, increase rotation_period, or rebuild with '
        'more partitions.',
        lookback, v_raw_retention, v_num_partitions - 2;
      perform set_config('ash.notice_oversized', '1', true);
    end if;
    /*
     * Honor the NOTICE: return no slots so reader JOINs (`slot = any(...)`)
     * yield empty. Without this, an absurd interval like '1000 years' clamps
     * v_min_ts to 0 and matches every retained sample, contradicting the
     * "older samples not available" promise. Callers wanting all retained
     * data should pass an interval <= raw_retention.
     */
    return array[]::smallint[];
  end if;

  /*
   * Slot enumeration must use the configured num_partitions and include every
   * retained raw slot, not just current+previous. Readers still filter by
   * sample_ts; the slot list only keeps the partition-pruning contract honest.
   */
  return array(
    select
      ((v_current_slot - slot_offset.i + v_num_partitions)
        % v_num_partitions)::smallint
    from generate_series(0, v_num_partitions - 2) as slot_offset(i)
    order by slot_offset.i
  );
end;
$$;

/*
 * Absolute-range counterpart to ash._active_slots_for(interval), used by
 * every _at reader (top_waits_at, samples_at, query_waits_at, etc.). Returns
 * the active slot set when the requested [since, until) range overlaps the
 * logical raw-retention boundary, and an empty array with a NOTICE when it
 * doesn't — restoring loud-warn
 * symmetry with the relative readers (#69). Without this, _at readers silently
 * returned 0 rows on absurd inputs (year 1000, year 3000) thanks to
 * ts_from_timestamptz()'s int4 clamp (#63), which was a UX regression vs the
 * interval path.
 *
 * Out-of-retention conditions (each emits the NOTICE and returns {}):
 *   * until   <= raw_retention_start (range entirely too old)
 *   * since >  now()                  (range entirely in the future)
 *
 * Importantly, an empty range (since >= until) inside the retained window
 * is NOT flagged — callers may legitimately ask for a zero-length window and
 * a NOTICE would be noise. Likewise nulls are passed through silently; the
 * reader's own WHERE clause filters them out as unknown comparisons.
 *
 * Shares the ash.notice_oversized transaction-scoped GUC with
 * _active_slots_for(interval) so multi-call readers (and the relative wrapper
 * chain delegating into _at) don't spam one NOTICE per sub-query.
 *
 * Readers must invoke this helper into a local variable in plpgsql (not as a
 * predicate inside language=sql bodies) — otherwise the planner can fold the
 * accompanying time predicate to false and skip the call entirely, losing the
 * NOTICE side-effect. See top_waits_at and friends for the established
 * pattern.
 */
create or replace function ash._active_slots_for_at(
  since timestamptz,
  until   timestamptz
)
returns smallint[]
language plpgsql
stable
set search_path = pg_catalog, ash
as $$
declare
  v_current_slot    smallint;
  v_num_partitions  smallint;
  v_rotation_period interval;
  v_rotated_at      timestamptz;
  v_now             timestamptz := now();
  v_raw_retention   interval;
  v_retention_start timestamptz;
  v_already         text;
begin
  select current_slot, num_partitions, rotation_period, rotated_at
    into v_current_slot, v_num_partitions, v_rotation_period, v_rotated_at
  from ash.config
  where singleton;

  v_raw_retention := (v_num_partitions - 2) * v_rotation_period;
  /*
   * Use the same stable, minute-aligned planning boundary as status() and the
   * tie guard. Delayed rotation can leave readable evidence older than the
   * nominal ring horizon, so never reject it: the usable boundary is the older
   * of physical coverage and configured capacity. With no samples, retain the
   * geometry fallback solely for the historical out-of-range NOTICE.
   */
  v_retention_start := coalesce(
    ash._raw_retention_start(),
    ash.ts_to_timestamptz(
      ash.ts_from_timestamptz(
        date_trunc('minute', v_rotated_at - v_raw_retention)
      )
    )
  );

  /*
   * Out-of-retention check. Skip when either bound is null (the reader's
   * own WHERE will yield empty without us needing to NOTICE) or when the
   * range is empty inside retention (legitimate degenerate query).
   */
  if since is not null and until is not null
     and (until <= v_retention_start or since > v_now) then
    v_already := current_setting('ash.notice_oversized', true);
    if v_already is null or v_already = '' then
      raise notice
        'requested range [%, %) lies outside the retained window '
        '(raw_retention_start .. now, i.e. [%, %)); only % completed '
        'partition(s) plus the current partial partition are retained. '
        'Adjust the range, increase rotation_period, or rebuild with more '
        'partitions.',
        since, until, v_retention_start, v_now, v_num_partitions - 2;
      perform set_config('ash.notice_oversized', '1', true);
    end if;
    return array[]::smallint[];
  end if;

  return array(
    select
      ((v_current_slot - slot_offset.i + v_num_partitions)
        % v_num_partitions)::smallint
    from generate_series(0, v_num_partitions - 2) as slot_offset(i)
    order by slot_offset.i
  );
end;
$$;

-- Status: diagnostic dashboard
create or replace function ash.status()
returns table (
  metric text,
  value text
)
language plpgsql
stable
set jit = off
set search_path = pg_catalog, ash
as $$
declare
  v_config record;
  v_last_sample_ts int4;
  v_samples_current int;
  v_samples_total int;
  v_wait_events int;
  v_query_ids int;
  v_rollup_1m_rows bigint;
  v_rollup_1h_rows bigint;
  v_rollup_1m_oldest int4;
  v_rollup_1m_newest int4;
  v_rollup_1h_oldest int4;
  v_rollup_1h_newest int4;
  v_in_recovery bool := ash._in_recovery();
  v_raw_readable bool := ash._raw_ring_readable();
begin
  if v_in_recovery then
    raise notice
      'ash.status: server is in recovery (standby); no sampling or rollup '
      'happens here, and sampling_enabled reflects the primary''s '
      'configuration rather than local activity';
  end if;

  -- Get config
  select * into v_config from ash.config where singleton;

  -- Last sample timestamp and partition counts (single scan; all unreadable on
  -- an unlogged ring during recovery — report them as unknown, not as zero, so
  -- nobody mistakes "cannot read" for "no samples").
  if v_raw_readable then
    select
      max(sample_ts),
      count(*) filter (where slot = v_config.current_slot),
      count(*)
    into v_last_sample_ts, v_samples_current, v_samples_total
    from ash.sample;
  else
    v_last_sample_ts := null;
    v_samples_current := null;
    v_samples_total := null;
  end if;

  -- Dictionary sizes
  select count(*) into v_wait_events from ash.wait_event_map;
  select count(*) into v_query_ids from ash.query_map_all;

  -- Rollup stats (handle tables not yet existing during upgrade)
  begin
    select count(*), min(ts), max(ts)
    into v_rollup_1m_rows, v_rollup_1m_oldest, v_rollup_1m_newest
    from ash.rollup_1m;

    select count(*), min(ts), max(ts)
    into v_rollup_1h_rows, v_rollup_1h_oldest, v_rollup_1h_newest
    from ash.rollup_1h;
  exception when undefined_table then
    v_rollup_1m_rows := 0;
    v_rollup_1h_rows := 0;
  end;

  metric := 'version'; value := coalesce(v_config.version, '1.0'); return next;
  metric := 'in_recovery'; value := v_in_recovery::text; return next;
  metric := 'color';
  value := case when ash._color_on() then 'on' else 'off' end;
  return next;
  metric := 'num_partitions'; value := v_config.num_partitions::text; return next;
  metric := 'sample_unlogged'; value := v_config.sample_unlogged::text; return next;
  metric := 'sampling_enabled'; value := v_config.sampling_enabled::text; return next;
  metric := 'skipped_samples'; value := v_config.skipped_samples::text; return next;
  metric := 'current_slot'; value := v_config.current_slot::text; return next;
  metric := 'sample_interval'; value := v_config.sample_interval::text; return next;
  metric := 'sample_interval_supported';
  value := (
    extract(epoch from v_config.sample_interval) between 1 and 60
    and extract(epoch from v_config.sample_interval)
      = trunc(extract(epoch from v_config.sample_interval))
  )::text;
  return next;
  metric := 'rotation_period'; value := v_config.rotation_period::text; return next;
  metric := 'rotation_period_contract';
  value := 'day-granular; minimum 1 day';
  return next;
  metric := 'raw_retention';
  value := ((v_config.num_partitions - 2) * v_config.rotation_period)::text
    || ' + current partial';
  return next;
  metric := 'include_bg_workers'; value := v_config.include_bg_workers::text; return next;
  metric := 'debug_logging'; value := v_config.debug_logging::text; return next;
  metric := 'missed_samples'; value := v_config.missed_samples::text; return next;
  /*
   * M-BUG-4: surface the counter of rows dropped by take_sample()'s inner
   * exception handler (CHECK violations and similar). Non-zero = silent
   * data loss occurred — check server log for the matching WARNINGs.
   */
  metric := 'insert_errors'; value := v_config.insert_errors::text; return next;
  metric := 'installed_at'; value := v_config.installed_at::text; return next;
  metric := 'rotated_at'; value := v_config.rotated_at::text; return next;
  metric := 'time_since_rotation';
  value := (now() - v_config.rotated_at)::text;
  return next;
  metric := 'consecutive_rotate_failures';
  value := v_config.consecutive_rotate_failures::text;
  return next;

  /*
   * Never say "no samples" when the truthful answer is "cannot read them from
   * here". On a standby with an unlogged ring the samples exist on the
   * primary; reporting absence would make a healthy sampler look dead, which
   * is the exact misreading these guards exist to prevent. Keep the row SHAPE
   * stable too — time_since_last_sample must not silently disappear — so
   * scrapers see a changed value rather than a missing metric.
   */
  if not v_raw_readable then
    metric := 'last_sample_ts';
    value := 'unknown (unlogged ring, in recovery)';
    return next;
    metric := 'time_since_last_sample';
    value := 'unknown (unlogged ring, in recovery)';
    return next;
  elsif v_last_sample_ts is not null then
    metric := 'last_sample_ts';
    value := ash.ts_to_timestamptz(v_last_sample_ts)::text;
    return next;
    metric := 'time_since_last_sample';
    value := (now() - ash.ts_to_timestamptz(v_last_sample_ts))::text;
    return next;
  else
    metric := 'last_sample_ts'; value := 'no samples'; return next;
    metric := 'time_since_last_sample'; value := 'no samples'; return next;
  end if;

  metric := 'samples_in_current_slot';
  value := coalesce(v_samples_current::text, 'unknown (unlogged ring, in recovery)');
  return next;
  metric := 'samples_total';
  value := coalesce(v_samples_total::text, 'unknown (unlogged ring, in recovery)');
  return next;
  metric := 'wait_event_map_count'; value := v_wait_events::text; return next;
  /*
   * M-BUG-6 / H-SEC-3: denominator tracks the 32 000 cap enforced in
   * _register_wait (stays within smallint's 32 767 ceiling so we don't
   * have to widen the id column / function signature).
   */
  metric := 'wait_event_map_utilization';
  value := round(v_wait_events::numeric / 32000 * 100, 2)::text || '%';
  return next;
  metric := 'register_wait_cap_hits';
  value := v_config.register_wait_cap_hits::text;
  return next;
  metric := 'query_map_count'; value := v_query_ids::text; return next;

  -- Rollup metrics
  metric := 'rollup_1m_rows'; value := coalesce(v_rollup_1m_rows, 0)::text; return next;

  if v_rollup_1m_oldest is not null then
    metric := 'rollup_1m_oldest';
    value := ash.ts_to_timestamptz(v_rollup_1m_oldest)::text;
    return next;
    metric := 'rollup_1m_newest';
    value := ash.ts_to_timestamptz(v_rollup_1m_newest)::text;
    return next;
  end if;

  metric := 'rollup_1m_retention';
  value := v_config.rollup_1m_retention_days || ' days';
  return next;
  metric := 'rollup_1h_rows'; value := coalesce(v_rollup_1h_rows, 0)::text; return next;

  if v_rollup_1h_oldest is not null then
    metric := 'rollup_1h_oldest';
    value := ash.ts_to_timestamptz(v_rollup_1h_oldest)::text;
    return next;
    metric := 'rollup_1h_newest';
    value := ash.ts_to_timestamptz(v_rollup_1h_newest)::text;
    return next;
  end if;

  metric := 'rollup_1h_retention';
  value := v_config.rollup_1h_retention_days || ' days';
  return next;

  if v_config.last_rollup_1m_ts is not null then
    metric := 'last_rollup_1m_ts';
    value := ash.ts_to_timestamptz(v_config.last_rollup_1m_ts)::text;
    return next;
  end if;

  if v_config.last_rollup_1h_ts is not null then
    metric := 'last_rollup_1h_ts';
    value := ash.ts_to_timestamptz(v_config.last_rollup_1h_ts)::text;
    return next;
  end if;

  /*
   * Retention-start boundaries (2.0): raw_retention_start is the reusable,
   * minute-aligned loss boundary (the older of ring capacity and retained
   * evidence); rollup starts are their physical oldest rows. Callers can plan
   * windows before querying. NULL when the source holds no data yet.
   */
  metric := 'raw_retention_start';
  value := case
    when not v_raw_readable then 'unknown (unlogged ring, in recovery)'
    else coalesce(ash._raw_retention_start()::text, 'no samples')
  end;
  return next;
  metric := 'rollup_1m_retention_start';
  value := coalesce(
    case when v_rollup_1m_oldest is not null
         then ash.ts_to_timestamptz(v_rollup_1m_oldest)::text end,
    'no rollups'
  );
  return next;
  metric := 'rollup_1h_retention_start';
  value := coalesce(
    case when v_rollup_1h_oldest is not null
         then ash.ts_to_timestamptz(v_rollup_1h_oldest)::text end,
    'no rollups'
  );
  return next;

  /*
   * Epoch overflow horizon (issue #37): sample_ts is int4 seconds since
   * 2026-01-01 UTC and int4 is exhausted circa 2094-01-19 — at which point
   * the ::int4 cast in take_sample() raises ERROR and sampling hard-fails
   * (no silent wrap). Surface remaining seconds so operators can plan the
   * bigint migration well before the horizon. Value goes negative past the
   * horizon (by design — indicates how long ago sampling would have stopped).
   */
  metric := 'epoch_seconds_remaining';
  value := (
    2147483647::bigint - extract(epoch from (now() - ash.epoch()))::bigint
  )::text;
  return next;

  -- pg_cron status if available.
  if ash._pg_cron_available() then
    metric := 'pg_cron_available'; value := 'yes'; return next;
    /*
     * Issue #61: cron.job is owned by the pg_cron extension and requires
     * USAGE on schema cron + SELECT on cron.job. Monitoring roles granted
     * only ash.* readers will hit insufficient_privilege here, which used
     * to abort status() entirely. Catch and surface a single fallback row
     * so operators can see *why* cron details are missing.
     */
    begin
      for metric, value in
        select 'cron_job_' || jobname,
           format('id=%s, schedule=%s, active=%s', jobid, schedule, active)
        from cron.job
        where jobname in (
          'ash_sampler', 'ash_rotation',
          'ash_rollup_1m', 'ash_rollup_1h', 'ash_rollup_gc'
        )
      loop
        return next;
      end loop;
      -- Schema/table grants do not reveal the owner's jobs through cron RLS.
      if pg_catalog.row_security_active('cron.job'::regclass)
         and current_user <> pg_catalog.pg_get_userbyid(
           (select nspowner from pg_catalog.pg_namespace where nspname = 'ash')
         ) then
        metric := 'cron_jobs';
        value := '<cron.job visibility is limited by row-level security; '
          'missing rows do not mean jobs are stopped. '
          'Ask the pg_ash owner to inspect scheduling.>';
        return next;
      end if;
    exception when insufficient_privilege then
      metric := 'cron_jobs';
      value := format(
        '<no cron.job access; ask an administrator for USAGE ON SCHEMA cron '
        'and SELECT ON cron.job for %I; row-level security may still hide jobs>',
        current_user
      );
      return next;
    end;
  else
    metric := 'pg_cron_available'; value := 'no (use external scheduler)'; return next;
  end if;

  return;
end;
$$;

--------------------------------------------------------------------------------
-- STEP 6: Rollup tables and functions
--------------------------------------------------------------------------------

/*
 * Minute-level rollup: aggregated samples per minute per database.
 * Survives raw partition rotation. Retained per rollup_1m_retention_days.
 */
create table if not exists ash.rollup_1m (
  ts              int4 not null,     -- minute-aligned epoch offset
  datid           oid not null,
  samples         smallint not null, -- count of raw samples in this minute (max 60)
  peak_backends   smallint not null, -- max per-database active backends in any
                                     -- single sample within this minute
  wait_counts     int4[] not null,   -- [wait_id, count, wait_id, count, ...]
  query_counts    int8[] not null,   -- [query_id, count, query_id, count, ...]
  primary key (ts, datid)
);

/*
 * Hourly rollup: aggregated from minute rollups.
 * Retained per rollup_1h_retention_days (default 5 years).
 */
create table if not exists ash.rollup_1h (
  ts              int4 not null,     -- hour-aligned epoch offset
  datid           oid not null,
  samples         smallint not null, -- sum of minute samples (max 3600)
  peak_backends   smallint not null, -- max per-database peak across the hour
  wait_counts     int4[] not null,
  query_counts    int8[] not null,
  minute_counts   int4[],            -- 60-slot per-minute total activity counts:
                                     -- element i = sum of wait_counts counts of the
                                     -- rollup_1m row at ts + (i-1)*60; NULL element =
                                     -- no stored rollup_1m row for that minute.
                                     -- A valid array preserves minute-grain totals.
                                     -- NULL/invalid column = legacy or incomplete
                                     -- detail; readers use one disclosed hour-grain
                                     -- datum instead of synthesizing 60 observations.
  primary key (ts, datid)
);

-- Upgrade path: pre-2.0 installs created rollup_1h without minute_counts.
alter table ash.rollup_1h
  add column if not exists minute_counts int4[];

/*
 * A minute_counts array is usable only when all 60 slots are represented and
 * its non-NULL elements preserve the exact hourly activity total. NULL slots
 * can be legitimate because the storage model writes no row for both an idle
 * minute and an uncovered minute (#137); equality, not physical row count, is
 * the strongest invariant the stored data can prove.
 */
create or replace function ash._minute_counts_valid(
  minute_counts int4[],
  wait_counts int4[]
)
returns boolean
language sql
immutable
set search_path = pg_catalog, ash
as $$
  select coalesce(
    cardinality(minute_counts) = 60
    and (
      select coalesce(sum(minute_count), 0)
      from unnest(minute_counts) as minute_count
    ) = (
      select coalesce(sum(wait_counts[pos + 1]), 0)
      from generate_subscripts(wait_counts, 1) as pos
      where pos % 2 = 1
    ),
    false
  )
$$;

/*
 * Upgrade backfill: reconstruct minute_counts for legacy rollup_1h rows whose
 * hour is still covered by rollup_1m (per-minute detail survives there for
 * rollup_1m_retention_days). A candidate is accepted only when it preserves
 * the hourly total. Older hours and partial candidates that fail that
 * invariant keep minute_counts NULL and readers disclose hour grain. Re-apply
 * also repairs partial arrays written by earlier 2.0 beta installers.
 */
update ash.rollup_1h as rollup_hour
set minute_counts = null
where rollup_hour.minute_counts is not null
  and not ash._minute_counts_valid(
    rollup_hour.minute_counts,
    rollup_hour.wait_counts
  );

with candidates as (
  select
    rollup_hour.ts,
    rollup_hour.datid,
    rollup_hour.wait_counts,
    (
      select array_agg(minute_total.total order by minute_series.idx)
      from generate_series(0, 59) as minute_series(idx)
      left join lateral (
        select (
          select coalesce(sum(rollup_min.wait_counts[sub + 1]), 0)::int4
          from generate_subscripts(rollup_min.wait_counts, 1) as sub
          where sub % 2 = 1
        ) as total
        from ash.rollup_1m as rollup_min
        where rollup_min.datid = rollup_hour.datid
          and rollup_min.ts = rollup_hour.ts + minute_series.idx * 60
      ) as minute_total on true
    ) as minute_counts
  from ash.rollup_1h as rollup_hour
  where rollup_hour.minute_counts is null
    and exists (
      select
      from ash.rollup_1m as rollup_min
      where rollup_min.datid = rollup_hour.datid
        and rollup_min.ts >= rollup_hour.ts
        and rollup_min.ts < rollup_hour.ts + 3600
    )
)
update ash.rollup_1h as rollup_hour
set minute_counts = candidates.minute_counts
from candidates
where rollup_hour.ts = candidates.ts
  and rollup_hour.datid = candidates.datid
  and ash._minute_counts_valid(
    candidates.minute_counts,
    candidates.wait_counts
  );

/*
 * Array concatenation aggregates: flat-concatenate arrays of varying lengths.
 * PostgreSQL's built-in array_agg() on arrays requires equal dimensions and
 * produces a multi-dimensional result. These use array_cat() to produce a
 * flat 1-D result, which _merge_wait_counts/_merge_query_counts expect.
 */
do $$
begin
  if not exists (
    select from pg_proc as proc
    join pg_namespace as nsp on nsp.oid = proc.pronamespace
    where nsp.nspname = 'ash' and proc.proname = '_int4_array_cat_agg'
      and proc.prokind = 'a'
  ) then
    create aggregate ash._int4_array_cat_agg(int4[]) (
      sfunc = array_cat,
      stype = int4[],
      initcond = '{}'
    );
  end if;

  if not exists (
    select from pg_proc as proc
    join pg_namespace as nsp on nsp.oid = proc.pronamespace
    where nsp.nspname = 'ash' and proc.proname = '_int8_array_cat_agg'
      and proc.prokind = 'a'
  ) then
    create aggregate ash._int8_array_cat_agg(int8[]) (
      sfunc = array_cat,
      stype = int8[],
      initcond = '{}'
    );
  end if;
end $$;

/*
 * Merge multiple wait_counts arrays: sum counts for matching wait_ids.
 * Input: flat int4[] from _int4_array_cat_agg(wait_counts) — concatenated
 * pairs into one flat array. The function extracts id/count pairs
 * by position parity, groups by id, sums counts, and re-interleaves.
 * Uses CROSS JOIN LATERAL (VALUES ...) for correct pair ordering
 * (avoids the ORDER BY v DESC bug that swaps id/count when count > id).
 */
create or replace function ash._merge_wait_counts(flat int4[])
returns int4[]
language sql
immutable
parallel safe
set search_path = pg_catalog, ash
as $$
  with numbered as (
    select row_number() over () as pos, val
    from unnest(flat) as val
  ),
  pairs as (
    select id_elem.val as id, count_elem.val as cnt
    from numbered as id_elem
    join numbered as count_elem on count_elem.pos = id_elem.pos + 1
    where id_elem.pos % 2 = 1
  ),
  merged as (
    select id, sum(cnt)::int4 as total,
           row_number() over (order by sum(cnt) desc, id asc) as rn
    from pairs
    group by id
  ),
  interleaved as (
    select v, rn, sub
    from merged
    cross join lateral (values (1, id), (2, total)) as pair(sub, v)
  )
  select coalesce(
    array_agg(v order by rn, sub),
    '{}'::int4[]
  )
  from interleaved
$$;

/*
 * Merge multiple query_counts arrays: identical logic to _merge_wait_counts
 * above, but int8 typed. Kept separate for type safety (no polymorphic
 * overhead).
 */
create or replace function ash._merge_query_counts(flat int8[])
returns int8[]
language sql
immutable
parallel safe
set search_path = pg_catalog, ash
as $$
  with numbered as (
    select row_number() over () as pos, val
    from unnest(flat) as val
  ),
  pairs as (
    select id_elem.val as id, count_elem.val as cnt
    from numbered as id_elem
    join numbered as count_elem on count_elem.pos = id_elem.pos + 1
    where id_elem.pos % 2 = 1
  ),
  merged as (
    select id, sum(cnt)::int8 as total,
           row_number() over (order by sum(cnt) desc, id asc) as rn
    from pairs
    group by id
  ),
  interleaved as (
    select v, rn, sub
    from merged
    cross join lateral (values (1, id), (2, total)) as pair(sub, v)
  )
  select coalesce(
    array_agg(v order by rn, sub),
    '{}'::int8[]
  )
  from interleaved
$$;

/*
 * Truncate a paired array to top N entries by count.
 * Preserves [id, count] pairing correctly.
 */
create or replace function ash._truncate_pairs(arr int8[], n int)
returns int8[]
language sql
immutable
parallel safe
set search_path = pg_catalog, ash
as $$
  with numbered as (
    select row_number() over () as pos, val
    from unnest(arr) as val
  ),
  pairs as (
    select id_elem.val as id, count_elem.val as cnt
    from numbered as id_elem
    join numbered as count_elem on count_elem.pos = id_elem.pos + 1
    where id_elem.pos % 2 = 1
  ),
  top_n as (
    select id, cnt,
           row_number() over (order by cnt desc, id asc) as rn
    from pairs
    order by cnt desc, id asc
    limit n
  ),
  interleaved as (
    select v, rn, sub
    from top_n
    cross join lateral (values (1, id), (2, cnt)) as pair(sub, v)
  )
  select coalesce(
    array_agg(v order by rn, sub),
    '{}'::int8[]
  )
  from interleaved
$$;

/*
 * Rollup minute: watermark-based aggregation of raw samples into minute
 * rollups. Processes all unprocessed complete minutes up to batch_limit.
 * Idempotent via ON CONFLICT DO UPDATE (upsert).
 */
create or replace function ash.rollup_minute(
  batch_limit int default 60  -- max minutes to catch up per call
)
returns int
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_last_ts int4;
  v_now_minute_ts int4;
  v_minute_start int4;
  v_minute_end int4;
  v_batch_remaining int;
  v_total int := 0;
  v_count int;
  v_min_backend_seconds smallint;
  v_has_later_data bool;
  v_gap_count int := 0;
  v_first_gap_ts int4;
  v_last_gap_ts int4;
  v_sampler_lock_acquired bool := false;
begin
  if ash._in_recovery() then
    raise notice
      'ash.rollup_minute: server is in recovery (standby); '
      'pg_ash writes only on a primary';
    return 0;
  end if;

  /*
   * Acquire rollup lock (xact-level). Rollup operations serialize with each
   * other, and rebuild_partitions's drain poll waits on this objid.
   */
  if not pg_try_advisory_xact_lock(
       hashtext('pg_ash')::int4,
       hashtext('pg_ash_rollup')::int4
     ) then
    return 0;
  end if;

  v_batch_remaining := batch_limit;

  select last_rollup_1m_ts, rollup_min_backend_seconds
  into v_last_ts, v_min_backend_seconds
  from ash.config where singleton;

  /*
   * Drain in-flight samplers before choosing the "complete minute" boundary.
   * take_sample() reads the clock after acquiring its transaction-level lock.
   * It can still delay INSERT or commit across a minute boundary. This drain
   * keeps the watermark behind such uncommitted samples (#81).
   */
  if not pg_try_advisory_lock(
       hashtext('pg_ash')::int4,
       hashtext('pg_ash_sampler')::int4
     ) then
    return 0;
  end if;
  v_sampler_lock_acquired := true;

  begin
    /*
     * Current minute boundary (only process *complete* minutes). This is
     * computed after the sampler drain, so future samplers cannot commit rows
     * with sample_ts older than this boundary.
     */
    v_now_minute_ts := ash.ts_from_timestamptz(date_trunc('minute', now(), 'UTC'));

    perform pg_advisory_unlock(
      hashtext('pg_ash')::int4,
      hashtext('pg_ash_sampler')::int4
    );
    v_sampler_lock_acquired := false;
  exception when others then
    if v_sampler_lock_acquired then
      perform pg_advisory_unlock(
        hashtext('pg_ash')::int4,
        hashtext('pg_ash_sampler')::int4
      );
    end if;
    raise;
  end;

  -- Initialize watermark if NULL (first run after install or upgrade).
  if v_last_ts is null then
    select (min(sample_ts) / 60) * 60
    into v_last_ts
    from ash.sample;

    if v_last_ts is null then
      return 0;  -- no samples at all
    end if;
  end if;

  -- Process each unprocessed complete minute.
  v_minute_start := v_last_ts;

  while v_minute_start < v_now_minute_ts and v_batch_remaining > 0 loop
    v_minute_end := v_minute_start + 60;

    /*
     * Decode samples once, then aggregate wait_counts and query_counts
     * together. Previous version decoded samples 3x per datid (outer + 2
     * correlated subqueries). We walk the packed data[] array inline (same
     * pattern as ash.samples()) rather than calling ash.decode_sample(), so
     * we can group directly on the canonical wait_event_map.id (negative
     * markers in data[]). Grouping on wait_event text would collapse states
     * (e.g., ClientRead under 'active' vs 'idle in transaction') and
     * double-count via the unique (state, type, event) rows in
     * wait_event_map.
     */
    insert into ash.rollup_1m (
      ts, datid, samples, peak_backends, wait_counts, query_counts
    )
    with decoded as (
      select
        sample_row.datid,
        sample_row.sample_ts,
        sample_row.active_count,
        sample_row.slot,
        -(sample_row.data[data_idx]::bigint) as wait_id,
        sample_row.data[data_idx + 2 + backend.n] as map_id
      from ash.sample as sample_row
      cross join generate_subscripts(sample_row.data, 1) as data_idx
      cross join generate_series(
        0, greatest(sample_row.data[data_idx + 1] - 1, -1)
      ) as backend(n)
      where sample_row.sample_ts >= v_minute_start
        and sample_row.sample_ts < v_minute_end
        and sample_row.data[data_idx] < 0
        and data_idx + 1 <= array_length(sample_row.data, 1)
        and data_idx + 2 + backend.n <= array_length(sample_row.data, 1)
    ),
    base as (
      select
        datid,
        count(distinct sample_ts)::smallint as samples,
        max(active_count)::smallint as peak_backends
      from decoded
      group by datid
    ),
    wait_agg as (
      /*
       * Aggregate by canonical wait_event_map.id (includes state).
       * Joining on wait_event text would match multiple map rows when the
       * same (type, event) exists under multiple states (e.g., ClientRead
       * under both 'active' and 'idle in transaction') and double-count.
       */
      select
        decoded.datid,
        decoded.wait_id::int4 as wait_id,
        count(*)::int4 as cnt,
        row_number() over (
          partition by decoded.datid
          order by count(*) desc, decoded.wait_id asc
        ) as rn
      from decoded
      -- int4[] wait_counts cannot store +2147483648 from an unmapped INT4_MIN marker.
      where decoded.wait_id <= 2147483647
      group by decoded.datid, decoded.wait_id
    ),
    wait_interleaved as (
      select datid, v, rn, sub
      from wait_agg
      cross join lateral (values (1, wait_id), (2, cnt)) as pair(sub, v)
    ),
    wait_arrays as (
      select
        datid,
        coalesce(array_agg(v order by rn, sub), '{}'::int4[]) as wait_counts
      from wait_interleaved
      group by datid
    ),
    query_agg as (
      /*
       * Resolve map_id -> query_id via the per-slot query_map partition.
       * map_id = 0 is the sentinel for "no query_id" and is skipped.
       */
      select
        decoded.datid,
        query_map.query_id,
        count(*)::int8 as cnt,
        row_number() over (
          partition by decoded.datid
          order by count(*) desc, query_map.query_id asc
        ) as rn
      from decoded
      join ash.query_map_all as query_map
        on query_map.slot = decoded.slot and query_map.id = decoded.map_id
      where decoded.map_id <> 0
        and query_map.query_id is not null
      group by decoded.datid, query_map.query_id
      having count(*) >= v_min_backend_seconds
    ),
    query_top as (
      select datid, query_id, cnt, rn
      from query_agg
      where rn <= 100
    ),
    query_interleaved as (
      select datid, v, rn, sub
      from query_top
      cross join lateral (values (1, query_id), (2, cnt)) as pair(sub, v)
    ),
    query_arrays as (
      select
        datid,
        coalesce(array_agg(v order by rn, sub), '{}'::int8[]) as query_counts
      from query_interleaved
      group by datid
    )
    select
      v_minute_start,
      base.datid,
      base.samples,
      base.peak_backends,
      coalesce(wait_arrays.wait_counts, '{}'::int4[]),
      coalesce(query_arrays.query_counts, '{}'::int8[])
    from base
    left join wait_arrays on wait_arrays.datid = base.datid
    left join query_arrays on query_arrays.datid = base.datid
    on conflict (ts, datid) do update set
      samples = excluded.samples,
      peak_backends = excluded.peak_backends,
      wait_counts = excluded.wait_counts,
      query_counts = excluded.query_counts;

    get diagnostics v_count = row_count;

    -- Gap detection: no samples for this minute but later data exists.
    if v_count = 0 then
      select exists (
        select from ash.sample where sample_ts >= v_minute_end
      ) into v_has_later_data;

      if v_has_later_data then
        if v_gap_count = 0 then
          v_first_gap_ts := v_minute_start;
        end if;
        v_last_gap_ts := v_minute_start;
        v_gap_count := v_gap_count + 1;
      end if;
    end if;

    -- One loop iteration processes one minute, independent of datid row count.
    v_total := v_total + 1;

    -- Advance watermark transactionally.
    update ash.config
    set last_rollup_1m_ts = v_minute_end
    where singleton;

    v_minute_start := v_minute_end;
    v_batch_remaining := v_batch_remaining - 1;
  end loop;

  if v_gap_count = 1 then
    raise warning
      'ash.rollup_minute: gap at minute % — no samples but later data '
      'exists (data may have rotated before rollup)',
      ash.ts_to_timestamptz(v_first_gap_ts);
  elsif v_gap_count > 1 then
    raise warning
      'ash.rollup_minute: % gap minutes between % and % — no samples but '
      'later data exists (data may have rotated before rollup)',
      v_gap_count,
      ash.ts_to_timestamptz(v_first_gap_ts),
      ash.ts_to_timestamptz(v_last_gap_ts);
  end if;

  return v_total;
end;
$$;

/*
 * Rollup hour: aggregate minute rollups into hourly rollups.
 * Watermark-based, idempotent via upsert.
 */
create or replace function ash.rollup_hour()
returns int
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_last_ts int4;
  v_last_1m_ts int4;
  v_now_hour_ts int4;
  v_hour_start int4;
  v_hour_end int4;
  v_batch_limit int := 24;
  v_total int := 0;
begin
  if ash._in_recovery() then
    raise notice
      'ash.rollup_hour: server is in recovery (standby); '
      'pg_ash writes only on a primary';
    return 0;
  end if;

  /*
   * Wait for the shared rollup lock instead of skipping. The hourly pg_cron
   * job runs at minute 1, when the every-minute worker also fires; a try-lock
   * here could lose that race every hour and starve hourly aggregation.
   */
  perform pg_advisory_xact_lock(
    hashtext('pg_ash')::int4,
    hashtext('pg_ash_rollup')::int4
  );

  select last_rollup_1h_ts, last_rollup_1m_ts
  into v_last_ts, v_last_1m_ts
  from ash.config where singleton;

  v_now_hour_ts := ash.ts_from_timestamptz(date_trunc('hour', now(), 'UTC'));

  if v_last_ts is null then
    select (min(ts) / 3600) * 3600 into v_last_ts from ash.rollup_1m;

    if v_last_ts is null then
      return 0;
    end if;
  end if;

  v_hour_start := v_last_ts;

  while v_hour_start < v_now_hour_ts and v_batch_limit > 0 loop
    v_hour_end := v_hour_start + 3600;

    /*
     * The minute watermark is the authoritative completion boundary. The
     * blocking lock above observes a completed in-flight minute rollup, while
     * this guard also protects manual/external calls and missing coverage:
     * defer without inserting or advancing rather than seal a partial hour.
     */
    if v_last_1m_ts is null or v_last_1m_ts < v_hour_end then
      exit;
    end if;

    insert into ash.rollup_1h (
      ts, datid, samples, peak_backends, wait_counts, query_counts,
      minute_counts
    )
    with minute_rollup as (
      select datid, ts, samples, peak_backends, wait_counts, query_counts,
             -- per-minute total activity count = sum of the wait_counts counts
             (select coalesce(sum(wait_counts[sub + 1]), 0)::int4
              from generate_subscripts(wait_counts, 1) as sub
              where sub % 2 = 1) as minute_total
      from ash.rollup_1m
      where ts >= v_hour_start and ts < v_hour_end
    )
    select
      v_hour_start,
      minute_rollup.datid,
      sum(minute_rollup.samples)::smallint,
      max(minute_rollup.peak_backends)::smallint,
      ash._merge_wait_counts(
        ash._int4_array_cat_agg(minute_rollup.wait_counts)
          filter (where minute_rollup.wait_counts <> '{}')
      ),
      ash._truncate_pairs(
        ash._merge_query_counts(
          ash._int8_array_cat_agg(minute_rollup.query_counts)
            filter (where minute_rollup.query_counts <> '{}')
        ),
        100  -- top 100 queries per hour
      ),
      /*
       * 60-slot per-minute totals (NULL element = minute without a rollup_1m
       * row); lets rollup_1h-backed readers keep the exact minute-grain
       * peak_aas / p99_aas.
       */
      (select array_agg(minute_slot.minute_total order by minute_series.idx)
       from generate_series(0, 59) as minute_series(idx)
       left join minute_rollup as minute_slot
         on minute_slot.datid = minute_rollup.datid
         and minute_slot.ts = v_hour_start + minute_series.idx * 60)
    from minute_rollup
    group by minute_rollup.datid
    on conflict (ts, datid) do update set
      samples = excluded.samples,
      peak_backends = excluded.peak_backends,
      wait_counts = excluded.wait_counts,
      query_counts = excluded.query_counts,
      minute_counts = excluded.minute_counts;

    -- One loop iteration processes one hour, independent of datid row count.
    v_total := v_total + 1;

    update ash.config
    set last_rollup_1h_ts = v_hour_end
    where singleton;

    v_hour_start := v_hour_end;
    v_batch_limit := v_batch_limit - 1;
  end loop;

  return v_total;
end;
$$;

-- Rollup cleanup: delete expired rows based on retention config.
create or replace function ash.rollup_cleanup()
returns text
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_1m_deleted int;
  v_1h_deleted int;
  v_1m_retention int;
  v_1h_retention int;
  v_cutoff_1m int4;
  v_cutoff_1h int4;
  v_last_1h_ts int4;
begin
  if ash._in_recovery() then
    raise notice
      'ash.rollup_cleanup: server is in recovery (standby); '
      'pg_ash writes only on a primary';
    return 'skipped: server is in recovery (standby); '
      'pg_ash writes only on a primary';
  end if;

  /*
   * Acquire rollup lock (xact-level). Shares the kind with rollup_minute
   * and rollup_hour so cleanup can't delete rows that an in-flight rollup
   * is upserting into. Also visible to rebuild_partitions's drain poll.
   */
  if not pg_try_advisory_xact_lock(
       hashtext('pg_ash')::int4,
       hashtext('pg_ash_rollup')::int4
     ) then
    return 'cleanup: skipped — another rollup operation in progress';
  end if;

  select rollup_1m_retention_days, rollup_1h_retention_days, last_rollup_1h_ts
  into v_1m_retention, v_1h_retention, v_last_1h_ts
  from ash.config where singleton;

  v_cutoff_1m := ash.ts_from_timestamptz(
    now() - (v_1m_retention || ' days')::interval
  );
  v_cutoff_1h := ash.ts_from_timestamptz(
    now() - (v_1h_retention || ' days')::interval
  );

  -- Keep pending hourly input after downtime. An expired hour needs no input.
  delete from ash.rollup_1m
  where ts < v_cutoff_1m
    and (ts < v_last_1h_ts or (ts / 3600) * 3600 < v_cutoff_1h);
  get diagnostics v_1m_deleted = row_count;

  delete from ash.rollup_1h where ts < v_cutoff_1h;
  get diagnostics v_1h_deleted = row_count;

  return format('cleanup: deleted %s minute rows, %s hourly rows',
    v_1m_deleted, v_1h_deleted);
end;
$$;

/*
 * CALL-able maintenance procedures.
 *
 * Load balancers and query proxies may route by statement kind, treating a
 * SELECT of a writer function as a read and sending it to a read-only replica.
 * CALL is unambiguously a write, and procedures are the semantically correct
 * construct for routines invoked for their side effects.
 *
 * Transaction control is deliberately deferred to issue #228. These routines
 * rely on transaction-scoped advisory locks, which a COMMIT would release.
 */
create or replace procedure ash.run_take_sample()
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_result int;
begin
  select ash.take_sample() into v_result;
  raise notice 'ash.run_take_sample: %', v_result;
end;
$$;

comment on procedure ash.run_take_sample() is
  'CALL-able form of ash.take_sample(); exists so query routers cannot mistake a writer for a read.';

create or replace procedure ash.run_rotate()
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_result text;
begin
  select ash.rotate() into v_result;
  raise notice 'ash.run_rotate: %', v_result;
end;
$$;

comment on procedure ash.run_rotate() is
  'CALL-able form of ash.rotate(); exists so query routers cannot mistake a writer for a read.';

create or replace procedure ash.run_rollup_minute(batch_limit int default 60)
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_result int;
begin
  select ash.rollup_minute(batch_limit) into v_result;
  raise notice 'ash.run_rollup_minute: %', v_result;
end;
$$;

comment on procedure ash.run_rollup_minute(int) is
  'CALL-able form of ash.rollup_minute(int); exists so query routers cannot mistake a writer for a read.';

create or replace procedure ash.run_rollup_hour()
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_result int;
begin
  select ash.rollup_hour() into v_result;
  raise notice 'ash.run_rollup_hour: %', v_result;
end;
$$;

comment on procedure ash.run_rollup_hour() is
  'CALL-able form of ash.rollup_hour(); exists so query routers cannot mistake a writer for a read.';

create or replace procedure ash.run_rollup_cleanup()
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_result text;
begin
  select ash.rollup_cleanup() into v_result;
  raise notice 'ash.run_rollup_cleanup: %', v_result;
end;
$$;

comment on procedure ash.run_rollup_cleanup() is
  'CALL-able form of ash.rollup_cleanup(); exists so query routers cannot mistake a writer for a read.';

drop function if exists ash.aas_summary(interval);
drop function if exists ash.aas_summary_at(timestamptz, timestamptz);
drop function if exists ash.aas_waits(interval, text, int);
drop function if exists ash.aas_waits_at(timestamptz, timestamptz, text, int);
drop function if exists ash.aas_queries(interval, int);
drop function if exists ash.aas_queries_at(timestamptz, timestamptz, int);

/*
 * Until samples and rollups persist weighted backend time, one retained
 * history must use one cadence. Protect direct config writes as well as
 * start(), and do not silently delete or reinterpret an older installation.
 */
create or replace function ash._validate_sample_interval_update()
returns trigger
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_seconds numeric := extract(epoch from new.sample_interval);
begin
  if v_seconds is null or v_seconds < 1 or v_seconds > 60
     or v_seconds <> trunc(v_seconds) then
    raise exception using
      errcode = '23514',
      message = 'pg_ash: sample_interval must be 1 to 60 whole seconds';
  end if;

  if tg_op = 'UPDATE' then
    if new.sample_interval = old.sample_interval then
      return new;
    end if;
  elsif exists (select from ash.config where singleton) then
    -- Installer re-apply uses INSERT ... ON CONFLICT DO NOTHING.
    return new;
  end if;

  /* A retained row committed after a repeatable snapshot could be invisible. */
  if current_setting('transaction_isolation') <> 'read committed' then
    raise exception using
      errcode = '55000',
      message = 'pg_ash: change sample_interval in a READ COMMITTED transaction',
      hint = 'Commit the current transaction and retry at READ COMMITTED.';
  end if;

  /*
   * The config row is already locked by UPDATE. Never wait for an active
   * sampler or history writer that could in turn need that row. Table locks
   * also cover direct INSERTs and remain held until transaction end, so a
   * history-empty check cannot race with a concurrent writer.
   */
  if not pg_try_advisory_xact_lock(
    hashtext('pg_ash')::int4,
    hashtext('pg_ash_sampler')::int4
  ) then
    raise exception using
      errcode = '55P03',
      message = 'pg_ash: sampler is active; retry the sample_interval change';
  end if;
  lock table ash.sample, ash.rollup_1m, ash.rollup_1h in share mode nowait;

  if exists (select from ash.sample)
     or exists (select from ash.rollup_1m)
     or exists (select from ash.rollup_1h) then
    raise exception using
      errcode = '55000',
      message = 'pg_ash: cannot change sample_interval while retained history exists',
      hint = 'Keep the current cadence. To start a new cadence, explicitly archive '
        'and remove all raw, minute-rollup, and hour-rollup history first; '
        'pg_ash never removes history automatically for a cadence change.';
  end if;
  return new;
end;
$$;

drop trigger if exists config_validate_sample_interval on ash.config;
create trigger config_validate_sample_interval
before insert or update of sample_interval on ash.config
for each row execute function ash._validate_sample_interval_update();

comment on function ash._validate_sample_interval_update() is
  'Internal trigger: require 1 to 60 whole seconds, and refuse cadence changes while any retained history exists. Changes require READ COMMITTED and nonblocking sampler/history locks.';

/* Preserve legacy config verbatim; an upgrade cannot infer its past cadence. */
do $$
declare
  v_seconds numeric;
begin
  select extract(epoch from sample_interval) into v_seconds
  from ash.config where singleton;
  if v_seconds < 1 or v_seconds > 60 or v_seconds <> trunc(v_seconds) then
    raise warning
      'pg_ash: preserved unsupported legacy sample_interval (% seconds). '
      'Sampling and AAS readers are disabled for this cadence. '
      'Archive existing history, explicitly remove all three history tiers, '
      'and choose 1 to 60 whole seconds. Existing mixed-cadence history '
      'cannot be repaired automatically.', v_seconds;
  end if;
end;
$$;

/* Each retained appearance has the one cadence protected by the trigger. */
create or replace function ash._sample_interval_secs()
returns numeric
language plpgsql
stable
set search_path = pg_catalog, ash
as $$
declare
  v_seconds numeric;
begin
  select extract(epoch from sample_interval) into v_seconds
  from ash.config where singleton;
  if v_seconds is null or v_seconds < 1 or v_seconds > 60
     or v_seconds <> trunc(v_seconds) then
    raise exception using
      errcode = '55000',
      message = 'pg_ash: unsupported legacy sample_interval; AAS weighting is unavailable',
      hint = 'The supported cadence is 1 to 60 whole seconds. Archive and '
        'explicitly remove retained raw/minute/hour history before changing '
        'cadence. Older history has no cadence metadata and is not repaired '
        'by an installer upgrade.';
  end if;
  return v_seconds;
end;
$$;

--------------------------------------------------------------------------------
-- STEP 8: Existing reader functions (raw samples)
--------------------------------------------------------------------------------

/*
 * Wait event color mapping (24-bit RGB, aligned with PostgresAI monitoring).
 *
 *   Wait type       Color          RGB
 *   ─────────────   ─────────────  ───────────────
 *   CPU*            green          80, 250, 123
 *   IdleTx          light yellow   241, 250, 140
 *   IO              vivid blue     30, 100, 255
 *   Lock            red            255, 85, 85
 *   LWLock          pink           255, 121, 198
 *   IPC             cyan           0, 200, 255
 *   Client          yellow         255, 220, 100
 *   Timeout         orange         255, 165, 0
 *   Buffer/BufferPin teal           0, 210, 180
 *   Activity        purple         150, 100, 255
 *   Extension       light purple   190, 150, 255
 *   Unknown/Other   gray           180, 180, 180
 *
 * Uses 24-bit RGB escape codes (\033[38;2;R;G;Bm) for consistent rendering
 * across terminal themes (light, dark, solarized, etc.).
 * Colors: off by default. Enable per-call (color := true) or per-session:
 *   set ash.color = on;
 * The session GUC avoids passing color to every function call.
 */

-- Resolve effective color state: explicit param wins, then session GUC.
create or replace function ash._color_on(color boolean default false)
returns boolean
language sql
stable
set search_path = pg_catalog, ash
as $$
  select color
    or coalesce(current_setting('ash.color', true), '') in ('on', 'true', '1');
$$;

create or replace function ash._wait_color(event text, color boolean default false)
returns text
language sql
stable
set search_path = pg_catalog, ash
as $$
  /*
   * All escapes padded to 19 chars: \033[38;2;RRR;GGG;BBBm
   * Uniform length prevents pspg right-border misalignment.
   */
  -- A resolved true value needs no session lookup.
  select case when not (
    case when color then true else ash._color_on(color) end
  ) then '' else
    case
      when event like 'CPU%' then E'\033[38;2;080;250;123m'         -- green
      when event like 'IdleTx%' then E'\033[38;2;241;250;140m'      -- light yellow
      when event like 'IO:%' then E'\033[38;2;030;100;255m'         -- vivid blue
      when event like 'Lock:%' then E'\033[38;2;255;085;085m'       -- red
      when event like 'LWLock:%' then E'\033[38;2;255;121;198m'     -- pink
      when event like 'IPC:%' then E'\033[38;2;000;200;255m'        -- cyan
      when event like 'Client:%' then E'\033[38;2;255;220;100m'     -- yellow
      when event like 'Timeout:%' then E'\033[38;2;255;165;000m'    -- orange
      when event like 'BufferPin:%' or event like 'Buffer:%' then E'\033[38;2;000;210;180m'  -- teal
      when event like 'Activity:%' then E'\033[38;2;150;100;255m'   -- purple
      when event like 'Extension:%' then E'\033[38;2;190;150;255m'  -- light purple
      else E'\033[38;2;180;180;180m'                                   -- gray (unknown)
    end
  end;
$$;

-- Convenience: reset code, empty when color off.
create or replace function ash._reset(color boolean default false)
returns text
language sql
stable
set search_path = pg_catalog, ash
as $$
  select case when ash._color_on(color) then E'\033[0m' else '' end;
$$;

/*
 * Build a bar string with fixed visible width (for pspg/column alignment).
 * Visible: [blocks padded to width] + ' ' + pct + '%'
 * Invisible ANSI codes don't affect visual width.
 *
 * width is clamped to [1, 500] to prevent reader-callable OOM via
 * unbounded `repeat()` on the █ character (a granted reader role could
 * otherwise pass width => 1_000_000_000 and allocate ~3 GB per row).
 */
create or replace function ash._bar(
  event text,
  pct numeric,
  max_pct numeric,
  width int,
  color boolean default false
)
returns text
language sql
stable
set search_path = pg_catalog, ash
as $$
  /*
   * All color escapes are now exactly 19 chars (zero-padded RGB).
   * reset is always 4 chars. Total invisible = 23 when color on, 0 when off.
   * Pad with explicit spaces instead of rpad() so SQL_ASCII databases never
   * truncate a 3-byte UTF-8 block character mid-sequence.
   */
  with settings as materialized (
    select
      ash._color_on(color) as enabled,
      least(greatest(width, 1), 500) as bar_width
  ),
  sized as (
    select
      settings.enabled,
      settings.bar_width,
      least(
        settings.bar_width,
        greatest(1, (pct / nullif(max_pct, 0) * settings.bar_width)::int)
      ) as filled
    from settings
  )
  select case when not sized.enabled then '' else ash._wait_color(event, true) end
    || repeat('█', sized.filled)
    || repeat(' ', sized.bar_width - sized.filled)
    || case when sized.enabled then E'\033[0m' else '' end
    || lpad(pct || '%', 8)
  from sized;
$$;

--------------------------------------------------------------------------------
-- STEP 8: 2.0 reader / analysis API (AAS)
--------------------------------------------------------------------------------
/*
 * The minimal AAS surface (issue #113, blueprints/AAS_API.md): seven data
 * functions (periods, aas, timeline, top, compare, samples, report) and two
 * render helpers (chart, summary). AAS = Average Active Sessions. Aggregate
 * readers auto-select raw -> rollup_1m -> rollup_1h; typed readers expose a
 * source column, compare exposes both sources, report embeds provenance in
 * JSON, and chart emits a planning NOTICE when hour grain widens its request.
 * Unanswerable exact-query drills raise past raw retention. Internal
 * workhorses (_grain_counts / _grain_by) and retention helpers back the family.
 */

/*
 * Physical raw coverage and logical raw retention are deliberately separate.
 * The oldest sample is exact retained evidence (and follows the active slot
 * set fixed by #128). The retention start is a usable minute boundary: never
 * newer than the configured ring horizon or than older evidence preserved by
 * a delayed rotation. It therefore does not jump to the first post-install or
 * post-outage sample. Null when raw holds no data.
 */
/*
 * Deliberately plpgsql, not sql. A `case when readable then (select … from
 * ash.sample) end` does NOT work: the uncorrelated sub-select is planned as
 * an InitPlan and evaluated at executor startup regardless of the CASE, so
 * it still opens the relation and still raises 55000 on a standby with an
 * unlogged ring. An IF in plpgsql genuinely does not execute the query.
 */
create or replace function ash._raw_oldest_sample()
returns timestamptz
language plpgsql
stable
set search_path = pg_catalog, ash
as $$
declare
  v_oldest timestamptz;
begin
  if not ash._raw_ring_readable() then
    return null;
  end if;

  select ash.ts_to_timestamptz(min(sample_row.sample_ts))
  into v_oldest
  from ash.sample as sample_row
  where sample_row.slot = any((select ash._active_slots())::smallint[]);

  return v_oldest;
end;
$$;

create or replace function ash._raw_retention_start()
returns timestamptz
language sql
stable
set search_path = pg_catalog, ash
as $$
  with raw_coverage as materialized (
    select ash._raw_oldest_sample() as oldest_sample
  )
  select case
    when raw_coverage.oldest_sample is null then null
    else least(
      date_trunc('minute', raw_coverage.oldest_sample),
      ash.ts_to_timestamptz(
        ash.ts_from_timestamptz(
          date_trunc(
            'minute',
            config_row.rotated_at
            - (config_row.num_partitions - 2) * config_row.rotation_period
          )
        )
      )
    )
  end
  from ash.config as config_row
  cross join raw_coverage
  where config_row.singleton
$$;

create or replace function ash._rollup_1m_retention_start()
returns timestamptz
language sql
stable
set search_path = pg_catalog, ash
as $$
  select ash.ts_to_timestamptz(min(ts)) from ash.rollup_1m
$$;

create or replace function ash._rollup_1h_retention_start()
returns timestamptz
language sql
stable
set search_path = pg_catalog, ash
as $$
  select ash.ts_to_timestamptz(min(ts)) from ash.rollup_1h
$$;

/*
 * True when a rollup_1h window overlaps legacy or incomplete minute detail.
 * Minute-capable readers then conservatively use hour grain for the whole
 * window and publish source = rollup_1h_flat.
 */
create or replace function ash._rollup_1h_has_flat(
  start_ts int4,
  end_ts int4,
  database name default null
)
returns boolean
language sql
stable
set search_path = pg_catalog, ash
as $$
  select exists (
    select
    from ash.rollup_1h as rollup_hour
    left join pg_database as db
      on db.oid = rollup_hour.datid
    /*
     * Keep the primary-key ts range indexable. Moving the arithmetic to the
     * bigint parameter side avoids int4 overflow without casting the column.
     */
    where rollup_hour.ts < _rollup_1h_has_flat.end_ts::bigint
      and rollup_hour.ts
            > _rollup_1h_has_flat.start_ts::bigint - 3600
      and (
        _rollup_1h_has_flat.database is null
        or db.datname = _rollup_1h_has_flat.database
      )
      and not ash._minute_counts_valid(
        rollup_hour.minute_counts,
        rollup_hour.wait_counts
      )
  )
$$;

/*
 * Source auto-selection (the trust property, AAS_API.md §6): the finest
 * source whose retention reaches since. Raw is preferred within raw retention
 * (most accurate, and the only source that can provide exact query attribution
 * or answer while rollups lag/are disabled); then rollup_1m, then rollup_1h.
 * Returns 'none' only when nothing holds data. Callers that need exact query
 * attribution force 'raw' and raise when falling back to a compacted rollup
 * would discard retained history.
 */
create or replace function ash._pick_source(since timestamptz)
returns text
language sql
stable
set search_path = pg_catalog, ash
as $$
  with raw_coverage as materialized (
    select ash._raw_oldest_sample() as oldest_sample
  )
  select case
    when raw_coverage.oldest_sample is not null
         and ash.ts_from_timestamptz(date_trunc('minute', since))
             >= ash.ts_from_timestamptz(
                  date_trunc('minute', raw_coverage.oldest_sample)
                ) then 'raw'
    when ash._rollup_1m_retention_start() is not null
         and since >= ash._rollup_1m_retention_start() then 'rollup_1m'
    when ash._rollup_1h_retention_start() is not null then 'rollup_1h'
    when ash._rollup_1m_retention_start() is not null then 'rollup_1m'
    when raw_coverage.oldest_sample is not null then 'raw'
    else 'none'
  end
  from raw_coverage
$$;

/*
 * Source selection for the AGGREGATE readers (aas / timeline / periods, and
 * unfiltered breakdowns in top / chart). Raw and rollup_1m share per-minute
 * grain, so for anything wider than ~1 hour whose requested start is within
 * rollup_1m retention we prefer rollup_1m (a raw decode of a wide window spills
 * hundreds of MB — the last-24h read cost ~4.5s and ~500MB before this).
 * The rollup watermark must also reach the latest complete minute whenever raw
 * is the preferred source at the window start; otherwise a stalled rollup
 * worker would hide newer raw load. Narrow windows still fall through to
 * _pick_source (raw preferred) so the freshest partial minute is captured.
 * When raw covers the window start, a rollup that is disabled, cannot cover it,
 * or lags the requested end falls back through _pick_source. Completeness for a
 * stalled rollup when the window starts before physical raw coverage remains
 * tracked by #122. Such results retain their selected source and values, but
 * emit SQLSTATE 01000 NOTICE when recent completed raw activity is omitted. Exact-query drills and samples bypass this and force raw.
 * The source column stays honest — it names whatever was actually read.
 */
create or replace function ash._pick_source_agg(
  since timestamptz,
  until timestamptz
)
returns text
language plpgsql
stable
set search_path = pg_catalog, ash
as $$
declare
  v_source text;
  v_watermark int4;
  v_complete_until timestamptz := least(until, date_trunc('minute', now()));
begin
  with fallback as materialized (
    select ash._pick_source(since) as source
  )
  select case
    when extract(epoch from (until - since)) > 3600
         and ash._rollup_1m_retention_start() is not null
         and since >= ash._rollup_1m_retention_start()
         and (
           fallback.source <> 'raw'
           or coalesce(
                (
                  select ash.ts_to_timestamptz(last_rollup_1m_ts)
                           >= least(
                                until,
                                date_trunc('minute', now())
                              )
                  from ash.config
                  where singleton
                ),
                false
              )
         ) then 'rollup_1m'
    else fallback.source
  end into v_source
  from fallback;

  /*
   * Preserve the best-partial-source contract, but disclose proven omission:
   * the selected minute rollup is stale and newer completed-minute raw
   * activity actually exists inside this window. Missing rows alone do not
   * prove a sampler outage, so do not infer incompleteness from sparse data.
   * An unlogged standby cannot inspect the raw ring and must not probe it.
   */
  if v_source = 'rollup_1m' and since is not null and until is not null
     and ash._raw_ring_readable() then
    select last_rollup_1m_ts into v_watermark from ash.config where singleton;
    if (v_watermark is null
        or v_watermark < ash.ts_from_timestamptz(v_complete_until))
       and exists (
         select from ash.sample as sample_row
         where sample_row.slot = any((select ash._active_slots())::smallint[])
           -- Scalar InitPlans also keep bounds constant during sequential scans.
           and sample_row.sample_ts >= (select ash.ts_from_timestamptz(since))
           and sample_row.sample_ts < (select ash.ts_from_timestamptz(v_complete_until))
           and (v_watermark is null or sample_row.sample_ts >= v_watermark)
           and not exists (
             select from ash.rollup_1m as minute_row
             where minute_row.ts = (sample_row.sample_ts / 60) * 60
               and minute_row.datid = sample_row.datid
           )
       ) then
      raise notice using
        errcode = '01000',
        message = format(
          'pg_ash partial source: rollup_1m watermark %s is behind the '
          'requested complete-minute end %s; newer raw observations are omitted '
          'from this result. Values describe only selected rollup rows.',
          coalesce(ash.ts_to_timestamptz(v_watermark)::text, 'unknown'),
          v_complete_until
        ),
        hint = format(
          'Wait for minute rollup catch-up or ask an administrator to run '
          'CALL ash.run_rollup_minute(). To inspect recent raw activity, '
          'narrow since to %s or later. Clients must surface this NOTICE; '
          'the returned source label is not a completeness guarantee.',
          ash._raw_oldest_sample()
        );
    end if;
  end if;
  return v_source;
end;
$$;

/*
 * True only when the source ordinary planning selects has retained rollup
 * coverage in the requested pre-raw slice. _pick_source() deliberately falls
 * back to any nonempty source when no source reaches since; that fallback
 * label alone is not evidence that forcing raw discards history. In
 * particular, a young install's first rollup can cover only the same retained
 * minute as its oldest raw sample.
 *
 * Compare at reader grain: a rollup row in the same minute as raw_start does
 * not prove older coverage. This composes with the landed #163/#189 split
 * between the oldest physical sample and the usable logical raw boundary.
 */
create or replace function ash._exact_query_uses_coarser(
  start_ts int4,
  end_ts int4,
  database name default null
)
returns boolean
language plpgsql
stable
set search_path = pg_catalog, ash
as $$
declare
  v_source text := ash._pick_source(ash.ts_to_timestamptz(start_ts));
  v_raw_start timestamptz := ash._raw_oldest_sample();
  v_pre_raw_end int8 := case
    when v_raw_start is null then end_ts::int8
    else least(
      end_ts::int8,
      ash.ts_from_timestamptz(date_trunc('minute', v_raw_start))::int8
    )
  end;
begin
  if v_pre_raw_end <= start_ts::int8 then
    return false;
  end if;

  if v_source = 'rollup_1m' then
    return exists (
      select
      from ash.rollup_1m as rollup_minute
      left join pg_database as db
        on db.oid = rollup_minute.datid
      where rollup_minute.ts::int8 < v_pre_raw_end
        and rollup_minute.ts::int8 + 60 > start_ts::int8
        and (
          _exact_query_uses_coarser.database is null
          or db.datname = _exact_query_uses_coarser.database
        )
    );
  elsif v_source = 'rollup_1h' then
    return exists (
      select
      from ash.rollup_1h as rollup_hour
      left join pg_database as db
        on db.oid = rollup_hour.datid
      where rollup_hour.ts::int8 < v_pre_raw_end
        and rollup_hour.ts::int8 + 3600 > start_ts::int8
        and (
          _exact_query_uses_coarser.database is null
          or db.datname = _exact_query_uses_coarser.database
        )
        and (
          not ash._minute_counts_valid(
            rollup_hour.minute_counts,
            rollup_hour.wait_counts
          )
          or exists (
            select
            from unnest(rollup_hour.minute_counts)
              with ordinality as minute_count(cnt, idx)
            where minute_count.cnt is not null
              and rollup_hour.ts::int8
                    + (minute_count.idx - 1) * 60 < v_pre_raw_end
              and rollup_hour.ts::int8
                    + minute_count.idx * 60 > start_ts::int8
          )
        )
    );
  end if;

  return false;
end;
$$;

/*
 * Raw-retention guard for exact query attribution. Explicit query_id filters
 * and wait<->query tie drills need raw samples because compacted rollups cannot
 * distinguish a true zero from attribution that was not preserved. Returns
 * silently when raw covers the window start; otherwise raises, with guidance
 * split by case:
 *   * window ENTIRELY past raw retention (or no raw samples at all): exact
 *     attribution is unrecoverable — narrowing cannot help, so point to an
 *     untied / unfiltered aggregate read instead;
 *   * PARTIAL overlap (window starts before raw retention but ends inside
 *     it): narrowing the window to the raw-covered part recovers the drill.
 * start_ts / end_ts are the reader's minute-FLOORED window bounds (the guard
 * must reason about what actually gets queried); since is the un-floored
 * window start the caller passed, echoed in the messages so they reflect the
 * user's arguments rather than looking like pg_ash misheard them.
 */
create or replace function ash._raise_tie_retention(
  raw_start timestamptz,
  start_ts int4,
  end_ts int4,
  since timestamptz
)
returns void
language plpgsql
stable
set search_path = pg_catalog, ash
as $$
declare
  v_raw_start_ts int4;
  v_start_ts int4 := (start_ts / 60) * 60;
  v_end_ts int4 := (end_ts / 60) * 60;
  v_raw_boundary timestamptz;
begin
  if raw_start is not null then
    v_raw_start_ts := ash.ts_from_timestamptz(
      date_trunc('minute', raw_start)
    );
    v_raw_boundary := ash.ts_to_timestamptz(v_raw_start_ts);
  end if;

  if v_raw_start_ts is not null and v_start_ts >= v_raw_start_ts then
    return;  -- raw covers the window start: exact attribution can proceed
  end if;
  if v_raw_start_ts is null or v_end_ts <= v_raw_start_ts then
    raise exception
      'pg_ash: this drill needs exact raw query attribution, but the requested '
      'window (% to %) is entirely outside raw retention (%). Exact query '
      'attribution is unrecoverable for that window — narrowing it will not '
      'help. Use the untied aggregate readers instead: remove query_id (or '
      'drop the wait filter when drilling queries by wait).',
      since,
      ash.ts_to_timestamptz(v_end_ts),
      coalesce(
        'raw retention starts at ' || v_raw_boundary,
        'no raw samples exist'
      );
  end if;
  /*
   * Compare and report the same minute-aligned boundary the reader uses. The
   * floor preserves a partial first minute; rounding up would discard it.
   */
  raise exception
    'pg_ash: this drill needs exact raw query attribution; raw retention '
    'starts at % but the requested window starts at %. Narrow the window '
    'to start at or after % (the window end is still inside raw retention), '
    'or remove query_id.',
    v_raw_boundary, since, v_raw_boundary;
end;
$$;

/*
 * Workhorse: matching backend-count per underlying grain row (minute for raw
 * / rollup_1m, hour for rollup_1h) over [start_ts, end_ts), with uniform
 * filters. One row per grain timestamp that EXISTS in the source (cnt may be 0
 * when nothing matched) so callers can distinguish measured-zero from no-data.
 * 'raw' supports exact query_id filters (including wait<->query ties); rollup
 * query_counts are compacted and must not be used to prove an exact match or
 * zero (callers route those requests to 'raw'). grain_secs is 60 (raw /
 * rollup_1m / rollup_1h_minutes) or 3600 (rollup_1h and legacy/incomplete
 * rollup_1h detail).
 * 'rollup_1h_minutes' is the internal minute-capable view used for
 * unfiltered/database-only totals; invalid detail emits one hourly row.
 */
create or replace function ash._grain_counts(
  start_ts int4,
  end_ts int4,
  source text,
  wait_event_type text default null,
  wait_event text default null,
  query_id bigint default null,
  database name default null
)
returns table (
  ts int4,
  cnt numeric,
  grain_secs int4
)
language plpgsql
stable
set jit = off
set search_path = pg_catalog, ash
as $$
declare
  v_datid oid;
  v_slots smallint[];
begin
  if database is not null then
    select db.oid into v_datid from pg_database as db
    where db.datname = database;
    if v_datid is null then
      return;  -- unknown database name: no matching rows
    end if;
  end if;

  if source = 'raw' then
    v_slots := ash._active_slots_for_at(
      ash.ts_to_timestamptz(start_ts), ash.ts_to_timestamptz(end_ts));
    if _grain_counts.query_id is null then
      -- No query_id filter: read ash.sample once and sum per-wait-group counts
      -- directly without expanding individual backends or joining query_map_all.
      return query
      with raw_rows as materialized (
        select (sample_row.sample_ts / 60) * 60 as mts,
               sample_row.data
        from ash.sample as sample_row
        where sample_row.slot = any(v_slots)
          and sample_row.sample_ts >= start_ts
          and sample_row.sample_ts < end_ts
          and (v_datid is null or sample_row.datid = v_datid)
      ),
      mins as (
        select distinct raw_rows.mts from raw_rows
      ),
      groups as (
        select raw_rows.mts,
               -(raw_rows.data[data_idx]::bigint) as wait_id,
               least(
                 raw_rows.data[data_idx + 1],
                 array_length(raw_rows.data, 1) - data_idx - 1
               )::numeric as grp_cnt
        from raw_rows
        cross join generate_subscripts(raw_rows.data, 1) as data_idx
        where raw_rows.data[data_idx] < 0
          and data_idx + 1 <= array_length(raw_rows.data, 1)
          and raw_rows.data[data_idx + 1] > 0
          and data_idx + 2 <= array_length(raw_rows.data, 1)
      ),
      matched as (
        select groups.mts, sum(groups.grp_cnt)::numeric as cnt
        from groups
        join ash.wait_event_map as event_map on event_map.id = groups.wait_id
        where (wait_event_type is null or event_map.type = wait_event_type)
          and (wait_event is null
               or (case when event_map.event = event_map.type
                        then event_map.event
                        else event_map.type || ':' || event_map.event
                   end) = wait_event
               or event_map.event = wait_event)
        group by groups.mts
      )
      select mins.mts, coalesce(matched.cnt, 0)::numeric, 60
      from mins
      left join matched on matched.mts = mins.mts;
    else
      return query
      with raw_rows as materialized (
        select (sample_row.sample_ts / 60) * 60 as mts,
               sample_row.slot,
               sample_row.data
        from ash.sample as sample_row
        where sample_row.slot = any(v_slots)
          and sample_row.sample_ts >= start_ts
          and sample_row.sample_ts < end_ts
          and (v_datid is null or sample_row.datid = v_datid)
      ),
      mins as (
        select distinct raw_rows.mts from raw_rows
      ),
      expanded as (
        select raw_rows.mts,
               raw_rows.slot,
               -(raw_rows.data[data_idx]::bigint) as wait_id,
               raw_rows.data[data_idx + 2 + backend.n] as map_id
        from raw_rows
        cross join generate_subscripts(raw_rows.data, 1) as data_idx
        cross join lateral generate_series(
          0, greatest(raw_rows.data[data_idx + 1] - 1, -1)
        ) as backend(n)
        where raw_rows.data[data_idx] < 0
          and data_idx + 1 <= array_length(raw_rows.data, 1)
          and data_idx + 2 + backend.n <= array_length(raw_rows.data, 1)
      ),
      matched as (
        select expanded.mts, count(*)::numeric as cnt
        from expanded
        join ash.wait_event_map as event_map on event_map.id = expanded.wait_id
        join ash.query_map_all as query_map
          on query_map.slot = expanded.slot
          and query_map.id = expanded.map_id
          and expanded.map_id <> 0
        where (wait_event_type is null or event_map.type = wait_event_type)
          and (wait_event is null
               or (case when event_map.event = event_map.type
                        then event_map.event
                        else event_map.type || ':' || event_map.event
                   end) = wait_event
               or event_map.event = wait_event)
          -- function-qualified: bare query_id is ambiguous against query_id col
          and query_map.query_id = _grain_counts.query_id
        group by expanded.mts
      )
      select mins.mts, coalesce(matched.cnt, 0)::numeric, 60
      from mins
      left join matched on matched.mts = mins.mts;
    end if;

  elsif source = 'rollup_1h_minutes' then
    /*
     * Internal minute-grain view of rollup_1h via the preserved minute_counts
     * arrays, so peak_aas / p99_aas survive the rollup_1m -> rollup_1h seam
     * (same values a rollup_1m read of the window would produce). Totals only:
     * wait filters need hour-grain arrays, while exact query filters are routed
     * to raw. Legacy/incomplete arrays emit one exact hourly datum: callers
     * detect that case up front, normalize the whole window to hour grain, and
     * publish source = rollup_1h_flat.
     */
    if wait_event_type is not null or wait_event is not null
       or query_id is not null then
      raise exception
        'ash._grain_counts: rollup_1h_minutes supports no wait/query filters';
    end if;
    return query
    with hours as (
      select rollup_hour.ts, rollup_hour.datid,
             rollup_hour.minute_counts, rollup_hour.wait_counts,
             ash._minute_counts_valid(
               rollup_hour.minute_counts,
               rollup_hour.wait_counts
             ) as has_minutes
      from ash.rollup_1h as rollup_hour
      where rollup_hour.ts >= start_ts::bigint - 3540
        and rollup_hour.ts < end_ts::bigint
        and (v_datid is null or rollup_hour.datid = v_datid)
    ),
    mins as (
      select (hours.ts::bigint + (minute_elem.idx - 1) * 60)::int4 as mts,
             minute_elem.mc::numeric as cnt,
             60::int4 as grain_secs
      from hours
      cross join lateral unnest(hours.minute_counts)
        with ordinality as minute_elem(mc, idx)
      where hours.has_minutes and minute_elem.mc is not null
        and hours.ts::bigint + (minute_elem.idx - 1) * 60 >= start_ts::bigint
        and hours.ts::bigint + (minute_elem.idx - 1) * 60 < end_ts::bigint
      union all
      select hours.ts,
             (select coalesce(sum(hours.wait_counts[pos + 1]), 0)
              from generate_subscripts(hours.wait_counts, 1) as pos
              where pos % 2 = 1)::numeric,
             3600::int4
      from hours
      where not hours.has_minutes
        and hours.ts >= start_ts and hours.ts < end_ts
    )
    select mins.mts, sum(mins.cnt)::numeric, mins.grain_secs
    from mins
    group by mins.mts, mins.grain_secs;

  elsif source = 'rollup_1h' then
    if query_id is not null then
      return query
      select rollup_hour.ts, sum(counts.cnt)::numeric, 3600
      from ash.rollup_1h as rollup_hour
      cross join lateral (
        select coalesce(sum(rollup_hour.query_counts[pos + 1]), 0) as cnt
        from generate_subscripts(rollup_hour.query_counts, 1) as pos
        where pos % 2 = 1 and rollup_hour.query_counts[pos] = query_id
      ) as counts
      where rollup_hour.ts >= start_ts and rollup_hour.ts < end_ts
        and (v_datid is null or rollup_hour.datid = v_datid)
      group by rollup_hour.ts;
    else
      return query
      select rollup_hour.ts, sum(counts.cnt)::numeric, 3600
      from ash.rollup_1h as rollup_hour
      cross join lateral (
        select coalesce(sum(rollup_hour.wait_counts[pos + 1]), 0) as cnt
        from generate_subscripts(rollup_hour.wait_counts, 1) as pos
        join ash.wait_event_map as event_map
          on event_map.id = rollup_hour.wait_counts[pos]
        where pos % 2 = 1
          and (wait_event_type is null or event_map.type = wait_event_type)
          and (wait_event is null
               or (case when event_map.event = event_map.type
                        then event_map.event
                        else event_map.type || ':' || event_map.event
                   end) = wait_event
               or event_map.event = wait_event)
      ) as counts
      where rollup_hour.ts >= start_ts and rollup_hour.ts < end_ts
        and (v_datid is null or rollup_hour.datid = v_datid)
      group by rollup_hour.ts;
    end if;

  else  -- rollup_1m
    if query_id is not null then
      return query
      select rollup_min.ts, sum(counts.cnt)::numeric, 60
      from ash.rollup_1m as rollup_min
      cross join lateral (
        select coalesce(sum(rollup_min.query_counts[pos + 1]), 0) as cnt
        from generate_subscripts(rollup_min.query_counts, 1) as pos
        where pos % 2 = 1 and rollup_min.query_counts[pos] = query_id
      ) as counts
      where rollup_min.ts >= start_ts and rollup_min.ts < end_ts
        and (v_datid is null or rollup_min.datid = v_datid)
      group by rollup_min.ts;
    else
      return query
      select rollup_min.ts, sum(counts.cnt)::numeric, 60
      from ash.rollup_1m as rollup_min
      cross join lateral (
        select coalesce(sum(rollup_min.wait_counts[pos + 1]), 0) as cnt
        from generate_subscripts(rollup_min.wait_counts, 1) as pos
        join ash.wait_event_map as event_map
          on event_map.id = rollup_min.wait_counts[pos]
        where pos % 2 = 1
          and (wait_event_type is null or event_map.type = wait_event_type)
          and (wait_event is null
               or (case when event_map.event = event_map.type
                        then event_map.event
                        else event_map.type || ':' || event_map.event
                   end) = wait_event
               or event_map.event = wait_event)
      ) as counts
      where rollup_min.ts >= start_ts and rollup_min.ts < end_ts
        and (v_datid is null or rollup_min.datid = v_datid)
      group by rollup_min.ts;
    end if;
  end if;
end;
$$;

-- ============================================================================
-- 2.0 DATA FUNCTIONS
-- ============================================================================

/*
 * Scalar AAS load summary for one window, optionally filtered. avg_aas is the
 * window average; peak_aas / p99_aas are the max and 99th percentile of per
 * bucket AAS (zero-filled within data coverage) so a short spike is not hidden
 * by the average. backend_seconds is the absolute secondary. The window is
 * snapped to minute boundaries. Every explicit query_id filter needs exact
 * raw attribution and raises when only compacted history covers the window.
 */
create or replace function ash.aas(
  since timestamptz default null,
  until timestamptz default null,
  wait_event_type text default null,
  wait_event text default null,
  query_id bigint default null,
  database name default null,
  bucket interval default '1 minute'
)
returns table (
  period_start timestamptz,
  period_end timestamptz,
  source text,
  effective_bucket interval,
  buckets_expected bigint,
  buckets_with_data bigint,
  avg_aas numeric,
  peak_aas numeric,
  p99_aas numeric,
  backend_seconds numeric
)
language plpgsql
stable
set jit = off
set search_path = pg_catalog, ash
as $$
declare
  v_from timestamptz := coalesce(
    since, until - interval '1 hour', now() - interval '1 hour');
  v_to timestamptz := coalesce(until, now());
  v_start_ts int4;
  v_end_ts int4;
  v_bucket_secs int4;
  v_requested_bucket_secs numeric;
  v_grain_secs int4;
  v_si numeric;
  v_source text;
  v_read_source text;
  v_tie boolean;
  v_exact_query boolean;
  v_coarser_query_history boolean;
  v_extrema_supported boolean;
  v_raw_start timestamptz;
begin
  if v_from > v_to then
    raise exception
      'ash.aas: since must be less than or equal to until';
  end if;

  v_requested_bucket_secs := extract(epoch from bucket);
  if v_requested_bucket_secs is null or v_requested_bucket_secs < 60 then
    raise exception 'bucket must be at least 1 minute, got %', bucket;
  end if;
  if ceil(v_requested_bucket_secs) > 2147483647 then
    raise exception 'ash.aas: bucket exceeds 2147483647 seconds, got %', bucket
      using errcode = '22023';
  end if;
  v_bucket_secs := ceil(v_requested_bucket_secs)::int4;

  -- Floor before rounding, then align again after the int4 horizon clamp.
  v_start_ts := (ash.ts_from_timestamptz(date_trunc('minute', v_from, 'UTC')) / 60) * 60;
  v_end_ts := (ash.ts_from_timestamptz(date_trunc('minute', v_to, 'UTC')) / 60) * 60;
  /*
   * overflow-safe empty/degenerate-window guard (#63): never let
   * v_start_ts + 60 wrap past INT4_MAX near the 2094 epoch horizon.
   */
  if v_end_ts <= v_start_ts then
    v_end_ts := least(v_start_ts::bigint + 60, 2147483647)::int4;
  end if;
  v_si := ash._sample_interval_secs();

  v_tie := query_id is not null
           and (wait_event_type is not null or wait_event is not null);
  v_exact_query := query_id is not null;

  if v_exact_query then
    /*
     * An exact per-query drill can only be answered from the ring, so this
     * bypasses _pick_source entirely. Say so honestly before reading, rather
     * than letting the read fail with a bare 55000 — or, worse, reach the
     * tie-retention path and claim the samples do not exist and the drill is
     * unrecoverable, when both are false on the primary.
     */
    perform ash._require_raw_ring('exact query attribution');
    v_source := 'raw';
    /*
     * Preserve the existing tie guard. For the broader query_id-only case,
     * raise only when ordinary source selection names a coarser source AND it
     * has retained coverage in the requested pre-raw slice. A young install's
     * first rollup can cover only raw's first retained minute, so forcing raw
     * loses no attribution and must not raise even though _pick_source()'s
     * fallback names the rollup.
     */
    v_coarser_query_history := ash._exact_query_uses_coarser(
      v_start_ts,
      v_end_ts,
      database
    );
    if v_tie or v_coarser_query_history then
      /*
       * The landed #163/#189 split gives the existing tie guard a logical ring
       * boundary. When a selected rollup proves a physical raw-coverage gap,
       * pass the physical oldest sample instead so the guard cannot approve
       * silent data loss.
       */
      v_raw_start := case
        when v_coarser_query_history then ash._raw_oldest_sample()
        else ash._raw_retention_start()
      end;
      perform ash._raise_tie_retention(
        v_raw_start,
        v_start_ts,
        v_end_ts,
        v_from
      );
    end if;
    v_grain_secs := 60;
  else
    v_source := ash._pick_source_agg(ash.ts_to_timestamptz(v_start_ts),
                                     ash.ts_to_timestamptz(v_end_ts));
    v_grain_secs := case when v_source = 'rollup_1h' then 3600 else 60 end;
  end if;
  v_read_source := v_source;

  /*
   * Genuine minute_counts keep unfiltered/database-only reads at minute
   * grain. If any contributing hour has legacy/incomplete detail, disclose
   * rollup_1h_flat and conservatively plan the whole window at hour grain.
   * Wait filters use hour-grain arrays; exact query filters already forced raw.
   */
  if v_source = 'rollup_1h' and wait_event_type is null
     and wait_event is null and query_id is null then
    v_read_source := 'rollup_1h_minutes';
    if ash._rollup_1h_has_flat(v_start_ts, v_end_ts, database) then
      v_source := 'rollup_1h_flat';
      v_grain_secs := 3600;
    else
      v_grain_secs := 60;
    end if;
  end if;

  /*
   * Hour arrays describe whole [ts, ts + 1 hour) intervals. Expand partial
   * requested bounds to complete hours so totals are never divided by a
   * clipped duration (#130). period_start/period_end disclose these effective
   * bounds.
   */
  if v_grain_secs = 3600 then
    v_start_ts := ((v_start_ts::bigint / 3600) * 3600)::int4;
    v_end_ts := least(
      ((v_end_ts::bigint + 3599) / 3600) * 3600,
      2147483647
    )::int4;
  end if;

  /*
   * peak/p99 bucket cannot be finer than the source grain, and must be a
   * whole MULTIPLE of it: a non-multiple bucket (e.g. '90 seconds' over
   * minute grain) misaligns with the grain rows — a bucket then holds up to
   * ceil(bucket/grain) whole grains of activity but divides by its own
   * (shorter) coverage, fabricating AAS peaks that no grain ever reached.
   * Round UP to the nearest grain multiple so the effective bucket is never
   * finer than the caller requested.
   */
  if v_bucket_secs > (2147483647 / v_grain_secs) * v_grain_secs then
    raise exception 'ash.aas: bucket exceeds the supported range after grain alignment, got %', bucket
      using errcode = '22023';
  end if;
  v_bucket_secs := (
    (greatest(v_bucket_secs, v_grain_secs)::bigint + v_grain_secs - 1)
    / v_grain_secs * v_grain_secs
  )::int4;
  v_extrema_supported := v_grain_secs <= v_requested_bucket_secs;

  return query
  /*
   * Assign each grain row to its bucket arithmetically and equi-group (was a
   * range self-join, O(buckets x grains) — a 1-month window planned as a
   * nested-loop range join took ~38s). Only sampler-covered buckets appear in
   * per_bucket, which is exactly the peak/p99 zero-fill frame;
   * buckets_expected is counted arithmetically.
   * Buckets are calendar-aligned: keyed by flooring the grain timestamp to
   * bucket relative to ash.epoch() (midnight UTC), NOT to since's offset —
   * a '1 hour' bucket starts on the hour, '1 day' on the UTC day. The same
   * absolute window therefore always yields the same bucket boundaries
   * (reproducible regardless of when the call is made). Edge buckets clipped
   * by the window divide by their in-window coverage only.
   */
  with grains as (
    select (grain_row.ts / v_bucket_secs) * v_bucket_secs as bstart,
           grain_row.cnt
    from ash._grain_counts(v_start_ts, v_end_ts, v_read_source,
           wait_event_type, wait_event, query_id, database) as grain_row
  ),
  per_bucket as (
    select bstart, count(*) as n, sum(cnt) as cnt
    from grains
    group by bstart
  ),
  bucket_aas as (
    select bstart,
           cnt,
           (cnt * v_si / (least(bstart::bigint + v_bucket_secs, v_end_ts)
                          - greatest(bstart, v_start_ts))) as aas
    from per_bucket
  )
  select
    ash.ts_to_timestamptz(v_start_ts),
    ash.ts_to_timestamptz(v_end_ts),
    v_source,
    v_bucket_secs * interval '1 second',
    (((v_end_ts - 1) / v_bucket_secs)
      - (v_start_ts / v_bucket_secs) + 1)::bigint,
    count(*)::bigint,
    round(coalesce(sum(cnt), 0) * v_si
          / (v_end_ts - v_start_ts)::numeric, 2),
    case when v_extrema_supported then
      coalesce(round(max(aas), 2), 0)
    end,
    case when v_extrema_supported then
      coalesce(round(
        (percentile_cont(0.99) within group (order by aas))::numeric, 2
      ), 0)
    end,
    round(coalesce(sum(cnt), 0) * v_si, 2)
  from bucket_aas;
end;
$$;

/*
 * AAS time series: one row per bucket across the whole window (no-data buckets
 * included with data_points = 0 and null AAS). bucket => null auto-selects
 * grain by span. peak_aas is the worst underlying grain within the bucket;
 * p99_aas is the 99th percentile of the per-grain AAS. Genuine rollup_1h
 * minute_counts preserve minute grain for unfiltered/database-only reads.
 * Hour-grain reads widen partial bounds and buckets; peak/p99 are NULL when
 * that retained grain exceeds the bucket the caller requested. Explicit
 * query_id filters force raw and raise only when coarser retained history
 * would otherwise be discarded (apart from the existing wait-query tie guard).
 */
create or replace function ash.timeline(
  since timestamptz default null,
  until timestamptz default null,
  bucket interval default null,
  wait_event_type text default null,
  wait_event text default null,
  query_id bigint default null,
  database name default null
)
returns table (
  bucket_start timestamptz,
  source text,
  data_points bigint,
  avg_aas numeric,
  peak_aas numeric,
  p99_aas numeric
)
language plpgsql
stable
set jit = off
set search_path = pg_catalog, ash
as $$
declare
  v_from timestamptz := coalesce(
    since, until - interval '1 hour', now() - interval '1 hour');
  v_to timestamptz := coalesce(until, now());
  v_start_ts int4;
  v_end_ts int4;
  v_span int4;
  v_bucket_secs int4;
  v_requested_bucket_secs numeric;
  v_grain_secs int4;
  v_si numeric;
  v_source text;
  v_read_source text;
  v_tie boolean;
  v_exact_query boolean;
  v_coarser_query_history boolean;
  v_extrema_supported boolean;
  v_raw_start timestamptz;
begin
  if v_from > v_to then
    raise exception
      'ash.timeline: since must be less than or equal to until';
  end if;

  v_start_ts := (ash.ts_from_timestamptz(date_trunc('minute', v_from, 'UTC')) / 60) * 60;
  v_end_ts := (ash.ts_from_timestamptz(date_trunc('minute', v_to, 'UTC')) / 60) * 60;
  -- overflow-safe empty/degenerate-window guard (#63).
  if v_end_ts <= v_start_ts then
    v_end_ts := least(v_start_ts::bigint + 60, 2147483647)::int4;
  end if;
  v_span := v_end_ts - v_start_ts;

  if bucket is null then
    v_bucket_secs := case
      when v_span <= 6 * 3600 then 60
      when v_span <= 7 * 86400 then 3600
      else 86400 end;
    v_requested_bucket_secs := v_bucket_secs;
  else
    v_requested_bucket_secs := extract(epoch from bucket);
    if v_requested_bucket_secs < 60 then
      raise exception 'bucket must be at least 1 minute, got %', bucket;
    end if;
    if ceil(v_requested_bucket_secs) > 2147483647 then
      raise exception 'ash.timeline: bucket exceeds 2147483647 seconds, got %', bucket
        using errcode = '22023';
    end if;
    v_bucket_secs := ceil(v_requested_bucket_secs)::int4;
  end if;

  v_si := ash._sample_interval_secs();

  v_tie := query_id is not null
           and (wait_event_type is not null or wait_event is not null);
  v_exact_query := query_id is not null;
  if v_exact_query then
    /*
     * An exact per-query drill can only be answered from the ring, so this
     * bypasses _pick_source entirely. Say so honestly before reading, rather
     * than letting the read fail with a bare 55000 — or, worse, reach the
     * tie-retention path and claim the samples do not exist and the drill is
     * unrecoverable, when both are false on the primary.
     */
    perform ash._require_raw_ring('exact query attribution');
    v_source := 'raw';
    v_coarser_query_history := ash._exact_query_uses_coarser(
      v_start_ts,
      v_end_ts,
      database
    );
    if v_tie or v_coarser_query_history then
      v_raw_start := case
        when v_coarser_query_history then ash._raw_oldest_sample()
        else ash._raw_retention_start()
      end;
      perform ash._raise_tie_retention(
        v_raw_start,
        v_start_ts,
        v_end_ts,
        v_from
      );
    end if;
    v_grain_secs := 60;
  else
    v_source := ash._pick_source_agg(ash.ts_to_timestamptz(v_start_ts),
                                     ash.ts_to_timestamptz(v_end_ts));
    if v_source = 'rollup_1h' and wait_event_type is null
       and wait_event is null and query_id is null then
      /*
       * Genuine minute_counts keep the unfiltered/database-only read at
       * minute grain. Any legacy/incomplete contributing hour makes the
       * whole effective read hour-grain and is disclosed in the source.
       */
      v_read_source := 'rollup_1h_minutes';
      if ash._rollup_1h_has_flat(v_start_ts, v_end_ts, database) then
        v_source := 'rollup_1h_flat';
        v_grain_secs := 3600;
      else
        v_grain_secs := 60;
      end if;
    else
      v_grain_secs := case when v_source = 'rollup_1h' then 3600 else 60 end;
    end if;
    v_read_source := coalesce(v_read_source, v_source);
  end if;
  v_read_source := coalesce(v_read_source, v_source);

  if v_grain_secs = 3600 then
    v_start_ts := ((v_start_ts::bigint / 3600) * 3600)::int4;
    v_end_ts := least(
      ((v_end_ts::bigint + 3599) / 3600) * 3600,
      2147483647
    )::int4;
  end if;

  -- snap to a whole grain multiple (see ash.aas): a non-multiple bucket
  -- misaligns with the grain rows and fabricates per-bucket AAS.
  if v_bucket_secs > (2147483647 / v_grain_secs) * v_grain_secs then
    raise exception 'ash.timeline: bucket exceeds the supported range after grain alignment, got %', bucket
      using errcode = '22023';
  end if;
  v_bucket_secs := (
    (greatest(v_bucket_secs, v_grain_secs)::bigint + v_grain_secs - 1)
    / v_grain_secs * v_grain_secs
  )::int4;
  v_extrema_supported := v_grain_secs <= v_requested_bucket_secs;
  v_span := v_end_ts - v_start_ts;

  /*
   * Bound the emitted-row count after widening to the effective grain.
   */
  if (v_span::bigint / v_bucket_secs) > 100000 then
    raise exception
      'ash.timeline: % buckets exceeds the 100000-row cap; use a coarser '
      'bucket (or bucket => null for auto grain)',
      (v_span::bigint / v_bucket_secs);
  end if;

  return query
  /*
   * Arithmetic bucket-keying + equi-join (was an O(buckets x grains) range
   * join). No-data buckets still appear via the left join from the full
   * bucket series, with data_points = 0 and null AAS.
   * Buckets are calendar-aligned (floored to bucket relative to ash.epoch(),
   * midnight UTC), not anchored to since: the same absolute window always
   * yields the same bucket_start labels, and an hour/day bucket carries its
   * calendar hour/UTC-day label. The first bucket_start may therefore precede
   * since; edge buckets divide by their in-window coverage only.
   */
  with source_grains as (
    select grain_row.ts, grain_row.cnt
    from ash._grain_counts(v_start_ts, v_end_ts, v_read_source,
           wait_event_type, wait_event, query_id, database) as grain_row
  ),
  normalized_grains as (
    select
      (source_grains.ts / v_grain_secs) * v_grain_secs as gstart,
      sum(source_grains.cnt) as cnt
    from source_grains
    group by 1
  ),
  grains as (
    select
      (normalized_grains.gstart / v_bucket_secs) * v_bucket_secs as bstart,
      normalized_grains.cnt * v_si / v_grain_secs as gaas,
      normalized_grains.cnt
    from normalized_grains
  ),
  agg as (
    select bstart, count(*) as n, sum(cnt) as cnt, max(gaas) as peak,
           percentile_cont(0.99) within group (order by gaas) as p99
    from grains
    group by bstart
  ),
  buckets as (
    select bucket_series.ts::int4 as bstart
    from generate_series(
      ((v_start_ts / v_bucket_secs) * v_bucket_secs)::bigint,
      (v_end_ts - 1)::bigint, v_bucket_secs
    ) as bucket_series(ts)
  )
  select
    ash.ts_to_timestamptz(buckets.bstart),
    v_source,
    coalesce(agg.n, 0)::bigint,
    case when agg.n > 0 then
      round(agg.cnt * v_si / (least(buckets.bstart::bigint + v_bucket_secs, v_end_ts)
                            - greatest(buckets.bstart, v_start_ts)), 2)
    end,
    case when agg.n > 0 and v_extrema_supported then
      round(agg.peak, 2)
    end,
    case when agg.n > 0 and v_extrema_supported then
      round(agg.p99::numeric, 2)
    end
  from buckets
  left join agg on agg.bstart = buckets.bstart
  order by buckets.bstart;
end;
$$;

/*
 * Standard trailing windows for triage: one summary row per window requested
 * to end at until. Each delegates to ash.aas(), whose effective bounds may
 * snap outward at hour grain. Short windows may read raw for the freshest
 * partial minute; wide windows read rollups. Genuine minute_counts keep
 * minute-grain peak/p99;
 * legacy flat hours disclose an effective hour bucket and NULL unsupported
 * extremes. buckets_with_data is a true count at the grain named by bucket.
 * After the arithmetic-bucketing fix this is cheap even for the 1-month
 * window (~90ms for the whole call on a month of rollups).
 */
create or replace function ash.periods(
  until timestamptz default null
)
returns table (
  period text,
  period_start timestamptz,
  period_end timestamptz,
  source text,
  bucket interval,
  buckets_with_data bigint,
  avg_aas numeric,
  peak_aas numeric,
  p99_aas numeric
)
language sql
stable
set jit = off
set search_path = pg_catalog, ash
as $$
  with window_end(end_ts) as (
    select date_trunc('minute', coalesce(until, now()), 'UTC')
  ),
  periods(label, span) as (
    values
      ('1m'::text,  interval '1 minute'),
      ('5m',        interval '5 minutes'),
      ('1h',        interval '1 hour'),
      ('1d',        interval '1 day'),
      ('1w',        interval '1 week'),
      ('1mo',       interval '30 days')
  )
  select
    period_def.label,
    aas_result.period_start,
    aas_result.period_end,
    aas_result.source,
    aas_result.effective_bucket,
    aas_result.buckets_with_data,
    aas_result.avg_aas,
    aas_result.peak_aas,
    aas_result.p99_aas
  from periods as period_def
  cross join window_end
  cross join lateral ash.aas(
    window_end.end_ts - period_def.span, window_end.end_ts
  ) as aas_result
$$;

/*
 * Per-key backend-count per grain row for a breakdown dimension, with uniform
 * filters. Companion to _grain_counts. key is the dimension value (text);
 * key_num carries the numeric query_id for the 'query_id' dimension (null
 * otherwise) so the caller can join query text. 'raw' supports exact query
 * filters and wait<->query ties. An unfiltered rollup query breakdown returns
 * retained query IDs plus a NULL residual for uncaptured / compacted-away
 * attribution, keeping its total consistent with the source's wait counts.
 */
create or replace function ash._grain_by(
  start_ts int4,
  end_ts int4,
  source text,
  dimension text,
  wait_event_type text default null,
  wait_event text default null,
  query_id bigint default null,
  database name default null
)
returns table (
  ts int4,
  key text,
  key_num bigint,
  cnt numeric,
  datid oid
)
language plpgsql
stable
set jit = off
set search_path = pg_catalog, ash
as $$
declare
  v_datid oid;
  v_slots smallint[];
  v_tbl text;
  v_disp constant text :=
    '(case when event_map.event = event_map.type then event_map.event '
    'else event_map.type || '':'' || event_map.event end)';
begin
  if dimension not in (
       'wait_event_type', 'wait_event', 'query_id', 'database'
     ) then
    raise exception
      'ash.top: unknown dimension %; '
      'use wait_event_type|wait_event|query_id|database', dimension;
  end if;
  if database is not null then
    select db.oid into v_datid from pg_database as db
    where db.datname = database;
    if v_datid is null then return; end if;
  end if;

  if source = 'raw' then
    v_slots := ash._active_slots_for_at(
      ash.ts_to_timestamptz(start_ts), ash.ts_to_timestamptz(end_ts));
    if dimension <> 'query_id' and _grain_by.query_id is null then
      -- No query_id dimension or filter: sum per-wait-group counts directly
      -- without expanding individual backends or joining query_map_all.
      return query
      with groups as (
        select (sample_row.sample_ts / 60) * 60 as mts,
               sample_row.datid,
               -(sample_row.data[data_idx]::bigint) as wait_id,
               least(
                 sample_row.data[data_idx + 1],
                 array_length(sample_row.data, 1) - data_idx - 1
               )::numeric as grp_cnt
        from ash.sample as sample_row
        cross join generate_subscripts(sample_row.data, 1) as data_idx
        where sample_row.slot = any(v_slots)
          and sample_row.sample_ts >= start_ts
          and sample_row.sample_ts < end_ts
          and sample_row.data[data_idx] < 0
          and data_idx + 1 <= array_length(sample_row.data, 1)
          and sample_row.data[data_idx + 1] > 0
          and data_idx + 2 <= array_length(sample_row.data, 1)
          and (v_datid is null or sample_row.datid = v_datid)
      ),
      decoded as (
        select groups.mts,
               event_map.type as wet,
               (case when event_map.event = event_map.type then event_map.event
                     else event_map.type || ':' || event_map.event end) as evt,
               groups.datid,
               groups.grp_cnt
        from groups
        join ash.wait_event_map as event_map on event_map.id = groups.wait_id
        where (wait_event_type is null or event_map.type = wait_event_type)
          and (wait_event is null
               or (case when event_map.event = event_map.type
                        then event_map.event
                        else event_map.type || ':' || event_map.event
                   end) = wait_event
               or event_map.event = wait_event)
      )
      select decoded.mts,
             case dimension
               when 'wait_event_type' then decoded.wet
               when 'wait_event' then decoded.evt
               else coalesce(db.datname::text, '<oid:' || decoded.datid || '>')
             end,
             null::bigint,
             sum(decoded.grp_cnt)::numeric,
             null::oid
      from decoded
      left join pg_database as db
        on dimension = 'database' and db.oid = decoded.datid
      group by 1, 2;
      return;
    end if;

    return query
    with expanded as (
      select (sample_row.sample_ts / 60) * 60 as mts,
             sample_row.slot,
             sample_row.datid,
             -(sample_row.data[data_idx]::bigint) as wait_id,
             sample_row.data[data_idx + 2 + backend.n] as map_id
      from ash.sample as sample_row
      cross join generate_subscripts(sample_row.data, 1) as data_idx
      cross join lateral generate_series(
        0, greatest(sample_row.data[data_idx + 1] - 1, -1)
      ) as backend(n)
      where sample_row.slot = any(v_slots)
        and sample_row.sample_ts >= start_ts
        and sample_row.sample_ts < end_ts
        and sample_row.data[data_idx] < 0
        and data_idx + 1 <= array_length(sample_row.data, 1)
        and data_idx + 2 + backend.n <= array_length(sample_row.data, 1)
        and (v_datid is null or sample_row.datid = v_datid)
    ),
    decoded as (
      select expanded.mts,
             event_map.type as wet,
             (case when event_map.event = event_map.type then event_map.event
                   else event_map.type || ':' || event_map.event end) as evt,
             query_map.query_id as qid,
             expanded.datid
      from expanded
      join ash.wait_event_map as event_map on event_map.id = expanded.wait_id
      left join ash.query_map_all as query_map
        on query_map.slot = expanded.slot
        and query_map.id = expanded.map_id
        and expanded.map_id <> 0
      where (wait_event_type is null or event_map.type = wait_event_type)
        and (wait_event is null
             or (case when event_map.event = event_map.type
                      then event_map.event
                      else event_map.type || ':' || event_map.event
                 end) = wait_event
             or event_map.event = wait_event)
        -- function-qualified: bare query_id is ambiguous against query_id col
        and (_grain_by.query_id is null
             or query_map.query_id = _grain_by.query_id)
    )
    select decoded.mts,
           case dimension
             when 'wait_event_type' then decoded.wet
             when 'wait_event' then decoded.evt
             /*
              * unattributed activity (no query_id captured) keeps a NULL key,
              * not a sentinel string: callers can tell "no attribution" from
              * a real key without parsing.
              */
             when 'query_id' then decoded.qid::text
             else coalesce(db.datname::text, '<oid:' || decoded.datid || '>')
           end,
           case when dimension = 'query_id' then decoded.qid else null end,
           count(*)::numeric,
           case when dimension = 'query_id' then decoded.datid end
    from decoded
    left join pg_database as db
      on dimension = 'database' and db.oid = decoded.datid
    group by 1, 2, 3, 5;
    return;
  end if;

  if source = 'rollup_1h_minutes' then
    /*
     * minute_counts is stored per (hour, datid), so a plain database
     * breakdown retains the same minute precision as an unfiltered scalar
     * read. Wait/query filters cannot be reconstructed from this total.
     */
    if dimension <> 'database'
       or wait_event_type is not null
       or wait_event is not null
       or query_id is not null then
      raise exception
        'ash._grain_by: rollup_1h_minutes supports only an unfiltered '
        'database dimension';
    end if;

    return query
    with hours as (
      select
        rollup_hour.ts,
        rollup_hour.datid,
        coalesce(
          db.datname::text,
          '<oid:' || rollup_hour.datid || '>'
        ) as database_key,
        rollup_hour.minute_counts,
        rollup_hour.wait_counts,
        ash._minute_counts_valid(
          rollup_hour.minute_counts,
          rollup_hour.wait_counts
        ) as has_minutes
      from ash.rollup_1h as rollup_hour
      left join pg_database as db
        on db.oid = rollup_hour.datid
      where rollup_hour.ts >= start_ts::bigint - 3540
        and rollup_hour.ts < end_ts::bigint
        and (v_datid is null or rollup_hour.datid = v_datid)
    ),
    grains as (
      select
        (hours.ts::bigint + (minute_elem.idx - 1) * 60)::int4 as mts,
        hours.database_key,
        minute_elem.mc::numeric as cnt
      from hours
      cross join lateral unnest(hours.minute_counts)
        with ordinality as minute_elem(mc, idx)
      where hours.has_minutes
        and minute_elem.mc is not null
        and hours.ts::bigint + (minute_elem.idx - 1) * 60 >= start_ts::bigint
        and hours.ts::bigint + (minute_elem.idx - 1) * 60 < end_ts::bigint
      union all
      select
        hours.ts,
        hours.database_key,
        (
          select coalesce(sum(hours.wait_counts[pos + 1]), 0)
          from generate_subscripts(hours.wait_counts, 1) as pos
          where pos % 2 = 1
        )::numeric
      from hours
      where not hours.has_minutes
        and hours.ts >= start_ts
        and hours.ts < end_ts
    )
    select
      grains.mts,
      grains.database_key,
      null::bigint,
      sum(grains.cnt)::numeric,
      null::oid
    from grains
    group by grains.mts, grains.database_key;
    return;
  end if;

  v_tbl := case
    when source = 'rollup_1h' then 'ash.rollup_1h'
    else 'ash.rollup_1m'
  end;

  if dimension in ('wait_event_type', 'wait_event') then
    return query execute format($q$
      select rollup.ts,
             %s as key, null::bigint as key_num,
             sum(rollup.wait_counts[pos + 1])::numeric as cnt,
             null::oid
      from %s as rollup
      cross join generate_subscripts(rollup.wait_counts, 1) as pos
      join ash.wait_event_map as event_map
        on event_map.id = rollup.wait_counts[pos]
      where pos %% 2 = 1 and rollup.ts >= $1 and rollup.ts < $2
        and ($3 is null or rollup.datid = $3)
        and ($4 is null or event_map.type = $4)
        and ($5 is null or %s = $5 or event_map.event = $5)
      group by rollup.ts, key
    $q$,
      case when dimension = 'wait_event_type' then 'event_map.type'
           else v_disp end,
      v_tbl, v_disp)
    using start_ts, end_ts, v_datid, wait_event_type, wait_event;

  elsif dimension = 'query_id' then
    return query execute format($q$
      /*
       * Per source row, one grouped query-array pass emits every named query
       * plus a grand-total grouping set. The grand total becomes the
       * non-negative wait-total difference: query_counts intentionally omits
       * below-threshold IDs and an hourly row retains only its top 100.
       *
       * Writer-produced arrays are one-based pairs whose non-negative query
       * totals do not exceed their wait totals. This keeps the residual in the
       * same stream as named rows without the former second query_counts scan
       * or a window-wide materialized expansion. Explicit query_id filters
       * never reach this public rollup path; the residual predicate also keeps
       * direct helper calls honest.
       */
      select
        rollup.ts,
        keyed.query_id::text as key,
        keyed.query_id::bigint as key_num,
        sum(keyed.cnt)::numeric as cnt,
        rollup.datid
      from %s as rollup
      cross join lateral (
        select coalesce(
          sum(rollup.wait_counts[pair_pos + 1]),
          0
        )::numeric as cnt
        from generate_series(
          1,
          coalesce(cardinality(rollup.wait_counts), 0),
          2
        ) as pair_pos
      ) as wait_total
      cross join lateral (
        select
          case
            when grouping(query_pair.query_id) = 0
              then query_pair.query_id
          end as query_id,
          case
            when grouping(query_pair.query_id) = 0
              then sum(query_pair.cnt)
            else greatest(
              wait_total.cnt - coalesce(sum(query_pair.cnt), 0),
              0
            )
          end::numeric as cnt,
          grouping(query_pair.query_id) = 1 as is_residual
        from (
          select
            rollup.query_counts[pair_pos] as query_id,
            rollup.query_counts[pair_pos + 1]::numeric as cnt
          from generate_series(
            1,
            coalesce(cardinality(rollup.query_counts), 0),
            2
          ) as pair_pos
        ) as query_pair
        group by grouping sets ((query_pair.query_id), ())
      ) as keyed
      where rollup.ts >= $1
        and rollup.ts < $2
        and ($3 is null or rollup.datid = $3)
        and keyed.cnt > 0
        and (
          (keyed.is_residual and $4 is null)
          or (
            not keyed.is_residual
            and ($4 is null or keyed.query_id = $4)
          )
        )
      group by rollup.ts, keyed.query_id, rollup.datid
    $q$, v_tbl)
    using start_ts, end_ts, v_datid, query_id;

  else  -- database
    if query_id is not null then
      return query execute format($q$
        select rollup.ts,
               coalesce(db.datname::text, '<oid:' || rollup.datid || '>')
                 as key,
               null::bigint as key_num,
               (select coalesce(sum(rollup.query_counts[pos + 1]), 0)
                from generate_subscripts(rollup.query_counts, 1) as pos
                where pos %% 2 = 1
                  and rollup.query_counts[pos] = $4)::numeric as cnt,
               null::oid
        from %s as rollup
        left join pg_database as db on db.oid = rollup.datid
        where rollup.ts >= $1 and rollup.ts < $2
          and ($3 is null or rollup.datid = $3)
      $q$, v_tbl)
      using start_ts, end_ts, v_datid, query_id;
    else
      return query execute format($q$
        select rollup.ts,
               coalesce(db.datname::text, '<oid:' || rollup.datid || '>')
                 as key,
               null::bigint as key_num,
               (select coalesce(sum(rollup.wait_counts[pos + 1]), 0)
                from generate_subscripts(rollup.wait_counts, 1) as pos
                join ash.wait_event_map as event_map
                  on event_map.id = rollup.wait_counts[pos]
                where pos %% 2 = 1
                  and ($4 is null or event_map.type = $4)
                  and ($5 is null or %s = $5
                       or event_map.event = $5))::numeric as cnt,
               null::oid
        from %s as rollup
        left join pg_database as db on db.oid = rollup.datid
        where rollup.ts >= $1 and rollup.ts < $2
          and ($3 is null or rollup.datid = $3)
      $q$, v_disp, v_tbl)
      using start_ts, end_ts, v_datid, wait_event_type, wait_event;
    end if;
  end if;
end;
$$;

/*
 * Shared query-text rules. This immutable helper returns only a constant SQL
 * template; it accepts no schema and executes no lookup. Callers quote their
 * catalog-derived schema with format() and bind maxlen, query ID, and database
 * OID with USING. Readers can safely receive EXECUTE on this constant helper.
 */
create or replace function ash._pgss_query_text_sql()
returns text
language sql
immutable
parallel safe
set search_path = pg_catalog, ash
as $$
  -- Hidden IDs can collide across databases. Only visible matching IDs supply text.
  select 'select left(min(query) filter (where queryid = $2), $1) from %I.pg_stat_statements '
         'where (queryid = $2 or ($3 is null and queryid is null)) '
         'and ($3 is null or dbid = $3) '
         'having $3 is not null or count(distinct dbid) = 1';
$$;

/*
 * The single vertical drill: AAS broken down by one dimension, every row
 * carrying avg/peak/p99 plus its share (pct) of the window total. Filters
 * compose with the dimension. Every explicit query_id filter needs exact raw
 * attribution. An unfiltered rollup query breakdown carries unpreserved
 * attribution in its NULL key. query_text is filled only for the query_id
 * dimension with pg_stat_statements present. order_by picks the
 * ranking metric BEFORE the top-n cut: 'avg' (default; sustained load),
 * 'peak' or 'p99' (spike-first — a query dominant for one minute of an
 * incident ranks above cosmetic baseline rows that beat it on average).
 */
create or replace function ash.top(
  dimension text,
  since timestamptz default null,
  until timestamptz default null,
  wait_event_type text default null,
  wait_event text default null,
  query_id bigint default null,
  database name default null,
  n int default 10,
  bucket interval default '1 minute',
  order_by text default 'avg'
)
returns table (
  key text,
  query_text text,
  source text,
  period_start timestamptz,
  period_end timestamptz,
  effective_bucket interval,
  avg_aas numeric,
  peak_aas numeric,
  p99_aas numeric,
  backend_seconds numeric,
  pct numeric
)
language plpgsql
stable
set jit = off
-- pgss data access is schema-qualified via ash._pgss_schema() (#115); public
-- stays in the path only as defense-in-depth and to keep this function in the
-- catalog-derived set that ash._apply_pgss_search_path() rewrites.
set search_path = pg_catalog, ash, public
as $$
declare
  v_from timestamptz := coalesce(
    since, until - interval '1 hour', now() - interval '1 hour');
  v_to timestamptz := coalesce(until, now());
  v_start_ts int4;
  v_end_ts int4;
  v_bucket_secs int4;
  v_requested_bucket_secs numeric;
  v_grain_secs int4;
  v_si numeric;
  v_source text;
  v_read_source text;
  v_tie boolean;
  v_exact_query boolean;
  v_coarser_query_history boolean;
  v_extrema_supported boolean;
  v_raw_start timestamptz;
  v_period_start timestamptz;
  v_period_end timestamptz;
  v_filter_datid oid;
  v_raw_slots smallint[];
  v_covered_buckets int4[];
  v_pgss_schema text;
  v_pgss_batch_sql text;
  v_key_num bigint;
  v_datid oid;
  v_has_lookup boolean := false;
  v_row_count integer := 0;
  v_idx integer;
  v_keys text[] := '{}';
  v_key_nums bigint[] := '{}';
  v_datids oid[] := '{}';
  v_avg_aas numeric[] := '{}';
  v_peak_aas numeric[] := '{}';
  v_p99_aas numeric[] := '{}';
  v_backend_seconds numeric[] := '{}';
  v_pcts numeric[] := '{}';
  v_query_texts text[];
begin
  if v_from > v_to then
    raise exception
      'ash.top: since must be less than or equal to until';
  end if;

  if dimension is null or dimension not in (
       'wait_event_type', 'wait_event', 'query_id', 'database'
     ) then
    raise exception
      'ash.top: unknown dimension %; '
      'use wait_event_type|wait_event|query_id|database', dimension;
  end if;
  if order_by not in ('avg', 'peak', 'p99') then
    raise exception 'ash.top: unknown order_by %; use avg|peak|p99', order_by;
  end if;
  v_requested_bucket_secs := extract(epoch from bucket);
  if v_requested_bucket_secs is null or v_requested_bucket_secs < 60 then
    raise exception 'bucket must be at least 1 minute, got %', bucket;
  end if;
  if ceil(v_requested_bucket_secs) > 2147483647 then
    raise exception 'ash.top: bucket exceeds 2147483647 seconds, got %', bucket
      using errcode = '22023';
  end if;
  v_bucket_secs := ceil(v_requested_bucket_secs)::int4;

  v_start_ts := (ash.ts_from_timestamptz(date_trunc('minute', v_from, 'UTC')) / 60) * 60;
  v_end_ts := (ash.ts_from_timestamptz(date_trunc('minute', v_to, 'UTC')) / 60) * 60;
  -- overflow-safe empty/degenerate-window guard (#63).
  if v_end_ts <= v_start_ts then
    v_end_ts := least(v_start_ts::bigint + 60, 2147483647)::int4;
  end if;
  v_si := ash._sample_interval_secs();

  v_tie := (dimension in ('wait_event_type', 'wait_event')
            and query_id is not null)
        or (dimension = 'query_id'
            and (wait_event_type is not null or wait_event is not null))
        or (dimension = 'database' and query_id is not null
            and (wait_event_type is not null or wait_event is not null));
  v_exact_query := query_id is not null
                   or (
                     dimension = 'query_id'
                     and (
                       wait_event_type is not null
                       or wait_event is not null
                     )
                   );

  if v_exact_query then
    /*
     * An exact per-query drill can only be answered from the ring, so this
     * bypasses _pick_source entirely. Say so honestly before reading, rather
     * than letting the read fail with a bare 55000 — or, worse, reach the
     * tie-retention path and claim the samples do not exist and the drill is
     * unrecoverable, when both are false on the primary.
     */
    perform ash._require_raw_ring('exact query attribution');
    v_source := 'raw';
    v_coarser_query_history := ash._exact_query_uses_coarser(
      v_start_ts,
      v_end_ts,
      database
    );
    if v_tie or v_coarser_query_history then
      v_raw_start := case
        when v_coarser_query_history then ash._raw_oldest_sample()
        else ash._raw_retention_start()
      end;
      perform ash._raise_tie_retention(
        v_raw_start,
        v_start_ts,
        v_end_ts,
        v_from
      );
    end if;
    v_grain_secs := 60;
  else
    -- non-tie breakdown is an aggregate read: prefer rollup for wide windows.
    v_source := ash._pick_source_agg(ash.ts_to_timestamptz(v_start_ts),
                                     ash.ts_to_timestamptz(v_end_ts));
    v_grain_secs := case when v_source = 'rollup_1h' then 3600 else 60 end;
  end if;
  v_read_source := v_source;

  /*
   * minute_counts is per (hour, datid), so a plain database breakdown keeps
   * minute precision. Database reads with wait/query filters and every other
   * rollup_1h dimension use the hourly arrays.
   */
  if v_source = 'rollup_1h'
     and dimension = 'database'
     and wait_event_type is null
     and wait_event is null
     and query_id is null then
    v_read_source := 'rollup_1h_minutes';
    if ash._rollup_1h_has_flat(v_start_ts, v_end_ts, database) then
      v_source := 'rollup_1h_flat';
      v_grain_secs := 3600;
    else
      v_grain_secs := 60;
    end if;
  end if;

  if v_grain_secs = 3600 then
    v_start_ts := ((v_start_ts::bigint / 3600) * 3600)::int4;
    v_end_ts := least(
      ((v_end_ts::bigint + 3599) / 3600) * 3600,
      2147483647
    )::int4;
  end if;

  -- snap to a whole grain multiple (see ash.aas): a non-multiple bucket
  -- misaligns with the grain rows and fabricates per-bucket AAS.
  if v_bucket_secs > (2147483647 / v_grain_secs) * v_grain_secs then
    raise exception 'ash.top: bucket exceeds the supported range after grain alignment, got %', bucket
      using errcode = '22023';
  end if;
  v_bucket_secs := (
    (greatest(v_bucket_secs, v_grain_secs)::bigint + v_grain_secs - 1)
    / v_grain_secs * v_grain_secs
  )::int4;
  v_extrema_supported := v_grain_secs <= v_requested_bucket_secs;
  v_period_start := ash.ts_to_timestamptz(v_start_ts);
  v_period_end := ash.ts_to_timestamptz(v_end_ts);

  /*
   * Catalog-derived pgss schema (#115). Resolved once per call without a
   * probing scan of pg_stat_statements (#318): the view materializes every
   * entry and query text on each invocation, so probing costs a full read
   * even when no returned keys need text.
   */
  v_pgss_schema := case when dimension = 'query_id'
                        then ash._pgss_schema() end;

  if v_read_source = 'none' or greatest(n, 0) = 0 then
    return;
  end if;

  if database is not null then
    select db.oid into v_filter_datid from pg_database as db
    where db.datname = database;
    if v_filter_datid is null then
      return;
    end if;
  end if;

  /*
   * Zero-fill frame = the sampler-covered buckets, derived from the source's
   * grain timestamps INDEPENDENT of dimension/wait/query filters (#6), without
   * decoding sample.data[] or rollup wait_counts[] via _grain_counts().
   * Branching in PL/pgSQL avoids opening ash.sample when reading rollups on a
   * standby with an unlogged raw ring.
   */
  if v_read_source = 'raw' then
    v_raw_slots := ash._active_slots_for_at(v_period_start, v_period_end);
    select coalesce(
      array_agg(distinct ((((sample_row.sample_ts / 60) * 60) / v_bucket_secs) * v_bucket_secs)::int4),
      '{}'::int4[]
    )
    into v_covered_buckets
    from ash.sample as sample_row
    where sample_row.slot = any(v_raw_slots)
      and sample_row.sample_ts >= v_start_ts
      and sample_row.sample_ts < v_end_ts
      and (v_filter_datid is null or sample_row.datid = v_filter_datid);
  elsif v_read_source = 'rollup_1m' then
    select coalesce(
      array_agg(distinct ((((rollup_min.ts / 60) * 60) / v_bucket_secs) * v_bucket_secs)::int4),
      '{}'::int4[]
    )
    into v_covered_buckets
    from ash.rollup_1m as rollup_min
    where rollup_min.ts >= v_start_ts
      and rollup_min.ts < v_end_ts
      and (v_filter_datid is null or rollup_min.datid = v_filter_datid);
  elsif v_read_source = 'rollup_1h' then
    select coalesce(
      array_agg(distinct ((((rollup_hour.ts / 3600) * 3600) / v_bucket_secs) * v_bucket_secs)::int4),
      '{}'::int4[]
    )
    into v_covered_buckets
    from ash.rollup_1h as rollup_hour
    where rollup_hour.ts >= v_start_ts
      and rollup_hour.ts < v_end_ts
      and (v_filter_datid is null or rollup_hour.datid = v_filter_datid);
  elsif v_read_source = 'rollup_1h_minutes' and v_grain_secs = 60 then
    select coalesce(
      array_agg(distinct ((((rollup_hour.ts::bigint + (minute_elem.idx - 1) * 60) / 60 * 60)
                          / v_bucket_secs) * v_bucket_secs)::int4),
      '{}'::int4[]
    )
    into v_covered_buckets
    from ash.rollup_1h as rollup_hour
    cross join lateral unnest(rollup_hour.minute_counts)
      with ordinality as minute_elem(mc, idx)
    where rollup_hour.ts >= v_start_ts::bigint - 3540
      and rollup_hour.ts < v_end_ts::bigint
      and (v_filter_datid is null or rollup_hour.datid = v_filter_datid)
      and minute_elem.mc is not null
      and rollup_hour.ts::bigint + (minute_elem.idx - 1) * 60 >= v_start_ts::bigint
      and rollup_hour.ts::bigint + (minute_elem.idx - 1) * 60 < v_end_ts::bigint;
  else  -- rollup_1h_minutes with flat hours (v_grain_secs = 3600)
    select coalesce(
      array_agg(distinct ((((rollup_hour.ts / 3600) * 3600) / v_bucket_secs) * v_bucket_secs)::int4),
      '{}'::int4[]
    )
    into v_covered_buckets
    from ash.rollup_1h as rollup_hour
    where rollup_hour.ts >= v_start_ts
      and rollup_hour.ts < v_end_ts
      and (v_filter_datid is null or rollup_hour.datid = v_filter_datid)
      and (
        not ash._minute_counts_valid(rollup_hour.minute_counts, rollup_hour.wait_counts)
        or exists (
          select from unnest(rollup_hour.minute_counts) as minute_elem(mc)
          where minute_elem.mc is not null
        )
      );
  end if;

  if coalesce(cardinality(v_covered_buckets), 0) = 0 then
    return;
  end if;

  for
    key,
    v_key_num,
    v_datid,
    source,
    period_start,
    period_end,
    effective_bucket,
    avg_aas,
    peak_aas,
    p99_aas,
    backend_seconds,
    pct
  in
  /*
   * Buckets are calendar-aligned (floored to bucket relative to ash.epoch(),
   * midnight UTC), matching ash.aas()/ash.timeline(): the same absolute
   * window always yields the same bucket boundaries. Edge buckets clipped by
   * the window divide by their in-window coverage only.
   */
  with source_keyed as (
    select
      grain_by_row.ts,
      grain_by_row.key,
      grain_by_row.key_num,
      grain_by_row.cnt,
      grain_by_row.datid
    from ash._grain_by(v_start_ts, v_end_ts, v_read_source, dimension,
           wait_event_type, wait_event, query_id, database) as grain_by_row
  ),
  keyed_grains as (
    select
      (source_keyed.ts / v_grain_secs) * v_grain_secs as gstart,
      source_keyed.key,
      max(source_keyed.key_num) as key_num,
      sum(source_keyed.cnt) as cnt,
      source_keyed.datid
    from source_keyed
    group by 1, source_keyed.key, source_keyed.datid
  ),
  keyed as (
    select
      (keyed_grains.gstart / v_bucket_secs) * v_bucket_secs as bstart,
      keyed_grains.key,
      keyed_grains.key_num,
      keyed_grains.cnt,
      keyed_grains.datid
    from keyed_grains
  ),
  covered as (
    select bstart from unnest(v_covered_buckets) as bstart
  ),
  keys as (
    select keyed.key, max(keyed.key_num) as key_num, sum(keyed.cnt) as total,
           case when count(distinct keyed.datid) = 1 then min(keyed.datid) end as datid
    from keyed
    group by keyed.key
    having sum(keyed.cnt) > 0
  ),
  grand as (select coalesce(sum(total), 0) as grand_total from keys),
  /*
   * Only the returned top-N need per-bucket peak/p99, so for the default
   * avg ordering, limit before the cross-join zero-fill (bounds it to
   * N x covered buckets). peak/p99 ordering must rank on the per-bucket
   * stats themselves, so it keeps every key through the zero-fill and cuts
   * at the final ORDER BY.
   */
  top_keys as (
    select * from keys order by total desc
    limit case when order_by = 'avg' or not v_extrema_supported
          then greatest(n, 0)
          else 2147483647 end
  ),
  key_bucket_data as (
    select keyed.key, keyed.bstart, sum(keyed.cnt) as bcnt
    from keyed group by keyed.key, keyed.bstart
  ),
  key_bucket as (
    select top_keys.key, top_keys.key_num, top_keys.total, top_keys.datid, covered.bstart,
           coalesce(key_bucket_data.bcnt, 0) as bcnt
    from top_keys
    cross join covered
    left join key_bucket_data
      on key_bucket_data.key is not distinct from top_keys.key
      and key_bucket_data.bstart = covered.bstart
  ),
  per_key as (
    select key_bucket.key, key_bucket.key_num, key_bucket.total, key_bucket.datid,
           round(key_bucket.total * v_si
                 / (v_end_ts - v_start_ts)::numeric, 2) as avg_aas,
           case when v_extrema_supported then
             round(max(key_bucket.bcnt * v_si
                       / (least(key_bucket.bstart::bigint + v_bucket_secs, v_end_ts)
                          - greatest(key_bucket.bstart, v_start_ts))), 2)
           end as peak_aas,
           case when v_extrema_supported then
             round(percentile_cont(0.99) within group (
                     order by key_bucket.bcnt * v_si
                       / (least(key_bucket.bstart::bigint + v_bucket_secs, v_end_ts)
                          - greatest(key_bucket.bstart, v_start_ts))
                   )::numeric, 2)
           end as p99_aas
    from key_bucket
    group by key_bucket.key, key_bucket.key_num, key_bucket.total, key_bucket.datid
  )
  select
    per_key.key,
    per_key.key_num,
    per_key.datid,
    v_source,
    v_period_start,
    v_period_end,
    v_bucket_secs * interval '1 second',
    per_key.avg_aas,
    per_key.peak_aas,
    per_key.p99_aas,
    round(per_key.total * v_si, 2),
    round(per_key.total * 100.0 / nullif(grand.grand_total, 0), 2)
  from per_key
  cross join grand
  order by case order_by
             when 'peak' then per_key.peak_aas
             when 'p99' then per_key.p99_aas
             else per_key.total
           end desc, per_key.total desc
  limit greatest(n, 0)
  loop
    if v_pgss_schema is null then
      query_text := null;
      return next;
    else
      v_row_count := v_row_count + 1;
      v_keys[v_row_count] := key;
      v_key_nums[v_row_count] := v_key_num;
      v_datids[v_row_count] := v_datid;
      v_avg_aas[v_row_count] := avg_aas;
      v_peak_aas[v_row_count] := peak_aas;
      v_p99_aas[v_row_count] := p99_aas;
      v_backend_seconds[v_row_count] := backend_seconds;
      v_pcts[v_row_count] := pct;
      if v_key_num is not null and v_datid is not null then
        v_has_lookup := true;
      end if;
    end if;
  end loop;

  if v_row_count > 0 then
    if v_has_lookup then
      /*
       * Single catalog-qualified scan of pg_stat_statements for all returned
       * keys (#115, #318). A NULL v_datid means the key spans ASH databases,
       * so attaching one database's text is unsafe and distinct_req skips it.
       * Reuses the shared attribution template (ash._pgss_query_text_sql())
       * over the pre-filtered slice; any failure leaves query_text NULL —
       * degraded, never spoofed.
       */
      begin
        v_pgss_batch_sql := format(
          'with raw_req as ('
          '  select req.ord, req.queryid, req.dbid '
          '  from unnest($2::bigint[], $3::oid[]) '
          '    with ordinality as req(queryid, dbid, ord)'
          '), '
          'distinct_req as ('
          '  select distinct raw_req.queryid as req_qid, raw_req.dbid as req_dbid '
          '  from raw_req '
          '  where raw_req.queryid is not null '
          '    and raw_req.dbid is not null'
          '), '
          'pgss_slice as materialized ('
          '  select pgss.queryid, pgss.dbid, pgss.query '
          '  from %1$I.pg_stat_statements as pgss '
          '  where pgss.queryid = any(array(select distinct req_qid from distinct_req)) '
          '    and pgss.dbid = any(array(select distinct req_dbid from distinct_req))'
          '), '
          'resolved(queryid, dbid, query_text) as ('
          '  %2$s'
          ') '
          'select array_agg(resolved.query_text order by raw_req.ord) '
          'from raw_req '
          'left join resolved '
          '  on resolved.queryid = raw_req.queryid '
          ' and resolved.dbid = raw_req.dbid',
          v_pgss_schema,
          replace(
            replace(
              regexp_replace(
                regexp_replace(
                  regexp_replace(
                    ash._pgss_query_text_sql(),
                    '^\s*select\s+',
                    'select req.req_qid, req.req_dbid, ',
                    'i'
                  ),
                  '\s+from\s+%I\.pg_stat_statements\s+',
                  ' from distinct_req as req '
                  'join pgss_slice '
                  '  on pgss_slice.queryid = req.req_qid '
                  ' and pgss_slice.dbid = req.req_dbid ',
                  'i'
                ),
                '\s+having\s+',
                ' group by req.req_qid, req.req_dbid having ',
                'i'
              ),
              '$2', 'req.req_qid'
            ),
            '$3', 'req.req_dbid'
          )
        );
        execute v_pgss_batch_sql
          into v_query_texts using 100, v_key_nums, v_datids;
      exception when others then
        v_query_texts := null;
      end;
    end if;

    for v_idx in 1..v_row_count loop
      key := v_keys[v_idx];
      query_text := case when v_query_texts is not null
                         then v_query_texts[v_idx] end;
      avg_aas := v_avg_aas[v_idx];
      peak_aas := v_peak_aas[v_idx];
      p99_aas := v_p99_aas[v_idx];
      backend_seconds := v_backend_seconds[v_idx];
      pct := v_pcts[v_idx];
      return next;
    end loop;
  end if;
end;
$$;

-- Before/after comparison of two windows (US-7). dimension => null gives one
-- overall row; a dimension gives the top rows by abs(avg_delta) via a full outer
-- join across the two windows (a key present in only one window still appears).
-- avg_delta is window-2 minus window-1.
-- Coverage honesty: a window with NO data coverage (e.g. entirely past
-- retention) reports NULL on its side — in both overall and per-dimension
-- modes — and avg_delta is NULL, never a fake zero-baseline "regression";
-- a NOTICE names the uncovered window. Within a covered window, a key absent
-- from one side is a true measured zero and the delta stands.
create or replace function ash.compare(
  since_1 timestamptz,
  until_1 timestamptz,
  since_2 timestamptz,
  until_2 timestamptz,
  dimension text default null,
  n int default 10,
  wait_event_type text default null,
  wait_event text default null,
  query_id bigint default null,
  database name default null,
  bucket interval default '1 minute'
)
returns table (
  key text,
  query_text text,
  source_1 text,
  source_2 text,
  period_start_1 timestamptz,
  period_end_1 timestamptz,
  period_start_2 timestamptz,
  period_end_2 timestamptz,
  effective_bucket_1 interval,
  effective_bucket_2 interval,
  avg_aas_1 numeric,
  avg_aas_2 numeric,
  avg_delta numeric,
  peak_aas_1 numeric,
  peak_aas_2 numeric,
  p99_aas_1 numeric,
  p99_aas_2 numeric,
  pct_1 numeric,
  pct_2 numeric
)
language plpgsql
stable
set jit = off
set search_path = pg_catalog, ash, public
as $$
declare
  v_from1 timestamptz := coalesce(
    since_1, until_1 - interval '1 hour', now() - interval '1 hour');
  v_to1 timestamptz := coalesce(until_1, now());
  v_from2 timestamptz := coalesce(
    since_2, until_2 - interval '1 hour', now() - interval '1 hour');
  v_to2 timestamptz := coalesce(until_2, now());
  v_aas1 record;
  v_aas2 record;
  v_cov1 boolean := false;
  v_cov2 boolean := false;
  v_start1 int4;
  v_end1 int4;
  v_start2 int4;
  v_end2 int4;
  v_pstart1 timestamptz;
  v_pend1 timestamptz;
  v_pstart2 timestamptz;
  v_pend2 timestamptz;
  v_requested_bucket_secs numeric;
  v_effective_bucket_secs1 int4;
  v_effective_bucket_secs2 int4;
  v_grain1 int4;
  v_grain2 int4;
  v_si numeric;
  v_source1 text;
  v_source2 text;
  v_read_source1 text;
  v_read_source2 text;
  v_datid oid;
  v_tie boolean;
  v_exact_query boolean;
  v_coarser boolean;
  v_raw_start timestamptz;
  v_extrema_mismatch boolean;
  v_compute_extrema boolean;
  v_need_covered boolean;
  v_win integer;
  v_cur_read_source text;
  v_cur_grain int4;
  v_cur_start int4;
  v_cur_end int4;
  v_cur_bucket int4;
  v_cur_pstart timestamptz;
  v_cur_pend timestamptz;
  v_cur_slots smallint[];
  v_cur_cov boolean;
  v_cur_covered int4[];
  v_covered1 int4[] := '{}';
  v_covered2 int4[] := '{}';
  v_pgss_schema text;
  v_pgss_batch_sql text;
  v_w1_present boolean;
  v_w2_present boolean;
  v_w1_qid bigint;
  v_w1_datid oid;
  v_w2_qid bigint;
  v_w2_datid oid;
  v_has_lookup boolean := false;
  v_row_count integer := 0;
  v_idx integer;
  v_keys text[] := '{}';
  v_w1_presents boolean[] := '{}';
  v_w2_presents boolean[] := '{}';
  v_w1_qids bigint[] := '{}';
  v_w1_datids oid[] := '{}';
  v_w2_qids bigint[] := '{}';
  v_w2_datids oid[] := '{}';
  v_avg_aas_1s numeric[] := '{}';
  v_avg_aas_2s numeric[] := '{}';
  v_avg_deltas numeric[] := '{}';
  v_peak_aas_1s numeric[] := '{}';
  v_peak_aas_2s numeric[] := '{}';
  v_p99_aas_1s numeric[] := '{}';
  v_p99_aas_2s numeric[] := '{}';
  v_pct_1s numeric[] := '{}';
  v_pct_2s numeric[] := '{}';
  v_query_texts text[];
  v_t1 text;
  v_t2 text;
begin
  -- validate here, in compare's own frame, so the error names ash.compare
  -- and never leaks internal helpers.
  if dimension is not null
     and dimension not in (
           'wait_event_type', 'wait_event', 'query_id', 'database'
         ) then
    raise exception
      'ash.compare: unknown dimension %; use '
      'wait_event_type|wait_event|query_id|database '
      '(or null for one overall row)', dimension;
  end if;
  if v_from1 > v_to1 then
    raise exception
      'ash.compare: since_1 must be less than or equal to until_1';
  end if;
  if v_from2 > v_to2 then
    raise exception
      'ash.compare: since_2 must be less than or equal to until_2';
  end if;

  if dimension is null then
    begin
      select * into v_aas1 from ash.aas(v_from1, v_to1,
        wait_event_type, wait_event, query_id, database, bucket);
      select * into v_aas2 from ash.aas(v_from2, v_to2,
        wait_event_type, wait_event, query_id, database, bucket);
    exception when invalid_parameter_value then
      if sqlerrm like 'ash.aas: bucket %' then
        raise exception 'ash.compare:%', substr(sqlerrm, 9) using errcode = '22023';
      end if;
      raise;
    end;
    v_cov1 := v_aas1.buckets_with_data > 0;
    v_cov2 := v_aas2.buckets_with_data > 0;
    /*
     * The displayed bucket can be the same even when one side consists of one
     * retained hour average and the other consists of minute observations.
     * Track that underlying read grain separately: equal bucket labels alone
     * do not make the extrema distributions comparable.
     */
    v_grain1 := case
      when v_aas1.source in ('rollup_1h', 'rollup_1h_flat')
           and (
             v_aas1.source = 'rollup_1h_flat'
             or wait_event_type is not null
             or wait_event is not null
             or query_id is not null
           ) then 3600
      else 60
    end;
    v_grain2 := case
      when v_aas2.source in ('rollup_1h', 'rollup_1h_flat')
           and (
             v_aas2.source = 'rollup_1h_flat'
             or wait_event_type is not null
             or wait_event is not null
             or query_id is not null
           ) then 3600
      else 60
    end;

    if not v_cov1 then
      raise notice
        'ash.compare: window 1 (% to %) has no data coverage — its columns '
        'and avg_delta are NULL, not zero. Check retention with ash.status() '
        'before reading a delta as a change.',
        v_aas1.period_start, v_aas1.period_end;
    end if;
    if not v_cov2 then
      raise notice
        'ash.compare: window 2 (% to %) has no data coverage — its columns '
        'and avg_delta are NULL, not zero. Check retention with ash.status() '
        'before reading a delta as a change.',
        v_aas2.period_start, v_aas2.period_end;
    end if;

    v_extrema_mismatch :=
      v_grain1 <> v_grain2
      or v_aas1.effective_bucket <> v_aas2.effective_bucket;
    return query
    select
      'overall'::text, null::text,
      v_aas1.source,
      v_aas2.source,
      v_aas1.period_start,
      v_aas1.period_end,
      v_aas2.period_start,
      v_aas2.period_end,
      v_aas1.effective_bucket,
      v_aas2.effective_bucket,
      case when v_cov1 then v_aas1.avg_aas end,
      case when v_cov2 then v_aas2.avg_aas end,
      case when v_cov1 and v_cov2
           then round(v_aas2.avg_aas - v_aas1.avg_aas, 2) end,
      case when v_cov1 and not v_extrema_mismatch
           then v_aas1.peak_aas end,
      case when v_cov2 and not v_extrema_mismatch
           then v_aas2.peak_aas end,
      case when v_cov1 and not v_extrema_mismatch
           then v_aas1.p99_aas end,
      case when v_cov2 and not v_extrema_mismatch
           then v_aas2.p99_aas end,
      null::numeric, null::numeric;
    return;
  end if;

  /*
   * Dimensional compare: plan both windows directly without running two extra
   * ash.aas() scans or fetching unbounded ash.top() extrema/query_text for
   * keys that LIMIT n discards.
   */
  v_requested_bucket_secs := extract(epoch from bucket);
  if v_requested_bucket_secs is null or v_requested_bucket_secs < 60 then
    raise exception 'bucket must be at least 1 minute, got %', bucket;
  end if;
  if ceil(v_requested_bucket_secs) > 2147483647 then
    raise exception 'ash.compare: bucket exceeds 2147483647 seconds, got %', bucket
      using errcode = '22023';
  end if;

  v_start1 := (ash.ts_from_timestamptz(date_trunc('minute', v_from1, 'UTC')) / 60) * 60;
  v_end1 := (ash.ts_from_timestamptz(date_trunc('minute', v_to1, 'UTC')) / 60) * 60;
  if v_end1 <= v_start1 then
    v_end1 := least(v_start1::bigint + 60, 2147483647)::int4;
  end if;
  v_start2 := (ash.ts_from_timestamptz(date_trunc('minute', v_from2, 'UTC')) / 60) * 60;
  v_end2 := (ash.ts_from_timestamptz(date_trunc('minute', v_to2, 'UTC')) / 60) * 60;
  if v_end2 <= v_start2 then
    v_end2 := least(v_start2::bigint + 60, 2147483647)::int4;
  end if;

  v_si := ash._sample_interval_secs();

  v_tie := (dimension in ('wait_event_type', 'wait_event')
            and query_id is not null)
        or (dimension = 'query_id'
            and (wait_event_type is not null or wait_event is not null))
        or (dimension = 'database' and query_id is not null
            and (wait_event_type is not null or wait_event is not null));
  v_exact_query := query_id is not null
                   or (
                     dimension = 'query_id'
                     and (
                       wait_event_type is not null
                       or wait_event is not null
                     )
                   );

  if v_exact_query then
    perform ash._require_raw_ring('exact query attribution');
    v_source1 := 'raw';
    v_source2 := 'raw';

    v_coarser := ash._exact_query_uses_coarser(v_start1, v_end1, database);
    if v_tie or v_coarser then
      v_raw_start := case
        when v_coarser then ash._raw_oldest_sample()
        else ash._raw_retention_start()
      end;
      perform ash._raise_tie_retention(v_raw_start, v_start1, v_end1, v_from1);
    end if;

    v_coarser := ash._exact_query_uses_coarser(v_start2, v_end2, database);
    if v_tie or v_coarser then
      v_raw_start := case
        when v_coarser then ash._raw_oldest_sample()
        else ash._raw_retention_start()
      end;
      perform ash._raise_tie_retention(v_raw_start, v_start2, v_end2, v_from2);
    end if;
  else
    v_source1 := ash._pick_source_agg(
      ash.ts_to_timestamptz(v_start1),
      ash.ts_to_timestamptz(v_end1)
    );
    v_source2 := ash._pick_source_agg(
      ash.ts_to_timestamptz(v_start2),
      ash.ts_to_timestamptz(v_end2)
    );
  end if;
  v_read_source1 := v_source1;
  v_read_source2 := v_source2;
  v_grain1 := case when v_source1 = 'rollup_1h' then 3600 else 60 end;
  v_grain2 := case when v_source2 = 'rollup_1h' then 3600 else 60 end;

  if v_source1 = 'rollup_1h'
     and dimension = 'database'
     and wait_event_type is null
     and wait_event is null
     and query_id is null then
    v_read_source1 := 'rollup_1h_minutes';
    if ash._rollup_1h_has_flat(v_start1, v_end1, database) then
      v_source1 := 'rollup_1h_flat';
    else
      v_grain1 := 60;
    end if;
  end if;
  if v_source2 = 'rollup_1h'
     and dimension = 'database'
     and wait_event_type is null
     and wait_event is null
     and query_id is null then
    v_read_source2 := 'rollup_1h_minutes';
    if ash._rollup_1h_has_flat(v_start2, v_end2, database) then
      v_source2 := 'rollup_1h_flat';
    else
      v_grain2 := 60;
    end if;
  end if;

  if v_grain1 = 3600 then
    v_start1 := ((v_start1::bigint / 3600) * 3600)::int4;
    v_end1 := least(
      ((v_end1::bigint + 3599) / 3600) * 3600,
      2147483647
    )::int4;
  end if;
  if v_grain2 = 3600 then
    v_start2 := ((v_start2::bigint / 3600) * 3600)::int4;
    v_end2 := least(
      ((v_end2::bigint + 3599) / 3600) * 3600,
      2147483647
    )::int4;
  end if;

  if ceil(v_requested_bucket_secs) > least(
       (2147483647 / v_grain1) * v_grain1,
       (2147483647 / v_grain2) * v_grain2
     ) then
    raise exception 'ash.compare: bucket exceeds the supported range after grain alignment, got %', bucket
      using errcode = '22023';
  end if;
  v_effective_bucket_secs1 := (
    (
      greatest(ceil(v_requested_bucket_secs)::int4, v_grain1)::bigint
      + v_grain1 - 1
    )
    / v_grain1 * v_grain1
  )::int4;
  v_effective_bucket_secs2 := (
    (
      greatest(ceil(v_requested_bucket_secs)::int4, v_grain2)::bigint
      + v_grain2 - 1
    )
    / v_grain2 * v_grain2
  )::int4;
  v_extrema_mismatch :=
    v_grain1 <> v_grain2
    or v_effective_bucket_secs1 <> v_effective_bucket_secs2;
  v_compute_extrema := not v_extrema_mismatch and v_grain1 <= v_requested_bucket_secs;
  v_need_covered := v_compute_extrema and greatest(n, 0) > 0;
  v_pstart1 := ash.ts_to_timestamptz(v_start1);
  v_pend1 := ash.ts_to_timestamptz(v_end1);
  v_pstart2 := ash.ts_to_timestamptz(v_start2);
  v_pend2 := ash.ts_to_timestamptz(v_end2);

  /*
   * Check window coverage (and gather covered buckets when extrema are needed)
   * using PL/pgSQL branches so ash.sample is never opened when reading rollups
   * on a standby with an unlogged raw ring.
   */
  if database is not null then
    select db.oid into v_datid from pg_database as db where db.datname = database;
  end if;

  if database is null or v_datid is not null then
    for v_win in 1..2 loop
      if v_win = 1 then
        v_cur_read_source := v_read_source1;
        v_cur_grain := v_grain1;
        v_cur_start := v_start1;
        v_cur_end := v_end1;
        v_cur_bucket := v_effective_bucket_secs1;
        v_cur_pstart := v_pstart1;
        v_cur_pend := v_pend1;
      else
        v_cur_read_source := v_read_source2;
        v_cur_grain := v_grain2;
        v_cur_start := v_start2;
        v_cur_end := v_end2;
        v_cur_bucket := v_effective_bucket_secs2;
        v_cur_pstart := v_pstart2;
        v_cur_pend := v_pend2;
      end if;
      v_cur_cov := false;
      v_cur_covered := '{}'::int4[];

      if v_cur_read_source = 'raw' then
        v_cur_slots := ash._active_slots_for_at(v_cur_pstart, v_cur_pend);
        if v_need_covered then
          select coalesce(
            array_agg(distinct ((((sample_row.sample_ts / 60) * 60) / v_cur_bucket) * v_cur_bucket)::int4),
            '{}'::int4[]
          ) into v_cur_covered
          from ash.sample as sample_row
          where sample_row.slot = any(v_cur_slots)
            and sample_row.sample_ts >= v_cur_start
            and sample_row.sample_ts < v_cur_end
            and (v_datid is null or sample_row.datid = v_datid);
          v_cur_cov := coalesce(cardinality(v_cur_covered), 0) > 0;
        else
          select exists (
            select from ash.sample as sample_row
            where sample_row.slot = any(v_cur_slots)
              and sample_row.sample_ts >= v_cur_start
              and sample_row.sample_ts < v_cur_end
              and (v_datid is null or sample_row.datid = v_datid)
          ) into v_cur_cov;
        end if;
      elsif v_cur_read_source = 'rollup_1m' then
        if v_need_covered then
          select coalesce(
            array_agg(distinct ((((rollup_min.ts / 60) * 60) / v_cur_bucket) * v_cur_bucket)::int4),
            '{}'::int4[]
          ) into v_cur_covered
          from ash.rollup_1m as rollup_min
          where rollup_min.ts >= v_cur_start and rollup_min.ts < v_cur_end
            and (v_datid is null or rollup_min.datid = v_datid);
          v_cur_cov := coalesce(cardinality(v_cur_covered), 0) > 0;
        else
          select exists (
            select from ash.rollup_1m as rollup_min
            where rollup_min.ts >= v_cur_start and rollup_min.ts < v_cur_end
              and (v_datid is null or rollup_min.datid = v_datid)
          ) into v_cur_cov;
        end if;
      elsif v_cur_read_source = 'rollup_1h' then
        if v_need_covered then
          select coalesce(
            array_agg(distinct ((((rollup_hour.ts / 3600) * 3600) / v_cur_bucket) * v_cur_bucket)::int4),
            '{}'::int4[]
          ) into v_cur_covered
          from ash.rollup_1h as rollup_hour
          where rollup_hour.ts >= v_cur_start and rollup_hour.ts < v_cur_end
            and (v_datid is null or rollup_hour.datid = v_datid);
          v_cur_cov := coalesce(cardinality(v_cur_covered), 0) > 0;
        else
          select exists (
            select from ash.rollup_1h as rollup_hour
            where rollup_hour.ts >= v_cur_start and rollup_hour.ts < v_cur_end
              and (v_datid is null or rollup_hour.datid = v_datid)
          ) into v_cur_cov;
        end if;
      elsif v_cur_read_source = 'rollup_1h_minutes' and v_cur_grain = 60 then
        if v_need_covered then
          select coalesce(
            array_agg(distinct ((((rollup_hour.ts::bigint + (minute_elem.idx - 1) * 60) / 60 * 60)
                                / v_cur_bucket) * v_cur_bucket)::int4),
            '{}'::int4[]
          ) into v_cur_covered
          from ash.rollup_1h as rollup_hour
          cross join lateral unnest(rollup_hour.minute_counts)
            with ordinality as minute_elem(mc, idx)
          where rollup_hour.ts >= v_cur_start::bigint - 3540
            and rollup_hour.ts < v_cur_end::bigint
            and (v_datid is null or rollup_hour.datid = v_datid)
            and minute_elem.mc is not null
            and rollup_hour.ts::bigint + (minute_elem.idx - 1) * 60 >= v_cur_start::bigint
            and rollup_hour.ts::bigint + (minute_elem.idx - 1) * 60 < v_cur_end::bigint;
          v_cur_cov := coalesce(cardinality(v_cur_covered), 0) > 0;
        else
          select exists (
            select from ash.rollup_1h as rollup_hour
            cross join lateral unnest(rollup_hour.minute_counts)
              with ordinality as minute_elem(mc, idx)
            where rollup_hour.ts >= v_cur_start::bigint - 3540
              and rollup_hour.ts < v_cur_end::bigint
              and (v_datid is null or rollup_hour.datid = v_datid)
              and minute_elem.mc is not null
              and rollup_hour.ts::bigint + (minute_elem.idx - 1) * 60 >= v_cur_start::bigint
              and rollup_hour.ts::bigint + (minute_elem.idx - 1) * 60 < v_cur_end::bigint
          ) into v_cur_cov;
        end if;
      elsif v_cur_read_source = 'rollup_1h_minutes' then
        if v_need_covered then
          select coalesce(
            array_agg(distinct ((((rollup_hour.ts / 3600) * 3600) / v_cur_bucket) * v_cur_bucket)::int4),
            '{}'::int4[]
          ) into v_cur_covered
          from ash.rollup_1h as rollup_hour
          where rollup_hour.ts >= v_cur_start and rollup_hour.ts < v_cur_end
            and (v_datid is null or rollup_hour.datid = v_datid)
            and (
              not ash._minute_counts_valid(rollup_hour.minute_counts, rollup_hour.wait_counts)
              or exists (
                select from unnest(rollup_hour.minute_counts) as minute_elem(mc)
                where minute_elem.mc is not null
              )
            );
          v_cur_cov := coalesce(cardinality(v_cur_covered), 0) > 0;
        else
          select exists (
            select from ash.rollup_1h as rollup_hour
            where rollup_hour.ts >= v_cur_start and rollup_hour.ts < v_cur_end
              and (v_datid is null or rollup_hour.datid = v_datid)
          ) into v_cur_cov;
        end if;
      end if;

      if v_win = 1 then
        v_cov1 := v_cur_cov;
        v_covered1 := v_cur_covered;
      else
        v_cov2 := v_cur_cov;
        v_covered2 := v_cur_covered;
      end if;
    end loop;
  end if;

  if not v_cov1 then
    raise notice
      'ash.compare: window 1 (% to %) has no data coverage — its columns '
      'and avg_delta are NULL, not zero. Check retention with ash.status() '
      'before reading a delta as a change.',
      v_pstart1, v_pend1;
  end if;
  if not v_cov2 then
    raise notice
      'ash.compare: window 2 (% to %) has no data coverage — its columns '
      'and avg_delta are NULL, not zero. Check retention with ash.status() '
      'before reading a delta as a change.',
      v_pstart2, v_pend2;
  end if;

  v_pgss_schema := case when dimension = 'query_id'
                        then ash._pgss_schema() end;

  if (not v_cov1 and not v_cov2) or greatest(n, 0) = 0 then
    return;
  end if;

  source_1 := v_source1;
  source_2 := v_source2;
  period_start_1 := v_pstart1;
  period_end_1 := v_pend1;
  period_start_2 := v_pstart2;
  period_end_2 := v_pend2;
  effective_bucket_1 := v_effective_bucket_secs1 * interval '1 second';
  effective_bucket_2 := v_effective_bucket_secs2 * interval '1 second';

  for
    key,
    v_w1_present,
    v_w2_present,
    v_w1_qid,
    v_w1_datid,
    v_w2_qid,
    v_w2_datid,
    avg_aas_1,
    avg_aas_2,
    avg_delta,
    peak_aas_1,
    peak_aas_2,
    p99_aas_1,
    p99_aas_2,
    pct_1,
    pct_2
  in
  with w1_keyed as materialized (
    select
      (((grain_row.ts / v_grain1) * v_grain1) / v_effective_bucket_secs1)
        * v_effective_bucket_secs1 as bstart,
      grain_row.key,
      grain_row.key_num,
      grain_row.cnt,
      grain_row.datid
    from ash._grain_by(v_start1, v_end1, v_read_source1, dimension,
           wait_event_type, wait_event, query_id, database) as grain_row
    where v_cov1
  ),
  w2_keyed as materialized (
    select
      (((grain_row.ts / v_grain2) * v_grain2) / v_effective_bucket_secs2)
        * v_effective_bucket_secs2 as bstart,
      grain_row.key,
      grain_row.key_num,
      grain_row.cnt,
      grain_row.datid
    from ash._grain_by(v_start2, v_end2, v_read_source2, dimension,
           wait_event_type, wait_event, query_id, database) as grain_row
    where v_cov2
  ),
  w1_keys as (
    select
      w1_keyed.key,
      max(w1_keyed.key_num) as key_num,
      sum(w1_keyed.cnt) as total,
      case when count(distinct w1_keyed.datid) = 1
           then min(w1_keyed.datid) end as datid
    from w1_keyed
    group by w1_keyed.key
    having sum(w1_keyed.cnt) > 0
  ),
  w1_grand as (
    select coalesce(sum(total), 0) as grand_total from w1_keys
  ),
  w1_agg as (
    select
      w1_keys.key,
      w1_keys.key_num,
      w1_keys.datid,
      round(w1_keys.total * v_si / (v_end1 - v_start1)::numeric, 2) as avg_aas,
      round(w1_keys.total * 100.0 / nullif(w1_grand.grand_total, 0), 2) as pct
    from w1_keys
    cross join w1_grand
  ),
  w2_keys as (
    select
      w2_keyed.key,
      max(w2_keyed.key_num) as key_num,
      sum(w2_keyed.cnt) as total,
      case when count(distinct w2_keyed.datid) = 1
           then min(w2_keyed.datid) end as datid
    from w2_keyed
    group by w2_keyed.key
    having sum(w2_keyed.cnt) > 0
  ),
  w2_grand as (
    select coalesce(sum(total), 0) as grand_total from w2_keys
  ),
  w2_agg as (
    select
      w2_keys.key,
      w2_keys.key_num,
      w2_keys.datid,
      round(w2_keys.total * v_si / (v_end2 - v_start2)::numeric, 2) as avg_aas,
      round(w2_keys.total * 100.0 / nullif(w2_grand.grand_total, 0), 2) as pct
    from w2_keys
    cross join w2_grand
  ),
  /*
   * Rank and LIMIT n BEFORE zero-filling peak/p99 and BEFORE pgss lookup.
   * NULL-safe full outer join: raw uncaptured attribution and the broader
   * rollup residual both keep a NULL key and must pair like any named query.
   */
  top_pairs as materialized (
    select
      row_number() over (
        order by abs(coalesce(w2_agg.avg_aas, 0) - coalesce(w1_agg.avg_aas, 0)) desc
      ) as pair_ord,
      coalesce(w1_agg.key, w2_agg.key) as key,
      (w1_agg.avg_aas is not null) as w1_present,
      (w2_agg.avg_aas is not null) as w2_present,
      w1_agg.key as w1_key,
      w2_agg.key as w2_key,
      w1_agg.key_num as w1_qid,
      w1_agg.datid as w1_datid,
      w2_agg.key_num as w2_qid,
      w2_agg.datid as w2_datid,
      w1_agg.avg_aas as avg_aas_1,
      w2_agg.avg_aas as avg_aas_2,
      case when v_cov1 and v_cov2
           then round(coalesce(w2_agg.avg_aas, 0)
                      - coalesce(w1_agg.avg_aas, 0), 2) end as avg_delta,
      w1_agg.pct as pct_1,
      w2_agg.pct as pct_2
    from w1_agg
    full outer join w2_agg
      on coalesce(w1_agg.key, chr(1)) = coalesce(w2_agg.key, chr(1))
    order by abs(coalesce(w2_agg.avg_aas, 0) - coalesce(w1_agg.avg_aas, 0)) desc
    limit greatest(n, 0)
  ),
  w1_key_bucket_data as (
    select w1_keyed.key, w1_keyed.bstart, sum(w1_keyed.cnt) as bcnt
    from w1_keyed
    where v_compute_extrema
      and exists (
        select from top_pairs as tp
        where tp.w1_present and tp.w1_key is not distinct from w1_keyed.key
      )
    group by w1_keyed.key, w1_keyed.bstart
  ),
  w1_extrema as (
    select
      tp.pair_ord,
      round(max(coalesce(bucket_data.bcnt, 0) * v_si
                / (least(bucket_row.bstart::bigint + v_effective_bucket_secs1, v_end1)
                   - greatest(bucket_row.bstart, v_start1))), 2) as peak_aas,
      round(percentile_cont(0.99) within group (
              order by coalesce(bucket_data.bcnt, 0) * v_si
                / (least(bucket_row.bstart::bigint + v_effective_bucket_secs1, v_end1)
                   - greatest(bucket_row.bstart, v_start1))
            )::numeric, 2) as p99_aas
    from top_pairs as tp
    cross join unnest(v_covered1) as bucket_row(bstart)
    left join w1_key_bucket_data as bucket_data
      on bucket_data.key is not distinct from tp.w1_key
     and bucket_data.bstart = bucket_row.bstart
    where v_compute_extrema and tp.w1_present
    group by tp.pair_ord
  ),
  w2_key_bucket_data as (
    select w2_keyed.key, w2_keyed.bstart, sum(w2_keyed.cnt) as bcnt
    from w2_keyed
    where v_compute_extrema
      and exists (
        select from top_pairs as tp
        where tp.w2_present and tp.w2_key is not distinct from w2_keyed.key
      )
    group by w2_keyed.key, w2_keyed.bstart
  ),
  w2_extrema as (
    select
      tp.pair_ord,
      round(max(coalesce(bucket_data.bcnt, 0) * v_si
                / (least(bucket_row.bstart::bigint + v_effective_bucket_secs2, v_end2)
                   - greatest(bucket_row.bstart, v_start2))), 2) as peak_aas,
      round(percentile_cont(0.99) within group (
              order by coalesce(bucket_data.bcnt, 0) * v_si
                / (least(bucket_row.bstart::bigint + v_effective_bucket_secs2, v_end2)
                   - greatest(bucket_row.bstart, v_start2))
            )::numeric, 2) as p99_aas
    from top_pairs as tp
    cross join unnest(v_covered2) as bucket_row(bstart)
    left join w2_key_bucket_data as bucket_data
      on bucket_data.key is not distinct from tp.w2_key
     and bucket_data.bstart = bucket_row.bstart
    where v_compute_extrema and tp.w2_present
    group by tp.pair_ord
  )
  select
    tp.key,
    tp.w1_present,
    tp.w2_present,
    tp.w1_qid,
    tp.w1_datid,
    tp.w2_qid,
    tp.w2_datid,
    tp.avg_aas_1,
    tp.avg_aas_2,
    tp.avg_delta,
    w1_extrema.peak_aas,
    w2_extrema.peak_aas,
    w1_extrema.p99_aas,
    w2_extrema.p99_aas,
    tp.pct_1,
    tp.pct_2
  from top_pairs as tp
  left join w1_extrema on w1_extrema.pair_ord = tp.pair_ord
  left join w2_extrema on w2_extrema.pair_ord = tp.pair_ord
  order by tp.pair_ord
  loop
    if v_pgss_schema is null then
      query_text := null;
      return next;
    else
      v_row_count := v_row_count + 1;
      v_keys[v_row_count] := key;
      v_w1_presents[v_row_count] := v_w1_present;
      v_w2_presents[v_row_count] := v_w2_present;
      v_w1_qids[v_row_count] := v_w1_qid;
      v_w1_datids[v_row_count] := v_w1_datid;
      v_w2_qids[v_row_count] := v_w2_qid;
      v_w2_datids[v_row_count] := v_w2_datid;
      v_avg_aas_1s[v_row_count] := avg_aas_1;
      v_avg_aas_2s[v_row_count] := avg_aas_2;
      v_avg_deltas[v_row_count] := avg_delta;
      v_peak_aas_1s[v_row_count] := peak_aas_1;
      v_peak_aas_2s[v_row_count] := peak_aas_2;
      v_p99_aas_1s[v_row_count] := p99_aas_1;
      v_p99_aas_2s[v_row_count] := p99_aas_2;
      v_pct_1s[v_row_count] := pct_1;
      v_pct_2s[v_row_count] := pct_2;
      if (v_w1_qid is not null and v_w1_datid is not null)
         or (v_w2_qid is not null and v_w2_datid is not null) then
        v_has_lookup := true;
      end if;
    end if;
  end loop;

  if v_row_count > 0 then
    if v_has_lookup then
      /*
       * Single catalog-qualified pg_stat_statements scan for both windows of
       * the <= n returned keys (#115, #318), reusing ash._pgss_query_text_sql().
       * Kept inline across top/compare/_samples to keep the pinned 49-function
       * reader surface unchanged (devel/tests/features_privileges.sql).
       */
      begin
        v_pgss_batch_sql := format(
          'with raw_req as ('
          '  select req.ord, req.queryid, req.dbid '
          '  from unnest($2::bigint[], $3::oid[]) '
          '    with ordinality as req(queryid, dbid, ord)'
          '), '
          'distinct_req as ('
          '  select distinct raw_req.queryid as req_qid, raw_req.dbid as req_dbid '
          '  from raw_req '
          '  where raw_req.queryid is not null '
          '    and raw_req.dbid is not null'
          '), '
          'pgss_slice as materialized ('
          '  select pgss.queryid, pgss.dbid, pgss.query '
          '  from %1$I.pg_stat_statements as pgss '
          '  where pgss.queryid = any(array(select distinct req_qid from distinct_req)) '
          '    and pgss.dbid = any(array(select distinct req_dbid from distinct_req))'
          '), '
          'resolved(queryid, dbid, query_text) as ('
          '  %2$s'
          ') '
          'select array_agg(resolved.query_text order by raw_req.ord) '
          'from raw_req '
          'left join resolved '
          '  on resolved.queryid = raw_req.queryid '
          ' and resolved.dbid = raw_req.dbid',
          v_pgss_schema,
          replace(
            replace(
              regexp_replace(
                regexp_replace(
                  regexp_replace(
                    ash._pgss_query_text_sql(),
                    '^\s*select\s+',
                    'select req.req_qid, req.req_dbid, ',
                    'i'
                  ),
                  '\s+from\s+%I\.pg_stat_statements\s+',
                  ' from distinct_req as req '
                  'join pgss_slice '
                  '  on pgss_slice.queryid = req.req_qid '
                  ' and pgss_slice.dbid = req.req_dbid ',
                  'i'
                ),
                '\s+having\s+',
                ' group by req.req_qid, req.req_dbid having ',
                'i'
              ),
              '$2', 'req.req_qid'
            ),
            '$3', 'req.req_dbid'
          )
        );
        execute v_pgss_batch_sql
          into v_query_texts
          using 100, v_w1_qids || v_w2_qids, v_w1_datids || v_w2_datids;
      exception when others then
        v_query_texts := null;
      end;
    end if;

    for v_idx in 1..v_row_count loop
      key := v_keys[v_idx];
      v_t1 := case when v_query_texts is not null then v_query_texts[v_idx] end;
      v_t2 := case when v_query_texts is not null then v_query_texts[v_row_count + v_idx] end;
      query_text := case
        when database is not null
          or not v_w1_presents[v_idx]
          or not v_w2_presents[v_idx]
          or v_t1 = v_t2
        then coalesce(v_t1, v_t2)
      end;
      avg_aas_1 := v_avg_aas_1s[v_idx];
      avg_aas_2 := v_avg_aas_2s[v_idx];
      avg_delta := v_avg_deltas[v_idx];
      peak_aas_1 := v_peak_aas_1s[v_idx];
      peak_aas_2 := v_peak_aas_2s[v_idx];
      p99_aas_1 := v_p99_aas_1s[v_idx];
      p99_aas_2 := v_p99_aas_2s[v_idx];
      pct_1 := v_pct_1s[v_idx];
      pct_2 := v_pct_2s[v_idx];
      return next;
    end loop;
  end if;
end;
$$;

/*
 * Query text for a query_id from pg_stat_statements, via dynamic SQL so the
 * reference is never parsed when pgss is absent (a static reference would make
 * the caller fail to plan). Trusts pgss only when the real extension schema is
 * resolvable (#87 anti-spoof), and schema-qualifies the reference with that
 * catalog-derived schema (#115): name resolution SKIPS search_path schemas the
 * caller lacks USAGE on, so an unqualified reference could fall through to a
 * planted public.pg_stat_statements and leak attacker-controlled query_text.
 * Returns null when unavailable (including permission-denied on the real
 * pgss schema) — degraded, never spoofed. Query IDs are database-local.
 * Unscoped lookups return NULL when matching or hidden IDs span databases.
 */
create or replace function ash._pgss_query_text(
  query_id bigint,
  maxlen int,
  database_oid oid
)
returns text
language plpgsql
stable
set search_path = pg_catalog, ash, public
as $$
declare
  v_text text;
  v_pgss_schema text := ash._pgss_schema();
begin
  if query_id is null or v_pgss_schema is null then
    return null;
  end if;
  begin
    execute format(ash._pgss_query_text_sql(), v_pgss_schema)
      into v_text using maxlen, query_id, database_oid;
  exception when others then
    v_text := null;
  end;
  return v_text;
end;
$$;

-- Preserve existing calls. Without a database, only an unambiguous lookup is safe.
create or replace function ash._pgss_query_text(
  query_id bigint,
  maxlen int default 80
)
returns text
language sql
stable
set search_path = pg_catalog, ash
as $$
  select ash._pgss_query_text($1, $2, null::oid);
$$;

/*
 * Decoded raw sample rows, newest first (2.0 conventions + uniform filters).
 * Raw evidence; reads ash.sample directly.
 *
 * Split into a thin public SQL wrapper (ash.samples, below) and this plpgsql
 * workhorse: PL/pgSQL forbids an IN parameter sharing a name with a RETURNS
 * TABLE column, and samples() both filters BY and returns wait_event /
 * query_id. SQL-language functions have no such restriction, so the wrapper
 * carries the uniform public filter names (wait_event, query_id) and this
 * internal body uses _filter-suffixed names for the two that collide.
 */
create or replace function ash._samples(
  since timestamptz default null,
  until timestamptz default null,
  n int default 100,
  wait_event_type text default null,
  wait_event_filter text default null,
  query_id_filter bigint default null,
  database name default null
)
returns table (
  sample_time timestamptz,
  database_name text,
  active_backends smallint,
  wait_event text,
  query_id bigint,
  query_text text
)
language plpgsql
stable
set jit = off
set search_path = pg_catalog, ash, public
as $$
declare
  v_from timestamptz := coalesce(
    since, until - interval '1 hour', now() - interval '1 hour');
  v_to timestamptz := coalesce(until, now());
  v_start int4;
  v_end int4;
  v_slots smallint[];
  v_datid oid;
  v_row_datid oid;
  v_pgss_schema text;
  v_pgss_batch_sql text;
  v_has_lookup boolean := false;
  v_row_count integer := 0;
  v_idx integer;
  v_sample_times timestamptz[] := '{}';
  v_database_names text[] := '{}';
  v_active_backends smallint[] := '{}';
  v_wait_events text[] := '{}';
  v_query_ids bigint[] := '{}';
  v_row_datids oid[] := '{}';
  v_query_texts text[];
begin
  -- Raw sample listing has no rollup equivalent.
  perform ash._require_raw_ring('ash.samples()');

  if v_from > v_to then
    raise exception
      'ash.samples: since must be less than or equal to until';
  end if;

  v_start := ash.ts_from_timestamptz(v_from);
  v_end := ash.ts_from_timestamptz(v_to);
  v_slots := ash._active_slots_for_at(v_from, v_to);
  if database is not null then
    select db.oid into v_datid from pg_database as db
    where db.datname = database;
    if v_datid is null then return; end if;
  end if;
  /*
   * Catalog-derived pgss schema (#115). Resolved once per call without a
   * probing scan of pg_stat_statements (#318).
   */
  v_pgss_schema := ash._pgss_schema();

  for sample_time, database_name, active_backends, wait_event, query_id, v_row_datid in
  with decoded as (
    select
      sample_row.sample_ts, sample_row.slot, sample_row.datid,
      sample_row.active_count,
      -(sample_row.data[data_idx]::bigint) as wait_id,
      sample_row.data[data_idx + 2 + backend.n] as map_id
    from ash.sample as sample_row
    cross join generate_subscripts(sample_row.data, 1) as data_idx
    cross join generate_series(
      0, greatest(sample_row.data[data_idx + 1] - 1, -1)
    ) as backend(n)
    where sample_row.slot = any(v_slots)
      and sample_row.sample_ts >= v_start and sample_row.sample_ts < v_end
      and sample_row.data[data_idx] < 0
      and data_idx + 1 <= array_length(sample_row.data, 1)
      and data_idx + 2 + backend.n <= array_length(sample_row.data, 1)
      and (v_datid is null or sample_row.datid = v_datid)
  ),
  resolved as (
    select
      decoded.sample_ts, decoded.datid, decoded.active_count,
      case when event_map.event = event_map.type then event_map.event
           else event_map.type || ':' || event_map.event end as wait_event,
      event_map.type as wet,
      query_map.query_id as qid
    from decoded
    join ash.wait_event_map as event_map on event_map.id = decoded.wait_id
    left join ash.query_map_all as query_map
      on query_map.slot = decoded.slot
      and query_map.id = decoded.map_id
      and decoded.map_id <> 0
    where (wait_event_type is null or event_map.type = wait_event_type)
      and (wait_event_filter is null
           or (case when event_map.event = event_map.type
                    then event_map.event
                    else event_map.type || ':' || event_map.event
               end) = wait_event_filter
           or event_map.event = wait_event_filter)
      and (query_id_filter is null or query_map.query_id = query_id_filter)
  )
  select
    ash.epoch() + make_interval(secs => resolved.sample_ts),
    coalesce(db.datname, '<oid:' || resolved.datid || '>')::text,
    resolved.active_count,
    resolved.wait_event,
    resolved.qid,
    resolved.datid
  from resolved
  left join pg_database as db on db.oid = resolved.datid
  order by resolved.sample_ts desc, resolved.wait_event
  limit greatest(n, 0)
  loop
    if v_pgss_schema is null then
      query_text := null;
      return next;
    else
      v_row_count := v_row_count + 1;
      v_sample_times[v_row_count] := sample_time;
      v_database_names[v_row_count] := database_name;
      v_active_backends[v_row_count] := active_backends;
      v_wait_events[v_row_count] := wait_event;
      v_query_ids[v_row_count] := query_id;
      v_row_datids[v_row_count] := v_row_datid;
      if query_id is not null and v_row_datid is not null then
        v_has_lookup := true;
      end if;
    end if;
  end loop;

  if v_row_count > 0 then
    if v_has_lookup then
      -- Single catalog-qualified pgss scan for all distinct (query_id, datid)
      -- pairs in this result (#115, #318).
      begin
        v_pgss_batch_sql := format(
          'with raw_req as ('
          '  select req.ord, req.queryid, req.dbid '
          '  from unnest($2::bigint[], $3::oid[]) '
          '    with ordinality as req(queryid, dbid, ord)'
          '), '
          'distinct_req as ('
          '  select distinct raw_req.queryid as req_qid, raw_req.dbid as req_dbid '
          '  from raw_req '
          '  where raw_req.queryid is not null '
          '    and raw_req.dbid is not null'
          '), '
          'pgss_slice as materialized ('
          '  select pgss.queryid, pgss.dbid, pgss.query '
          '  from %1$I.pg_stat_statements as pgss '
          '  where pgss.queryid = any(array(select distinct req_qid from distinct_req)) '
          '    and pgss.dbid = any(array(select distinct req_dbid from distinct_req))'
          '), '
          'resolved(queryid, dbid, query_text) as ('
          '  %2$s'
          ') '
          'select array_agg(resolved.query_text order by raw_req.ord) '
          'from raw_req '
          'left join resolved '
          '  on resolved.queryid = raw_req.queryid '
          ' and resolved.dbid = raw_req.dbid',
          v_pgss_schema,
          replace(
            replace(
              regexp_replace(
                regexp_replace(
                  regexp_replace(
                    ash._pgss_query_text_sql(),
                    '^\s*select\s+',
                    'select req.req_qid, req.req_dbid, ',
                    'i'
                  ),
                  '\s+from\s+%I\.pg_stat_statements\s+',
                  ' from distinct_req as req '
                  'join pgss_slice '
                  '  on pgss_slice.queryid = req.req_qid '
                  ' and pgss_slice.dbid = req.req_dbid ',
                  'i'
                ),
                '\s+having\s+',
                ' group by req.req_qid, req.req_dbid having ',
                'i'
              ),
              '$2', 'req.req_qid'
            ),
            '$3', 'req.req_dbid'
          )
        );
        execute v_pgss_batch_sql
          into v_query_texts using 80, v_query_ids, v_row_datids;
      exception when others then
        v_query_texts := null;
      end;
    end if;

    for v_idx in 1..v_row_count loop
      sample_time := v_sample_times[v_idx];
      database_name := v_database_names[v_idx];
      active_backends := v_active_backends[v_idx];
      wait_event := v_wait_events[v_idx];
      query_id := v_query_ids[v_idx];
      query_text := case when v_query_texts is not null
                         then v_query_texts[v_idx] end;
      return next;
    end loop;
  end if;
end;
$$;

/*
 * Public wrapper carrying the uniform filter names (wait_event, query_id) —
 * see ash._samples above for why the plpgsql body cannot. SQL-language
 * functions allow an IN parameter to share a name with a RETURNS TABLE
 * column; positional $n references keep the body immune to that overlap.
 */
create or replace function ash.samples(
  since timestamptz default null,
  until timestamptz default null,
  n int default 100,
  wait_event_type text default null,
  wait_event text default null,
  query_id bigint default null,
  database name default null
)
returns table (
  sample_time timestamptz,
  database_name text,
  active_backends smallint,
  wait_event text,
  query_id bigint,
  query_text text
)
language sql
stable
set jit = off
set search_path = pg_catalog, ash, public
as $$
  select * from ash._samples($1, $2, $3, $4, $5, $6, $7)
$$;

/*
 * PG19's native Buffer class is reported separately, including BufferCleanup.
 * Existing keys and native event names remain unchanged. Older BufferPin
 * events keep their historical exclusion from the report's total.
 *
 * report helper: top wait events at a set of minutes for one wait class,
 * from rollup_1m, as pre-formatted "event(aas)" strings (aas = avg per-minute
 * AAS across the given minutes, 1 decimal). Empty array when nothing matched.
 */
create or replace function ash._hr_top_events(
  type text, minutes int4[], n int, si numeric
)
returns text[]
language sql
stable
set search_path = pg_catalog, ash
as $$
  with per_minute_event as (
    select event_map.event as ev,
           sum(rollup_min.wait_counts[pos + 1])::numeric as cnt
    from ash.rollup_1m as rollup_min
    cross join generate_subscripts(rollup_min.wait_counts, 1) as pos
    join ash.wait_event_map as event_map
      on event_map.id = rollup_min.wait_counts[pos]
    /*
     * function-qualified: in a SQL-language body a bare `type` would resolve
     * to the event_map.type column (columns take precedence), not the
     * parameter
     */
    where pos % 2 = 1 and rollup_min.ts = any(minutes)
      and event_map.type = _hr_top_events.type
    group by event_map.event
    order by 2 desc
    limit greatest(n, 0)
  )
  select coalesce(
    array_agg(ev || '(' ||
      round(cnt * si
            / (greatest(array_length(minutes, 1), 1) * 60.0), 1)::text || ')'
      order by cnt desc),
    array[]::text[])
  from per_minute_event
$$;

/*
 * report helper: top query ids at a set of minutes, optionally within one
 * wait class (type null = the six classes included in the 'total' key), read
 * from RAW samples (the wait<->query tie). "queryid(aas)" strings, int64-safe.
 */
create or replace function ash._hr_top_queryids(
  type text, minutes int4[], n int, si numeric
)
returns text[]
language sql
stable
set jit = off
set search_path = pg_catalog, ash
as $$
  with expanded as (
    select sample_row.slot,
           -(sample_row.data[data_idx]::bigint) as wait_id,
           sample_row.data[data_idx + 2 + backend.n] as map_id
    from ash.sample as sample_row
    cross join generate_subscripts(sample_row.data, 1) as data_idx
    cross join lateral generate_series(
      0, greatest(sample_row.data[data_idx + 1] - 1, -1)
    ) as backend(n)
    where sample_row.slot = any((select ash._active_slots_for_at(
             ash.ts_to_timestamptz(
               (select min(m) from unnest(minutes) as m)),
             ash.ts_to_timestamptz(
               (select max(m) + 60 from unnest(minutes) as m))))::smallint[])
      /*
       * Sargable range bound so the (sample_ts) index prunes to the extreme
       * minutes instead of seq-scanning the whole active partition (#perf:
       * this runs up to 15x per report()); the exact = any(...) stays as
       * residual.
       */
      and sample_row.sample_ts >= (select min(m) from unnest(minutes) as m)
      and sample_row.sample_ts < (select max(m) + 60 from unnest(minutes) as m)
      and (sample_row.sample_ts / 60) * 60 = any(minutes)
      and sample_row.data[data_idx] < 0
      and data_idx + 1 <= array_length(sample_row.data, 1)
      and data_idx + 2 + backend.n <= array_length(sample_row.data, 1)
  ),
  hits as (
    select query_map.query_id as qid, count(*)::numeric as cnt
    from expanded
    join ash.wait_event_map as event_map on event_map.id = expanded.wait_id
    join ash.query_map_all as query_map
      on query_map.slot = expanded.slot
      and query_map.id = expanded.map_id
      and expanded.map_id <> 0
    /*
     * function-qualified: in a SQL-language body a bare `type` would resolve
     * to the event_map.type column (columns take precedence), not the
     * parameter
     */
    where (
      (_hr_top_queryids.type is null
       and event_map.type in ('CPU*', 'IO', 'IPC', 'Lock', 'LWLock', 'Buffer'))
      or event_map.type = _hr_top_queryids.type
    )
    group by query_map.query_id
    order by 2 desc
    limit greatest(n, 0)
  )
  select coalesce(
    array_agg(qid::text || '(' ||
      round(cnt * si
            / (greatest(array_length(minutes, 1), 1) * 60.0), 1)::text || ')'
      order by cnt desc),
    array[]::text[])
  from hits
$$;

/*
 * Machine-readable load report (US-8): one self-contained jsonb load report
 * for the window. Per-class per-minute AAS (zero-filled) drives
 * avg/worst1m/p99/p999; top_events_* come from rollup_1m, top_queryids_* from
 * raw samples, attributed per extreme minute (a key is present iff raw samples
 * still cover that worst/percentile minute set — even when the window start
 * predates raw retention); top_queryids_available + coverage metadata make the
 * attribution state explicit. Returns null when no coverage.
 */
create or replace function ash.report(
  since timestamptz default null,
  until timestamptz default null,
  vcpus int default null,
  n int default 3
)
returns jsonb
language plpgsql
stable
set jit = off
set search_path = pg_catalog, ash
as $$
declare
  v_from timestamptz := coalesce(
    since, until - interval '1 hour', now() - interval '1 day');
  v_to timestamptz := coalesce(until, now());
  v_start_ts int4;
  v_end_ts int4;
  v_si numeric;
  v_n int;
  v_cluster text;
  v_raw_min int4;
  v_result jsonb;
  v_class record;
  v_avg jsonb := '{}'::jsonb;
  v_worst jsonb := '{}'::jsonb;
  v_p99 jsonb := '{}'::jsonb;
  v_p999 jsonb := '{}'::jsonb;
  v_te_w jsonb := '{}'::jsonb;
  v_te_9 jsonb := '{}'::jsonb;
  v_te_99 jsonb := '{}'::jsonb;
  v_tq_w jsonb := '{}'::jsonb;
  v_tq_9 jsonb := '{}'::jsonb;
  v_tq_99 jsonb := '{}'::jsonb;
  v_tot_avg numeric := 0;
  v_tot_worst numeric := 0;
  v_tot_p99 numeric := 0;
  v_tot_p999 numeric := 0;
  v_tot_has_activity boolean := false;
  /*
   * total-series own extreme minutes (drive total worst1m/p99/p999 and the
   * top_queryids_*.total windows).
   */
  v_tworst_min int4;
  v_t99_mins int4[];
  v_t999_mins int4[];
  v_available_source text;
  v_raw_retention_start timestamptz;
begin
  if v_from > v_to then
    raise exception
      'ash.report: since must be less than or equal to until';
  end if;

  /*
   * Floor in timestamp space before converting to int4 seconds.
   * ts_from_timestamptz() rounds fractional seconds while casting; converting
   * first could therefore move a :59.5+ endpoint into the next minute.
   */
  v_start_ts := ash.ts_from_timestamptz(date_trunc('minute', v_from, 'UTC'));
  v_end_ts := ash.ts_from_timestamptz(date_trunc('minute', v_to, 'UTC'));
  -- overflow-safe empty/degenerate-window guard (#63).
  if v_end_ts <= v_start_ts then
    v_end_ts := least(v_start_ts::bigint + 60, 2147483647)::int4;
  end if;
  v_si := ash._sample_interval_secs();

  -- Covered minutes (any rollup_1m row); null result when no coverage at all.
  select count(*) into v_n
  from (select distinct ts from ash.rollup_1m
        where ts >= v_start_ts and ts < v_end_ts) as covered;
  if v_n = 0 then
    /*
     * report's per-class minute payload is rollup_1m-only. Do not synthesize
     * it from another source; just distinguish "pg_ash has no data" from
     * "another reader source holds this window" before returning the same
     * SQL NULL as before.
     */
    /*
     * Reuse the B3 boundary split: _raw_retention_start() is the logical
     * planning boundary, while the row probe below proves physical coverage.
     * _active_slots() excludes the ring slot that readers must not expose.
     */
    v_raw_retention_start := ash._raw_retention_start();

    if v_raw_retention_start is not null
       and ash.ts_to_timestamptz(v_end_ts) > v_raw_retention_start
       and ash.ts_to_timestamptz(v_start_ts) <= now()
       and exists (
         select
         from ash.sample as sample_row
         where sample_row.slot = any((select ash._active_slots())::smallint[])
           and sample_row.sample_ts >= v_start_ts
           and sample_row.sample_ts < v_end_ts
       ) then
      v_available_source := 'raw';
    elsif exists (
      select
      from ash._grain_counts(
        v_start_ts, v_end_ts, 'rollup_1h_minutes'
      )
    ) then
      v_available_source := 'rollup_1h';
    end if;

    if v_available_source is not null then
      raise notice
        'ash.report: no rollup_1m coverage for [%, %); % has coverage, '
        'but report base metrics require rollup_1m and return NULL',
        ash.ts_to_timestamptz(v_start_ts),
        ash.ts_to_timestamptz(v_end_ts),
        v_available_source;
    end if;
    return null;
  end if;

  /*
   * top_queryids_* attribution needs the raw wait<->query tie, decided PER
   * EXTREME MINUTE (not per window start): the default 1-day window typically
   * starts right at the raw-retention boundary, but the worst/percentile
   * minutes themselves are usually well inside raw retention — dropping the
   * attribution wholesale threw away exactly the answer the report exists to
   * give. v_raw_min is based on the physical oldest sample (not the logical
   * planning boundary) and is the first minute raw samples can attribute; each
   * extreme-minute set below is filtered to covered minutes and attributed
   * when any survive.
   * (greatest/least in ts_from_timestamptz ignore NULLs, so a missing raw
   * oldest sample must be short-circuited here, not passed through.)
   */
  with raw_coverage as materialized (
    select ash._raw_oldest_sample() as oldest_sample
  )
  select case
    when raw_coverage.oldest_sample is null then null
    else ash.ts_from_timestamptz(
      date_trunc('minute', raw_coverage.oldest_sample, 'UTC')
    )
  end
  into v_raw_min
  from raw_coverage;

  -- Single scan + unnest of ash.rollup_1m for all 6 wait classes + total.
  -- Preserves unrounded per-series percentile thresholds for minute-set
  -- membership and independent per-class / total maxima.
  for v_class in
    with classes(k, t, ord) as (
      values
        ('cpu',    'CPU*',   1),
        ('io',     'IO',     2),
        ('ipc',    'IPC',    3),
        ('lock',   'Lock',   4),
        ('lwlock', 'LWLock', 5),
        ('buffer', 'Buffer', 6)
    ),
    window_rows as materialized (
      select rollup_min.ts, rollup_min.wait_counts
      from ash.rollup_1m as rollup_min
      where rollup_min.ts >= v_start_ts
        and rollup_min.ts < v_end_ts
    ),
    covered as materialized (
      select distinct window_rows.ts from window_rows
    ),
    per_minute_class as materialized (
      select rollup_min.ts,
             event_map.type as t,
             sum(rollup_min.wait_counts[pos + 1])::numeric as cnt
      from window_rows as rollup_min
      cross join generate_subscripts(rollup_min.wait_counts, 1) as pos
      join ash.wait_event_map as event_map
        on event_map.id = rollup_min.wait_counts[pos]
      where pos % 2 = 1
        and event_map.type in ('CPU*', 'IO', 'IPC', 'Lock', 'LWLock', 'Buffer')
      group by rollup_min.ts, event_map.type
    ),
    series_grid as materialized (
      select classes.k, classes.t, classes.ord,
             covered.ts,
             coalesce(per_minute_class.cnt, 0) * v_si / 60.0 as aas
      from classes
      cross join covered
      left join per_minute_class
        on per_minute_class.ts = covered.ts
       and per_minute_class.t = classes.t
      union all
      select 'total'::text as k, null::text as t, 0 as ord,
             covered.ts,
             coalesce(tot.cnt, 0) * v_si / 60.0 as aas
      from covered
      left join (
        select ts, sum(cnt) as cnt
        from per_minute_class
        group by ts
      ) as tot on tot.ts = covered.ts
    ),
    agg as (
      select
        series_grid.k,
        series_grid.t,
        series_grid.ord,
        coalesce(max(series_grid.aas), 0) > 0 as has_activity,
        round(coalesce(avg(series_grid.aas), 0), 2) as cavg,
        round(coalesce(max(series_grid.aas), 0), 2) as cworst,
        round(coalesce(
          percentile_cont(0.99) within group (order by series_grid.aas), 0
        )::numeric, 2) as cp99,
        round(coalesce(
          percentile_cont(0.999) within group (order by series_grid.aas), 0
        )::numeric, 2) as cp999,
        (percentile_cont(0.99) within group (order by series_grid.aas))::numeric
          as cp99_thr,
        (percentile_cont(0.999) within group (order by series_grid.aas))::numeric
          as cp999_thr
      from series_grid
      group by series_grid.k, series_grid.t, series_grid.ord
    ),
    worst as (
      select distinct on (series_grid.k)
        series_grid.k,
        series_grid.ts as worst_min
      from series_grid
      order by series_grid.k, series_grid.aas desc, series_grid.ts asc
    ),
    pct_mins as (
      select
        grid.k,
        coalesce(
          array_agg(grid.ts) filter (where grid.aas >= a.cp99_thr and grid.aas > 0),
          array[]::int4[]
        ) as p99_mins,
        coalesce(
          array_agg(grid.ts) filter (where grid.aas >= a.cp999_thr and grid.aas > 0),
          array[]::int4[]
        ) as p999_mins
      from series_grid as grid
      join agg as a on a.k = grid.k
      group by grid.k
    )
    select
      a.k,
      a.t,
      a.has_activity,
      a.cavg,
      a.cworst,
      a.cp99,
      a.cp999,
      w.worst_min,
      pm.p99_mins,
      pm.p999_mins
    from agg as a
    join worst as w on w.k = a.k
    join pct_mins as pm on pm.k = a.k
    order by a.ord
  loop
    declare
      v_p99_mins int4[] := v_class.p99_mins;
      v_p999_mins int4[] := v_class.p999_mins;
    begin
      if v_class.k = 'total' then
        v_tot_has_activity := v_class.has_activity;
        v_tot_avg := v_class.cavg;
        v_tot_worst := v_class.cworst;
        v_tot_p99 := v_class.cp99;
        v_tot_p999 := v_class.cp999;
        v_tworst_min := v_class.worst_min;
        v_t99_mins := v_p99_mins;
        v_t999_mins := v_p999_mins;
      else
        v_avg := v_avg || jsonb_build_object(v_class.k, v_class.cavg);
        v_worst := v_worst || jsonb_build_object(v_class.k, v_class.cworst);
        v_p99 := v_p99 || jsonb_build_object(v_class.k, v_class.cp99);
        v_p999 := v_p999 || jsonb_build_object(v_class.k, v_class.cp999);
        /*
         * top_events (rollup) and top_queryids (raw) for the five non-cpu
         * classes; top_queryids 'total' is handled once, outside this loop.
         */
        if v_class.k <> 'cpu' then
          v_te_w := v_te_w || jsonb_build_object(v_class.k,
            case when not v_class.has_activity then '[]'::jsonb
                 else to_jsonb(ash._hr_top_events(v_class.t, array[v_class.worst_min], n, v_si)) end);
          v_te_9 := v_te_9 || jsonb_build_object(v_class.k,
            case when cardinality(v_p99_mins) = 0 then '[]'::jsonb
                 else to_jsonb(ash._hr_top_events(v_class.t, v_p99_mins, n, v_si)) end);
          v_te_99 := v_te_99 || jsonb_build_object(v_class.k,
            case when cardinality(v_p999_mins) = 0 then '[]'::jsonb
                 else to_jsonb(ash._hr_top_events(v_class.t, v_p999_mins, n, v_si)) end);
          /*
           * attribution per extreme minute: a key appears when raw samples
           * still cover its minute(s); percentile sets attribute over the
           * raw-covered subset (a partially-covered set is better than none —
           * the coverage metadata lets a consumer detect the reduced
           * attribution window).
           */
          if v_raw_min is not null and v_class.worst_min >= v_raw_min then
            v_tq_w := v_tq_w || jsonb_build_object(v_class.k,
              case when not v_class.has_activity then '[]'::jsonb
                   else to_jsonb(
                     ash._hr_top_queryids(v_class.t, array[v_class.worst_min], n, v_si)) end);
          end if;
          if v_raw_min is not null then
            v_p99_mins := array(
              select m from unnest(v_p99_mins) as m where m >= v_raw_min);
            v_p999_mins := array(
              select m from unnest(v_p999_mins) as m where m >= v_raw_min);
            if cardinality(v_p99_mins) > 0 then
              v_tq_9 := v_tq_9 || jsonb_build_object(v_class.k,
                to_jsonb(ash._hr_top_queryids(v_class.t, v_p99_mins, n, v_si)));
            end if;
            if cardinality(v_p999_mins) > 0 then
              v_tq_99 := v_tq_99 || jsonb_build_object(v_class.k,
                to_jsonb(ash._hr_top_queryids(v_class.t, v_p999_mins, n, v_si)));
            end if;
          end if;
        end if;
      end if;
    end;
  end loop;

  v_avg := jsonb_build_object('total', round(v_tot_avg, 2)) || v_avg;
  v_worst := jsonb_build_object('total', v_tot_worst) || v_worst;
  v_p99 := jsonb_build_object('total', v_tot_p99) || v_p99;
  v_p999 := jsonb_build_object('total', v_tot_p999) || v_p999;

  v_result := jsonb_build_object(
    'aas_avg', v_avg,
    'aas_worst1m', v_worst,
    'aas_p99', v_p99,
    'aas_p999', v_p999,
    'top_events_worst1m', v_te_w,
    'top_events_p99', v_te_9,
    'top_events_p999', v_te_99
  );

  /*
   * 'total' top_queryids for each window = top queries at the window's overall
   * worst/percentile minutes (the summed-series extremes computed above), so
   * these agree with aas_worst1m/p99/p999.total. Same per-extreme-minute
   * attribution rule as the per-class keys above.
   */
  if v_raw_min is not null then
    if v_tworst_min >= v_raw_min then
      v_tq_w := v_tq_w || jsonb_build_object('total',
        case when not v_tot_has_activity then '[]'::jsonb
             else to_jsonb(ash._hr_top_queryids(null, array[v_tworst_min], n, v_si)) end);
    end if;
    v_t99_mins := array(select m from unnest(v_t99_mins) m where m >= v_raw_min);
    v_t999_mins := array(select m from unnest(v_t999_mins) m where m >= v_raw_min);
    if cardinality(v_t99_mins) > 0 then
      v_tq_9 := v_tq_9 || jsonb_build_object('total',
        to_jsonb(ash._hr_top_queryids(null, v_t99_mins, n, v_si)));
    end if;
    if cardinality(v_t999_mins) > 0 then
      v_tq_99 := v_tq_99 || jsonb_build_object('total',
        to_jsonb(ash._hr_top_queryids(null, v_t999_mins, n, v_si)));
    end if;
  end if;

  /*
   * Each top_queryids_* object appears when it attributed at least one key
   * (consumers MUST treat these keys as optional per the frozen contract);
   * top_queryids_available (additive, always present) is the explicit signal
   * so ingest can branch on a field rather than on key absence.
   */
  if v_tq_w <> '{}'::jsonb then
    v_result := v_result || jsonb_build_object('top_queryids_worst1m', v_tq_w);
  end if;
  if v_tq_9 <> '{}'::jsonb then
    v_result := v_result || jsonb_build_object('top_queryids_p99', v_tq_9);
  end if;
  if v_tq_99 <> '{}'::jsonb then
    v_result := v_result || jsonb_build_object('top_queryids_p999', v_tq_99);
  end if;

  /*
   * Additive metadata (frozen contract: keys only ever added): the window and
   * coverage actually used, so a consumer can reconcile this payload against
   * ash.aas()/ash.top() for the same window and detect degraded resolution
   * (minutes_with_data < minutes_expected). raw_retention_start is the logical
   * planning boundary; top_queryids_available reports actual attribution.
   */
  v_result := v_result || jsonb_build_object(
    'top_queryids_available',
      (v_tq_w <> '{}'::jsonb or v_tq_9 <> '{}'::jsonb
       or v_tq_99 <> '{}'::jsonb),
    'coverage', jsonb_build_object(
      'from', ash.ts_to_timestamptz(v_start_ts),
      'to', ash.ts_to_timestamptz(v_end_ts),
      'source', 'rollup_1m',
      'minutes_expected', (v_end_ts - v_start_ts) / 60,
      'minutes_with_data', v_n,
      'raw_retention_start', ash._raw_retention_start()
    )
  );

  -- optional / conditional top-level keys.
  if vcpus is not null then
    v_result := jsonb_build_object('vcpus', vcpus) || v_result;
  end if;
  v_cluster := current_setting('cluster_name', true);
  if v_cluster is not null and length(v_cluster) > 0 then
    v_result := jsonb_build_object('cluster_name', v_cluster) || v_result;
  end if;

  return v_result;
end;
$$;

/*
 * Human render helper: stacked per-bucket AAS chart (2.0 port of
 * timeline_chart). Presentation-only; reads the rollup-backed AAS via
 * _grain_by. bucket => null auto-selects grain by span like ash.timeline.
 */
create or replace function ash.chart(
  since timestamptz default null,
  until timestamptz default null,
  bucket interval default null,
  n int default 3,
  width int default 40,
  color boolean default false
)
returns table (
  bucket_start timestamptz,
  aas numeric,
  detail text,
  chart text
)
language plpgsql
stable
set jit = off
set search_path = pg_catalog, ash
as $$
declare
  v_from timestamptz := coalesce(
    since, until - interval '1 hour', now() - interval '1 hour');
  v_to timestamptz := coalesce(until, now());
  v_start_ts int4;
  v_end_ts int4;
  v_span int4;
  v_bucket_secs int4;
  v_grain_secs int4;
  v_si numeric;
  v_source text;
  v_color boolean := ash._color_on(color);
  v_reset text := case when v_color then E'\033[0m' else '' end;
  v_top_events text[];
  v_event_colors text[];
  v_event_chars text[] := array['█', '▓', '░', '▒'];
  v_other_color text := case when not v_color then '' else ash._wait_color('Other', true) end;
  v_other_char text := '·';
  v_max numeric;
  v_legend text;
  v_legend_len int;
  v_legend_emitted boolean := false;
  v_rec record;
  v_bar text;
  v_val numeric;
  v_ch text;
  v_i int;
  v_char_count int;
begin
  if v_from > v_to then
    raise exception
      'ash.chart: since must be less than or equal to until';
  end if;

  width := least(greatest(width, 1), 500);
  v_start_ts := (ash.ts_from_timestamptz(date_trunc('minute', v_from, 'UTC')) / 60) * 60;
  v_end_ts := (ash.ts_from_timestamptz(date_trunc('minute', v_to, 'UTC')) / 60) * 60;
  -- overflow-safe empty/degenerate-window guard (#63).
  if v_end_ts <= v_start_ts then
    v_end_ts := least(v_start_ts::bigint + 60, 2147483647)::int4;
  end if;
  v_span := v_end_ts - v_start_ts;
  if bucket is null then
    v_bucket_secs := case when v_span <= 6 * 3600 then 60
                          when v_span <= 7 * 86400 then 3600 else 86400 end;
  else
    if extract(epoch from bucket) < 60 then
      raise exception 'bucket must be at least 1 minute, got %', bucket;
    end if;
    if ceil(extract(epoch from bucket)) > 2147483647 then
      raise exception 'ash.chart: bucket exceeds 2147483647 seconds, got %', bucket
        using errcode = '22023';
    end if;
    v_bucket_secs := ceil(extract(epoch from bucket))::int4;
  end if;

  v_si := ash._sample_interval_secs();
  v_source := ash._pick_source_agg(ash.ts_to_timestamptz(v_start_ts),
                                   ash.ts_to_timestamptz(v_end_ts));
  if v_source = 'none' then v_source := 'rollup_1m'; end if;
  v_grain_secs := case when v_source = 'rollup_1h' then 3600 else 60 end;
  if v_grain_secs = 3600 then
    v_start_ts := ((v_start_ts::bigint / 3600) * 3600)::int4;
    v_end_ts := least(
      ((v_end_ts::bigint + 3599) / 3600) * 3600,
      2147483647
    )::int4;
  end if;
  -- snap to a whole grain multiple (see ash.aas): a non-multiple bucket
  -- misaligns with the grain rows and fabricates per-bucket AAS.
  if v_bucket_secs > (2147483647 / v_grain_secs) * v_grain_secs then
    raise exception 'ash.chart: bucket exceeds the supported range after grain alignment, got %', bucket
      using errcode = '22023';
  end if;
  v_bucket_secs := (
    (greatest(v_bucket_secs, v_grain_secs)::bigint + v_grain_secs - 1)
    / v_grain_secs * v_grain_secs
  )::int4;
  v_span := v_end_ts - v_start_ts;

  /*
   * chart has no metadata columns, so disclose its effective hour-grain plan
   * with a NOTICE instead of silently changing the requested window.
   */
  if v_source = 'rollup_1h' then
    raise notice
      'ash.chart: source rollup_1h uses effective window [% to %) and bucket %',
      ash.ts_to_timestamptz(v_start_ts),
      ash.ts_to_timestamptz(v_end_ts),
      v_bucket_secs * interval '1 second';
  end if;

  /*
   * Bound the emitted-row count (same cap as ash.timeline) after widening.
   */
  if (v_span::bigint / v_bucket_secs) > 100000 then
    raise exception
      'ash.chart: % buckets exceeds the 100000-row cap; use a coarser '
      'bucket (or bucket => null for auto grain)',
      (v_span::bigint / v_bucket_secs);
  end if;

  /*
   * Single _grain_by() scan drives legend selection, chart scaling, and
   * per-bucket bar rendering together.
   * Legend/series events: the window-wide top-n PLUS any event that is
   * top-1 in at least one bucket. A spike event dominant in a single bucket —
   * the very bucket under investigation — would otherwise never make the
   * window-wide top-3 and disappear into Other, hiding the culprit.
   * Series order is stable across buckets: CPU* is pinned first (left-anchored
   * baseline) when present, then wait events by window total descending
   * (alphabetical tie-breaker), with Other last.
   * Calendar-aligned buckets (floored to bucket relative to ash.epoch(),
   * midnight UTC), matching timeline(); edge buckets divide by their
   * in-window coverage.
   */
  for v_rec in
    with bucket_events as materialized (
      select (grain_by_row.ts / v_bucket_secs) * v_bucket_secs as bstart,
             grain_by_row.key as ev, sum(grain_by_row.cnt) as cnt
      from ash._grain_by(v_start_ts, v_end_ts, v_source, 'wait_event')
             as grain_by_row
      group by 1, grain_by_row.key
    ),
    totals as (
      select ev, sum(cnt) as tot from bucket_events group by ev
    ),
    wtop as (
      select ev from totals order by tot desc, ev collate "C" limit greatest(n, 0)
    ),
    btop as (
      select distinct on (bstart) ev from bucket_events
      order by bstart, cnt desc, ev collate "C"
    ),
    series as materialized (
      select array_agg(
        totals.ev
        order by (totals.ev is distinct from 'CPU*'), totals.tot desc, totals.ev collate "C"
      ) as top_events
      from totals
      where totals.ev in (select ev from wtop union select ev from btop)
    ),
    scale as materialized (
      select max(tot) as max_aas from (
        select bstart,
               sum(cnt) * v_si
               / (least(bstart::bigint + v_bucket_secs, v_end_ts)
                  - greatest(bstart, v_start_ts)) as tot
        from bucket_events
        group by bstart
      ) as bucketed
    ),
    buckets as (
      select bucket_series.ts::int4 as bstart
      from series
      cross join scale
      cross join lateral generate_series(
        ((v_start_ts / v_bucket_secs) * v_bucket_secs)::bigint,
        (v_end_ts - 1)::bigint, v_bucket_secs
      ) as bucket_series(ts)
      where series.top_events is not null
        and scale.max_aas is not null
        and scale.max_aas > 0
    ),
    per_bucket as (
      select buckets.bstart,
             round(coalesce(sum(bucket_events.cnt), 0) * v_si
                   / (least(buckets.bstart::bigint + v_bucket_secs, v_end_ts)
                      - greatest(buckets.bstart, v_start_ts)), 2) as total,
             coalesce(jsonb_object_agg(bucket_events.ev,
               round(bucket_events.cnt * v_si
                     / (least(buckets.bstart::bigint + v_bucket_secs, v_end_ts)
                        - greatest(buckets.bstart, v_start_ts)), 2))
               filter (where bucket_events.ev is not null),
               '{}'::jsonb) as events
      from buckets
      left join bucket_events on bucket_events.bstart = buckets.bstart
      group by buckets.bstart
    )
    select
      series.top_events,
      scale.max_aas,
      ash.ts_to_timestamptz(per_bucket.bstart) as ts,
      per_bucket.total,
      per_bucket.events
    from per_bucket
    cross join series
    cross join scale
    order by per_bucket.bstart
  loop
    if not v_legend_emitted then
      v_top_events := v_rec.top_events;
      v_max := v_rec.max_aas;
      v_event_colors := array[]::text[];
      for v_i in 1 .. array_length(v_top_events, 1) loop
        v_event_colors := v_event_colors || case when not v_color then ''
          else ash._wait_color(v_top_events[v_i], true) end;
      end loop;

      v_legend := '';
      for v_i in 1 .. array_length(v_top_events, 1) loop
        v_ch := coalesce(
          v_event_chars[v_i],
          v_event_chars[array_length(v_event_chars, 1)]);
        if v_i > 1 then v_legend := v_legend || '  '; end if;
        v_legend := v_legend || v_event_colors[v_i] || v_ch || v_reset
          || ' ' || v_top_events[v_i];
      end loop;
      v_legend := v_legend || '  ' || v_other_color || v_other_char || v_reset
        || ' Other';
      v_legend_len := length(v_legend);
      bucket_start := null; aas := null; detail := null; chart := v_legend;
      return next;
      v_legend_emitted := true;
    end if;
    v_bar := '';
    v_legend := '';
    for v_i in 1 .. array_length(v_top_events, 1) loop
      v_val := coalesce((v_rec.events ->> v_top_events[v_i])::numeric, 0);
      v_ch := coalesce(
        v_event_chars[v_i],
        v_event_chars[array_length(v_event_chars, 1)]);
      if v_val > 0 then
        v_char_count := greatest(0, round(v_val / v_max * width)::int);
        if v_char_count > 0 then
          v_bar := v_bar || v_event_colors[v_i]
            || repeat(v_ch, v_char_count) || v_reset;
        end if;
        v_legend := v_legend || ' ' || v_top_events[v_i] || '=' || v_val;
      end if;
    end loop;
    v_val := greatest(v_rec.total - (
      select coalesce(sum(coalesce((v_rec.events ->> top_event)::numeric, 0)), 0)
      from unnest(v_top_events) as top_event), 0);
    if v_val > 0 then
      v_char_count := greatest(0, round(v_val / v_max * width)::int);
      if v_char_count > 0 then
        v_bar := v_bar || v_other_color
          || repeat(v_other_char, v_char_count) || v_reset;
      end if;
      v_legend := v_legend || ' Other=' || v_val;
    end if;
    if length(v_bar) < v_legend_len then
      v_bar := v_bar || repeat(' ', v_legend_len - length(v_bar));
    end if;
    bucket_start := v_rec.ts; aas := v_rec.total;
    detail := ltrim(v_legend); chart := v_bar;
    return next;
  end loop;
end;
$$;

/*
 * Human render helper: key/value AAS overview (2.0 port of activity_summary),
 * the companion to ash.periods for one window.
 */
create or replace function ash.summary(
  since timestamptz default null,
  until timestamptz default null
)
returns table (
  metric text,
  value text
)
language plpgsql
stable
set jit = off
set search_path = pg_catalog, ash, public
as $$
declare
  v_from timestamptz := coalesce(
    since, until - interval '1 hour', now() - interval '1 hour');
  v_to timestamptz := coalesce(until, now());
  v_aas record;
  v_rec record;
  v_rank int;
  v_drill_source text;
  v_drill_period_start timestamptz;
  v_drill_period_end timestamptz;
  v_drill_effective_bucket interval;
  v_wait_count int := 0;
  v_wait_keys text[] := '{}';
  v_wait_avg_aas numeric[] := '{}';
  v_wait_pcts numeric[] := '{}';
begin
  if v_from > v_to then
    raise exception
      'ash.summary: since must be less than or equal to until';
  end if;

  select * into v_aas from ash.aas(v_from, v_to);
  if v_aas.buckets_with_data = 0 then
    return query select 'status'::text, 'no data in this time range'::text;
    return;
  end if;

  /*
   * The headline can use rollup_1h minute_counts while the embedded
   * wait/query drills necessarily use hourly arrays. Run the top-3 wait_event
   * drill once and capture both the shared dimensional plan and the top-3
   * wait rows so the window is not scanned twice.
   */
  for v_rec in
    select
      top_row.source,
      top_row.period_start,
      top_row.period_end,
      top_row.effective_bucket,
      top_row.key,
      top_row.avg_aas,
      top_row.pct
    from ash.top('wait_event', v_from, v_to, n => 3) as top_row
  loop
    v_wait_count := v_wait_count + 1;
    if v_wait_count = 1 then
      v_drill_source := v_rec.source;
      v_drill_period_start := v_rec.period_start;
      v_drill_period_end := v_rec.period_end;
      v_drill_effective_bucket := v_rec.effective_bucket;
    end if;
    v_wait_keys[v_wait_count] := v_rec.key;
    v_wait_avg_aas[v_wait_count] := v_rec.avg_aas;
    v_wait_pcts[v_wait_count] := v_rec.pct;
  end loop;

  return query select 'period_start'::text, v_aas.period_start::text;
  return query select 'period_end'::text, v_aas.period_end::text;
  return query select 'source'::text, v_aas.source;
  return query select 'buckets_with_data'::text, v_aas.buckets_with_data::text;
  return query select 'avg_aas'::text, v_aas.avg_aas::text;
  return query select 'peak_aas'::text, v_aas.peak_aas::text;
  return query select 'p99_aas'::text, v_aas.p99_aas::text;
  return query select 'backend_seconds'::text, v_aas.backend_seconds::text;
  return query select 'drill_source'::text, v_drill_source;
  return query
    select 'drill_period_start'::text, v_drill_period_start::text;
  return query select 'drill_period_end'::text, v_drill_period_end::text;
  return query
    select 'drill_effective_bucket'::text, v_drill_effective_bucket::text;

  return query
  select 'databases_active'::text,
    count(*)::text from ash.top('database', v_from, v_to, n => 2147483647);

  for v_rank in 1..v_wait_count loop
    return query select 'top_wait_' || v_rank,
      v_wait_keys[v_rank] || ' (avg_aas ' || v_wait_avg_aas[v_rank]
      || ', ' || v_wait_pcts[v_rank] || '%)';
  end loop;

  v_rank := 0;
  for v_rec in
    select top_row.key, top_row.query_text, top_row.avg_aas, top_row.pct
    from ash.top('query_id', v_from, v_to, n => 3) as top_row
  loop
    v_rank := v_rank + 1;
    -- NULL is uncaptured attribution on raw or the broader residual on rollup.
    return query select 'top_query_' || v_rank,
      coalesce(v_rec.key, '(other / unattributed)')
      || coalesce(' — ' || left(v_rec.query_text, 60), '')
      || ' (avg_aas ' || v_rec.avg_aas || ', ' || v_rec.pct || '%)';
  end loop;
end;
$$;

/*
 * Catalog comments (\df+ / obj_description): every reader states its unit
 * (AAS = Average Active Sessions; avg_aas is backend-time per wall-clock
 * second, peak/p99 the max/99th-percentile of per-bucket AAS), its column
 * contract, and the recommended next call, so a human or AI agent can
 * navigate the catalog alone. On-CPU/uninstrumented work is spelled 'CPU*'
 * everywhere user-facing.
 */
comment on function ash.periods(timestamptz) is
$$START HERE (US-1 triage): AAS for six standard trailing windows (1m, 5m, 1h, 1d, 1w, 1mo) requested to end at until (default now()), one row each. Columns (period, period_start, period_end, source, bucket, buckets_with_data, avg_aas, peak_aas, p99_aas): period bounds are effective and may snap outward for hour-only reads; peak/p99 vs avg distinguishes a spike from sustained load; buckets_with_data counts covered buckets at the effective grain named by bucket. Genuine rollup_1h.minute_counts keeps minute grain; legacy/incomplete detail on a minute-capable plan reports source = rollup_1h_flat, bucket = 1 hour, and NULL sub-hour peak/p99 instead of fabricated minute extremes. Next: locate the spike in time with ash.timeline(), then drill with ash.top().$$;

comment on function ash.aas(timestamptz, timestamptz, text, text, bigint, name, interval) is
$$Scalar AAS summary for one requested window [since, until) (defaults: last 1 hour). Optional uniform filters wait_event_type/wait_event/query_id/database. Columns (period_start, period_end, source, effective_bucket, buckets_expected, buckets_with_data, avg_aas, peak_aas, p99_aas, backend_seconds). period_start/period_end are effective bounds: hour-only rollup_1h reads snap partial bounds outward, and avg/backend_seconds are exact for those disclosed bounds. peak/p99 are NULL when retained grain exceeds the requested bucket, never hour averages presented as minute extremes. Genuine minute_counts preserves minute grain for unfiltered/database-only reads; legacy/incomplete detail on that minute-capable plan reports source = rollup_1h_flat. Every explicit query_id filter forces raw; it raises only when ordinary planning selects a rollup with coverage in the requested pre-raw slice, while a young query filter reads available raw rows when the first rollup covers only raw's first retained minute. source = raw|rollup_1m|rollup_1h|rollup_1h_flat|none. Next: ash.top('query_id', wait_event => ...).$$;

comment on function ash.timeline(timestamptz, timestamptz, interval, text, text, bigint, name) is
$$AAS time series (US-2 locate / US-6 capacity): one row per effective bucket. bucket => null auto-selects requested grain by span (<= 6h: 1 minute, <= 7d: 1 hour, else 1 day); hour-only rollup_1h reads widen partial bounds/buckets instead of falling through to missing rollup_1m data. Columns (bucket_start, source, data_points, avg_aas, peak_aas, p99_aas). data_points counts retained-grain rows, not one-second samples; 0 with NULL AAS means no stored observation. take_sample() also writes no row for a sampled idle tick, so idle and uncovered time remain indistinguishable until #137. Genuine minute_counts preserves minute extremes; legacy/incomplete detail on a minute-capable plan reports source = rollup_1h_flat. peak/p99 are NULL whenever retained grain exceeds the requested bucket. Every explicit query_id filter follows aas()'s exact-raw/coarser-history rule. Order by peak_aas desc nulls last, then drill with ash.top().$$;

comment on function ash.top(text, timestamptz, timestamptz, text, text, bigint, name, int, interval, text) is
$$The single vertical drill (US-3): AAS broken down by wait_event_type|wait_event|query_id|database. Columns (key, query_text, source, period_start, period_end, effective_bucket, avg_aas, peak_aas, p99_aas, backend_seconds, pct). Hour-only rollup_1h dimensions snap partial bounds outward; the effective bounds/bucket disclose that degradation and peak/p99 are NULL when retained grain exceeds the requested bucket. Plain database breakdowns retain minute precision through per-(hour,datid) minute_counts; database plus a wait filter remains hour-grain. order_by in avg|peak|p99 applies before n; when the requested extreme is unavailable it falls back to avg ordering. For query_id, raw NULL means uncaptured attribution; rollup NULL is the exact uncaptured/compacted-away residual and competes for n. Every explicit query_id filter forces raw and uses the coarser-history retention guard; a query breakdown plus wait filter needs the raw tie. source = raw|rollup_1m|rollup_1h|rollup_1h_flat|none.$$;

comment on function ash.compare(timestamptz, timestamptz, timestamptz, timestamptz, text, int, text, text, bigint, name, interval) is
$$Before/after comparison of two windows (US-7). dimension => null gives one overall row; a dimension gives top keys by abs(avg_delta). Columns (key, query_text, source_1, source_2, period_start_1, period_end_1, period_start_2, period_end_2, effective_bucket_1, effective_bucket_2, avg_aas_1, avg_aas_2, avg_delta, peak_aas_1, peak_aas_2, p99_aas_1, p99_aas_2, pct_1, pct_2). Sources and effective plans are disclosed per window. If retained read grains differ, both peak values and both p99 values are NULL as incomparable even when explicit effective buckets match; honest averages/delta remain. No-coverage sides and avg_delta are NULL plus a NOTICE; within a covered window an absent key is a true zero. Explicit query_id filters force raw on both sides; unfiltered rollup query comparisons include and NULL-safe-pair each side's compacted-attribution residual.$$;

comment on function ash.samples(timestamptz, timestamptz, int, text, text, bigint, name) is
$$Decoded raw sample rows, newest first (US-5 raw evidence) over [since, until) (default last 1 hour), up to n. Uniform filters wait_event_type/wait_event/query_id/database. Columns (sample_time, database_name, active_backends, wait_event, query_id, query_text). query_text needs pg_stat_statements AND that the caller holds pg_read_all_stats (e.g. via pg_monitor membership); it is null otherwise — a plain ash.grant_reader() role without pg_read_all_stats sees null even with pgss installed, because pgss restricts query text to the owning role. When pgss lives outside public, the caller also needs USAGE on that schema, else query_text is null. Reads ash.sample directly (raw retention only).$$;

comment on function ash.report(timestamptz, timestamptz, int, int) is
$$Returns one machine-readable jsonb load report (US-8) for effective minute-aligned [from, to) bounds. With no bounds, it reads the last 1 day. With only until, it reads the preceding 1 hour. Inverted requested bounds raise an error. Otherwise, the function floors both endpoints to UTC minute boundaries. Equal or ordered same-minute bounds expand to one minute. The integer timestamp horizon caps that interval. coverage.from/to expose the effective interval. Per wait class (cpu=CPU*, io=IO, ipc=IPC, lock=Lock, lwlock=LWLock, buffer=Buffer; total = their sum) at 1-minute resolution: aas_avg / aas_worst1m / aas_p99 / aas_p999. Plus top_events_{worst1m,p99,p999} (keys io/ipc/lock/lwlock/buffer, entries "event(aas)") and top_queryids_{worst1m,p99,p999} (keys total+the five non-cpu classes, entries "queryid(aas)"). Query attribution is decided per extreme minute: a top_queryids key appears when raw samples still cover that class's worst/percentile minute(s), even if the window start predates raw retention (percentile sets attribute over their raw-covered minutes). top_queryids_available (boolean, always present) says whether any attribution was possible — branch on it, not on key absence. coverage {from, to, source, minutes_expected, minutes_with_data, raw_retention_start} reconciles the payload against ash.aas()/ash.top() and flags degraded resolution; raw_retention_start is the logical planning/loss boundary, not the physical query-attribution cutoff. vcpus (echoed, never used) and cluster_name are pass-throughs. Base metrics and top events read ash.rollup_1m; top query IDs additionally read raw samples for eligible extreme minutes. If it has no coverage for the window, returns null even when raw or rollup_1h has coverage, emits a NOTICE naming that source, and never raises for missing coverage. Payload contract is frozen per 2.0 minor line (keys only added, never renamed/removed); scoring/normalization is the consumer's job.$$;

comment on function ash.chart(timestamptz, timestamptz, interval, int, int, boolean) is
$$Human render helper: stacked ASCII per-bucket AAS chart over [since, until) (default last 1 hour). Series/legend = the window-wide top n wait events PLUS any event that is top-1 in at least one bucket, plus Other. Series order pins CPU* first when present, followed by wait events by window total descending (alphabetical tie-breaker) and Other last. bucket => null auto-selects grain by span. On rollup_1h the chart snaps partial bounds/buckets outward and emits a NOTICE naming source and effective plan; it never silently falls through to unavailable rollup_1m data. Presentation-only (bucket_start, aas, detail, chart); for typed data use ash.timeline(). Enable ANSI color with color => true or "set ash.color = on".$$;

comment on function ash.summary(timestamptz, timestamptz) is
$$Human render helper: key/value AAS overview for one window [since, until) (default last 1 hour) — the companion to ash.periods(). Returns (metric, value): headline effective period bounds/source, buckets_with_data, avg/peak/p99 AAS, backend_seconds, databases_active, and top waits/queries. drill_source, drill_period_start/end, and drill_effective_bucket separately disclose the shared wait/query drill plan, which may widen beyond the headline's minute-precise window on rollup_1h. Presentation-only; source = rollup_1h_flat means the bucket count is hourly. For typed data use ash.aas() and ash.top().$$;

/*
 * Schema-level map: one obj_description() lookup orients a human or agent on
 * the whole surface (readers vs operations) before any \df spelunking.
 */
comment on schema ash is
$$pg_ash: Active Session History for Postgres (pure SQL, no extension). Reader entry points (start with ash.periods()): periods, aas, timeline, top, compare, samples, report, chart, summary, status — readers report load in AAS (Average Active Sessions), and their function comments state how provenance is exposed. Operations/admin (owner-only, not granted by grant_reader): start, stop, take_sample, rotate, rollup_minute, rollup_hour, rollup_cleanup, rebuild_partitions, set_sample_persistence, set_debug_logging, uninstall, grant_reader, revoke_reader. Each function documents itself: select obj_description('ash.<name>(<argtypes>)'::regprocedure).$$;

/*
 * Operational / admin surface: obj_description for every entry point, so the
 * reader-vs-ops split is legible from \df+ alone.
 */
comment on function ash.status() is
$$Installation health snapshot (readable by monitoring roles): sampling state and interval, raw sample persistence, the day-granular rotation_period contract (whole days, minimum 1 day), pg_cron job status, partition slots and sizes, rollup progress/lag, retention starts (raw_retention_start is a reusable minute-aligned planning/loss boundary; rollup_1m_retention_start and rollup_1h_retention_start are physical starts), error counters (consecutive_rotate_failures, insert_errors, register_wait_cap_hits, missed/skipped samples), and version. Returns (metric, value) rows. Start here when pg_ash misbehaves; readers are documented on the schema: obj_description('ash'::regnamespace).$$;

comment on function ash.start(interval) is
$$Admin: start sampling — schedules take_sample() at the given interval (every => ..., omitted interval resumes ash.config.sample_interval; fresh default 1 second; accepts 1–60 whole seconds) plus rollup_minute()/rollup_hour()/rollup_cleanup() and a daily rotation check via pg_cron when available. rotation_period accepts whole days only (minimum 1 day); early daily checks skip until it is due. Without pg_cron, start enables sampling and prints the jobs to schedule externally at exactly the configured interval. Cadence changes with retained raw or rollup history raise SQLSTATE 55000; concurrent sampler/history writers raise 55P03. Invalid interval shapes return an error row. Never clears history automatically. Idempotent. Inverse: ash.stop(). Check with ash.status(). Must run as the ash schema owner (SET ROLE when needed). Explicit start reactivates local jobs, migrates recognized commands to CALL, and preserves custom commands. Same-owner managed names targeting another database are rejected before changes. Scheduling failures roll back every job/config change.$$;

comment on function ash.stop() is
$$Admin: stop sampling — atomically unschedules the pg_cron jobs created by ash.start() and disables sampling (or only disables sampling when pg_cron is absent). Must be called as the ash schema owner; visible managed jobs owned by another role and targeting this database make the call fail closed. Same-owner managed names targeting another database are rejected before changes. Returns one removed row with its real job ID for each job actually unscheduled; absent jobs are idempotent. If any existing job cannot be unscheduled, the error propagates and rolls back every job/config change from the call; ordinary unschedule errors are wrapped to name the job. Collected data is kept and remains readable. Inverse: ash.start().$$;

comment on function ash.take_sample() is
$$Admin/internal: take one wait-event sample of pg_stat_activity into the current slot (the every-second worker that ash.start() schedules). Returns the number of per-database sample rows that it inserts, not the number of captured backends. Zero can mean that the call stored no sample. A handled cancellation returns -1 and records a missed sample. Normally, ash.start() schedules this function. Without pg_cron, enable sampling with ash.start(). Then use an external scheduler at exactly the configured sample_interval.$$;

comment on function ash.rotate() is
$$Admin: rotate to the next partition slot, rolling up and truncating the oldest (checked daily by ash.start()). Readable raw retention is approximately (num_partitions - 2) * rotation_period. The current partial period may add more. The pre-truncation guard requires minute rollups only while they remain inside rollup_1m_retention_days. Failed attempts increment consecutive_rotate_failures in ash.status(); successful rotation resets it. Safe to call manually to force a due rotation.$$;

comment on function ash.rollup_minute(int) is
$$Admin: fold completed minutes of raw samples into ash.rollup_1m (the every-minute job scheduled by ash.start()); batch_limit caps catch-up minutes per call. Returns completed minute grains processed and watermark-advanced; empty minutes count even when they write no ash.rollup_1m row, while an already-caught-up call returns 0. Readers pick rollups automatically — this only needs manual calls when pg_cron is absent.$$;

comment on function ash.rollup_hour() is
$$Admin: fold completed hours of ash.rollup_1m into ash.rollup_1h. minute_counts preserves available per-minute totals and must sum to the hourly wait total; missing stored rows remain NULL slots because idle and uncovered minutes are indistinguishable (#137). Returns hours processed.$$;

comment on function ash.rollup_cleanup() is
$$Admin: delete rollup rows past retention (rollup_1m_retention_days / rollup_1h_retention_days in ash.config; the daily job scheduled by ash.start()). Pending hourly input can exceed minute retention until aggregated or its destination hour expires under hourly retention. Rotation deliberately does not require minute rollups that this cleanup is entitled to delete. Returns a summary of rows deleted.$$;

comment on function ash.rebuild_partitions(int, text) is
$$Admin, DESTRUCTIVE: drop and recreate the sample/query-map partitions and query_map_all view with num_partitions slots (3-32). Before changing state, rejects geometry where (num_partitions - 1) * rotation_period exceeds rollup_1m_retention_days; rotation_period is whole-day only. Readable raw retention is approximately (num_partitions - 2) * rotation_period. The current partial period may add more. Requires confirm => 'yes' and must be called as the ash schema owner. DELETES ALL RAW SAMPLES (rollups are kept). Complete ash.grant_reader() bundles, including the default pg_monitor bundle, are preserved across the rebuild. Any job-stop or rebuild failure raises and rolls back jobs, config, raw data, and DDL; success deliberately leaves sampling disabled until ash.start() is called.$$;

comment on function ash.set_sample_persistence(text) is
$$Admin: set raw ash.sample_N partitions to logged or unlogged persistence (mode is case-insensitive and surrounding whitespace is ignored); other values raise SQLSTATE 22023 without changing config, and calls on a standby raise 25006. Updates ash.config.sample_unlogged so installer re-apply and ash.rebuild_partitions() create and reconcile every raw slot consistently. Matching partitions are untouched; converting populated partitions rewrites them. The partitioned ash.sample parent and ash.rollup_1m/ash.rollup_1h always remain logged. Unlogged mode reduces raw-sample WAL, but a crash or immediate shutdown truncates every raw partition, a promoted replica starts with an empty raw ring, and unlogged tables cannot be read on a standby; use only after accepting that post-mortem trade-off. A clean restart preserves unlogged data. pg_dump includes unlogged contents unless --no-unlogged-table-data is used. Returns and raises a NOTICE with the selected mode and exact conversion count.$$;

comment on function ash.set_debug_logging(bool) is
$$Admin: toggle debug logging for the sampler and rollup jobs (null argument reports the current setting). Returns the resulting state.$$;

comment on function ash.uninstall(text) is
$$Admin, DESTRUCTIVE: remove pg_ash entirely — unschedules jobs and drops schema ash with all collected data. Requires confirm => 'yes' and must be called as the ash schema owner. Success counts only jobs actually removed. If an existing pg_cron job cannot be unscheduled, or a visible managed job owned by another role targets this database, raises and leaves the schema, data, config, and all jobs unchanged.$$;

/*
 * Helper: detect the schema that holds the pg_stat_statements view.
 * Managed services differ: RDS/Cloud SQL/Supabase/AlloyDB/Neon default to
 * public, but self-hosted installs may use `pg_stat_statements`, `extensions`,
 * `monitoring`, or another custom schema. Returns NULL when pgss is not
 * installed.
 */
create or replace function ash._pgss_schema()
returns text
language sql
stable
set search_path = pg_catalog
as $$
  select nsp.nspname::text
  from pg_extension as ext
  join pg_namespace as nsp on nsp.oid = ext.extnamespace
  where ext.extname = 'pg_stat_statements'
$$;

comment on function ash._pgss_schema() is
  'Returns the schema name of the installed pg_stat_statements extension, or NULL if not installed. Used to keep reader functions portable across managed services and custom install schemas.';

/*
 * Defense in depth: refresh pgss reader search_path using the detected schema.
 * SQL-text lookup is schema-qualified per call (#115), so this helper is not
 * required after pgss installation or relocation. Safe to re-run.
 */
create or replace function ash._apply_pgss_search_path()
returns text
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_pgss_schema text := ash._pgss_schema();
  /*
   * The pgss readers are derived from the catalog, not a hand-maintained list
   * (the old list named v1.x functions that no longer exist, so the #76 shadow
   * mitigation covered nothing). Every ash.* function that must resolve
   * pg_stat_statements carries `public` in its own search_path (see the per-
   * function `set search_path = pg_catalog, ash, public` clauses); those are
   * exactly the functions whose path we rewrite so the real pgss schema is
   * listed before public. No-pgss functions have no `public` in their path and
   * are left alone. Idempotent: the rewritten path still ends in public, so a
   * re-run re-selects the same set.
   */
  v_path text;
  func_row record;
begin
  /*
   * Always keep public in the path as a fallback (matches the managed-service
   * default and preserves behavior when pgss is not yet installed). When the
   * extension lives in a non-default schema, list THAT schema BEFORE public
   * so an unqualified `pg_stat_statements` cannot be shadowed by an
   * attacker-created `public.pg_stat_statements` (security review #76).
   *
   * NOTE (#115): this ordering is now DEFENSE-IN-DEPTH only. Name resolution
   * skips search_path schemas the caller lacks USAGE on, so ordering alone
   * cannot protect a reader without USAGE on the pgss schema. The primary
   * defense is that every pgss data access is schema-qualified via the
   * catalog-derived ash._pgss_schema() (see ash._pgss_query_text and the
   * batched lookups in ash.top / ash.compare / ash._samples); the rewrite here
   * still helps any caller-side unqualified references and USAGE-granted paths.
   */
  if v_pgss_schema is null
     or v_pgss_schema in ('pg_catalog', 'ash', 'public') then
    v_path := 'pg_catalog, ash, public';
  else
    v_path := format('pg_catalog, ash, %I, public', v_pgss_schema);
  end if;

  for func_row in
    select proc.proname,
           pg_catalog.pg_get_function_identity_arguments(proc.oid) as args
    from pg_catalog.pg_proc as proc
    join pg_catalog.pg_namespace as nsp on proc.pronamespace = nsp.oid
    where nsp.nspname = 'ash'
      and proc.prokind = 'f'
      -- 'public' is one of the schemas in the function's own search_path
      -- (spaces stripped, comma-wrapped so 'publications' etc. can't match).
      and exists (
        select 1 from unnest(coalesce(proc.proconfig, array[]::text[])) as cfg
        where cfg like 'search_path=%'
          and (',' || replace(split_part(cfg, '=', 2), ' ', '') || ',')
              like '%,public,%'
      )
  loop
    execute format('alter function ash.%I(%s) set search_path = %s',
                   func_row.proname, func_row.args, v_path);
  end loop;

  return v_path;
end;
$$;

comment on function ash._apply_pgss_search_path() is
  'Refreshes reader search_path as defense in depth. SQL-text lookup resolves the pg_stat_statements schema on each call and does not require this helper after extension installation or relocation.';

-- Apply now so installs that have pgss in a non-public schema work out of the
-- box. No-op (keeps default) when pgss is absent or lives in public.
select ash._apply_pgss_search_path();

/*
 * Canonical "admin" routine set: callers that must NOT be granted to
 * monitoring roles. Single source of truth for the REVOKE-from-PUBLIC /
 * GRANT-to-owner hardening block below and for grant_reader/revoke_reader
 * (which exclude these names from the reader EXECUTE bundle). Adding a new
 * admin entry point requires updating only this list.
 */
create or replace function ash._admin_funcs()
returns text[]
language sql
immutable
parallel safe
set search_path = pg_catalog
as $$
  select array[
    'start', 'stop', 'uninstall', 'rotate', 'take_sample',
    'set_debug_logging', 'set_sample_persistence', 'rebuild_partitions',
    'rollup_minute', 'rollup_hour', 'rollup_cleanup',
    '_drop_all_partitions', '_restart_query_map_identity',
    /* Procedure forms of the maintenance/admin routines. */
    'run_take_sample', 'run_rotate', 'run_rollup_minute',
    'run_rollup_hour', 'run_rollup_cleanup',
    /*
     * Scheduling internals: only ash.start() and the installer re-apply
     * migration consult these. No reader needs them, so keep them out of the
     * reader bundle rather than widening it for helpers.
     */
    '_job_command_map', '_canonical_job_command',
    '_rebuild_query_map_view', '_merge_wait_counts', '_merge_query_counts',
    '_truncate_pairs', '_int4_array_cat_agg', '_int8_array_cat_agg',
    '_register_wait', '_apply_sample_persistence',
    '_validate_rotation_period', '_record_rotate_failure',
    '_validate_rotation_config', '_validate_config_update',
    '_configured_sample_interval', '_validate_sample_interval_update',
    /*
     * The privilege helpers and their canonical exclusion-list helper are
     * administrative. Granting grant_reader/revoke_reader to a monitoring
     * role would let it hand out privileges; keeping _admin_funcs itself in
     * this set also prevents revoke_reader from stripping the schema owner's
     * EXECUTE privilege on the helper both functions initialize from.
     */
    '_admin_funcs', 'grant_reader', 'revoke_reader',
    /*
     * _apply_pgss_search_path runs ALTER FUNCTION on every reader, which
     * requires owner privilege so a non-owner call would fail anyway, but
     * list it explicitly so grant_reader doesn't hand it to monitoring
     * roles in the first place. _pgss_schema() is read-only and can stay
     * generally callable.
     */
    '_apply_pgss_search_path'
  ]::text[]
$$;

comment on function ash._admin_funcs() is
  'Canonical list of ash.* admin routine names (functions and procedures that must not be granted to monitoring roles). Single source of truth used by the REVOKE/GRANT hardening block and by grant_reader/revoke_reader.';

do $$
declare
  v_owner text := (
    select pg_get_userbyid(nspowner) from pg_namespace where nspname = 'ash'
  );
  v_admin_funcs constant text[] := ash._admin_funcs();
  v_rec record;
begin
  -- Scrub historical admin grants before restoring schema-owner access.
  -- The schema owner can differ from the function owner; cascade still
  -- removes prior grant options and delegated grants, as DROP used to.
  for v_rec in
    select distinct func_acl.grantee, proc.oid::regprocedure as sig
    from pg_temp._ash_install_func_acl as func_acl
    join pg_proc as proc on proc.proname = func_acl.proname
    where proc.pronamespace = 'ash'::regnamespace
      and proc.proname in (
        'uninstall', 'rebuild_partitions', 'start', 'set_debug_logging',
        'rollup_minute', 'grant_reader', 'revoke_reader',
        '_register_wait', '_merge_wait_counts', '_merge_query_counts',
        '_truncate_pairs', '_restart_query_map_identity'
      )
  loop
    execute format('revoke execute on function %s from %I cascade',
                   v_rec.sig, v_rec.grantee);
  end loop;

  /*
   * Admin routines: revoke from PUBLIC and grant only to the schema owner.
   * Resolve signatures dynamically via pg_proc so any future overload or
   * default-argument change is picked up automatically. The prokind filter
   * covers functions, aggregates (_int{4,8}_array_cat_agg), and procedures.
   * Entries in _admin_funcs() that are not yet created at this point in
   * install order (e.g. grant_reader/revoke_reader, defined below) are
   * skipped here and locked down by their own DO block once created.
   */
  for v_rec in
    select proc.proname,
           pg_catalog.pg_get_function_identity_arguments(proc.oid) as args
    from pg_catalog.pg_proc as proc
    join pg_catalog.pg_namespace as nsp on proc.pronamespace = nsp.oid
    where nsp.nspname = 'ash'
      and proc.prokind in ('f', 'a', 'p')
      and proc.proname::text = any(v_admin_funcs)
  loop
    execute format('revoke all on routine ash.%I(%s) from public',
                   v_rec.proname, v_rec.args);
    execute format('grant execute on routine ash.%I(%s) to %I',
                   v_rec.proname, v_rec.args, v_owner);
  end loop;

  /*
   * ts helpers: grant to PUBLIC (harmless read-only conversion, useful for
   * Grafana panels). ts_from_timestamptz and ts_to_timestamptz are already
   * PUBLIC by default.
   */

  /*
   * Reader/helper functions and maintenance procedures: revoke EXECUTE from
   * PUBLIC for every non-trigger routine in ash.*. Signatures are resolved
   * dynamically via pg_proc so default arguments and future overloads do not
   * cause drift. Admin routines above are re-revoked here (harmless: REVOKE is
   * idempotent).
   */
  for v_rec in
    select proc.proname,
           pg_catalog.pg_get_function_identity_arguments(proc.oid) as args
    from pg_catalog.pg_proc as proc
    join pg_catalog.pg_namespace as nsp on proc.pronamespace = nsp.oid
    where nsp.nspname = 'ash'
      and proc.prokind in ('f', 'p')
  loop
    execute format('revoke execute on routine ash.%I(%s) from public',
                   v_rec.proname, v_rec.args);
  end loop;

  /*
   * Re-grant EXECUTE on ts helpers to PUBLIC: these are pure, immutable
   * timestamp <-> int4 conversion utilities with no access to sample data.
   * Useful for Grafana panels and ad-hoc queries against rollup views.
   * ash.epoch() must also be public since ts_from_timestamptz inlines a call
   * to it.
   */
  execute 'grant execute on function ash.epoch() to public';
  execute
    'grant execute on function ash.ts_from_timestamptz(timestamptz) to public';
  execute 'grant execute on function ash.ts_to_timestamptz(int4) to public';

  /*
   * Reader tables/views: revoke SELECT from PUBLIC for objects holding
   * sample data, query text, and configuration. REVOKE on a partitioned
   * parent does not cascade to partitions in PostgreSQL, so sample_N and
   * query_map_N are enumerated dynamically below. Rollup tables hold
   * aggregated wait/query data and must also be restricted.
   */
  execute 'revoke select on table ash.sample from public';
  execute 'revoke select on table ash.query_map_all from public';
  execute 'revoke select on table ash.config from public';
  execute 'revoke select on table ash.wait_event_map from public';
  execute 'revoke select on table ash.rollup_1m from public';
  execute 'revoke select on table ash.rollup_1h from public';

  -- Per-slot partition/dictionary tables: sample_N and query_map_N.
  for v_rec in
    select rel.relname
    from pg_catalog.pg_class as rel
    join pg_catalog.pg_namespace as nsp on rel.relnamespace = nsp.oid
    where nsp.nspname = 'ash'
      and rel.relkind in ('r', 'p')
      and (rel.relname ~ '^query_map_[0-9]+$'
           or rel.relname ~ '^sample_[0-9]+$')
  loop
    execute format('revoke select on ash.%I from public', v_rec.relname);
  end loop;

  -- Lifecycle routines run with caller privileges. A pre-existing schema
  -- can belong to another role, so EXECUTE on entry points is not enough.
  -- Restore access to their helper calls, state tables, and sequences too.
  -- A non-superuser helper owner loses implicit USAGE after schema transfer.
  -- Preserve only the schema access needed to restart its own sequences.
  execute format('grant usage on schema ash to %I',
    (select pg_get_userbyid(proowner) from pg_proc
     where oid = 'ash._restart_query_map_identity(int)'::regprocedure));
  execute format('grant execute on all routines in schema ash to %I', v_owner);
  execute format('grant select, insert, update, delete, truncate on all tables in schema ash to %I', v_owner);
  execute format('grant usage, select, update on all sequences in schema ash to %I', v_owner);
end $$;

--------------------------------------------------------------------------------
-- STEP 7: Convenience helpers for monitoring roles
--------------------------------------------------------------------------------

/*
 * ash.grant_reader(role) / ash.revoke_reader(role)
 *
 * Convenience helpers that hand a monitoring role (Grafana, Datadog, an
 * on-call dashboard, etc.) the *minimum* privileges needed to invoke every
 * public reader function and read from the tables the readers depend on.
 * They are the inverse of the REVOKE-from-PUBLIC hardening above: instead
 * of opening up the schema globally, the operator names a specific role.
 *
 * Granted set:
 *   - USAGE on schema ash
 *   - EXECUTE on every ash.* function EXCEPT the admin set (start, stop,
 *     uninstall, rotate, take_sample, set_debug_logging,
 *     set_sample_persistence, rebuild_partitions,
 *     rollup_minute, rollup_hour, rollup_cleanup, _drop_all_partitions,
 *     _rebuild_query_map_view, _merge_wait_counts, _merge_query_counts,
 *     _truncate_pairs, _int4_array_cat_agg, _int8_array_cat_agg,
 *     _register_wait, _apply_sample_persistence,
 *     _validate_rotation_period, _record_rotate_failure,
 *     _validate_rotation_config, _validate_config_update, _admin_funcs).
 *     Defining "reader" by exclusion (rather than enumeration) keeps the
 *     helpers correct as new readers and reader-internal helpers are added.
 *   - SELECT on ash.sample (+ every sample_N partition), ash.query_map_all
 *     (+ every query_map_N partition), ash.config, ash.wait_event_map,
 *     ash.rollup_1m, ash.rollup_1h.
 *
 * Both helpers are idempotent (safe to re-run), validate the role exists
 * via pg_roles, quote_ident() the role name, and emit a RAISE NOTICE
 * summarizing what was changed. revoke_reader() is the symmetric undo.
 */
create or replace function ash.grant_reader(role name)
returns void
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_rec record;
  v_role text;
  /*
   * Canonical admin set lives in ash._admin_funcs(): a reader role must not
   * receive EXECUTE on any of these (incl. grant_reader/revoke_reader, which
   * would let the role hand out privileges).
   */
  v_admin_funcs constant text[] := ash._admin_funcs();
  v_func_count int := 0;
  v_table_count int := 0;
begin
  if role is null or length(trim(role::text)) = 0 then
    raise exception 'ash.grant_reader: role name must not be null or empty';
  end if;

  /*
   * Validate role exists. quote_ident() defends against SQL injection in
   * the dynamic GRANT statements below, but a non-existent role would
   * raise a confusing "role does not exist" from inside the loop —
   * surface a clear error up front instead.
   */
  if not exists (select 1 from pg_catalog.pg_roles where rolname = role) then
    raise exception 'ash.grant_reader: role % does not exist',
      quote_literal(role);
  end if;

  v_role := quote_ident(role);

  execute format('grant usage on schema ash to %s', v_role);

  /*
   * EXECUTE on every reader function (= every ash.* function not in the
   * admin set). Signatures are resolved dynamically via pg_proc so default
   * arguments and future overloads do not cause drift.
   */
  for v_rec in
    select proc.proname,
           pg_catalog.pg_get_function_identity_arguments(proc.oid) as args
    from pg_catalog.pg_proc as proc
    join pg_catalog.pg_namespace as nsp on proc.pronamespace = nsp.oid
    where nsp.nspname = 'ash'
      /* Maintenance procedures are admin-only; exclude them from readers. */
      and proc.prokind = 'f'
      and proc.proname::text <> all (v_admin_funcs)
  loop
    execute format('grant execute on function ash.%I(%s) to %s',
                   v_rec.proname, v_rec.args, v_role);
    v_func_count := v_func_count + 1;
  end loop;

  -- SELECT on reader tables. Partitioned-parent grants do not cascade to
  -- partitions in PostgreSQL, so sample_N and query_map_N are enumerated.
  execute format('grant select on table ash.sample to %s', v_role);
  execute format('grant select on table ash.query_map_all to %s', v_role);
  execute format('grant select on table ash.config to %s', v_role);
  execute format('grant select on table ash.wait_event_map to %s', v_role);
  execute format('grant select on table ash.rollup_1m to %s', v_role);
  execute format('grant select on table ash.rollup_1h to %s', v_role);
  v_table_count := v_table_count + 6;

  for v_rec in
    select rel.relname
    from pg_catalog.pg_class as rel
    join pg_catalog.pg_namespace as nsp on rel.relnamespace = nsp.oid
    where nsp.nspname = 'ash'
      and rel.relkind in ('r', 'p')
      and (rel.relname ~ '^query_map_[0-9]+$'
           or rel.relname ~ '^sample_[0-9]+$')
  loop
    execute format('grant select on ash.%I to %s', v_rec.relname, v_role);
    v_table_count := v_table_count + 1;
  end loop;

  raise notice
    'ash.grant_reader: granted USAGE on schema ash, EXECUTE on % reader '
    'function(s), SELECT on % table(s) to %',
    v_func_count, v_table_count, v_role;

  /*
   * query_text from top('query_id')/samples() reads other roles'
   * pg_stat_statements text, which pgss restricts to holders of
   * pg_read_all_stats (pg_monitor members have it). We deliberately do NOT
   * auto-grant pg_read_all_stats (least privilege); just tell the operator so
   * a NULL query_text is not mistaken for a bug.
   */
  if not pg_catalog.pg_has_role(role, 'pg_read_all_stats', 'MEMBER')
     and not exists (select 1 from pg_catalog.pg_roles
                     where rolname = role and rolsuper) then
    raise notice
      'ash.grant_reader: note: % lacks pg_read_all_stats (not a pg_monitor '
      'member); query_text will be NULL for it — grant pg_monitor to % if '
      'query text is needed',
      role, role;
  end if;
end;
$$;

comment on function ash.grant_reader(name) is
  'Grants the minimum privileges (USAGE on schema ash, EXECUTE on all reader functions AND the internal helpers they depend on, SELECT on reader tables incl. partitions) to a monitoring role. This is the supported way to grant reader access: reader functions are SECURITY INVOKER and call shared internal helpers (also revoked from PUBLIC), so granting EXECUTE on an individual reader function alone is not sufficient. Idempotent. Inverse: ash.revoke_reader(name). Complete reader bundles are preserved automatically by ash.rebuild_partitions(N, ''yes'').';

create or replace function ash.revoke_reader(role name)
returns void
language plpgsql
set search_path = pg_catalog, ash
as $$
declare
  v_rec record;
  v_role text;
  -- See grant_reader: ash._admin_funcs() is the single source of truth.
  v_admin_funcs constant text[] := ash._admin_funcs();
  v_func_count int := 0;
  v_table_count int := 0;
begin
  if role is null or length(trim(role::text)) = 0 then
    raise exception 'ash.revoke_reader: role name must not be null or empty';
  end if;

  if not exists (select 1 from pg_catalog.pg_roles where rolname = role) then
    raise exception 'ash.revoke_reader: role % does not exist',
      quote_literal(role);
  end if;

  /*
   * A non-superuser schema owner does not bypass ACL checks. Revoking its
   * schema/function privileges bricks sampling, readers, and grant_reader()
   * itself. Refuse every protected target before changing any ACL.
   */
  if exists (
    select
    from pg_catalog.pg_roles as target_role
    where target_role.rolname = role
      and (
        target_role.rolname = current_user
        or target_role.rolsuper
        or exists (
          select
          from pg_catalog.pg_namespace as nsp
          where nsp.nspname = 'ash'
            and nsp.nspowner = target_role.oid
        )
      )
  ) then
    raise exception
      'ash.revoke_reader: refusing protected role % '
      '(schema owner, current user, or superuser)',
      role;
  end if;

  v_role := quote_ident(role);

  for v_rec in
    select proc.proname,
           pg_catalog.pg_get_function_identity_arguments(proc.oid) as args
    from pg_catalog.pg_proc as proc
    join pg_catalog.pg_namespace as nsp on proc.pronamespace = nsp.oid
    where nsp.nspname = 'ash'
      /* Maintenance procedures are admin-only; exclude them from readers. */
      and proc.prokind = 'f'
      and proc.proname::text <> all (v_admin_funcs)
  loop
    execute format('revoke execute on function ash.%I(%s) from %s',
                   v_rec.proname, v_rec.args, v_role);
    v_func_count := v_func_count + 1;
  end loop;

  execute format('revoke select on table ash.sample from %s', v_role);
  execute format('revoke select on table ash.query_map_all from %s', v_role);
  execute format('revoke select on table ash.config from %s', v_role);
  execute format('revoke select on table ash.wait_event_map from %s', v_role);
  execute format('revoke select on table ash.rollup_1m from %s', v_role);
  execute format('revoke select on table ash.rollup_1h from %s', v_role);
  v_table_count := v_table_count + 6;

  for v_rec in
    select rel.relname
    from pg_catalog.pg_class as rel
    join pg_catalog.pg_namespace as nsp on rel.relnamespace = nsp.oid
    where nsp.nspname = 'ash'
      and rel.relkind in ('r', 'p')
      and (rel.relname ~ '^query_map_[0-9]+$'
           or rel.relname ~ '^sample_[0-9]+$')
  loop
    execute format('revoke select on ash.%I from %s', v_rec.relname, v_role);
    v_table_count := v_table_count + 1;
  end loop;

  -- USAGE last so the in-flight statements above can still resolve ash.*
  -- by name even if the role had no other path to it. Idempotent.
  execute format('revoke usage on schema ash from %s', v_role);

  raise notice
    'ash.revoke_reader: revoked USAGE on schema ash, EXECUTE on % reader '
    'function(s), SELECT on % table(s) from %',
    v_func_count, v_table_count, v_role;
end;
$$;

comment on function ash.revoke_reader(name) is
  'Revokes the privileges granted by ash.grant_reader(): USAGE on schema ash, EXECUTE on all reader functions, SELECT on reader tables. Refuses schema-owner, current-user, and superuser targets so an installation cannot revoke its own operating privileges. Idempotent. Inverse: ash.grant_reader(name).';

-- Lock down the helpers themselves: only the schema owner may hand out
-- (or take back) privileges. PUBLIC must not be able to call them.
do $$
declare
  v_owner text := (
    select pg_get_userbyid(nspowner) from pg_namespace where nspname = 'ash'
  );
begin
  execute format('revoke all on function ash.grant_reader(name) from public');
  execute format('revoke all on function ash.revoke_reader(name) from public');
  execute format('grant execute on function ash.grant_reader(name) to %I', v_owner);
  execute format('grant execute on function ash.revoke_reader(name) to %I', v_owner);
end $$;

/*
 * Re-apply the EXECUTE grants snapshotted before the drop/recreate at the
 * top of this script (#107), keeping the restore strictly least-privilege:
 *   * Admin functions (ash._admin_funcs()) are never restored. They are
 *     locked to the owner by the hardening block above and are never handed
 *     out by ash.grant_reader(); re-applying a stray manual grant on one
 *     would silently undo that hardening on every install. The hardening
 *     block scrubs grants on historically dropped admins before restoring
 *     schema-owner access. This restore must not reintroduce those grants.
 *   * Each grant is restored to the exact same signature when it still
 *     exists, so a role that held only one overload of a function is not
 *     widened to its siblings. Only when the snapshotted signature is gone
 *     (a genuine cross-version signature change — the case this restore
 *     exists to cover) does it fall back to every current overload of the
 *     name.
 *   * The legacy query-text wrapper also needs its database-aware dependency.
 *     Its grantees retain that EXECUTE privilege with the same grant option.
 * This mirrors what CREATE OR REPLACE would have preserved: function names
 * that no longer exist (removed/renamed) are skipped, roles dropped
 * mid-script are skipped, and a role with only partial FUNCTION grants gets
 * no unrelated privileges. Roles with the FULL pre-upgrade reader-function bundle
 * (detected in the snapshot block at the top of this script) are additionally
 * re-run through ash.grant_reader() afterwards, so they can also execute
 * helpers introduced by this version — otherwise the readers they kept would
 * fail mid-call on the first new internal helper. This classification does
 * not snapshot table ACLs, so the full-bundle replay can restore table access
 * an operator narrowed; the WARNING below lists every affected role.
 */
do $$
declare
  v_rec record;
  v_admin_funcs constant text[] := ash._admin_funcs();
  v_reader_roles text;
begin
  for v_rec in
    select distinct func_acl.grantee, func_acl.grantable, proc.proname,
           pg_catalog.pg_get_function_identity_arguments(proc.oid) as args
    from pg_temp._ash_install_func_acl as func_acl
    join pg_catalog.pg_roles as role_row on role_row.rolname = func_acl.grantee
    join pg_catalog.pg_proc as proc on proc.proname = func_acl.proname
    join pg_catalog.pg_namespace as nsp on nsp.oid = proc.pronamespace
    where nsp.nspname = 'ash'
      and proc.prokind in ('f', 'a')
      and proc.proname::text <> all (v_admin_funcs)
      and (
        -- the snapshotted overload still exists: restore exactly it
        pg_catalog.pg_get_function_identity_arguments(proc.oid) = func_acl.args
        or (
          proc.oid = 'ash._pgss_query_text(bigint,integer,oid)'::regprocedure
          and func_acl.args = 'query_id bigint, maxlen integer'
        )
        -- the snapshotted overload is gone (signature changed): fall back
        -- to restoring every current overload of the name
        or not exists (
          select 1
          from pg_catalog.pg_proc as proc2
          join pg_catalog.pg_namespace as nsp2 on nsp2.oid = proc2.pronamespace
          where nsp2.nspname = 'ash'
            and proc2.proname = func_acl.proname
            and pg_catalog.pg_get_function_identity_arguments(proc2.oid)
                = func_acl.args
        )
      )
  loop
    execute format('grant execute on function ash.%I(%s) to %I%s',
                   v_rec.proname, v_rec.args, v_rec.grantee,
                   case when v_rec.grantable then ' with grant option'
                        else '' end);
  end loop;

  -- Partial reader grants also need the new constant-only dependency.
  for v_rec in
    select func_acl.grantee, bool_or(func_acl.grantable) as grantable
    from pg_temp._ash_install_func_acl as func_acl
    join pg_catalog.pg_roles as role_row on role_row.rolname = func_acl.grantee
    where func_acl.proname in ('top', 'compare', '_samples', '_pgss_query_text')
    group by func_acl.grantee
  loop
    execute format('grant execute on function ash._pgss_query_text_sql() to %I%s',
      v_rec.grantee,
      case when v_rec.grantable then ' with grant option' else '' end);
  end loop;

  select string_agg(
           pg_catalog.quote_ident(reader_role.rolname),
           ', ' order by reader_role.rolname
         )
  into v_reader_roles
  from pg_temp._ash_install_reader_roles as reader_role
  join pg_catalog.pg_roles as role_row
    on role_row.rolname = reader_role.rolname
  where not pg_catalog.has_schema_privilege(
          reader_role.rolname, 'ash', 'USAGE'
        )
     or exists (
    select 1
    from pg_catalog.pg_class as rel
    join pg_catalog.pg_namespace as nsp on rel.relnamespace = nsp.oid
    where nsp.nspname = 'ash'
      and (
        rel.relname in (
          'sample', 'query_map_all', 'config', 'wait_event_map',
          'rollup_1m', 'rollup_1h'
        )
        or (
          rel.relkind in ('r', 'p')
          and (
            rel.relname ~ '^query_map_[0-9]+$'
            or rel.relname ~ '^sample_[0-9]+$'
          )
        )
      )
      and not pg_catalog.has_table_privilege(
        reader_role.rolname, rel.oid, 'SELECT'
      )
  );

  if v_reader_roles is not null then
    raise warning
      'pg_ash installer: restoring the full reader bundle for role(s) %; '
      'any operator-narrowed table privileges will be re-granted',
      v_reader_roles;
  end if;

  /*
   * Preserved reader roles: grant the full CURRENT reader closure. The
   * exact-signature loop above only replays pre-upgrade grants, so helpers
   * new in this version would stay denied for these roles. grant_reader()
   * excludes the admin set, so this never widens beyond reader access, but it
   * can restore manually revoked reader-table access because the detection
   * snapshot records function grants only.
   *
   * _admin_funcs() moved from the reader set into the admin set in #166.
   * CREATE OR REPLACE preserves its old ACL, so explicitly remove that one
   * legacy bundle grant before replaying the current bundle. Partial/manual
   * roles are untouched because they are not present in the reader snapshot.
   */
  for v_rec in
    select reader_role.rolname
    from pg_temp._ash_install_reader_roles as reader_role
    join pg_catalog.pg_roles as role_row
      on role_row.rolname = reader_role.rolname
  loop
    execute format(
      'revoke execute on function ash._admin_funcs() from %I cascade',
      v_rec.rolname
    );
    perform ash.grant_reader(v_rec.rolname);
  end loop;

  drop table pg_temp._ash_install_func_acl;
  drop table pg_temp._ash_install_reader_roles;
end $$;

/*
 * Default reader: pg_monitor.
 *
 * pg_monitor is the predefined monitoring role (PG10+); its members already
 * hold pg_read_all_stats / pg_read_all_settings / pg_stat_scan_tables and can
 * therefore read pg_stat_activity and pg_stat_statements directly — the very
 * sources pg_ash samples from. Granting them pg_ash's derived data exposes
 * nothing they could not already see, and it makes monitoring tools running
 * as pg_monitor members (Grafana, exporters) work out of the box.
 *
 * To opt out, run this after installation and after every installer re-apply
 * (including upgrades, which restore the default grant):
 *   select ash.revoke_reader('pg_monitor');
 *
 * Best-effort: this must NEVER abort the install. On a locked-down managed
 * platform the installing role may not be allowed to grant on behalf of
 * pg_monitor — warn and continue; the operator can grant_reader() manually.
 */
do $$
begin
  if exists (
       select from pg_catalog.pg_roles where rolname = 'pg_monitor'
     ) then
    /*
     * Revoke first so pg_monitor's aclitem always lands LAST on every
     * function/table, on fresh installs and re-applies alike. Without this,
     * CREATE OR REPLACE preserves proacl across a re-apply, and the mid-file
     * REVOKE-then-GRANT-to-PUBLIC on epoch/ts_* would leave pg_monitor in a
     * different aclitem position than on a fresh install — same effective
     * privileges, but a text-level proacl diff in equivalence snapshots.
     */
    perform ash.revoke_reader('pg_monitor');
    perform ash.grant_reader('pg_monitor');
  else
    -- pg_monitor is predefined on every supported PG version; this branch is
    -- purely defensive (e.g. an exotic fork without predefined roles).
    raise notice
      'pg_ash: role pg_monitor not found, skipping default reader grant';
  end if;
exception when others then
  raise warning
    'pg_ash: could not grant default reader privileges to pg_monitor '
    '(%: %); run "select ash.grant_reader(''pg_monitor'')" manually, or '
    'ignore to leave pg_monitor without access',
    sqlstate, sqlerrm;
end $$;

/*
 * Installer re-apply migration for running installations. Defining the new
 * ash.start() body is not enough: an existing pg_cron job keeps its old
 * minute-0 schedule until start() is called again.
 */
do $$
declare
  v_hourly_job record;
begin
  if ash._pg_cron_available() then
    for v_hourly_job in
      select jobname, command
      from cron.job
      where jobname = 'ash_rollup_1h'
        and database = current_database()
        and username = current_user
        and schedule = '0 * * * *'
    loop
      /*
       * Named cron.schedule() updates the caller's existing job in place and
       * is available to ordinary pg_cron job owners. cron.alter_job() is not:
       * pg_cron revokes it from PUBLIC by default. Reusing the stored command
       * also preserves custom command text; pg_cron keeps jobid/active state.
       */
      perform cron.schedule(
        v_hourly_job.jobname,
        '1 * * * *',
        v_hourly_job.command
      );
    end loop;
  end if;
end $$;

/*
 * Installer re-apply migration for legacy pg_ash job commands. Replacing
 * ash.start() does not change command text already stored in cron.job, so a
 * running installation would otherwise keep SELECT-based writers forever.
 *
 * Match both the pg_ash job name and its exact known legacy command. This
 * deliberately preserves every operator-customized command, even for a job
 * with a standard pg_ash name. Named cron.schedule() updates the caller's job
 * in place without requiring cron.alter_job(), which pg_cron revokes from
 * PUBLIC. Reusing the stored schedule preserves cadence, jobid, and active
 * state while changing only the command text.
 */
do $$
declare
  v_job record;
begin
  if ash._pg_cron_available() then
    for v_job in
      select
        cron_job.jobname,
        cron_job.schedule,
        command_map.canonical_command as new_command
      from cron.job as cron_job
      inner join ash._job_command_map() as command_map
        on command_map.jobname = cron_job.jobname
        and command_map.legacy_command = cron_job.command
        and command_map.legacy_command
            is distinct from command_map.canonical_command
      where cron_job.database = current_database()
        and cron_job.username = current_user
    loop
      /*
       * A cron.schedule() failure here must not abort the installer. This
       * block now matches essentially every upgrading installation, and
       * pg_cron revokes some of its API from PUBLIC, so a restricted
       * installing role could otherwise turn a routine re-apply into a failed
       * upgrade. Same defence the pg_monitor grant block above uses.
       */
      begin
        perform cron.schedule(
          v_job.jobname,
          v_job.schedule,
          v_job.new_command
        );
      exception when others then
        raise warning
          'pg_ash: could not migrate the legacy pg_cron command for job % '
          '(%: %); it still uses the SELECT form and should be re-created',
          v_job.jobname, sqlstate, sqlerrm;
      end;
    end loop;
  end if;
end $$;

/*
 * Enforce the day-granular rotation contract last. A legacy install may
 * already contain a sub-day value that older versions accepted. The
 * actionable error must still stop that unsupported configuration. Because
 * this installer is file-transactional, the error rolls every replacement
 * back. The operator can update the pre-existing config to a whole-day value
 * and re-run the installer to atomically install the operational surface and
 * declarative CHECK.
 */
do $$
begin
  perform ash._validate_rotation_period(
    (select rotation_period from ash.config where singleton)
  );

  if not exists (
    select from pg_constraint
    where conname = 'config_rotation_period_day_check'
      and conrelid = 'ash.config'::regclass
  ) then
    -- Keep this predicate aligned with _validate_rotation_period() above.
    alter table ash.config
      add constraint config_rotation_period_day_check
      check (
        rotation_period >= interval '1 day'
        and extract(year from rotation_period) = 0
        and extract(month from rotation_period) = 0
        and extract(epoch from rotation_period) % 86400 = 0
      );
  end if;
end $$;

\if :pg_ash_install_in_migration_transaction
\else
commit;
\endif
\unset pg_ash_install_in_migration_transaction
