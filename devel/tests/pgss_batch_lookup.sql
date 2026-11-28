-- Verify ash.top(), ash.samples(), and ash.compare() scan pg_stat_statements
-- at most once per call (and zero times when no keys need text) (#318).
-- All fixture objects and function changes roll back cleanly.
\set ON_ERROR_STOP on
begin;
set local track_functions = 'all';

create temp table pgss_mock (
  queryid bigint,
  dbid oid,
  query text
);

create function pg_temp.pgss_scan()
returns setof pg_temp.pgss_mock
language plpgsql
stable
as $$
begin
  return query select * from pg_temp.pgss_mock;
end;
$$;

create view pg_temp.pg_stat_statements as
  select * from pg_temp.pgss_scan();

create or replace function ash._pgss_schema()
returns text
language sql
stable
set search_path = pg_catalog, ash
as $$
  select 'pg_temp'::text;
$$;

truncate ash.sample, ash.rollup_1m, ash.rollup_1h;
update ash.config set sample_interval = interval '1 second';

do $$
declare
  v_slot smallint := ash.current_slot();
  v_wait smallint := ash._register_wait('active', 'CPU*', 'CPU*');
  v_datid oid := (select oid from pg_database where datname = current_database());
  v_other_datid oid := (v_datid::bigint + 1)::oid;
  v_from timestamptz := date_trunc('minute', now()) - interval '2 minutes';
  v_w2_from timestamptz := v_from + interval '1 minute';
  v_map_ids integer[];
  v_mode text;
  v_before bigint;
  v_after bigint;
  v_rows integer;
  v_matched integer;
  v_nulls integer;
begin
  insert into pg_temp.pgss_mock (queryid, dbid, query)
  select i, v_datid, format('select %s as q /* %s */', i, repeat('x', 120))
  from generate_series(1, 20) as i;
  -- Duplicate entry for the same (queryid, dbid) (e.g. different userid/toplevel),
  -- hidden NULL-queryid row (non-pg_read_all_stats), and second-database collision for queryid 16.
  insert into pg_temp.pgss_mock (queryid, dbid, query) values
    (1, v_datid, format('select 1 as a_earlier /* %s */', repeat('y', 120))),
    (null, v_datid, '<insufficient privilege>'),
    (16, v_other_datid, 'select 16 as other_db_collision');

  execute format(
    'insert into ash.query_map_%s (query_id) select i '
    'from generate_series(1, 16) as i on conflict do nothing',
    v_slot
  );
  execute format(
    'select array_agg(id order by query_id) from ash.query_map_%s '
    'where query_id between 1 and 16',
    v_slot
  ) into v_map_ids;

  -- Window 1: 15 single-DB queries (2 samples each -> 30 raw rows total).
  insert into ash.sample (sample_ts, datid, active_count, data, slot)
  select ash.ts_from_timestamptz(v_from) + i - 1, v_datid, 2,
         array[-v_wait, 2, v_map_ids[i], v_map_ids[i]], v_slot
  from generate_series(1, 15) as i;

  -- Window 2: queries 1..10 so compare() joins two populated windows.
  insert into ash.sample (sample_ts, datid, active_count, data, slot)
  select ash.ts_from_timestamptz(v_w2_from) + i - 1, v_datid, 1,
         array[-v_wait, 1, v_map_ids[i]], v_slot
  from generate_series(1, 10) as i;

  foreach v_mode in array array['force_custom_plan', 'force_generic_plan'] loop
    perform set_config('plan_cache_mode', v_mode, true);

    -- top('query_id', n => 10): exactly 1 pgss scan (was 11).
    select coalesce(sum(calls), 0) into v_before
    from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
    select count(*),
           count(*) filter (where length(query_text) = 100 and query_text like 'select %')
      into v_rows, v_matched
    from ash.top('query_id', v_from, v_from + interval '1 minute', n => 10);
    select coalesce(sum(calls), 0) into v_after
    from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
    assert v_rows = 10 and v_matched = 10,
      format('%s top(n=10): expected 10 matched rows, got %s/%s', v_mode, v_matched, v_rows);
    assert v_after - v_before = 1,
      format('%s top(n=10): expected 1 pgss scan, got %s', v_mode, v_after - v_before);

    -- top('query_id', n => 15): still 1 scan, and min(query) tie-break preserved for key 1.
    select coalesce(sum(calls), 0) into v_before
    from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
    select count(*),
           count(*) filter (
             where (key = '1' and query_text = left(format('select 1 as a_earlier /* %s */', repeat('y', 120)), 100))
                or (key <> '1' and query_text = left(format('select %s as q /* %s */', key, repeat('x', 120)), 100))
           )
      into v_rows, v_matched
    from ash.top('query_id', v_from, v_from + interval '1 minute', n => 15);
    select coalesce(sum(calls), 0) into v_after
    from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
    assert v_rows = 15 and v_matched = 15 and v_after - v_before = 1,
      format('%s top(n=15): rows=%s matched=%s scans=%s', v_mode, v_rows, v_matched, v_after - v_before);

    -- top('query_id', n => 0) and empty window: 0 pgss scans (no wasted probe).
    select coalesce(sum(calls), 0) into v_before
    from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
    select count(*) into v_rows
    from ash.top('query_id', v_from, v_from + interval '1 minute', n => 0);
    select count(*) into v_matched
    from ash.top('query_id', v_from - interval '10 minutes', v_from - interval '9 minutes', n => 10);
    select coalesce(sum(calls), 0) into v_after
    from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
    assert v_rows = 0 and v_matched = 0 and v_after - v_before = 0,
      format('%s empty/n=0 top: expected 0 pgss scans, got %s', v_mode, v_after - v_before);

    -- Non-query_id dimension: 0 pgss scans.
    select coalesce(sum(calls), 0) into v_before
    from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
    perform * from ash.top('wait_event', v_from, v_from + interval '1 minute', n => 10);
    select coalesce(sum(calls), 0) into v_after
    from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
    assert v_after - v_before = 0,
      format('%s wait_event top: expected 0 pgss scans, got %s', v_mode, v_after - v_before);

    -- samples(n => 30) across 15 distinct queries (30 rows): exactly 1 pgss scan (was 31).
    select coalesce(sum(calls), 0) into v_before
    from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
    select count(*),
           count(*) filter (where length(query_text) = 80 and query_text like 'select %')
      into v_rows, v_matched
    from ash.samples(v_from, v_from + interval '1 minute', n => 30);
    select coalesce(sum(calls), 0) into v_after
    from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
    assert v_rows = 30 and v_matched = 30 and v_after - v_before = 1,
      format('%s samples(n=30): rows=%s matched=%s scans=%s', v_mode, v_rows, v_matched, v_after - v_before);

    -- samples(n => 0): 0 pgss scans.
    select coalesce(sum(calls), 0) into v_before
    from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
    select count(*) into v_rows
    from ash.samples(v_from, v_from + interval '1 minute', n => 0);
    select coalesce(sum(calls), 0) into v_after
    from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
    assert v_rows = 0 and v_after - v_before = 0,
      format('%s samples(n=0): expected 0 pgss scans, got %s', v_mode, v_after - v_before);

    -- compare(..., dimension => 'query_id'): exactly 1 batched scan across both windows (was 27).
    select coalesce(sum(calls), 0) into v_before
    from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
    select count(*), count(query_text) into v_rows, v_matched
    from ash.compare(v_from, v_from + interval '1 minute',
                     v_w2_from, v_w2_from + interval '1 minute',
                     dimension => 'query_id', n => 10);
    select coalesce(sum(calls), 0) into v_after
    from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
    assert v_rows = 10 and v_matched = 10 and v_after - v_before = 1,
      format('%s compare(query_id): rows=%s matched=%s scans=%s', v_mode, v_rows, v_matched, v_after - v_before);

    -- compare(..., dimension => 'query_id', n => 0): 0 pgss scans.
    select coalesce(sum(calls), 0) into v_before
    from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
    select count(*) into v_rows
    from ash.compare(v_from, v_from + interval '1 minute',
                     v_w2_from, v_w2_from + interval '1 minute',
                     dimension => 'query_id', n => 0);
    select coalesce(sum(calls), 0) into v_after
    from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
    assert v_rows = 0 and v_after - v_before = 0,
      format('%s compare(n=0): expected 0 pgss scans, got %s', v_mode, v_after - v_before);
  end loop;

  -- Mixed row types: single-DB key + cross-DB ambiguous key (v_datid IS NULL)
  -- + unattributed NULL key (map_id = 0). Must scan once and leave ambiguous/NULL NULL.
  truncate ash.sample;
  insert into ash.sample (sample_ts, datid, active_count, data, slot) values
    (ash.ts_from_timestamptz(v_from),     v_datid,       2, array[-v_wait, 2, v_map_ids[2], 0], v_slot),
    (ash.ts_from_timestamptz(v_from) + 1, v_datid,       1, array[-v_wait, 1, v_map_ids[16]], v_slot),
    (ash.ts_from_timestamptz(v_from) + 1, v_other_datid, 1, array[-v_wait, 1, v_map_ids[16]], v_slot);

  select coalesce(sum(calls), 0) into v_before
  from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
  select count(*),
         count(*) filter (where key = '2' and query_text = left(format('select 2 as q /* %s */', repeat('x', 120)), 100)),
         count(*) filter (where (key is null or key = '16') and query_text is null)
    into v_rows, v_matched, v_nulls
  from ash.top('query_id', v_from, v_from + interval '1 minute', n => 10);
  select coalesce(sum(calls), 0) into v_after
  from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
  assert v_rows = 3 and v_matched = 1 and v_nulls = 2 and v_after - v_before = 1,
    format('mixed top: rows=%s matched=%s nulls=%s scans=%s', v_rows, v_matched, v_nulls, v_after - v_before);

  -- Only ambiguous/NULL keys: 0 pgss scans.
  delete from ash.sample where sample_ts = ash.ts_from_timestamptz(v_from);
  select coalesce(sum(calls), 0) into v_before
  from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
  select count(*), count(query_text) into v_rows, v_matched
  from ash.top('query_id', v_from, v_from + interval '1 minute', n => 10);
  select coalesce(sum(calls), 0) into v_after
  from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
  assert v_rows = 1 and v_matched = 0 and v_after - v_before = 0,
    format('ambiguous-only top: rows=%s matched=%s scans=%s', v_rows, v_matched, v_after - v_before);

  -- Window-2-only key (absent in Window 1) + cross-window DB mismatch (same
  -- query_id in two different databases across windows with distinct SQL text).
  truncate ash.sample;
  insert into ash.sample (sample_ts, datid, active_count, data, slot) values
    (ash.ts_from_timestamptz(v_from),     v_datid,       1, array[-v_wait, 1, v_map_ids[16]], v_slot),
    (ash.ts_from_timestamptz(v_w2_from),  v_other_datid, 2, array[-v_wait, 2, v_map_ids[16], v_map_ids[16]], v_slot),
    (ash.ts_from_timestamptz(v_w2_from) + 1, v_datid,    3, array[-v_wait, 3, v_map_ids[3], v_map_ids[3], v_map_ids[3]], v_slot);

  select coalesce(sum(calls), 0) into v_before
  from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
  select count(*),
         count(*) filter (where key = '3' and avg_aas_1 is null and avg_aas_2 > 0
                            and query_text = left(format('select 3 as q /* %s */', repeat('x', 120)), 100)),
         count(*) filter (where key = '16' and avg_aas_1 > 0 and avg_aas_2 > 0 and query_text is null)
    into v_rows, v_matched, v_nulls
  from ash.compare(v_from, v_from + interval '1 minute',
                   v_w2_from, v_w2_from + interval '1 minute',
                   dimension => 'query_id', n => 10);
  select coalesce(sum(calls), 0) into v_after
  from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
  assert v_rows = 2 and v_matched = 1 and v_nulls = 1 and v_after - v_before = 1,
    format('compare w2-only + cross-db mismatch: rows=%s matched=%s nulls=%s scans=%s',
           v_rows, v_matched, v_nulls, v_after - v_before);

  -- Large key set (500 distinct queries): both top(n=500) and compare(n=10)
  -- must stay single-scan and resolve exact text for all returned rows.
  insert into pg_temp.pgss_mock (queryid, dbid, query)
  select i, v_datid, format('select %s as bulk_q', i)
  from generate_series(1001, 1500) as i;
  execute format(
    'insert into ash.query_map_%s (query_id) select i '
    'from generate_series(1001, 1500) as i on conflict do nothing',
    v_slot
  );
  execute format(
    'select array_agg(id order by query_id) from ash.query_map_%s '
    'where query_id between 1001 and 1500',
    v_slot
  ) into v_map_ids;
  truncate ash.sample;
  insert into ash.sample (sample_ts, datid, active_count, data, slot)
  values
    (ash.ts_from_timestamptz(v_from), v_datid, 500,
     array[-v_wait, 500] || v_map_ids, v_slot),
    (ash.ts_from_timestamptz(v_w2_from), v_datid, 500,
     array[-v_wait, 500] || v_map_ids, v_slot);

  select coalesce(sum(calls), 0) into v_before
  from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
  select count(*), count(*) filter (where query_text = format('select %s as bulk_q', key))
    into v_rows, v_matched
  from ash.top('query_id', v_from, v_from + interval '1 minute', n => 500);
  select coalesce(sum(calls), 0) into v_after
  from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
  assert v_rows = 500 and v_matched = 500 and v_after - v_before = 1,
    format('bulk top(n=500): rows=%s matched=%s scans=%s', v_rows, v_matched, v_after - v_before);

  select coalesce(sum(calls), 0) into v_before
  from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
  select count(*), count(*) filter (where query_text = format('select %s as bulk_q', key))
    into v_rows, v_matched
  from ash.compare(v_from, v_from + interval '1 minute',
                   v_w2_from, v_w2_from + interval '1 minute',
                   dimension => 'query_id', n => 10);
  select coalesce(sum(calls), 0) into v_after
  from pg_stat_xact_user_functions where funcid = 'pg_temp.pgss_scan()'::regprocedure;
  assert v_rows = 10 and v_matched = 10 and v_after - v_before = 1,
    format('bulk compare(500 keys): rows=%s matched=%s scans=%s', v_rows, v_matched, v_after - v_before);

  raise notice 'PASS: batched pg_stat_statements scan counts and edge cases (#318)';
end;
$$;

-- Case-insensitive / whitespace-tolerant batch template rewrite: uppercase SQL
-- keywords in ash._pgss_query_text_sql() must still work for top(), samples(), and compare().
create or replace function ash._pgss_query_text_sql()
returns text
language sql
immutable
parallel safe
set search_path = pg_catalog, ash
as $$
  select '  SELECT  left(min(query) filter (where queryid = $2), $1)  '
         'FROM  %I.pg_stat_statements  '
         'WHERE (queryid = $2 or ($3 is null and queryid is null)) '
         'AND ($3 is null or dbid = $3) '
         'HAVING $3 is not null or count(distinct dbid) = 1';
$$;

do $$
declare
  v_from timestamptz := date_trunc('minute', now()) - interval '2 minutes';
  v_w2_from timestamptz := date_trunc('minute', now()) - interval '1 minute';
  v_top_matched int;
  v_samples_matched int;
  v_compare_matched int;
begin
  select count(*) filter (where query_text = format('select %s as bulk_q', key))
    into v_top_matched
  from ash.top('query_id', v_from, v_from + interval '1 minute', n => 5);
  assert v_top_matched = 5,
    format('uppercase template rewrite top(): expected 5 matched, got %s', v_top_matched);

  select count(*) filter (where query_text = format('select %s as bulk_q', query_id))
    into v_samples_matched
  from ash.samples(v_from, v_from + interval '1 minute', n => 5);
  assert v_samples_matched = 5,
    format('uppercase template rewrite samples(): expected 5 matched, got %s', v_samples_matched);

  select count(*) filter (where query_text = format('select %s as bulk_q', key))
    into v_compare_matched
  from ash.compare(v_from, v_from + interval '1 minute',
                   v_w2_from, v_w2_from + interval '1 minute',
                   dimension => 'query_id', n => 5);
  assert v_compare_matched = 5,
    format('uppercase template rewrite compare(): expected 5 matched, got %s', v_compare_matched);
  raise notice 'PASS: case-insensitive batch template rewrite (#318)';
end;
$$;

-- Degraded error path: a failing pg_stat_statements read must degrade cleanly
-- to NULL query_text with a single attempt, not one failure per row.
create or replace function pg_temp.pgss_scan()
returns setof pg_temp.pgss_mock
language plpgsql
stable
as $$
begin
  raise insufficient_privilege using message = 'simulated pgss permission denied';
end;
$$;

do $$
declare
  v_slot smallint := ash.current_slot();
  v_wait smallint := ash._register_wait('active', 'CPU*', 'CPU*');
  v_datid oid := (select oid from pg_database where datname = current_database());
  v_from timestamptz := date_trunc('minute', now()) - interval '2 minutes';
  v_map_ids integer[];
  v_before bigint;
  v_after bigint;
  v_rows integer;
  v_text_rows integer;
begin
  truncate ash.sample;
  execute format(
    'select array_agg(id order by query_id) from ash.query_map_%s where query_id between 1 and 5',
    v_slot
  ) into v_map_ids;
  insert into ash.sample (sample_ts, datid, active_count, data, slot)
  select ash.ts_from_timestamptz(v_from) + i - 1, v_datid, 1, array[-v_wait, 1, v_map_ids[i]], v_slot
  from generate_series(1, 5) as i;

  select coalesce(sum(calls), 0) into v_before
  from pg_stat_xact_user_functions where funcid = 'ash._pgss_schema()'::regprocedure;
  select count(*), count(query_text) into v_rows, v_text_rows
  from ash.top('query_id', v_from, v_from + interval '1 minute', n => 5);
  select coalesce(sum(calls), 0) into v_after
  from pg_stat_xact_user_functions where funcid = 'ash._pgss_schema()'::regprocedure;
  assert v_rows = 5 and v_text_rows = 0 and v_after - v_before = 1,
    format('degraded top: rows=%s text_rows=%s schema_calls=%s', v_rows, v_text_rows, v_after - v_before);

  select coalesce(sum(calls), 0) into v_before
  from pg_stat_xact_user_functions where funcid = 'ash._pgss_schema()'::regprocedure;
  select count(*), count(query_text) into v_rows, v_text_rows
  from ash.samples(v_from, v_from + interval '1 minute', n => 5);
  select coalesce(sum(calls), 0) into v_after
  from pg_stat_xact_user_functions where funcid = 'ash._pgss_schema()'::regprocedure;
  assert v_rows = 5 and v_text_rows = 0 and v_after - v_before = 1,
    format('degraded samples: rows=%s text_rows=%s schema_calls=%s', v_rows, v_text_rows, v_after - v_before);

  select coalesce(sum(calls), 0) into v_before
  from pg_stat_xact_user_functions where funcid = 'ash._pgss_schema()'::regprocedure;
  select count(*), count(query_text) into v_rows, v_text_rows
  from ash.compare(v_from, v_from + interval '1 minute',
                   v_from, v_from + interval '1 minute',
                   dimension => 'query_id', n => 5);
  select coalesce(sum(calls), 0) into v_after
  from pg_stat_xact_user_functions where funcid = 'ash._pgss_schema()'::regprocedure;
  assert v_rows = 5 and v_text_rows = 0 and v_after - v_before = 1,
    format('degraded compare: rows=%s text_rows=%s schema_calls=%s', v_rows, v_text_rows, v_after - v_before);

  raise notice 'PASS: degraded pg_stat_statements failure runs once and returns NULL (#318)';
end;
$$;

rollback;
