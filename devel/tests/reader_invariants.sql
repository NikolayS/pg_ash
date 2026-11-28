-- Bound conversions and color resolution must not scale with rows or keys.
-- This fixture measures function calls, not elapsed time. Everything rolls back.
\set ON_ERROR_STOP on
begin;
set local track_functions = 'all';
set local jit = off;
set local ash.color = off;
set local search_path = pg_catalog, ash, public;
-- Bounds must also stay constant when the planner chooses sequential scans.
set local enable_indexscan = off;
set local enable_bitmapscan = off;

update ash.config
set sampling_enabled = false, current_slot = 0, num_partitions = 3,
    rotation_period = interval '1 day', rotated_at = date_trunc('minute', now()),
    sample_interval = interval '1 second',
    last_rollup_1m_ts = null, last_rollup_1h_ts = null
where singleton;
truncate ash.sample, ash.query_map_0, ash.query_map_1, ash.query_map_2,
         ash.rollup_1m, ash.rollup_1h;

create function pg_temp.invariant_calls(helper_name text)
returns bigint language sql as $$
  select coalesce(sum(calls), 0)::bigint
  from pg_stat_xact_user_functions
  where schemaname = 'ash' and funcname = helper_name
$$;

do $$
declare
  v_from timestamptz := date_trunc('minute', now()) - interval '10 minutes';
  v_to timestamptz := v_from + interval '1 minute';
  v_start int4 := ash.ts_from_timestamptz(v_from);
  v_datid oid;
  v_wait smallint := ash._register_wait('active', 'IO', 'Invariant');
  v_map int;
  v_size int;
  v_i int;
  v_warm int;
  v_mode text;
  v_case text;
  v_helper text;
  v_before bigint;
  v_calls bigint;
  v_small jsonb;
  v_rows jsonb;
  v_row jsonb;
  v_result text;
  v_guc text;
  v_color boolean;
  v_enabled boolean;
  v_expected text;
  v_failures text[] := array[]::text[];
begin
  select oid into strict v_datid from pg_database where datname = current_database();
  foreach v_mode in array array['force_custom_plan', 'force_generic_plan', 'auto'] loop
    perform set_config('plan_cache_mode', v_mode, true);
    v_small := '{}'::jsonb;
    foreach v_size in array array[0, 12, 48] loop
      truncate ash.sample, ash.query_map_0, ash.rollup_1m;
      for v_i in 1..(v_size / 4) loop
        v_wait := ash._register_wait('active', 'IO', 'Invariant' || v_i);
        insert into ash.query_map_0 (query_id) values (4200 + v_i) returning id into v_map;
        insert into ash.sample (sample_ts, datid, active_count, data, slot)
        select v_start + (v_i - 1) * 4 + i, v_datid, 1, array[-v_wait, 1, v_map], 0
        from generate_series(0, 3) as fixture(i);
      end loop;

      foreach v_case in array array['top', 'compare', 'chart', 'predicate', 'report keys'] loop
        v_helper := case v_case when 'chart' then '_color_on'
          when 'predicate' then 'ts_from_timestamptz' else 'ts_to_timestamptz' end;
        if v_case = 'predicate' then
          -- The selected old rollup forces the omitted-raw probe to scan all rows.
          insert into ash.rollup_1m
            (ts, datid, samples, peak_backends, wait_counts, query_counts)
          values (v_start - 7200, v_datid, 1, 1, array[v_wait, 1], array[4201, 1]);
          if v_size > 0 then
            insert into ash.rollup_1m
              (ts, datid, samples, peak_backends, wait_counts, query_counts)
            values (v_start, v_datid, v_size, 1, array[v_wait, v_size], array[4201, v_size]);
          end if;
        end if;
        -- Warm cached plans through the automatic generic-plan decision point.
        for v_warm in 1..9 loop
          v_before := pg_temp.invariant_calls(v_helper);
          case v_case
            when 'top' then
              select coalesce(jsonb_agg(to_jsonb(t) order by t.key), '[]') into v_rows
              from ash.top('wait_event', v_from, v_to, n => 20) as t;
            when 'compare' then
              select coalesce(jsonb_agg(to_jsonb(t) order by t.key), '[]') into v_rows
              from ash.compare(v_from, v_to, v_from, v_to, 'wait_event', 20) as t;
            when 'chart' then
              select coalesce(jsonb_agg(to_jsonb(t)), '[]') into v_rows
              from ash.chart(v_from, v_to, n => 20, color => false) as t;
            when 'predicate' then
              v_result := ash._pick_source_agg(v_from - interval '2 hours', v_to);
            when 'report keys' then
              v_result := ash._hr_top_queryids('IO', array[v_start], 20, 1)::text;
          end case;
          v_calls := pg_temp.invariant_calls(v_helper) - v_before;
        end loop;
        raise notice '% % rows=% helper=% calls=%', v_case, v_mode, v_size, v_helper, v_calls;
        if v_size = 12 then
          v_small := v_small || jsonb_build_object(v_case, v_calls);
        elsif v_size = 48 and v_calls > (v_small ->> v_case)::bigint then
          v_failures := array_append(v_failures, format(
            '%s %s grows from %s to %s calls', v_case, v_mode, v_small ->> v_case, v_calls));
        end if;
        if v_case = 'chart' and v_calls > 1 then
          v_failures := array_append(v_failures, format('chart resolves color %s times', v_calls));
        end if;
        if v_case in ('top', 'compare') then
          assert jsonb_array_length(v_rows) = v_size / 4;
          for v_row in select value from jsonb_array_elements(v_rows) loop
            if v_case = 'top' then
              assert v_row ->> 'source' = 'raw'
                and (v_row ->> 'period_start')::timestamptz = v_from
                and (v_row ->> 'period_end')::timestamptz = v_to
                and (v_row ->> 'effective_bucket')::interval = interval '1 minute'
                and (v_row ->> 'avg_aas')::numeric = 0.07
                and (v_row ->> 'peak_aas')::numeric = 0.07
                and (v_row ->> 'p99_aas')::numeric = 0.07
                and (v_row ->> 'backend_seconds')::numeric = 4
                and (v_row ->> 'pct')::numeric = round(400.0 / v_size, 2), v_row::text;
            else
              assert v_row ->> 'source_1' = 'raw' and v_row ->> 'source_2' = 'raw'
                and (v_row ->> 'period_start_1')::timestamptz = v_from
                and (v_row ->> 'period_start_2')::timestamptz = v_from
                and (v_row ->> 'period_end_1')::timestamptz = v_to
                and (v_row ->> 'period_end_2')::timestamptz = v_to
                and (v_row ->> 'avg_aas_1')::numeric = 0.07
                and (v_row ->> 'avg_aas_2')::numeric = 0.07
                and (v_row ->> 'avg_delta')::numeric = 0, v_row::text;
            end if;
          end loop;
        elsif v_case = 'predicate' then
          assert v_result = 'rollup_1m';
          truncate ash.rollup_1m;
        elsif v_case = 'report keys' then
          assert cardinality(v_result::text[]) = v_size / 4;
        elsif v_case = 'chart' then
          assert jsonb_array_length(v_rows) = case when v_size = 0 then 0 else 2 end;
        end if;
      end loop;
    end loop;
  end loop;

  -- Keep the existing false/true/NULL contract, including NULL with color off.
  foreach v_guc in array array['off', 'on', 'true', '1', 'invalid', ''] loop
    perform set_config('ash.color', v_guc, true);
    foreach v_color in array array[false, true, null::boolean] loop
      v_enabled := v_color or v_guc in ('on', 'true', '1');
      v_expected := case when not v_enabled then '' else E'\033[38;2;030;100;255m' end;
      assert ash._wait_color('IO:DataFileRead', v_color) = v_expected;
      v_expected := v_expected || '████    ' || case when v_enabled then E'\033[0m' else '' end || '     50%';
      v_before := pg_temp.invariant_calls('_color_on');
      v_result := ash._bar('IO:DataFileRead', 50, 100, 8, v_color);
      v_calls := pg_temp.invariant_calls('_color_on') - v_before;
      assert v_result = v_expected, format('bar color=%s guc=%s result=%s', v_color, v_guc, v_result);
      if v_calls > 1 then
        v_failures := array_append(v_failures, format('bar resolves color %s times', v_calls));
      end if;
      v_before := pg_temp.invariant_calls('_color_on');
      select jsonb_agg(to_jsonb(t)) into v_rows
      from ash.chart(v_from, v_to, n => 20, color => v_color) as t;
      v_calls := pg_temp.invariant_calls('_color_on') - v_before;
      if v_calls > 1 then
        v_failures := array_append(v_failures, format('chart color=%s guc=%s resolves color %s times',
          v_color, v_guc, v_calls));
      end if;
      assert (strpos(v_rows::text, '\u001b') > 0) = (v_enabled is distinct from false),
        format('chart color=%s guc=%s result=%s', v_color, v_guc, v_rows);
    end loop;
  end loop;
  -- Reader scan-amplification guards: chart() decodes _grain_by() once (was 3x),
  -- summary() calls top() 3 times (wait_event, database, query_id — was 4x),
  -- and report() skips empty-minute _hr_top_events() calls.
  v_before := pg_temp.invariant_calls('_grain_by');
  perform * from ash.chart(v_from, v_to, n => 20, color => false);
  v_calls := pg_temp.invariant_calls('_grain_by') - v_before;
  assert v_calls = 1, format('chart expected 1 _grain_by call, got %s', v_calls);

  v_before := pg_temp.invariant_calls('top');
  perform * from ash.summary(v_from, v_to);
  v_calls := pg_temp.invariant_calls('top') - v_before;
  assert v_calls = 3, format('summary expected 3 top calls, got %s', v_calls);

  -- top() must compute coverage buckets directly without _grain_counts() array decodes.
  v_before := pg_temp.invariant_calls('_grain_counts');
  perform * from ash.top('wait_event', v_from, v_to, n => 20);
  v_calls := pg_temp.invariant_calls('_grain_counts') - v_before;
  assert v_calls = 0, format('top() expected 0 _grain_counts calls, got %s', v_calls);

  -- Dimensional compare() must skip ash.aas() and _grain_counts() completely,
  -- and skip _grain_by() when both windows are uncovered or n <= 0.
  v_before := pg_temp.invariant_calls('aas');
  perform * from ash.compare(v_from, v_to, v_from, v_to, dimension => 'wait_event', n => 10);
  v_calls := pg_temp.invariant_calls('aas') - v_before;
  assert v_calls = 0, format('dimensional compare() expected 0 aas calls, got %s', v_calls);

  v_before := pg_temp.invariant_calls('_grain_counts');
  perform * from ash.compare(v_from, v_to, v_from, v_to, dimension => 'wait_event', n => 10);
  v_calls := pg_temp.invariant_calls('_grain_counts') - v_before;
  assert v_calls = 0, format('dimensional compare() expected 0 _grain_counts calls, got %s', v_calls);

  v_before := pg_temp.invariant_calls('_grain_by');
  perform * from ash.compare(v_from - interval '20 days', v_from - interval '19 days',
                             v_from - interval '18 days', v_from - interval '17 days',
                             dimension => 'wait_event', n => 10);
  v_calls := pg_temp.invariant_calls('_grain_by') - v_before;
  assert v_calls = 0, format('uncovered compare() expected 0 _grain_by calls, got %s', v_calls);

  v_before := pg_temp.invariant_calls('_grain_by');
  perform * from ash.compare(v_from, v_to, v_from, v_to, dimension => 'wait_event', n => 0);
  v_calls := pg_temp.invariant_calls('_grain_by') - v_before;
  assert v_calls = 0, format('compare(n=0) expected 0 _grain_by calls, got %s', v_calls);

  -- ash._bar() edge cases: pct > max_pct clamping, pct = 0, NULL max_pct, width bounds.
  assert ash._bar('IO:DataFileRead', 150, 100, 8, false) = '████████    150%',
    format('bar pct > max_pct clamping failed: %s', ash._bar('IO:DataFileRead', 150, 100, 8, false));
  assert ash._bar('IO:DataFileRead', 0, 100, 8, false) = '█             0%',
    format('bar pct = 0 failed: %s', ash._bar('IO:DataFileRead', 0, 100, 8, false));
  assert ash._bar('IO:DataFileRead', 50, 0, 8, false) = '█            50%',
    format('bar max_pct = 0 failed: %s', ash._bar('IO:DataFileRead', 50, 0, 8, false));

  -- ash.rollup_hour() must use UTC hour boundaries even under non-integer-hour server timezones.
  -- Structural check covers all wall-clock minutes (including :00-:14 UTC).
  assert lower(pg_get_functiondef('ash.rollup_hour()'::regprocedure))
           like '%date_trunc(''hour'', now(), ''utc'')%',
    'ash.rollup_hour() must compute UTC hour boundary via date_trunc(..., ''UTC'')';
  for v_guc in select unnest(array['Asia/Kolkata', 'Asia/Kathmandu', 'America/St_Johns']) loop
    perform set_config('TimeZone', v_guc, true);
    truncate ash.rollup_1m, ash.rollup_1h;
    insert into ash.rollup_1m (ts, datid, samples, peak_backends, wait_counts, query_counts)
    values (ash.ts_from_timestamptz(date_trunc('hour', now(), 'UTC') - interval '1 hour'),
            v_datid, 60, 1, array[v_wait, 60], array[4201, 60]),
           (ash.ts_from_timestamptz(date_trunc('hour', now(), 'UTC')),
            v_datid, 60, 1, array[v_wait, 60], array[4201, 60]);
    update ash.config
    set last_rollup_1h_ts = ash.ts_from_timestamptz(date_trunc('hour', now(), 'UTC') - interval '1 hour'),
        last_rollup_1m_ts = ash.ts_from_timestamptz(date_trunc('hour', now(), 'UTC') + interval '1 hour')
    where singleton;
    assert ash.rollup_hour() = 1,
      format('rollup_hour() under %s must seal only the completed UTC hour', v_guc);
    assert (select count(*) = 1
              and min(ts) = ash.ts_from_timestamptz(date_trunc('hour', now(), 'UTC') - interval '1 hour')
            from ash.rollup_1h),
      format('rollup_hour() under %s must not seal the current UTC hour', v_guc);
  end loop;
  perform set_config('TimeZone', 'UTC', true);
  update ash.config set last_rollup_1m_ts = null, last_rollup_1h_ts = null where singleton;

  -- rollup_1h_minutes near INT4_MIN / INT4_MAX must not overflow int4 arithmetic.
  truncate ash.rollup_1h;
  assert (select count(*) from ash._grain_counts(-2147483648, -2147480000, 'rollup_1h_minutes')) = 0,
    '_grain_counts(rollup_1h_minutes) near INT4_MIN must not overflow';
  assert (select count(*) from ash._grain_by(-2147483648, -2147480000, 'rollup_1h_minutes', 'database')) = 0,
    '_grain_by(rollup_1h_minutes) near INT4_MIN must not overflow';
  insert into ash.rollup_1h (ts, datid, samples, peak_backends, wait_counts, query_counts, minute_counts)
  values (2147482800, v_datid, 60, 1, array[v_wait, 60], '{}'::int8[],
          array[60] || array_fill(null::int4, array[59]));
  assert (select count(*) = 1 from ash._grain_counts(2147482800, 2147483647, 'rollup_1h_minutes')),
    '_grain_counts(rollup_1h_minutes) near INT4_MAX must not overflow';
  assert (select count(*) = 1 from ash._grain_by(2147482800, 2147483647, 'rollup_1h_minutes', 'database')),
    '_grain_by(rollup_1h_minutes) near INT4_MAX must not overflow';
  truncate ash.rollup_1h;

  truncate ash.rollup_1m;
  insert into ash.rollup_1m (ts, datid, samples, peak_backends, wait_counts, query_counts)
  values (v_start, v_datid, 48, 1, array[v_wait, 48], array[4201, 48]);
  v_before := pg_temp.invariant_calls('_hr_top_events');
  v_rows := ash.report(v_from, v_to);
  v_calls := pg_temp.invariant_calls('_hr_top_events') - v_before;
  assert v_calls = 3,
    format('single-class report expected 3 _hr_top_events calls (IO worst/p99/p999 only), got %s', v_calls);
  assert v_rows #> '{top_queryids_worst1m,lock}' = '[]'::jsonb
    and v_rows #> '{top_queryids_worst1m,ipc}' = '[]'::jsonb
    and v_rows #> '{top_queryids_worst1m,lwlock}' = '[]'::jsonb
    and v_rows #> '{top_queryids_worst1m,buffer}' = '[]'::jsonb,
    format('zero-activity class keys must remain empty arrays in top_queryids_worst1m: %s', v_rows);

  v_before := pg_temp.invariant_calls('_hr_top_queryids');
  perform ash.report(v_from, v_to);
  v_calls := pg_temp.invariant_calls('_hr_top_queryids') - v_before;
  assert v_calls = 6,
    format('single-class report expected 6 _hr_top_queryids calls (IO + total only), got %s', v_calls);

  v_before := pg_temp.invariant_calls('_raw_ring_readable');
  perform * from ash.status();
  v_calls := pg_temp.invariant_calls('_raw_ring_readable') - v_before;
  assert v_calls = 2,
    format('status() expected 2 _raw_ring_readable calls (1 cached + 1 in _raw_oldest_sample), got %s', v_calls);

  -- Wide empty-window chart() must skip bucket generation and return 0 rows cleanly.
  assert (select count(*) from ash.chart(v_from - interval '20 days', v_from - interval '10 days',
                                         bucket => interval '1 minute')) = 0,
    'wide empty-window chart must return 0 rows';

  -- Readers and rollup_minute must handle out-of-smallint and INT4_MIN wait markers without overflow.
  truncate ash.sample, ash.rollup_1m;
  insert into ash.sample (sample_ts, datid, active_count, data, slot) values
    (v_start, v_datid, 1, array[-99999, 1, v_map], 0),
    (v_start + 1, v_datid, 1, array[-2147483648, 1, v_map], 0);
  assert (select count(*) from ash.samples(v_from, v_to, n => 10)) = 0,
    'samples() must handle out-of-smallint and INT4_MIN wait markers without overflow';
  assert (select count(*) from ash.top('query_id', v_from, v_to, n => 10)) = 0,
    'top(query_id) must handle out-of-smallint and INT4_MIN wait markers without overflow';
  assert ash._hr_top_queryids('IO', array[v_start], 10, 1) = array[]::text[],
    '_hr_top_queryids() must handle out-of-smallint and INT4_MIN wait markers without overflow';
  update ash.config set last_rollup_1m_ts = v_start where singleton;
  assert ash.rollup_minute(1) = 1,
    'rollup_minute() must handle out-of-smallint and INT4_MIN wait markers without overflow';
  assert (select wait_counts from ash.rollup_1m where ts = v_start and datid = v_datid) = array[99999, 1],
    'rollup_minute() must preserve out-of-smallint wait_id and skip unrepresentable INT4_MIN marker';

  -- decode_sample() and _sample_data_is_valid() edge cases: INT4_MAX count overflow,
  -- out-of-smallint wait_id, INT4_MIN marker, multi-D/non-1-based arrays, exact row order.
  assert not ash._sample_data_is_valid(array[-1, 2147483647, 0]),
    'INT4_MAX count must return false, not overflow';
  assert not ash._sample_data_is_valid('{{-1,1,0},{-1,1,0}}'::integer[]),
    '2D array must be rejected';
  assert not ash._sample_data_is_valid('[0:2]={-1,1,0}'::integer[]),
    'non-1-based array must be rejected';
  assert (select count(*) from ash.decode_sample(array[null, 1, 0]::int4[], null::smallint)) = 0,
    'decode_sample must reject NULL wait_id marker at position 1 (#143)';
  assert (select count(*) from ash.decode_sample(array[-1, 2147483647, 0], 0::smallint)) = 0,
    'decode_sample must reject INT4_MAX count without overflow';
  assert (select count(*) from ash.decode_sample('{{-1,1,0},{-1,1,0}}'::integer[], 0::smallint)) = 0,
    'decode_sample must reject 2D arrays';
  assert (select count(*) from ash.decode_sample('[0:2]={-1,1,0}'::integer[], 0::smallint)) = 0,
    'decode_sample must reject non-1-based arrays';
  assert (select count(*) = 1 and count(wait_event) = 0 and count(query_id) = 0
          from ash.decode_sample(array[-99999, 1, 0], 0::smallint)),
    'decode_sample must handle out-of-smallint wait_id without overflow';
  assert (select count(*) = 1 and count(wait_event) = 0 and count(query_id) = 0
          from ash.decode_sample(array[-2147483648, 1, 0], 0::smallint)),
    'decode_sample must handle INT4_MIN wait_id without overflow';
  assert (
    select array_agg(coalesce(wait_event, '<null>') || ':' || coalesce(query_id::text, '<null>'))
    from ash.decode_sample(array[-v_wait, 2, v_map, 0], 0::smallint)
  ) = array['IO:Invariant12:4212', 'IO:Invariant12:<null>'],
    'decode_sample(data, slot) must preserve exact element order and NULL query_id';
  assert (
    select array_agg(coalesce(wait_event, '<null>') || ':' || coalesce(query_id::text, '<null>'))
    from ash.decode_sample(array[-v_wait, 2, v_map, 0])
  ) = array['IO:Invariant12:4212', 'IO:Invariant12:<null>'],
    'decode_sample(data, NULL) must preserve exact element order and NULL query_id';

  assert cardinality(v_failures) = 0, array_to_string(v_failures, E'\n');
  raise notice 'reader invariant work budgets PASSED';
end;
$$;
rollback;
