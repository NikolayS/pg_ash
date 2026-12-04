#!/usr/bin/env python3
"""Real PostgreSQL behavioral & schema-equivalence tests for #323 standalone installer.

Executes `devel/sql/ash-install-standalone.sql` directly through `libpq`'s
`PQexec`, which sends the entire file as one plain-SQL query string to
PostgreSQL without any `psql` meta-command processing (matching database
drivers such as ActiveRecord, psycopg, pgx, and JDBC).
"""

from __future__ import annotations

import ctypes
import ctypes.util
import os
import shutil
import subprocess
import sys
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "devel" / "scripts"))

import ash_sql_chain  # noqa: E402
import build_standalone_installer as bsi  # noqa: E402


PGRES_EMPTY_QUERY = 0
PGRES_COMMAND_OK = 1
PGRES_TUPLES_OK = 2
CONNECTION_OK = 0


def load_libpq() -> ctypes.CDLL:
    """Load libpq so we execute SQL via raw PQexec (identical to database drivers)."""
    candidates: list[str] = []
    lib_names = ("libpq.so.5", "libpq.so", "libpq.5.dylib", "libpq.dylib")

    # 1. Derive from pg_config --libdir when available.
    try:
        libdir = subprocess.check_output(
            ["pg_config", "--libdir"], text=True, stderr=subprocess.DEVNULL
        ).strip()
        if libdir:
            for name in lib_names:
                p = Path(libdir) / name
                if p.exists():
                    candidates.append(str(p))
    except (FileNotFoundError, subprocess.CalledProcessError):
        pass

    # 2. Derive sibling lib/ from resolved psql binary (covers Homebrew keg-only installs).
    psql_bin = shutil.which("psql")
    if psql_bin:
        psql_lib = Path(psql_bin).resolve().parent.parent / "lib"
        for name in lib_names:
            p = psql_lib / name
            if p.exists():
                candidates.append(str(p))

    found = ctypes.util.find_library("pq")
    if found:
        candidates.append(found)

    candidates.extend(
        (
            "libpq.so.5",
            "libpq.so",
            "libpq.5.dylib",
            "libpq.dylib",
            "/opt/homebrew/opt/libpq/lib/libpq.5.dylib",
            "/usr/local/opt/libpq/lib/libpq.5.dylib",
            "/opt/homebrew/lib/libpq.dylib",
            "/usr/local/lib/libpq.dylib",
            "/usr/lib/x86_64-linux-gnu/libpq.so.5",
            "/usr/lib/aarch64-linux-gnu/libpq.so.5",
        )
    )

    last_err: Exception | None = None
    for cand in dict.fromkeys(candidates):
        try:
            lib = ctypes.CDLL(cand)
            lib.PQconnectdb.argtypes = [ctypes.c_char_p]
            lib.PQconnectdb.restype = ctypes.c_void_p
            lib.PQstatus.argtypes = [ctypes.c_void_p]
            lib.PQstatus.restype = ctypes.c_int
            lib.PQerrorMessage.argtypes = [ctypes.c_void_p]
            lib.PQerrorMessage.restype = ctypes.c_char_p
            lib.PQexec.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
            lib.PQexec.restype = ctypes.c_void_p
            lib.PQexecParams.argtypes = [
                ctypes.c_void_p,
                ctypes.c_char_p,
                ctypes.c_int,
                ctypes.c_void_p,
                ctypes.c_void_p,
                ctypes.c_void_p,
                ctypes.c_void_p,
                ctypes.c_int,
            ]
            lib.PQexecParams.restype = ctypes.c_void_p
            lib.PQresultStatus.argtypes = [ctypes.c_void_p]
            lib.PQresultStatus.restype = ctypes.c_int
            lib.PQresultErrorMessage.argtypes = [ctypes.c_void_p]
            lib.PQresultErrorMessage.restype = ctypes.c_char_p
            lib.PQclear.argtypes = [ctypes.c_void_p]
            lib.PQclear.restype = None
            lib.PQfinish.argtypes = [ctypes.c_void_p]
            lib.PQfinish.restype = None
            return lib
        except OSError as exc:
            last_err = exc
    raise RuntimeError(f"could not load libpq for plain-SQL PQexec test: {last_err}")


def pqexec_sequence(dbname: str, statements: list[str]) -> list[tuple[bool, str]]:
    """Run a sequence of plain-SQL PQexec calls on one libpq connection."""
    lib = load_libpq()
    env = psql_env()
    parts = [f"dbname='{dbname}'"]
    for env_key, conn_key in (
        ("PGHOST", "host"),
        ("PGPORT", "port"),
        ("PGUSER", "user"),
        ("PGPASSWORD", "password"),
    ):
        val = env.get(env_key)
        if val:
            escaped = val.replace("\\", "\\\\").replace("'", "\\'")
            parts.append(f"{conn_key}='{escaped}'")
    conninfo = " ".join(parts).encode("utf-8")

    conn = lib.PQconnectdb(conninfo)
    if not conn:
        raise RuntimeError("PQconnectdb returned NULL")
    results: list[tuple[bool, str]] = []
    try:
        if lib.PQstatus(conn) != CONNECTION_OK:
            err = (lib.PQerrorMessage(conn) or b"").decode("utf-8", "replace")
            raise RuntimeError(f"PQconnectdb failed for {dbname}: {err}")
        for sql in statements:
            res = lib.PQexec(conn, sql.encode("utf-8"))
            if not res:
                err = (lib.PQerrorMessage(conn) or b"").decode("utf-8", "replace")
                results.append((False, err))
                continue
            try:
                status = lib.PQresultStatus(res)
                if status in (PGRES_COMMAND_OK, PGRES_TUPLES_OK, PGRES_EMPTY_QUERY):
                    results.append((True, ""))
                else:
                    raw_err = lib.PQresultErrorMessage(res) or lib.PQerrorMessage(conn) or b""
                    results.append((False, f"status={status}: {raw_err.decode('utf-8', 'replace')}"))
            finally:
                lib.PQclear(res)
    finally:
        lib.PQfinish(conn)
    return results


def pqexec_plain_sql(dbname: str, sql: str) -> tuple[bool, str]:
    """Send the entire SQL string via libpq PQexec (zero psql preprocessing)."""
    return pqexec_sequence(dbname, [sql])[0]


CATALOG_SNAPSHOT_SQL = r"""
with objects as (
  -- 1. Tables, partitioned tables, views (with viewdef + partition metadata), sequences
  select 'rel' as kind,
         c.relname as ident,
         c.relkind::text
         || '|' || c.relpersistence::text
         || '|' || coalesce(pg_get_partkeydef(c.oid), '')
         || '|' || coalesce(pg_get_expr(c.relpartbound, c.oid), '')
         || '|' || case when c.relkind = 'v' then pg_get_viewdef(c.oid, true) else '' end
         || '|' || coalesce(obj_description(c.oid, 'pg_class'), '') as spec
  from pg_class c
  join pg_namespace n on n.oid = c.relnamespace
  where n.nspname = 'ash'
    and c.relkind in ('r', 'p', 'v', 'S')

  union all

  -- 2. Columns (name, type, not-null, default, comment)
  select 'col' as kind,
         c.relname || '.' || lpad(a.attnum::text, 3, '0') || '.' || a.attname as ident,
         format_type(a.atttypid, a.atttypmod)
         || '|' || a.attnotnull::text
         || '|' || coalesce(pg_get_expr(d.adbin, d.adrelid), '')
         || '|' || coalesce(col_description(c.oid, a.attnum), '') as spec
  from pg_class c
  join pg_namespace n on n.oid = c.relnamespace
  join pg_attribute a on a.attrelid = c.oid and a.attnum > 0 and not a.attisdropped
  left join pg_attrdef d on d.adrelid = c.oid and d.adnum = a.attnum
  where n.nspname = 'ash'
    and c.relkind in ('r', 'p', 'v')

  union all

  -- 3. Constraints
  select 'con' as kind,
         c.relname || '.' || con.conname as ident,
         con.contype::text || '|' || pg_get_constraintdef(con.oid) as spec
  from pg_constraint con
  join pg_class c on c.oid = con.conrelid
  join pg_namespace n on n.oid = c.relnamespace
  where n.nspname = 'ash'

  union all

  -- 4. Indexes
  select 'idx' as kind,
         i.relname as ident,
         pg_get_indexdef(i.oid) as spec
  from pg_index ix
  join pg_class i on i.oid = ix.indexrelid
  join pg_namespace n on n.oid = i.relnamespace
  where n.nspname = 'ash'

  union all

  -- 5. Triggers (definition + enabled state)
  select 'trg' as kind,
         c.relname || '.' || t.tgname as ident,
         t.tgenabled::text || '|' || pg_get_triggerdef(t.oid) as spec
  from pg_trigger t
  join pg_class c on c.oid = t.tgrelid
  join pg_namespace n on n.oid = c.relnamespace
  where n.nspname = 'ash'
    and not t.tgisinternal

  union all

  -- 6. Functions, procedures, and aggregates (full definition + ACL + comments)
  select 'proc' as kind,
         p.prokind::text || ':' || p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ')' as ident,
         case
           when p.prokind = 'a' then
             (
               select a.aggtransfn::regproc::text
                      || '|' || a.aggtranstype::regtype::text
                      || '|' || coalesce(a.aggfinalfn::regproc::text, '')
                      || '|' || coalesce(a.agginitval, '')
               from pg_aggregate a
               where a.aggfnoid = p.oid
             )
           else pg_get_functiondef(p.oid)
         end
         || '|' || coalesce(p.proacl::text, '<default>')
         || '|' || coalesce(obj_description(p.oid, 'pg_proc'), '') as spec
  from pg_proc p
  join pg_namespace n on n.oid = p.pronamespace
  where n.nspname = 'ash'

  union all

  -- 6b. Relation ACLs and schema ACL/comment (distinguish NULL default from '{}')
  select 'acl' as kind,
         'rel:' || c.relname as ident,
         coalesce(c.relacl::text, '<default>') as spec
  from pg_class c
  join pg_namespace n on n.oid = c.relnamespace
  where n.nspname = 'ash'
    and c.relkind in ('r', 'p', 'v', 'S')

  union all

  select 'acl' as kind,
         'schema:ash' as ident,
         coalesce(n.nspacl::text, '<default>')
         || '|' || coalesce(obj_description(n.oid, 'pg_namespace'), '') as spec
  from pg_namespace n
  where n.nspname = 'ash'

  union all

  -- 7. ash.config row (excluding install/rotate wall-clock timestamps)
  select 'cfg' as kind,
         'singleton' as ident,
         (to_jsonb(cfg) - array['installed_at', 'rotated_at'])::text as spec
  from ash.config cfg
)
select kind || E'\t' || ident || E'\t' || replace(spec, E'\n', '\\n')
from objects
order by kind, ident;
"""


def psql_env() -> dict[str, str]:
    env = dict(os.environ)
    env.setdefault("PGHOST", "localhost")
    env.setdefault("PGUSER", "postgres")
    env.setdefault("PGPASSWORD", "postgres")
    return env


def run_psql(
    dbname: str,
    *,
    sql: str | None = None,
    file_path: Path | None = None,
    as_single_command: bool = False,
    tuples_only: bool = False,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    cmd = ["psql", "-X", "-v", "ON_ERROR_STOP=1", "-d", dbname]
    if tuples_only:
        cmd.extend(["-A", "-t"])
    stdin_text = None
    if file_path is not None:
        cmd.extend(["-f", str(file_path)])
    elif sql is not None and as_single_command:
        cmd.extend(["-c", sql])
    elif sql is not None:
        stdin_text = sql
    result = subprocess.run(
        cmd,
        input=stdin_text,
        text=True,
        capture_output=True,
        env=psql_env(),
        timeout=120,
    )
    if check and result.returncode != 0:
        raise RuntimeError(
            f"psql failed (rc={result.returncode}) on db={dbname}:\n"
            f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"
        )
    return result


def main() -> None:
    # 1. Verify committed standalone installer matches source installer.
    msg = bsi.verify_pair(bsi.DEVEL_SOURCE, bsi.DEVEL_STANDALONE, check_only=True)
    print(f"PASS sync: {msg}")

    standalone_sql = bsi.read_exact_utf8(bsi.DEVEL_STANDALONE)
    expected_version = ash_sql_chain.install_version(bsi.DEVEL_SOURCE)

    suffix = uuid.uuid4().hex[:10]
    db_psql = f"ash_std_psql_{suffix}"
    db_drv = f"ash_std_drv_{suffix}"
    db_fail = f"ash_std_fail_{suffix}"
    dbs = (db_psql, db_drv, db_fail)

    try:
        for db in dbs:
            run_psql("postgres", sql=f'create database "{db}";', as_single_command=True)

        # 2. Fresh install via psql -f (reference)
        run_psql(db_psql, file_path=bsi.DEVEL_SOURCE)

        # 3. Fresh install via raw libpq PQexec (single plain-SQL string, zero psql parser)
        ok, err = pqexec_plain_sql(db_drv, standalone_sql)
        assert ok, f"PQexec fresh install failed: {err}"
        print("PASS fresh install via raw libpq PQexec (zero psql preprocessing)")

        # 3b. Confirm the psql-wrapped source installer fails via raw libpq PQexec
        source_sql = bsi.read_exact_utf8(bsi.DEVEL_SOURCE)
        src_ok, src_err = pqexec_plain_sql(db_fail, source_sql)
        assert not src_ok, (
            "control check failed: psql-wrapped ash-install.sql unexpectedly succeeded in raw PQexec"
        )
        assert "syntax error" in src_err.lower(), (
            f"control check failed for unexpected reason: {src_err}"
        )
        print("PASS control: psql-wrapped ash-install.sql rejected by raw PQexec as expected")

        # 4. Exact schema, view, partition, trigger, ACL & config equivalence
        snap_psql = run_psql(db_psql, sql=CATALOG_SNAPSHOT_SQL, tuples_only=True).stdout
        snap_drv = run_psql(db_drv, sql=CATALOG_SNAPSHOT_SQL, tuples_only=True).stdout
        if snap_psql != snap_drv:
            psql_lines = snap_psql.splitlines()
            drv_lines = snap_drv.splitlines()
            diff_preview = []
            for idx, (a, b) in enumerate(zip(psql_lines, drv_lines), 1):
                if a != b:
                    diff_preview.append(f"line {idx}:\n  psql: {a[:200]}\n  drv : {b[:200]}")
                    if len(diff_preview) >= 5:
                        break
            raise AssertionError(
                f"schema mismatch (psql={len(psql_lines)} rows, drv={len(drv_lines)} rows):\n"
                + "\n".join(diff_preview)
            )
        print(f"PASS schema equivalence ({len(snap_drv.splitlines())} catalog objects identical)")

        # 5. Behavioral smoke + idempotent plain-SQL re-apply preserving data & config
        run_psql(
            db_drv,
            sql=f"""
do $$
declare
  v_ver text;
  v_rows int;
  v_weid smallint;
  v_slot smallint;
  v_ts int4 := ash.ts_from_timestamptz(now());
begin
  select value into v_ver from ash.status() where metric = 'version';
  assert v_ver = '{expected_version}', format('expected version %s, got %s', '{expected_version}', v_ver);
  perform ash.take_sample();
  -- Seed a real wait_event + sample row so re-apply proves data preservation.
  insert into ash.wait_event_map (state, type, event)
  values ('active', 'Lock', 'transactionid')
  on conflict (state, type, event) do nothing;
  select id into v_weid from ash.wait_event_map
  where state = 'active' and type = 'Lock' and event = 'transactionid';
  select current_slot into v_slot from ash.config where singleton;
  insert into ash.sample (sample_ts, datid, active_count, data, slot)
  values (v_ts, (select oid from pg_database where datname = current_database()), 1, array[-v_weid::int4, 1, 0], v_slot);
  select count(*) into v_rows from ash.periods();
  assert v_rows = 6, format('expected 6 periods rows, got %s', v_rows);
  perform ash.top('wait_event', since => now() - interval '5 minutes', until => now());
  perform ash.report(since => now() - interval '5 minutes', until => now());
end $$;
""",
        )
        before_state = run_psql(
            db_drv,
            sql="select installed_at::text || '|' || (select count(*) from ash.sample)::text from ash.config where singleton;",
            tuples_only=True,
        ).stdout.strip()

        # Re-apply standalone installer via raw libpq PQexec
        ok, err = pqexec_plain_sql(db_drv, standalone_sql)
        assert ok, f"PQexec idempotent re-apply failed: {err}"
        after_state = run_psql(
            db_drv,
            sql="select installed_at::text || '|' || (select count(*) from ash.sample)::text from ash.config where singleton;",
            tuples_only=True,
        ).stdout.strip()
        assert after_state == before_state, (
            f"re-apply altered preserved state: before={before_state!r}, after={after_state!r}"
        )
        ver_after = run_psql(
            db_drv,
            sql="select value from ash.status() where metric = 'version';",
            tuples_only=True,
        ).stdout.strip()
        assert ver_after == expected_version, f"re-apply version mismatch: {ver_after!r}"
        print("PASS behavioral smoke + idempotent plain-SQL re-apply preserving data via PQexec")

        # 6. Atomic rollback on mid-install error via raw libpq PQexec
        run_psql(
            db_fail,
            sql="create schema ash; create view ash.config as select true as singleton;",
            as_single_command=True,
        )
        failed_ok, failed_err = pqexec_plain_sql(db_fail, standalone_sql)
        assert not failed_ok, "expected standalone installer to fail on conflicting ash.config view"
        assert "config" in failed_err.lower(), (
            f"rollback test failed for unexpected reason: {failed_err}"
        )
        run_psql(
            db_fail,
            sql="""
do $$
begin
  assert to_regclass('ash.config') is not null, 'pre-existing view must survive rollback';
  assert to_regclass('ash.sample') is null, 'partial ash.sample table must not survive rollback';
  assert not exists (
    select 1 from pg_proc p
    join pg_namespace n on n.oid = p.pronamespace
    where n.nspname = 'ash'
  ), 'partial ash functions must not survive rollback';
end $$;
""",
        )
        print("PASS atomic rollback on plain-SQL PQexec error")

        # 7. Open-transaction guard: reject caller-owned BEGIN without committing outer work
        run_psql(
            db_fail,
            sql="drop schema if exists ash cascade; create table outer_probe (id int);",
            as_single_command=True,
        )
        seq = pqexec_sequence(
            db_fail,
            [
                "begin;",
                "insert into outer_probe values (1);",
                standalone_sql,
                "rollback;",
            ],
        )
        assert seq[0][0] and seq[1][0], f"open-tx setup failed: {seq[:2]}"
        assert not seq[2][0], "standalone installer unexpectedly succeeded inside an open transaction"
        assert "must run outside an open transaction" in seq[2][1], (
            f"unexpected open-tx error: {seq[2][1]}"
        )
        probe_count = run_psql(
            db_fail,
            sql="select count(*) from outer_probe;",
            tuples_only=True,
        ).stdout.strip()
        assert probe_count == "0", (
            f"caller outer transaction was committed unexpectedly (outer_probe rows={probe_count})"
        )
        # 8. Extended Query Protocol (PQexecParams) autocommit must NOT false-positive on preflight guard
        guard_stmt = bsi.STANDALONE_HEADER_SQL.split("begin;\n", 1)[0].strip()
        lib = load_libpq()
        env = psql_env()
        parts = [f"dbname='{db_fail}'"]
        for env_key, conn_key in (("PGHOST", "host"), ("PGPORT", "port"), ("PGUSER", "user"), ("PGPASSWORD", "password")):
            val = env.get(env_key)
            if val:
                escaped = val.replace("\\", "\\\\").replace("'", "\\'")
                parts.append(f"{conn_key}='{escaped}'")
        conn = lib.PQconnectdb(" ".join(parts).encode("utf-8"))
        assert conn and lib.PQstatus(conn) == CONNECTION_OK
        try:
            for _ in range(10):
                res = lib.PQexecParams(conn, guard_stmt.encode("utf-8"), 0, None, None, None, None, 0)
                assert res, "PQexecParams returned NULL"
                try:
                    st = lib.PQresultStatus(res)
                    err = (lib.PQresultErrorMessage(res) or b"").decode("utf-8", "replace")
                    assert st in (PGRES_COMMAND_OK, PGRES_TUPLES_OK), (
                        f"Extended Query Protocol autocommit false positive: status={st} {err}"
                    )
                finally:
                    lib.PQclear(res)
        finally:
            lib.PQfinish(conn)
        print("PASS open-transaction guard (blocks caller write tx; zero false positive in Extended Query Protocol)")
    finally:
        for db in dbs:
            run_psql(
                "postgres",
                sql=f'drop database if exists "{db}" with (force);',
                as_single_command=True,
                check=False,
            )


if __name__ == "__main__":
    main()
