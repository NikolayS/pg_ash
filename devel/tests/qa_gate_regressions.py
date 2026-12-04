#!/usr/bin/env python3
"""Regression tests for QA Gate #326 fixes against live PostgreSQL.

Verifies:
1. Non-superuser pg_read_all_stats-only owner can run ash.start() without
   crashing on cron.database_name (insufficient_privilege).
2. ash.rollup_minute() coalesces multi-minute gaps into one WARNING instead
   of flooding per minute, while keeping single-minute gap warning text.
3. Stock installer re-apply does not emit a spurious narrowing WARNING for
   un-narrowed pg_monitor, while narrowed reader roles still warn and restore.
4. Every public ash.* function (proname not like '\\_%') has a non-empty
   obj_description().
5. ash.start() cron.log_run hint reports ~95 MiB/day of WAL at 1s.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def installer_path() -> Path:
    out = subprocess.check_output(
        [sys.executable, str(ROOT / "devel" / "scripts" / "ash_sql_chain.py"), "fresh-install-path"],
        cwd=ROOT,
        text=True,
    ).strip()
    return ROOT / out


def psql_env() -> dict[str, str]:
    env = os.environ.copy()
    env.setdefault("PGDATABASE", "postgres")
    return env


def run_psql(
    sql: str | None = None,
    *,
    file: Path | None = None,
    dbname: str | None = None,
    user: str | None = None,
    expect_ok: bool = True,
) -> subprocess.CompletedProcess[str]:
    cmd = ["psql", "-X", "-v", "ON_ERROR_STOP=1", "-At"]
    if dbname is not None:
        cmd.extend(["-d", dbname])
    if user is not None:
        cmd.extend(["-U", user])
    if file is not None:
        cmd.extend(["-f", str(file)])
    elif sql is not None:
        cmd.extend(["-c", sql])
    else:
        raise ValueError("either sql or file is required")
    proc = subprocess.run(
        cmd,
        env=psql_env(),
        text=True,
        capture_output=True,
        check=False,
    )
    if expect_ok and proc.returncode != 0:
        raise AssertionError(
            f"psql failed (rc={proc.returncode})\n"
            f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )
    return proc


def main() -> None:
    db = f"ash_qa_reg_{os.getpid()}"
    owner_role = f"ash_qa_owner_{os.getpid()}"
    reader_role = f"ash_qa_reader_{os.getpid()}"

    installer = installer_path()
    run_psql(f"drop database if exists {db};")
    run_psql(f"drop role if exists {owner_role};")
    run_psql(f"drop role if exists {reader_role};")
    pw = os.environ.get("PGPASSWORD")
    pw_clause = f" password '{pw.replace(chr(39), chr(39) * 2)}'" if pw else ""
    run_psql(
        f"create role {owner_role} login nosuperuser nocreatedb nocreaterole{pw_clause}; "
        f"grant pg_read_all_stats to {owner_role}; "
        f"create role {reader_role} login nosuperuser nocreatedb nocreaterole{pw_clause};"
    )
    run_psql(f"create database {db} owner {owner_role};")
    try:
        # 1. Install and call ash.start() as non-superuser pg_read_all_stats-only owner.
        run_psql(file=installer, dbname=db, user=owner_role)
        start_proc = run_psql("select * from ash.start('1 second');", dbname=db, user=owner_role)
        assert "permission denied" not in start_proc.stderr.lower(), start_proc.stderr
        print("PASS 1: pg_read_all_stats-only owner ash.start() succeeds")

        # 2. Public function obj_description completeness & cron.log_run hint text.
        undoc = run_psql(
            "select coalesce(string_agg(proname || '(' || pg_get_function_identity_arguments(oid) || ')', ', '), '') "
            "from pg_proc "
            "where pronamespace = 'ash'::regnamespace "
            "  and proname not like '\\_%' "
            "  and nullif(trim(coalesce(obj_description(oid, 'pg_proc'), '')), '') is null;",
            dbname=db,
            user=owner_role,
        ).stdout.strip()
        assert undoc == "", f"Public ash.* functions missing obj_description: {undoc}"
        start_def = run_psql(
            "select pg_get_functiondef('ash.start(interval)'::regprocedure);",
            dbname=db,
            user=owner_role,
        ).stdout
        assert "~95 MiB/day of WAL at 1s" in start_def, "Missing updated cron.log_run WAL hint"
        assert "~12 MiB/day" not in start_def, "Stale ~12 MiB/day hint still present"
        print("PASS 2: all public ash.* functions documented and cron.log_run hint updated")

        # 3. Stock re-apply emits NO narrowing warning; narrowed reader DOES warn & restore.
        reapply_clean = run_psql(file=installer, dbname=db, user=owner_role)
        assert "restoring the full reader bundle" not in reapply_clean.stderr, (
            f"Unexpected narrowing warning on stock re-apply:\n{reapply_clean.stderr}"
        )
        run_psql(
            f"select ash.grant_reader('{reader_role}'); "
            f"revoke select on ash.sample from {reader_role};",
            dbname=db,
            user=owner_role,
        )
        reapply_narrow = run_psql(file=installer, dbname=db, user=owner_role)
        assert (
            "restoring the full reader bundle for role(s)" in reapply_narrow.stderr
            and reader_role in reapply_narrow.stderr
        ), f"Expected narrowing warning for {reader_role}:\n{reapply_narrow.stderr}"
        has_sel = run_psql(
            f"select has_table_privilege('{reader_role}', 'ash.sample', 'SELECT');",
            dbname=db,
            user=owner_role,
        ).stdout.strip()
        assert has_sel == "t", "Narrowed reader SELECT was not restored"
        print("PASS 3: re-apply warning suppressed on stock pg_monitor, active on narrowed reader")

        # 4. rollup_minute() gap warning coalescing (single vs multi-minute gap).
        # Seed a single-minute gap first (minute 0 and minute 2 -> minute 1 is gap).
        single_gap = run_psql(
            """
            select ash.stop();
            truncate ash.sample, ash.rollup_1m, ash.rollup_1h;
            update ash.config set last_rollup_1m_ts = null, last_rollup_1h_ts = null;
            do $$
            declare
              v_wid smallint;
              v_base int4;
            begin
              v_wid := ash._register_wait('active', 'CPU', 'CPU*');
              v_base := (ash.ts_from_timestamptz(date_trunc('minute', now(), 'UTC')) / 60) * 60 - 1800;
              insert into ash.sample (sample_ts, datid, active_count, data, slot)
              values
                (v_base, 1, 1, array[(-v_wid)::int4, 1, 0], ash.current_slot()),
                (v_base + 120, 1, 1, array[(-v_wid)::int4, 1, 0], ash.current_slot());
            end $$;
            select ash.rollup_minute(5);
            """,
            dbname=db,
            user=owner_role,
        )
        single_warns = [
            line for line in single_gap.stderr.splitlines() if "ash.rollup_minute:" in line
        ]
        assert len(single_warns) == 1 and "gap at minute" in single_warns[0], (
            f"Expected 1 single-minute gap warning, got: {single_warns}"
        )

        # Seed a 10-minute gap (minute 0 and minute 10 -> 9 gap minutes).
        multi_gap = run_psql(
            """
            truncate ash.sample, ash.rollup_1m, ash.rollup_1h;
            update ash.config set last_rollup_1m_ts = null, last_rollup_1h_ts = null;
            do $$
            declare
              v_wid smallint;
              v_base int4;
            begin
              v_wid := ash._register_wait('active', 'CPU', 'CPU*');
              v_base := (ash.ts_from_timestamptz(date_trunc('minute', now(), 'UTC')) / 60) * 60 - 1800;
              insert into ash.sample (sample_ts, datid, active_count, data, slot)
              values
                (v_base, 1, 1, array[(-v_wid)::int4, 1, 0], ash.current_slot()),
                (v_base + 600, 1, 1, array[(-v_wid)::int4, 1, 0], ash.current_slot());
            end $$;
            select ash.rollup_minute(20);
            """,
            dbname=db,
            user=owner_role,
        )
        multi_warns = [
            line for line in multi_gap.stderr.splitlines() if "ash.rollup_minute:" in line
        ]
        assert len(multi_warns) == 1 and "9 gap minutes between" in multi_warns[0], (
            f"Expected 1 coalesced 9-minute gap warning, got: {multi_warns}"
        )
        print("PASS 4: rollup_minute() gap warnings coalesced cleanly (1 warning for 9-minute gap)")

        run_psql("select ash.uninstall('yes');", dbname=db, user=owner_role)
        print("ALL QA GATE REGRESSION TESTS PASSED")
    finally:
        run_psql(
            f"select pg_terminate_backend(pid) from pg_stat_activity "
            f"where datname = '{db}' and pid <> pg_backend_pid();",
            expect_ok=False,
        )
        run_psql(f"drop database if exists {db};", expect_ok=False)
        run_psql(f"drop role if exists {reader_role};", expect_ok=False)
        run_psql(f"drop role if exists {owner_role};", expect_ok=False)


if __name__ == "__main__":
    main()
