#!/usr/bin/env python3
"""Regression tests for QA Gate #326 fixes against live PostgreSQL.

Verifies:
1. Non-superuser pg_read_all_stats-only owner can run ash.start() without
   crashing on cron.database_name (insufficient_privilege), and emits the
   restricted-setting hint whenever pg_cron is in shared_preload_libraries.
2. ash.rollup_minute() coalesces multi-minute gaps into one WARNING instead
   of flooding per minute, while keeping single-minute gap warning text.
3. Stock installer re-apply does not emit a spurious narrowing WARNING for
   un-narrowed pg_monitor, while table-SELECT or schema-USAGE narrowed reader
   roles still warn and restore.
4. Every public ash.* function (proname not like '\\_%') has a non-empty
   obj_description().
5. ash.start() cron.log_run hint reports ~95 MiB/day of WAL at 1s.
"""

from __future__ import annotations

import os
import secrets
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


def psql_env(password: str | None = None) -> dict[str, str]:
    env = os.environ.copy()
    env.setdefault("PGDATABASE", "postgres")
    if password is not None:
        env["PGPASSWORD"] = password
    return env


def run_psql(
    sql: str | None = None,
    *,
    file: Path | None = None,
    dbname: str | None = None,
    user: str | None = None,
    password: str | None = None,
    expect_ok: bool = True,
) -> subprocess.CompletedProcess[str]:
    cmd = ["psql", "-X", "-v", "ON_ERROR_STOP=1", "-At"]
    if dbname is not None:
        cmd.extend(["-d", dbname])
    if user is not None:
        cmd.extend(["-U", user])
    stdin_text: str | None = None
    if file is not None:
        cmd.extend(["-f", str(file)])
    elif sql is not None:
        stdin_text = sql
    else:
        raise ValueError("either sql or file is required")
    proc = subprocess.run(
        cmd,
        input=stdin_text,
        env=psql_env(password=password),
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
    suffix = secrets.token_hex(6)
    db = f"ash_qa_reg_{suffix}"
    owner_role = f"ash_qa_owner_{suffix}"
    reader_role = f"ash_qa_reader_{suffix}"
    test_pw = secrets.token_hex(16)
    installer = installer_path()

    spl = run_psql("show shared_preload_libraries;").stdout.strip()
    pg_cron_preloaded = "pg_cron" in {p.strip() for p in spl.split(",") if p.strip()}

    run_psql(
        f"create role {owner_role} login nosuperuser nocreatedb nocreaterole password '{test_pw}';\n"
        f"grant pg_read_all_stats to {owner_role};\n"
        f"create role {reader_role} login nosuperuser nocreatedb nocreaterole password '{test_pw}';\n"
    )
    run_psql(f"create database {db} owner {owner_role};\n")
    try:
        # 1. Install and call ash.start() as non-superuser pg_read_all_stats-only owner.
        run_psql(file=installer, dbname=db, user=owner_role, password=test_pw)
        start_proc = run_psql(
            "select * from ash.start('1 second');\n",
            dbname=db,
            user=owner_role,
            password=test_pw,
        )
        if pg_cron_preloaded:
            assert "cannot inspect cron.database_name without pg_read_all_settings" in start_proc.stderr, (
                f"Expected restricted cron.database_name hint when pg_cron is preloaded:\n{start_proc.stderr}"
            )
            print("PASS 1: pg_read_all_stats-only owner ash.start() handles preloaded pg_cron cleanly")
        else:
            print("PASS 1: pg_read_all_stats-only owner ash.start() succeeds (pg_cron not preloaded)")

        # 2. Public function obj_description completeness & cron.log_run hint text.
        undoc = run_psql(
            "select coalesce(string_agg(proname || '(' || pg_get_function_identity_arguments(oid) || ')', ', '), '') "
            "from pg_proc "
            "where pronamespace = 'ash'::regnamespace "
            "  and proname not like '\\_%' "
            "  and nullif(trim(coalesce(obj_description(oid, 'pg_proc'), '')), '') is null;\n",
            dbname=db,
            user=owner_role,
            password=test_pw,
        ).stdout.strip()
        assert undoc == "", f"Public ash.* functions missing obj_description: {undoc}"
        start_def = run_psql(
            "select pg_get_functiondef('ash.start(interval)'::regprocedure);\n",
            dbname=db,
            user=owner_role,
            password=test_pw,
        ).stdout
        assert "~95 MiB/day of WAL at 1s" in start_def, "Missing updated cron.log_run WAL hint"
        assert "~12 MiB/day" not in start_def, "Stale ~12 MiB/day hint still present"
        print("PASS 2: all public ash.* functions documented and cron.log_run hint updated")

        # 3. Stock re-apply emits NO narrowing warning; table-SELECT or schema-USAGE narrowed reader DOES warn & restore.
        reapply_clean = run_psql(file=installer, dbname=db, user=owner_role, password=test_pw)
        assert "restoring the full reader bundle" not in reapply_clean.stderr, (
            f"Unexpected narrowing warning on stock re-apply:\n{reapply_clean.stderr}"
        )

        # 3a. Narrowed table SELECT
        run_psql(
            f"select ash.grant_reader('{reader_role}');\n"
            f"revoke select on ash.sample from {reader_role};\n",
            dbname=db,
            user=owner_role,
            password=test_pw,
        )
        reapply_narrow = run_psql(file=installer, dbname=db, user=owner_role, password=test_pw)
        assert (
            "restoring the full reader bundle for role(s)" in reapply_narrow.stderr
            and reader_role in reapply_narrow.stderr
            and "pg_monitor" not in "\n".join(
                l for l in reapply_narrow.stderr.splitlines() if "restoring the full reader bundle" in l
            )
        ), f"Expected narrowing warning for {reader_role} only:\n{reapply_narrow.stderr}"
        has_sel = run_psql(
            f"select has_table_privilege('{reader_role}', 'ash.sample', 'SELECT');\n",
            dbname=db,
            user=owner_role,
            password=test_pw,
        ).stdout.strip()
        assert has_sel == "t", "Narrowed reader SELECT was not restored"

        # 3b. Narrowed schema USAGE
        run_psql(
            f"revoke usage on schema ash from {reader_role};\n",
            dbname=db,
            user=owner_role,
            password=test_pw,
        )
        reapply_usage = run_psql(file=installer, dbname=db, user=owner_role, password=test_pw)
        assert (
            "restoring the full reader bundle for role(s)" in reapply_usage.stderr
            and reader_role in reapply_usage.stderr
        ), f"Expected narrowing warning on revoked schema USAGE for {reader_role}:\n{reapply_usage.stderr}"
        has_usage = run_psql(
            f"select has_schema_privilege('{reader_role}', 'ash', 'USAGE');\n",
            dbname=db,
            user=owner_role,
            password=test_pw,
        ).stdout.strip()
        assert has_usage == "t", "Narrowed reader schema USAGE was not restored"
        print("PASS 3: re-apply warning suppressed on stock pg_monitor, active on narrowed SELECT and USAGE")

        # 4. rollup_minute() gap warning coalescing (single vs multi-minute gap).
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
            password=test_pw,
        )
        single_warns = [
            line for line in single_gap.stderr.splitlines() if "ash.rollup_minute:" in line
        ]
        assert len(single_warns) == 1 and "gap at minute" in single_warns[0], (
            f"Expected 1 single-minute gap warning, got: {single_warns}"
        )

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
            password=test_pw,
        )
        multi_warns = [
            line for line in multi_gap.stderr.splitlines() if "ash.rollup_minute:" in line
        ]
        assert len(multi_warns) == 1 and "9 gap minutes between" in multi_warns[0], (
            f"Expected 1 coalesced 9-minute gap warning, got: {multi_warns}"
        )
        print("PASS 4: rollup_minute() gap warnings coalesced cleanly (1 warning for 9-minute gap)")

        run_psql("select ash.uninstall('yes');\n", dbname=db, user=owner_role, password=test_pw)
        print("ALL QA GATE REGRESSION TESTS PASSED")
    finally:
        run_psql(
            f"select pg_terminate_backend(pid) from pg_stat_activity "
            f"where datname = '{db}' and pid <> pg_backend_pid();\n",
            expect_ok=False,
        )
        run_psql(f"drop database if exists {db};\n", expect_ok=False)
        run_psql(f"drop role if exists {reader_role};\n", expect_ok=False)
        run_psql(f"drop role if exists {owner_role};\n", expect_ok=False)


if __name__ == "__main__":
    main()
