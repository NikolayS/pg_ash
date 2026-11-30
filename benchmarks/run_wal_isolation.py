#!/usr/bin/env python3
"""Steady-state WAL isolation and pg_stat_statements attribution harness for pg_ash (#226).

Starts a disposable PostgreSQL cluster with autovacuum=off and holds N active
read-only sessions (pg_sleep across 20 distinct query shapes). After a warm-up
period (so initial query_map inserts and post-init FPIs settle), measures a
steady-state window capturing exact cluster WAL (pg_wal_lsn_diff), pg_stat_wal,
and per-statement pg_stat_statements wal_bytes and execution time.
"""

from __future__ import annotations

import argparse
import json
import os
import pwd
import shutil
import subprocess
import time
from pathlib import Path
from typing import Any


def run_cmd(
    cmd: list[str],
    *,
    as_postgres: bool = False,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    if as_postgres:
        if shutil.which("runuser"):
            cmd = ["runuser", "-u", "postgres", "--", *cmd]
        else:
            cmd = ["sudo", "-u", "postgres", "--", *cmd]
    return subprocess.run(
        cmd,
        check=check,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def chown_postgres(path: Path, *, recursive: bool = False) -> None:
    pw = pwd.getpwnam("postgres")
    os.chown(path, pw.pw_uid, pw.pw_gid)
    if recursive:
        for root, dirs, files in os.walk(path):
            for name in dirs:
                os.chown(os.path.join(root, name), pw.pw_uid, pw.pw_gid)
            for name in files:
                os.chown(os.path.join(root, name), pw.pw_uid, pw.pw_gid)


def psql(port: int, db: str, sql: str) -> str:
    return run_cmd(
        [
            "psql",
            "--no-psqlrc",
            "-h",
            "127.0.0.1",
            "-p",
            str(port),
            "-U",
            "postgres",
            "-d",
            db,
            "-v",
            "ON_ERROR_STOP=1",
            "-tAc",
            sql,
        ]
    ).stdout.strip()


def psql_file(port: int, db: str, path: Path) -> None:
    run_cmd(
        [
            "psql",
            "--no-psqlrc",
            "-h",
            "127.0.0.1",
            "-p",
            str(port),
            "-U",
            "postgres",
            "-d",
            db,
            "-v",
            "ON_ERROR_STOP=1",
            "-f",
            str(path),
        ]
    )


def terminate_sleep_backends(port: int) -> None:
    """Terminate all benchmark pg_sleep backends server-side and wait until gone."""
    psql(
        port,
        "walbench",
        """
        select coalesce(count(pg_terminate_backend(pid)), 0)
        from pg_stat_activity
        where pid <> pg_backend_pid()
          and application_name = 'pg_ash_wal_bench';
        """,
    )
    for _ in range(40):
        remaining = int(
            psql(
                port,
                "walbench",
                "select count(*) from pg_stat_activity where application_name = 'pg_ash_wal_bench';",
            )
        )
        if remaining == 0:
            return
        time.sleep(0.25)
    raise RuntimeError(f"leaked {remaining} pg_ash_wal_bench backends after termination")


def configure_and_start(
    pg_bin: Path,
    work_dir: Path,
    port: int,
    cron_log_run: str,
    max_connections: int,
) -> Path:
    if cron_log_run not in ("on", "off"):
        raise ValueError(f"cron_log_run must be 'on' or 'off', got {cron_log_run!r}")
    pgdata = work_dir / "pgdata"
    if pgdata.exists():
        run_cmd(
            [str(pg_bin / "pg_ctl"), "-D", str(pgdata), "-m", "immediate", "stop"],
            as_postgres=True,
            check=False,
        )
        shutil.rmtree(pgdata)
    work_dir.mkdir(parents=True, exist_ok=True)
    chown_postgres(work_dir)
    pgdata.mkdir(mode=0o700, exist_ok=True)
    chown_postgres(pgdata)
    run_cmd(
        [
            str(pg_bin / "initdb"),
            "-D",
            str(pgdata),
            "--auth=trust",
            "--encoding=UTF8",
            "--no-locale",
        ],
        as_postgres=True,
    )
    conf = f"""
listen_addresses = '127.0.0.1'
port = {port}
max_connections = {max_connections}
shared_buffers = '2GB'
max_wal_size = '4GB'
checkpoint_timeout = '30min'
autovacuum = off
shared_preload_libraries = 'pg_cron,pg_stat_statements'
cron.database_name = 'walbench'
cron.use_background_workers = on
cron.log_run = {cron_log_run}
log_min_messages = warning
"""
    auto_conf = pgdata / "postgresql.auto.conf"
    auto_conf.write_text(conf.lstrip())
    chown_postgres(auto_conf)
    logfile = work_dir / "wal_postgres.log"
    run_cmd(
        [
            str(pg_bin / "pg_ctl"),
            "-D",
            str(pgdata),
            "-l",
            str(logfile),
            "-w",
            "-t",
            "60",
            "start",
        ],
        as_postgres=True,
    )
    psql(port, "postgres", "create database walbench;")
    psql(port, "walbench", "create extension pg_cron; create extension pg_stat_statements;")
    return pgdata


def measure_steady_cell(
    port: int,
    installer: Path,
    *,
    clients: int,
    cadence: str,
    unlogged: bool,
    cron_log_run: str,
    warmup: int,
    duration: int,
) -> dict[str, Any]:
    terminate_sleep_backends(port)
    psql(
        port,
        "walbench",
        "do $$ begin if exists (select from pg_namespace where nspname='ash') then perform ash.uninstall('yes'); end if; end $$;",
    )
    psql_file(port, "walbench", installer)
    if unlogged:
        psql(port, "walbench", "select ash.set_sample_persistence('unlogged');")
    if cadence == "1s":
        psql(port, "walbench", "select * from ash.start('1 second');")
    elif cadence == "15s":
        psql(port, "walbench", "select * from ash.start('15 seconds');")
    elif cadence != "off":
        raise ValueError(f"unsupported cadence: {cadence}")

    procs: list[subprocess.Popen[str]] = []
    client_env = {**os.environ, "PGAPPNAME": "pg_ash_wal_bench"}
    try:
        for i in range(clients):
            bucket = i % 20
            cols = ", ".join(f"1 as c{k}" for k in range(bucket + 1))
            sql = f"select pg_sleep({warmup + duration + 30}), {cols};"
            procs.append(
                subprocess.Popen(
                    [
                        "psql",
                        "--no-psqlrc",
                        "-h",
                        "127.0.0.1",
                        "-p",
                        str(port),
                        "-U",
                        "postgres",
                        "-d",
                        "walbench",
                        "-c",
                        sql,
                    ],
                    env=client_env,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    text=True,
                )
            )
        connected = 0
        for _ in range(60):
            connected = int(
                psql(
                    port,
                    "walbench",
                    """
                    select count(*) from pg_stat_activity
                    where application_name = 'pg_ash_wal_bench'
                      and state = 'active'
                      and query like 'select pg_sleep%';
                    """,
                )
            )
            if connected == clients:
                break
            time.sleep(0.25)
        if connected != clients:
            raise RuntimeError(f"expected {clients} active pg_sleep backends, observed {connected}")

        time.sleep(warmup)
        psql(port, "walbench", "select pg_stat_statements_reset();")
        psql(port, "walbench", "select pg_stat_reset_shared('wal');")
        pre = json.loads(
            psql(
                port,
                "walbench",
                """
                select json_build_object(
                  'lsn', pg_current_wal_lsn()::text,
                  'max_ts', coalesce((select max(sample_ts) from ash.sample), -1),
                  'cron_rows', (select count(*) from cron.job_run_details),
                  'skipped', (select skipped_samples from ash.config where singleton),
                  'missed', (select missed_samples from ash.config where singleton),
                  'insert_errors', (select insert_errors from ash.config where singleton)
                )::text;
                """,
            )
        )
        t0 = time.monotonic()
        time.sleep(duration)
        elapsed = time.monotonic() - t0

        post = json.loads(
            psql(
                port,
                "walbench",
                f"""
                select json_build_object(
                  'wal_diff_bytes', pg_wal_lsn_diff(pg_current_wal_lsn(), '{pre['lsn']}'::pg_lsn),
                  'wal_bytes', (select wal_bytes from pg_stat_wal),
                  'wal_records', (select wal_records from pg_stat_wal),
                  'wal_fpi', (select wal_fpi from pg_stat_wal),
                  'ticks', (select count(distinct sample_ts) from ash.sample where sample_ts > {pre['max_ts']}),
                  'avg_row', coalesce((select round(avg(pg_column_size(s))::numeric, 1) from ash.sample s where s.sample_ts > {pre['max_ts']}), 0),
                  'avg_active', coalesce((select round(avg(active_count)::numeric, 2) from ash.sample where sample_ts > {pre['max_ts']}), 0),
                  'min_active', coalesce((select min(active_count) from ash.sample where sample_ts > {pre['max_ts']}), 0),
                  'max_active', coalesce((select max(active_count) from ash.sample where sample_ts > {pre['max_ts']}), 0),
                  'cron_rows', (select count(*) from cron.job_run_details),
                  'skipped', (select skipped_samples from ash.config where singleton),
                  'missed', (select missed_samples from ash.config where singleton),
                  'insert_errors', (select insert_errors from ash.config where singleton)
                )::text;
                """,
            )
        )
        pgss_rows = json.loads(
            psql(
                port,
                "walbench",
                """
                select coalesce(json_agg(json_build_object(
                  'calls', calls,
                  'mean_ms', round(mean_exec_time::numeric, 3),
                  'max_ms', round(max_exec_time::numeric, 3),
                  'total_ms', round(total_exec_time::numeric, 3),
                  'wal_bytes', wal_bytes,
                  'wal_records', wal_records,
                  'wal_fpi', wal_fpi,
                  'query', left(query, 100)
                ) order by wal_bytes desc), '[]'::json)::text
                from pg_stat_statements
                where wal_bytes > 0 or query ilike '%ash.%';
                """,
            )
        )
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
        terminate_sleep_backends(port)
        if cadence != "off":
            psql(port, "walbench", "select * from ash.stop();")

    ticks = int(post["ticks"])
    avg_act = float(post["avg_active"])
    skipped_delta = int(post["skipped"]) - int(pre["skipped"])
    missed_delta = int(post["missed"]) - int(pre["missed"])
    insert_err_delta = int(post["insert_errors"]) - int(pre["insert_errors"])

    # Strict validity assertions (issue #226 test plan):
    if insert_err_delta != 0:
        raise RuntimeError(f"c={clients} {cadence}: insert_errors_delta={insert_err_delta}")
    if cadence == "off":
        if ticks != 0:
            raise RuntimeError(f"c={clients} off: unexpected sample ticks={ticks}")
    else:
        expected_min = max(1, (duration // 1) - 3) if cadence == "1s" else max(1, (duration // 15) - 1)
        if ticks + skipped_delta + missed_delta < expected_min:
            raise RuntimeError(
                f"c={clients} {cadence}: too few accounted ticks "
                f"(ticks={ticks}, skipped={skipped_delta}, missed={missed_delta}, expected>={expected_min})"
            )
        if not (clients <= avg_act <= clients + 2):
            raise RuntimeError(
                f"c={clients} {cadence}: observed avg_active={avg_act} outside [{clients}, {clients + 2}] "
                "(backend leak or missed client)"
            )

    wal_diff = int(post["wal_diff_bytes"])
    bps = round(wal_diff / max(0.001, elapsed), 1)
    mb_day = round(bps * 86400 / (1024 * 1024), 2)
    return {
        "clients": clients,
        "cadence": cadence,
        "persistence": "unlogged" if unlogged else "logged",
        "cron_log_run": cron_log_run,
        "duration_s": round(elapsed, 2),
        "valid": True,
        "ticks": ticks,
        "avg_active": avg_act,
        "min_active": int(post["min_active"]),
        "max_active": int(post["max_active"]),
        "avg_row_bytes": float(post["avg_row"]),
        "skipped_delta": skipped_delta,
        "missed_delta": missed_delta,
        "insert_errors_delta": insert_err_delta,
        "cron_run_rows_delta": int(post["cron_rows"]) - int(pre["cron_rows"]),
        "wal_diff_bytes": wal_diff,
        "wal_bytes_per_sec": bps,
        "wal_mb_per_day": mb_day,
        "wal_stats": {
            "wal_bytes": int(post["wal_bytes"]),
            "wal_records": int(post["wal_records"]),
            "wal_fpi": int(post["wal_fpi"]),
        },
        "pgss_top": pgss_rows[:8],
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--pg-bin", type=Path, default=Path("/usr/lib/postgresql/18/bin"))
    ap.add_argument("--work-dir", type=Path, default=Path("/var/lib/pgash-wal"))
    ap.add_argument("--port", type=int, default=55433)
    ap.add_argument("--installer", type=Path, required=True)
    ap.add_argument("--output", type=Path, required=True)
    ap.add_argument("--warmup", type=int, default=10)
    ap.add_argument("--duration", type=int, default=60)
    args = ap.parse_args()
    os.environ["PATH"] = f"{args.pg_bin}:{os.environ.get('PATH', '')}"

    results: list[dict[str, Any]] = []
    pgdata = configure_and_start(args.pg_bin, args.work_dir, args.port, cron_log_run="off", max_connections=250)
    try:
        for clients, cadence, unlogged in [
            (10, "off", False),
            (10, "1s", False),
            (50, "1s", False),
            (100, "1s", False),
            (100, "15s", False),
            (100, "1s", True),
        ]:
            r = measure_steady_cell(
                args.port,
                args.installer,
                clients=clients,
                cadence=cadence,
                unlogged=unlogged,
                cron_log_run="off",
                warmup=args.warmup,
                duration=args.duration,
            )
            results.append(r)
            print(
                f"STEADY c={clients:3d} cad={cadence:3s} pers={r['persistence']:8s} log_run=off: "
                f"wal={r['wal_bytes_per_sec']:7.1f} B/s ({r['wal_mb_per_day']:6.2f} MiB/day) "
                f"fpi={r['wal_stats']['wal_fpi']} ticks={r['ticks']} act={r['avg_active']} row={r['avg_row_bytes']}B",
                flush=True,
            )
    finally:
        run_cmd(
            [str(args.pg_bin / "pg_ctl"), "-D", str(pgdata), "-m", "fast", "-w", "stop"],
            as_postgres=True,
            check=False,
        )

    pgdata = configure_and_start(args.pg_bin, args.work_dir, args.port, cron_log_run="on", max_connections=250)
    try:
        r = measure_steady_cell(
            args.port,
            args.installer,
            clients=100,
            cadence="1s",
            unlogged=False,
            cron_log_run="on",
            warmup=args.warmup,
            duration=args.duration,
        )
        results.append(r)
        print(
            f"STEADY c=100 cad=1s  pers=logged   log_run=on : "
            f"wal={r['wal_bytes_per_sec']:7.1f} B/s ({r['wal_mb_per_day']:6.2f} MiB/day) "
            f"cron_rows={r['cron_run_rows_delta']} act={r['avg_active']}",
            flush=True,
        )
    finally:
        run_cmd(
            [str(args.pg_bin / "pg_ctl"), "-D", str(pgdata), "-m", "fast", "-w", "stop"],
            as_postgres=True,
            check=False,
        )

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(results, indent=2) + "\n")
    print(f"WROTE {args.output}", flush=True)


if __name__ == "__main__":
    main()
