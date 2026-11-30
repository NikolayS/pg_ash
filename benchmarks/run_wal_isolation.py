#!/usr/bin/env python3
"""Steady-state WAL isolation and pg_stat_statements attribution harness for pg_ash (#226).

Starts a disposable PostgreSQL cluster with autovacuum=off and holds N active
read-only sessions (pg_sleep across 20 distinct query shapes). After a warm-up
period (so initial query_map inserts and post-init FPIs settle), measures a
60-second steady-state window capturing exact cluster WAL (pg_wal_lsn_diff),
pg_stat_wal, and per-statement pg_stat_statements wal_bytes and execution time.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import time
from pathlib import Path
from typing import Any


def run_cmd(cmd: list[str], *, user: str | None = None, check: bool = True) -> subprocess.CompletedProcess[str]:
    if user is not None:
        cmd = ["su", "-", user, "-c", subprocess.list2cmdline(cmd)]
    return subprocess.run(cmd, check=check, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)


def psql(port: int, db: str, sql: str) -> str:
    return run_cmd([
        "psql", "--no-psqlrc", "-h", "127.0.0.1", "-p", str(port),
        "-U", "postgres", "-d", db, "-v", "ON_ERROR_STOP=1", "-tAc", sql,
    ]).stdout.strip()


def psql_file(port: int, db: str, path: Path) -> None:
    run_cmd([
        "psql", "--no-psqlrc", "-h", "127.0.0.1", "-p", str(port),
        "-U", "postgres", "-d", db, "-v", "ON_ERROR_STOP=1", "-f", str(path),
    ])


def configure_and_start(pg_bin: Path, pgdata: Path, port: int, cron_log_run: str) -> None:
    if pgdata.exists():
        run_cmd([str(pg_bin / "pg_ctl"), "-D", str(pgdata), "-m", "immediate", "stop"], user="postgres", check=False)
        shutil.rmtree(pgdata)
    pgdata.parent.mkdir(parents=True, exist_ok=True)
    run_cmd(["chown", "-R", "postgres:postgres", str(pgdata.parent)])
    run_cmd([str(pg_bin / "initdb"), "-D", str(pgdata), "--auth=trust", "--encoding=UTF8", "--no-locale"], user="postgres")
    conf = f"""
listen_addresses = '127.0.0.1'
port = {port}
max_connections = 250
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
    (pgdata / "postgresql.auto.conf").write_text(conf.lstrip())
    run_cmd(["chown", "postgres:postgres", str(pgdata / "postgresql.auto.conf")])
    logfile = pgdata.parent / "wal_postgres.log"
    run_cmd([str(pg_bin / "pg_ctl"), "-D", str(pgdata), "-l", str(logfile), "-w", "-t", "60", "start"], user="postgres")
    psql(port, "postgres", "create database walbench;")
    psql(port, "walbench", "create extension pg_cron; create extension pg_stat_statements;")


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
    try:
        for i in range(clients):
            bucket = i % 20
            cols = ", ".join(f"1 as c{k}" for k in range(bucket + 1))
            sql = f"select pg_sleep({warmup + duration + 20}), {cols};"
            procs.append(
                subprocess.Popen(
                    [
                        "psql", "--no-psqlrc", "-h", "127.0.0.1", "-p", str(port),
                        "-U", "postgres", "-d", "walbench", "-c", sql,
                    ],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    text=True,
                )
            )
        for _ in range(40):
            act = int(
                psql(
                    port,
                    "walbench",
                    "select count(*) from pg_stat_activity where state = 'active' and query like 'select pg_sleep%'",
                )
            )
            if act >= clients:
                break
            time.sleep(0.25)

        time.sleep(warmup)
        psql(port, "walbench", "select pg_stat_statements_reset();")
        psql(port, "walbench", "select pg_stat_reset_shared('wal');")
        pre_lsn = psql(port, "walbench", "select pg_current_wal_lsn()::text;")
        pre_ts = int(psql(port, "walbench", "select coalesce(max(sample_ts), -1) from ash.sample;"))
        pre_cron_rows = int(psql(port, "walbench", "select count(*) from cron.job_run_details;"))
        t0 = time.monotonic()
        time.sleep(duration)
        elapsed = time.monotonic() - t0

        wal_diff = int(psql(port, "walbench", f"select pg_wal_lsn_diff(pg_current_wal_lsn(), '{pre_lsn}'::pg_lsn);"))
        wal_stats = json.loads(
            psql(
                port,
                "walbench",
                "select json_build_object('wal_bytes', wal_bytes, 'wal_records', wal_records, 'wal_fpi', wal_fpi)::text from pg_stat_wal;",
            )
        )
        ticks = int(psql(port, "walbench", f"select count(distinct sample_ts) from ash.sample where sample_ts > {pre_ts};"))
        avg_row = float(
            psql(
                port,
                "walbench",
                f"select coalesce(round(avg(pg_column_size(s))::numeric, 1), 0) from ash.sample s where s.sample_ts > {pre_ts};",
            )
        )
        avg_act = float(
            psql(
                port,
                "walbench",
                f"select coalesce(round(avg(active_count)::numeric, 2), 0) from ash.sample where sample_ts > {pre_ts};",
            )
        )
        post_cron_rows = int(psql(port, "walbench", "select count(*) from cron.job_run_details;"))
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
        if cadence != "off":
            psql(port, "walbench", "select * from ash.stop();")

    bps = round(wal_diff / max(0.001, elapsed), 1)
    mb_day = round(bps * 86400 / (1024 * 1024), 2)
    return {
        "clients": clients,
        "cadence": cadence,
        "persistence": "unlogged" if unlogged else "logged",
        "cron_log_run": cron_log_run,
        "duration_s": round(elapsed, 2),
        "ticks": ticks,
        "avg_active": avg_act,
        "avg_row_bytes": avg_row,
        "cron_run_rows_delta": post_cron_rows - pre_cron_rows,
        "wal_diff_bytes": wal_diff,
        "wal_bytes_per_sec": bps,
        "wal_mb_per_day": mb_day,
        "wal_stats": wal_stats,
        "pgss_top": pgss_rows[:8],
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--pg-bin", type=Path, default=Path("/usr/lib/postgresql/18/bin"))
    ap.add_argument("--pgdata", type=Path, default=Path("/var/lib/pgash-wal/pgdata"))
    ap.add_argument("--port", type=int, default=55433)
    ap.add_argument("--installer", type=Path, required=True)
    ap.add_argument("--output", type=Path, required=True)
    ap.add_argument("--warmup", type=int, default=10)
    ap.add_argument("--duration", type=int, default=60)
    args = ap.parse_args()
    os.environ["PATH"] = f"{args.pg_bin}:{os.environ.get('PATH', '')}"

    results: list[dict[str, Any]] = []
    configure_and_start(args.pg_bin, args.pgdata, args.port, cron_log_run="off")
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
                f"fpi={r['wal_stats']['wal_fpi']} ticks={r['ticks']} row={r['avg_row_bytes']}B",
                flush=True,
            )
    finally:
        run_cmd([str(args.pg_bin / "pg_ctl"), "-D", str(args.pgdata), "-m", "fast", "-w", "stop"], user="postgres", check=False)

    configure_and_start(args.pg_bin, args.pgdata, args.port, cron_log_run="on")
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
            f"cron_rows={r['cron_run_rows_delta']}",
            flush=True,
        )
    finally:
        run_cmd([str(args.pg_bin / "pg_ctl"), "-D", str(args.pgdata), "-m", "fast", "-w", "stop"], user="postgres", check=False)

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(results, indent=2) + "\n")
    print(f"WROTE {args.output}", flush=True)


if __name__ == "__main__":
    main()
