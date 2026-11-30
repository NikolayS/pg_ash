#!/usr/bin/env python3
"""Reproducible overhead and saturation benchmark harness for pg_ash (#226).

Runs controlled pgbench workloads against a disposable PostgreSQL cluster
across sampling cadences (off, 1s, 15s), concurrency levels (10, 50, 100),
vCPU limits (optional taskset pinning on Linux), and pg_stat_statements modes
(on, off), recording:
  - Workload TPS and latency percentiles (avg, p50, p95, p99)
  - Host CPU breakdown (/proc/stat user/sys/iowait/idle)
  - WAL bytes/sec and pg_stat_wal deltas
  - On-disk growth per day for raw samples, query_map, rollup_1m, rollup_1h
  - Sampler health: sample_ts count, skipped/missed/insert_errors, avg active
  - Optional perf CPU flame graphs on the saturation cell
"""

from __future__ import annotations

import argparse
import csv
import glob
import json
import math
import os
import platform
import pwd
import re
import shutil
import statistics
import subprocess
import tempfile
import time
from pathlib import Path
from typing import Any

SIZE_GUC_RE = re.compile(r"^[1-9][0-9]*(?:kB|MB|GB|TB)$")


def run_cmd(
    cmd: list[str],
    *,
    env: dict[str, str] | None = None,
    check: bool = True,
    capture: bool = True,
    as_postgres: bool = False,
) -> subprocess.CompletedProcess[str]:
    if as_postgres:
        if shutil.which("runuser"):
            cmd = ["runuser", "-u", "postgres", "--", *cmd]
        else:
            cmd = ["sudo", "-u", "postgres", "--", *cmd]
    return subprocess.run(
        cmd,
        env=env,
        check=check,
        text=True,
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.PIPE if capture else None,
    )


def chown_postgres(path: Path) -> None:
    pw = pwd.getpwnam("postgres")
    os.chown(path, pw.pw_uid, pw.pw_gid)


def psql_scalar(port: int, db: str, sql: str) -> str:
    res = run_cmd(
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
    )
    return res.stdout.strip()


def psql_exec(port: int, db: str, sql: str) -> str:
    res = run_cmd(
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
            "-c",
            sql,
        ]
    )
    return res.stdout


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


def read_proc_stat() -> tuple[int, int, int, int, int]:
    """Return (user+nice, sys+irq+softirq, iowait, idle, total) jiffies."""
    line = Path("/proc/stat").read_text().splitlines()[0]
    parts = [int(x) for x in line.split()[1:9]]
    user, nice, system, idle, iowait, irq, softirq, steal = parts
    total = sum(parts)
    return (user + nice, system + irq + softirq, iowait, idle, total)


def cpu_delta_pct(
    before: tuple[int, int, int, int, int], after: tuple[int, int, int, int, int]
) -> dict[str, float]:
    du = after[0] - before[0]
    ds = after[1] - before[1]
    dw = after[2] - before[2]
    di = after[3] - before[3]
    dt = max(1, after[4] - before[4])
    return {
        "user_pct": round(100.0 * du / dt, 2),
        "sys_pct": round(100.0 * ds / dt, 2),
        "iowait_pct": round(100.0 * dw / dt, 2),
        "idle_pct": round(100.0 * di / dt, 2),
        "busy_pct": round(100.0 * (dt - di) / dt, 2),
    }


def parse_pgbench_logs(log_prefix: Path) -> dict[str, float]:
    """Parse pgbench --log latency_us column (field index 2, microseconds)."""
    lat_ms: list[float] = []
    for path in sorted(glob.glob(f"{log_prefix}*")):
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                parts = line.split()
                if len(parts) >= 3:
                    try:
                        lat_ms.append(int(parts[2]) / 1000.0)
                    except ValueError:
                        continue
    if not lat_ms:
        return {"logged_txns": 0, "p50_ms": 0.0, "p95_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0}
    lat_ms.sort()
    n = len(lat_ms)

    def pct(p: float) -> float:
        idx = min(n - 1, max(0, int(math.ceil(p / 100.0 * n)) - 1))
        return round(lat_ms[idx], 3)

    return {
        "logged_txns": n,
        "p50_ms": pct(50.0),
        "p95_ms": pct(95.0),
        "p99_ms": pct(99.0),
        "max_ms": round(lat_ms[-1], 3),
    }


def parse_pgbench_stdout(stdout: str) -> dict[str, float]:
    tps = 0.0
    lat_avg = 0.0
    txns = 0
    for line in stdout.splitlines():
        s = line.strip()
        if s.startswith("tps = "):
            tps = float(s.split("=")[1].split("(")[0].strip())
        elif s.startswith("latency average = "):
            lat_avg = float(s.split("=")[1].split("ms")[0].strip())
        elif s.startswith("number of transactions actually processed:"):
            txns = int(s.split(":")[1].strip().split("/")[0])
    return {"tps": round(tps, 2), "latency_avg_ms": round(lat_avg, 3), "transactions": txns}


def collect_host_info(pg_bin: Path, port: int, vcpu_limit: int | None) -> dict[str, Any]:
    lscpu_out = run_cmd(["lscpu"]).stdout
    model = ""
    cpus = os.cpu_count() or 0
    for line in lscpu_out.splitlines():
        if line.startswith("Model name:"):
            model = line.split(":", 1)[1].strip()
    mem_kb = 0
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith("MemTotal:"):
            mem_kb = int(line.split()[1])
            break
    pg_ver = psql_scalar(port, "postgres", "select version()")
    cron_ver = psql_scalar(
        port, "bench", "select extversion from pg_extension where extname = 'pg_cron'"
    )
    return {
        "hostname": platform.node(),
        "kernel": platform.release(),
        "arch": platform.machine(),
        "cpu_model": model,
        "vcpus": vcpu_limit or cpus,
        "host_vcpus": cpus,
        "ram_gib": round(mem_kb / (1024 * 1024), 2),
        "postgres_version": pg_ver,
        "pg_cron_version": cron_ver,
        "pg_bin": str(pg_bin),
    }


def init_cluster(
    pg_bin: Path,
    work_dir: Path,
    port: int,
    shared_buffers: str,
    preload_pgss: bool,
    cron_log_run: str,
    max_connections: int,
) -> Path:
    if not SIZE_GUC_RE.fullmatch(shared_buffers):
        raise ValueError(f"invalid --shared-buffers value: {shared_buffers!r}")
    if cron_log_run not in ("on", "off"):
        raise ValueError(f"invalid --cron-log-run value: {cron_log_run!r}")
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
    preload = "pg_cron,pg_stat_statements" if preload_pgss else "pg_cron"
    conf = f"""
listen_addresses = '127.0.0.1'
port = {port}
max_connections = {max_connections}
shared_buffers = '{shared_buffers}'
effective_cache_size = '24GB'
work_mem = '16MB'
maintenance_work_mem = '512MB'
max_wal_size = '16GB'
min_wal_size = '2GB'
checkpoint_timeout = '30min'
checkpoint_completion_target = 0.9
synchronous_commit = on
wal_compression = off
track_io_timing = off
shared_preload_libraries = '{preload}'
cron.database_name = 'bench'
cron.use_background_workers = on
cron.log_run = {cron_log_run}
log_min_messages = warning
"""
    if preload_pgss:
        conf += "pg_stat_statements.max = 5000\npg_stat_statements.track = 'all'\n"
    auto_conf = pgdata / "postgresql.auto.conf"
    auto_conf.write_text(conf.lstrip())
    chown_postgres(auto_conf)
    return pgdata


def start_cluster(pg_bin: Path, pgdata: Path, logfile: Path, vcpu_limit: int | None) -> None:
    cmd = [
        str(pg_bin / "pg_ctl"),
        "-D",
        str(pgdata),
        "-l",
        str(logfile),
        "-w",
        "-t",
        "60",
        "start",
    ]
    if vcpu_limit is not None:
        cmd = ["taskset", "-c", f"0-{vcpu_limit - 1}", *cmd]
    run_cmd(cmd, as_postgres=True)


def stop_cluster(pg_bin: Path, pgdata: Path) -> None:
    run_cmd(
        [str(pg_bin / "pg_ctl"), "-D", str(pgdata), "-m", "fast", "-w", "stop"],
        as_postgres=True,
        check=False,
    )


def restart_with_pgss(
    pg_bin: Path,
    pgdata: Path,
    logfile: Path,
    port: int,
    preload_pgss: bool,
    cron_log_run: str,
    vcpu_limit: int | None,
) -> None:
    stop_cluster(pg_bin, pgdata)
    preload = "pg_cron,pg_stat_statements" if preload_pgss else "pg_cron"
    auto_conf = pgdata / "postgresql.auto.conf"
    lines = [
        l
        for l in auto_conf.read_text().splitlines()
        if not l.startswith("shared_preload_libraries")
        and not l.startswith("pg_stat_statements.")
        and not l.startswith("cron.log_run")
    ]
    lines.append(f"shared_preload_libraries = '{preload}'")
    lines.append(f"cron.log_run = {cron_log_run}")
    if preload_pgss:
        lines.append("pg_stat_statements.max = 5000")
        lines.append("pg_stat_statements.track = 'all'")
    auto_conf.write_text("\n".join(lines) + "\n")
    chown_postgres(auto_conf)
    start_cluster(pg_bin, pgdata, logfile, vcpu_limit)
    if preload_pgss:
        psql_exec(port, "bench", "create extension if not exists pg_stat_statements;")
    else:
        psql_exec(port, "bench", "drop extension if exists pg_stat_statements;")


def setup_bench_db(port: int, scale: int, installer: Path, preload_pgss: bool) -> None:
    psql_exec(port, "postgres", "create database bench;")
    psql_exec(port, "bench", "create extension pg_cron;")
    if preload_pgss:
        psql_exec(port, "bench", "create extension pg_stat_statements;")
    run_cmd(
        [
            "pgbench",
            "-h",
            "127.0.0.1",
            "-p",
            str(port),
            "-U",
            "postgres",
            "-i",
            "-s",
            str(scale),
            "-q",
            "bench",
        ]
    )
    psql_file(port, "bench", installer)
    psql_exec(port, "bench", "checkpoint;")


def reset_ash_state(port: int, installer: Path, unlogged: bool) -> None:
    psql_exec(port, "bench", "select ash.uninstall('yes');")
    psql_file(port, "bench", installer)
    if unlogged:
        psql_exec(port, "bench", "select ash.set_sample_persistence('unlogged');")


def run_single_trial(
    *,
    port: int,
    installer: Path,
    workload: str,
    cadence: str,
    clients: int,
    pgss: bool,
    unlogged: bool,
    duration: int,
    warmup: int,
    jobs: int,
    sampling_rate: float,
    capture_perf: bool,
    perf_out_dir: Path | None,
    flamegraph_dir: Path,
    perf_tag: str,
) -> dict[str, Any]:
    reset_ash_state(port, installer, unlogged=unlogged)
    psql_exec(port, "bench", "checkpoint;")

    if cadence == "1s":
        psql_exec(port, "bench", "select * from ash.start('1 second');")
    elif cadence == "15s":
        psql_exec(port, "bench", "select * from ash.start('15 seconds');")
    elif cadence != "off":
        raise ValueError(f"unsupported cadence: {cadence}")

    if cadence != "off":
        time.sleep(2)

    bench_base = [
        "pgbench",
        "-h",
        "127.0.0.1",
        "-p",
        str(port),
        "-U",
        "postgres",
        "-c",
        str(clients),
        "-j",
        str(min(jobs, clients)),
        "-M",
        "prepared",
    ]
    if workload == "select-only":
        bench_base.append("-S")
    elif workload != "tpcb":
        raise ValueError(f"unsupported workload: {workload}")

    if warmup > 0:
        run_cmd(bench_base + ["-T", str(warmup), "bench"])

    if pgss:
        psql_exec(port, "bench", "select pg_stat_statements_reset();")
    psql_exec(port, "bench", "select pg_stat_reset_shared('wal');")

    pre_snap = json.loads(
        psql_scalar(
            port,
            "bench",
            """
            select json_build_object(
              'lsn', pg_current_wal_lsn()::text,
              'sample_rows', (select count(*) from ash.sample),
              'distinct_ts', (select count(distinct sample_ts) from ash.sample),
              'skipped_samples', (select skipped_samples from ash.config where singleton),
              'missed_samples', (select missed_samples from ash.config where singleton),
              'insert_errors', (select insert_errors from ash.config where singleton),
              'cap_hits', (select register_wait_cap_hits from ash.config where singleton),
              'wal_records', (select wal_records from pg_stat_wal),
              'wal_fpi', (select wal_fpi from pg_stat_wal),
              'wal_bytes', (select wal_bytes from pg_stat_wal),
              'max_ts', (select coalesce(max(sample_ts), -1) from ash.sample)
            )::text;
            """,
        )
    )
    cpu_before = read_proc_stat()
    t0 = time.monotonic()

    perf_proc: subprocess.Popen[str] | None = None
    perf_data_path: Path | None = None
    with tempfile.TemporaryDirectory(prefix="pgbench_log_") as tmpdir:
        log_prefix = Path(tmpdir) / "lat"
        cmd = bench_base + [
            "-T",
            str(duration),
            "--log",
            f"--log-prefix={log_prefix}",
            f"--sampling-rate={sampling_rate}",
            "bench",
        ]
        try:
            if capture_perf and perf_out_dir is not None:
                perf_out_dir.mkdir(parents=True, exist_ok=True)
                perf_data_path = perf_out_dir / f"{perf_tag}.perf.data"
                perf_proc = subprocess.Popen(
                    [
                        "perf",
                        "record",
                        "-F",
                        "99",
                        "-a",
                        "-g",
                        "-o",
                        str(perf_data_path),
                        "--",
                        "sleep",
                        str(max(5, duration - 2)),
                    ],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )

            res = run_cmd(cmd)
        finally:
            if perf_proc is not None:
                try:
                    perf_stdout, perf_stderr = perf_proc.communicate(timeout=60)
                except subprocess.TimeoutExpired:
                    perf_proc.kill()
                    perf_proc.communicate()
                    raise RuntimeError(f"perf record timed out for {perf_tag}")
                if perf_proc.returncode != 0:
                    raise RuntimeError(f"perf record failed ({perf_proc.returncode}): {perf_stderr}")

        t1 = time.monotonic()
        cpu_after = read_proc_stat()
        elapsed = t1 - t0

        post_snap = json.loads(
            psql_scalar(
                port,
                "bench",
                f"""
                select json_build_object(
                  'lsn', pg_current_wal_lsn()::text,
                  'wal_diff_bytes', pg_wal_lsn_diff(pg_current_wal_lsn(), '{pre_snap['lsn']}'::pg_lsn),
                  'sample_rows', (select count(*) from ash.sample),
                  'distinct_ts', (select count(distinct sample_ts) from ash.sample),
                  'window_sample_rows', (select count(*) from ash.sample where sample_ts > {pre_snap['max_ts']}),
                  'window_distinct_ts', (select count(distinct sample_ts) from ash.sample where sample_ts > {pre_snap['max_ts']}),
                  'window_avg_active', (select coalesce(round(avg(active_count)::numeric, 2), 0) from ash.sample where sample_ts > {pre_snap['max_ts']}),
                  'window_max_active', (select coalesce(max(active_count), 0) from ash.sample where sample_ts > {pre_snap['max_ts']}),
                  'skipped_samples', (select skipped_samples from ash.config where singleton),
                  'missed_samples', (select missed_samples from ash.config where singleton),
                  'insert_errors', (select insert_errors from ash.config where singleton),
                  'cap_hits', (select register_wait_cap_hits from ash.config where singleton),
                  'wal_records', (select wal_records from pg_stat_wal),
                  'wal_fpi', (select wal_fpi from pg_stat_wal),
                  'wal_bytes', (select wal_bytes from pg_stat_wal),
                  'sample_disk_bytes', (
                    select coalesce(sum(pg_total_relation_size(c.oid)), 0)
                    from pg_class c join pg_namespace n on n.oid = c.relnamespace
                    where n.nspname = 'ash' and c.relname ~ '^sample_[0-9]+$'
                  ),
                  'qmap_disk_bytes', (
                    select coalesce(sum(pg_total_relation_size(c.oid)), 0)
                    from pg_class c join pg_namespace n on n.oid = c.relnamespace
                    where n.nspname = 'ash' and c.relname ~ '^query_map_[0-9]+$'
                  )
                )::text;
                """,
            )
        )

        pgss_sampler: dict[str, Any] = {}
        if pgss:
            pgss_json = psql_scalar(
                port,
                "bench",
                """
                select coalesce(
                  json_agg(json_build_object(
                    'calls', calls,
                    'total_exec_time_ms', round(total_exec_time::numeric, 3),
                    'mean_exec_time_ms', round(mean_exec_time::numeric, 3),
                    'max_exec_time_ms', round(max_exec_time::numeric, 3),
                    'wal_bytes', wal_bytes,
                    'query', left(query, 120)
                  ) order by total_exec_time desc),
                  '[]'::json
                )::text
                from pg_stat_statements
                where query ilike '%ash.take_sample%' or query ilike '%ash.run_take_sample%';
                """,
            )
            pgss_sampler = {"ash_statements": json.loads(pgss_json)}

        if cadence != "off":
            psql_exec(port, "bench", "select * from ash.stop();")
            time.sleep(1)

        rollup_stats: dict[str, Any] = {}
        if cadence != "off":
            raw_tuple_bytes = int(
                psql_scalar(
                    port,
                    "bench",
                    f"select coalesce(sum(pg_column_size(s)), 0) from ash.sample s where s.sample_ts > {pre_snap['max_ts']};",
                )
            )
            qmap_rows = int(psql_scalar(port, "bench", "select count(*) from ash.query_map_all;"))
            rollup_stats = {
                "raw_tuple_bytes_window": raw_tuple_bytes,
                "qmap_rows_total": qmap_rows,
            }

        bench_metrics = parse_pgbench_stdout(res.stdout)
        lat_pcts = parse_pgbench_logs(log_prefix)

    perf_summary: dict[str, Any] = {}
    if perf_data_path is not None and perf_data_path.exists() and perf_out_dir is not None:
        script_txt = perf_out_dir / f"{perf_tag}.perf.script"
        folded_txt = perf_out_dir / f"{perf_tag}.folded"
        svg_path = perf_out_dir / f"{perf_tag}.svg"
        script_res = run_cmd(["perf", "script", "-i", str(perf_data_path)])
        script_txt.write_text(script_res.stdout)
        if flamegraph_dir.exists():
            fold_res = run_cmd([str(flamegraph_dir / "stackcollapse-perf.pl"), str(script_txt)])
            folded_txt.write_text(fold_res.stdout)
            svg_res = run_cmd(
                [
                    str(flamegraph_dir / "flamegraph.pl"),
                    "--title",
                    f"pg_ash CPU Flame Graph ({perf_tag})",
                    str(folded_txt),
                ]
            )
            svg_path.write_text(svg_res.stdout)
            total_samples = pg_samples = cron_samples = stat_activity_samples = plpgsql_samples = 0
            for line in fold_res.stdout.splitlines():
                if not line.strip():
                    continue
                stack, cnt_s = line.rsplit(" ", 1)
                cnt = int(cnt_s)
                total_samples += cnt
                if stack.startswith("postgres;"):
                    pg_samples += cnt
                if "pg_cron" in stack or "CronBackgroundWorker" in stack:
                    cron_samples += cnt
                if (
                    "pg_stat_get_activity" in stack
                    or "pgstat_fetch_stat_beentry" in stack
                    or "pgstat_read_current_status" in stack
                ):
                    stat_activity_samples += cnt
                if "plpgsql" in stack:
                    plpgsql_samples += cnt
            perf_summary = {
                "total_samples": total_samples,
                "postgres_samples": pg_samples,
                "pg_cron_samples": cron_samples,
                "pg_stat_activity_samples": stat_activity_samples,
                "plpgsql_samples": plpgsql_samples,
                "pg_cron_pct": round(100.0 * cron_samples / max(1, total_samples), 3),
                "pg_stat_activity_pct": round(100.0 * stat_activity_samples / max(1, total_samples), 3),
                "plpgsql_pct": round(100.0 * plpgsql_samples / max(1, total_samples), 3),
                "svg_path": str(svg_path),
            }

    wal_diff_bytes = int(post_snap["wal_diff_bytes"])
    wal_bytes_per_sec = round(wal_diff_bytes / max(0.001, elapsed), 1)
    ticks_captured = int(post_snap["window_distinct_ts"])
    skipped_delta = int(post_snap["skipped_samples"]) - int(pre_snap["skipped_samples"])
    missed_delta = int(post_snap["missed_samples"]) - int(pre_snap["missed_samples"])
    insert_err_delta = int(post_snap["insert_errors"]) - int(pre_snap["insert_errors"])

    # Strict harness validity assertions per #226 test plan:
    valid = True
    invalid_reason = ""
    if insert_err_delta > 0:
        valid = False
        invalid_reason = f"sampler recorded insert_errors_delta={insert_err_delta}"
    elif cadence == "off":
        if ticks_captured != 0 or int(post_snap["window_sample_rows"]) != 0:
            valid = False
            invalid_reason = f"control cell unexpectedly captured ticks={ticks_captured}"
    else:
        expected_min = max(1, int(duration * 0.80)) if cadence == "1s" else max(1, (duration // 15) - 1)
        accounted = ticks_captured + skipped_delta + missed_delta
        if ticks_captured == 0 or int(post_snap["window_sample_rows"]) == 0:
            valid = False
            invalid_reason = f"no samples captured (ticks={ticks_captured})"
        elif accounted < expected_min:
            valid = False
            invalid_reason = (
                f"too few accounted ticks ({ticks_captured} captured, "
                f"{skipped_delta} skipped, {missed_delta} missed vs expected>={expected_min})"
            )

    bytes_per_sample = (
        round(rollup_stats.get("raw_tuple_bytes_window", 0) / max(1, ticks_captured), 1)
        if cadence != "off"
        else 0.0
    )
    samples_per_day = 86400 if cadence == "1s" else (5760 if cadence == "15s" else 0)
    est_raw_mb_per_day = (
        round(((bytes_per_sample + 56.0) * samples_per_day) / (1024 * 1024), 2)
        if cadence != "off"
        else 0.0
    )

    return {
        "workload": workload,
        "cadence": cadence,
        "clients": clients,
        "pgss": pgss,
        "unlogged": unlogged,
        "duration_s": round(elapsed, 2),
        "valid": valid,
        "invalid_reason": invalid_reason,
        **bench_metrics,
        **lat_pcts,
        "cpu": cpu_delta_pct(cpu_before, cpu_after),
        "wal": {
            "lsn_diff_bytes": wal_diff_bytes,
            "bytes_per_sec": wal_bytes_per_sec,
            "mb_per_day": round(wal_bytes_per_sec * 86400 / (1024 * 1024), 2),
            "pg_stat_wal_bytes_delta": int(post_snap["wal_bytes"]) - int(pre_snap["wal_bytes"]),
            "pg_stat_wal_records_delta": int(post_snap["wal_records"]) - int(pre_snap["wal_records"]),
            "pg_stat_wal_fpi_delta": int(post_snap["wal_fpi"]) - int(pre_snap["wal_fpi"]),
        },
        "sampler": {
            "window_sample_rows": int(post_snap["window_sample_rows"]),
            "window_distinct_ts": ticks_captured,
            "window_avg_active": float(post_snap["window_avg_active"]),
            "window_max_active": int(post_snap["window_max_active"]),
            "skipped_delta": skipped_delta,
            "missed_delta": missed_delta,
            "insert_errors_delta": insert_err_delta,
            "cap_hits_delta": int(post_snap["cap_hits"]) - int(pre_snap["cap_hits"]),
            "raw_tuple_bytes_per_sample": bytes_per_sample,
            "est_raw_mb_per_day": est_raw_mb_per_day,
            "sample_table_bytes": int(post_snap["sample_disk_bytes"]),
            "qmap_table_bytes": int(post_snap["qmap_disk_bytes"]),
            **pgss_sampler,
        },
        "perf": perf_summary,
    }


def measure_rollup_tier_sizes(port: int, installer: Path, hours: int = 24) -> dict[str, Any]:
    """Measure exact raw, rollup_1m, and rollup_1h storage sizes over `hours` full hours."""
    reset_ash_state(port, installer, unlogged=False)
    psql_exec(
        port,
        "bench",
        """
        select ash._register_wait('active', 'CPU*', 'CPU*');
        select ash._register_wait('active', 'IO', 'DataFileRead');
        select ash._register_wait('active', 'Lock', 'transactionid');
        select ash._register_wait('active', 'Lock', 'tuple');
        select ash._register_wait('active', 'LWLock', 'BufferContent');
        insert into ash.query_map_0 (id, query_id)
        overriding system value
        select g, 1000000000::bigint + g
        from generate_series(1, 50) g
        on conflict do nothing;
        """,
    )
    psql_scalar(
        port,
        "bench",
        f"""
        with w as (
          select id::int4 as id, row_number() over (order by id) as rn
          from ash.wait_event_map
          where state = 'active'
          order by id
          limit 5
        ),
        packed_one as (
          select array_agg(v order by ord)::int4[] as packed
          from (
            select -w.id as v, (w.rn * 100) as ord from w
            union all
            select 20::int4, (w.rn * 100 + 1) from w
            union all
            select (((w.rn * 10 + g) % 50) + 1)::int4, (w.rn * 100 + 1 + g)
            from w, generate_series(1, 20) g
          ) x
        ),
        ins as (
          insert into ash.sample_0 (sample_ts, datid, active_count, data)
          select
            s.ts,
            (select oid from pg_database where datname = current_database()),
            100,
            p.packed
          from generate_series(
            (floor(ash.ts_from_timestamptz(now() - interval '{hours + 1} hours') / 3600) * 3600)::int4,
            (floor(ash.ts_from_timestamptz(now() - interval '1 hour') / 3600) * 3600)::int4 - 1
          ) as s(ts),
          packed_one p
          returning 1
        )
        select count(*) from ins;
        """,
    )
    # Loop rollup_minute() and rollup_hour() until caught up (default batch_limit = 60 minutes)
    while int(psql_scalar(port, "bench", "select ash.rollup_minute();")) > 0:
        pass
    while int(psql_scalar(port, "bench", "select ash.rollup_hour();")) > 0:
        pass
    psql_exec(port, "bench", "vacuum analyze ash.sample_0, ash.query_map_0, ash.rollup_1m, ash.rollup_1h;")
    stats = json.loads(
        psql_scalar(
            port,
            "bench",
            """
            select json_build_object(
              'seeded_raw_rows', (select count(*) from ash.sample_0),
              'raw_total_bytes', pg_total_relation_size('ash.sample_0'),
              'raw_bytes_per_sample', round(pg_total_relation_size('ash.sample_0')::numeric / greatest(1, (select count(*) from ash.sample_0)), 1),
              'rollup_1m_rows', (select count(*) from ash.rollup_1m),
              'rollup_1m_total_bytes', pg_total_relation_size('ash.rollup_1m'),
              'rollup_1m_bytes_per_row', round(pg_total_relation_size('ash.rollup_1m')::numeric / greatest(1, (select count(*) from ash.rollup_1m)), 1),
              'rollup_1h_rows', (select count(*) from ash.rollup_1h),
              'rollup_1h_total_bytes', pg_total_relation_size('ash.rollup_1h'),
              'rollup_1h_bytes_per_row', round(pg_total_relation_size('ash.rollup_1h')::numeric / greatest(1, (select count(*) from ash.rollup_1h)), 1),
              'rollup_1h_avg_tuple_bytes', round((select avg(pg_column_size(r)) from ash.rollup_1h r)::numeric, 1)
            )::text;
            """,
        )
    )
    if int(stats["rollup_1h_rows"]) < hours:
        raise RuntimeError(f"expected {hours} rollup_1h rows, got {stats['rollup_1h_rows']}")
    stats["est_raw_1s_mb_per_day"] = round(float(stats["raw_bytes_per_sample"]) * 86400 / (1024 * 1024), 2)
    stats["est_rollup_1m_mb_per_day_per_db"] = round(float(stats["rollup_1m_bytes_per_row"]) * 1440 / (1024 * 1024), 3)
    stats["est_rollup_1h_kb_per_day_per_db"] = round(float(stats["rollup_1h_bytes_per_row"]) * 24 / 1024, 2)
    return stats


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bin", type=Path, default=Path("/usr/lib/postgresql/18/bin"))
    parser.add_argument("--work-dir", type=Path, default=Path("/var/lib/pgash-bench"))
    parser.add_argument("--port", type=int, default=55432)
    parser.add_argument("--installer", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--flamegraph-dir", type=Path, default=Path("/opt/FlameGraph"))
    parser.add_argument("--vcpu", type=int, default=None, help="Optional vCPU cap via taskset (Linux)")
    parser.add_argument("--scale", type=int, default=100)
    parser.add_argument("--shared-buffers", default="8GB")
    parser.add_argument("--duration", type=int, default=30)
    parser.add_argument("--warmup", type=int, default=8)
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--jobs", type=int, default=16)
    parser.add_argument("--sampling-rate", type=float, default=0.1)
    parser.add_argument("--cadences", default="off,1s,15s")
    parser.add_argument("--clients", default="10,50,100")
    parser.add_argument("--pgss-modes", default="on,off")
    parser.add_argument("--workloads", default="tpcb,select-only")
    parser.add_argument("--cron-log-run", choices=("on", "off"), default="off")
    parser.add_argument("--flamegraph", action="store_true")
    parser.add_argument("--include-unlogged-wal", action="store_true")
    args = parser.parse_args()

    os.environ["PATH"] = f"{args.pg_bin}:{os.environ.get('PATH', '')}"
    args.output_dir.mkdir(parents=True, exist_ok=True)
    logfile = args.work_dir / "postgres.log"
    cadences = [c.strip() for c in args.cadences.split(",") if c.strip()]
    client_counts = [int(c.strip()) for c in args.clients.split(",") if c.strip()]
    raw_pgss = [m.strip() for m in args.pgss_modes.split(",") if m.strip()]
    if not raw_pgss or any(m not in ("on", "off") for m in raw_pgss):
        raise SystemExit(f"invalid --pgss-modes: {args.pgss_modes!r} (expected comma-separated on/off)")
    pgss_modes = [m == "on" for m in raw_pgss]
    workloads = [w.strip() for w in args.workloads.split(",") if w.strip()]
    max_connections = max(250, max(client_counts) + 50)

    pgdata = init_cluster(
        args.pg_bin,
        args.work_dir,
        args.port,
        args.shared_buffers,
        preload_pgss=pgss_modes[0],
        cron_log_run=args.cron_log_run,
        max_connections=max_connections,
    )
    start_cluster(args.pg_bin, pgdata, logfile, args.vcpu)
    try:
        setup_bench_db(args.port, args.scale, args.installer, preload_pgss=pgss_modes[0])
        host_info = collect_host_info(args.pg_bin, args.port, args.vcpu)
        print("HOST:", json.dumps(host_info), flush=True)

        trials: list[dict[str, Any]] = []
        current_pgss = pgss_modes[0]

        for pgss in pgss_modes:
            if pgss != current_pgss:
                restart_with_pgss(
                    args.pg_bin,
                    pgdata,
                    logfile,
                    args.port,
                    preload_pgss=pgss,
                    cron_log_run=args.cron_log_run,
                    vcpu_limit=args.vcpu,
                )
                current_pgss = pgss
            for workload in workloads:
                if workload == "select-only" and not pgss and len(pgss_modes) > 1:
                    continue
                for clients in client_counts:
                    for rep in range(1, args.repeats + 1):
                        order = cadences if rep % 2 == 1 else list(reversed(cadences))
                        for cadence in order:
                            want_perf = (
                                args.flamegraph
                                and rep == 1
                                and pgss
                                and workload == "tpcb"
                                and clients == max(client_counts)
                                and cadence in ("off", "1s")
                            )
                            tag = f"{workload}_pgss{'on' if pgss else 'off'}_c{clients}_{cadence}_r{rep}"
                            print(f"RUN  {tag}", flush=True)
                            t = run_single_trial(
                                port=args.port,
                                installer=args.installer,
                                workload=workload,
                                cadence=cadence,
                                clients=clients,
                                pgss=pgss,
                                unlogged=False,
                                duration=args.duration,
                                warmup=args.warmup,
                                jobs=args.jobs,
                                sampling_rate=args.sampling_rate,
                                capture_perf=want_perf,
                                perf_out_dir=args.output_dir / "flamegraphs" if want_perf else None,
                                flamegraph_dir=args.flamegraph_dir,
                                perf_tag=tag,
                            )
                            t["repeat"] = rep
                            trials.append(t)
                            print(
                                f"DONE {tag}: valid={t['valid']} tps={t['tps']} "
                                f"p50={t['p50_ms']}ms p95={t['p95_ms']}ms p99={t['p99_ms']}ms "
                                f"cpu_busy={t['cpu']['busy_pct']}% wal={t['wal']['bytes_per_sec']}B/s "
                                f"ticks={t['sampler']['window_distinct_ts']} "
                                f"avg_act={t['sampler']['window_avg_active']} "
                                f"skip={t['sampler']['skipped_delta']} miss={t['sampler']['missed_delta']} "
                                f"ierr={t['sampler']['insert_errors_delta']}",
                                flush=True,
                            )

                if args.include_unlogged_wal and workload == "select-only" and pgss:
                    for clients in client_counts:
                        tag = f"{workload}_pgsson_c{clients}_1s_unlogged_r1"
                        print(f"RUN  {tag}", flush=True)
                        t = run_single_trial(
                            port=args.port,
                            installer=args.installer,
                            workload=workload,
                            cadence="1s",
                            clients=clients,
                            pgss=True,
                            unlogged=True,
                            duration=args.duration,
                            warmup=args.warmup,
                            jobs=args.jobs,
                            sampling_rate=args.sampling_rate,
                            capture_perf=False,
                            perf_out_dir=None,
                            flamegraph_dir=args.flamegraph_dir,
                            perf_tag=tag,
                        )
                        t["repeat"] = 1
                        trials.append(t)
                        print(
                            f"DONE {tag}: valid={t['valid']} tps={t['tps']} "
                            f"p50={t['p50_ms']}ms p95={t['p95_ms']}ms p99={t['p99_ms']}ms "
                            f"cpu_busy={t['cpu']['busy_pct']}% wal={t['wal']['bytes_per_sec']}B/s "
                            f"ticks={t['sampler']['window_distinct_ts']} "
                            f"avg_act={t['sampler']['window_avg_active']} "
                            f"skip={t['sampler']['skipped_delta']} miss={t['sampler']['missed_delta']} "
                            f"ierr={t['sampler']['insert_errors_delta']}",
                            flush=True,
                        )

        invalid_trials = [t for t in trials if not t["valid"]]
        print("RUN  rollup_tier_sizes", flush=True)
        rollup_sizes = measure_rollup_tier_sizes(args.port, args.installer, hours=24)
        print("DONE rollup_tier_sizes:", json.dumps(rollup_sizes), flush=True)

        grouped: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
        for t in trials:
            key = (t["workload"], t["pgss"], t["unlogged"], t["clients"], t["cadence"])
            grouped.setdefault(key, []).append(t)

        summary_rows: list[dict[str, Any]] = []
        for (wl, pgss_b, unlog_b, c, cad), items in sorted(grouped.items()):
            valid_items = [x for x in items if x["valid"]]
            if not valid_items:
                raise RuntimeError(
                    f"cell ({wl}, pgss={pgss_b}, unlogged={unlog_b}, c={c}, cad={cad}) had 0 valid trials"
                )
            row = {
                "workload": wl,
                "pgss": "on" if pgss_b else "off",
                "persistence": "unlogged" if unlog_b else "logged",
                "clients": c,
                "cadence": cad,
                "repeats": len(items),
                "valid_repeats": len(valid_items),
                "tps_median": round(statistics.median(x["tps"] for x in valid_items), 2),
                "tps_min": round(min(x["tps"] for x in valid_items), 2),
                "tps_max": round(max(x["tps"] for x in valid_items), 2),
                "lat_avg_ms_median": round(statistics.median(x["latency_avg_ms"] for x in valid_items), 3),
                "p50_ms_median": round(statistics.median(x["p50_ms"] for x in valid_items), 3),
                "p95_ms_median": round(statistics.median(x["p95_ms"] for x in valid_items), 3),
                "p99_ms_median": round(statistics.median(x["p99_ms"] for x in valid_items), 3),
                "cpu_busy_pct_median": round(statistics.median(x["cpu"]["busy_pct"] for x in valid_items), 2),
                "wal_bps_median": round(statistics.median(x["wal"]["bytes_per_sec"] for x in valid_items), 1),
                "wal_mb_per_day_median": round(statistics.median(x["wal"]["mb_per_day"] for x in valid_items), 2),
                "ticks_median": round(statistics.median(x["sampler"]["window_distinct_ts"] for x in valid_items), 1),
                "avg_active_median": round(statistics.median(x["sampler"]["window_avg_active"] for x in valid_items), 2),
                "skipped_total": sum(x["sampler"]["skipped_delta"] for x in valid_items),
                "missed_total": sum(x["sampler"]["missed_delta"] for x in valid_items),
                "insert_errors_total": sum(x["sampler"]["insert_errors_delta"] for x in valid_items),
            }
            summary_rows.append(row)

        controls = {
            (r["workload"], r["pgss"], r["clients"]): r
            for r in summary_rows
            if r["cadence"] == "off" and r["persistence"] == "logged"
        }
        for r in summary_rows:
            ctrl = controls.get((r["workload"], r["pgss"], r["clients"]))
            if ctrl and ctrl["tps_median"] > 0:
                r["tps_delta_pct"] = round(
                    100.0 * (r["tps_median"] - ctrl["tps_median"]) / ctrl["tps_median"], 2
                )
            else:
                r["tps_delta_pct"] = 0.0

        out_json = {
            "host": host_info,
            "config": {
                "scale": args.scale,
                "shared_buffers": args.shared_buffers,
                "duration_s": args.duration,
                "warmup_s": args.warmup,
                "repeats": args.repeats,
                "jobs": args.jobs,
                "vcpu_limit": args.vcpu,
                "cron_log_run": args.cron_log_run,
                "installer": str(args.installer),
            },
            "summary": summary_rows,
            "rollup_sizes": rollup_sizes,
            "trials": trials,
        }
        (args.output_dir / "results.json").write_text(json.dumps(out_json, indent=2) + "\n")

        tsv_path = args.output_dir / "summary.tsv"
        if summary_rows:
            with open(tsv_path, "w", newline="", encoding="utf-8") as fh:
                writer = csv.DictWriter(fh, fieldnames=list(summary_rows[0].keys()), delimiter="\t")
                writer.writeheader()
                writer.writerows(summary_rows)
        print(f"WROTE {args.output_dir / 'results.json'} and {tsv_path}", flush=True)
        if invalid_trials:
            raise SystemExit(f"benchmark failed validity check on {len(invalid_trials)} trial(s)")
    finally:
        stop_cluster(args.pg_bin, pgdata)


if __name__ == "__main__":
    main()
