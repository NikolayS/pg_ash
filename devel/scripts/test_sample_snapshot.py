#!/usr/bin/env python3
"""Verify take_sample() captures state and wait_event in one fresh snapshot (#317)."""

import os
import subprocess
import time


class Session:
    def __init__(self, appname=None, database=None):
        self.appname = appname
        self.database = database

    def __enter__(self):
        env = os.environ.copy()
        if self.appname is not None:
            env["PGAPPNAME"] = self.appname
        if self.database is not None:
            env["PGDATABASE"] = self.database
        self.process = subprocess.Popen(
            [os.environ.get("PSQL", "psql"), "-XqAt", "-v", "ON_ERROR_STOP=1"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            env=env,
        )
        self.sql("set statement_timeout = '30s'")
        return self

    def send(self, statement):
        self.process.stdin.write(statement + ";\n\\echo command_done\n")
        self.process.stdin.flush()

    def recv(self):
        rows = []
        while True:
            line = self.process.stdout.readline()
            assert line, "psql exited before the command finished"
            if line.strip() == "command_done":
                return "\n".join(rows)
            rows.append(line.strip())

    def sql(self, statement):
        self.send(statement)
        return self.recv()

    def __exit__(self, *args):
        if self.process is not None:
            try:
                self.process.stdin.close()
            except BrokenPipeError:
                pass
            self.process.wait(timeout=10)
            self.process.stdout.close()
            self.process = None


def wait_for_worker(observer, appname, expected_state, expected_event, timeout=5.0):
    deadline = time.monotonic() + timeout
    row = None
    while time.monotonic() < deadline:
        observer.sql("select pg_stat_clear_snapshot()")
        row = observer.sql(
            "select coalesce(state, '') || '|' || coalesce(wait_event, '') "
            f"from pg_stat_activity where application_name = '{appname}'"
        )
        if row == f"{expected_state}|{expected_event}":
            return
        time.sleep(0.05)
    raise AssertionError(
        f"worker {appname} did not reach {expected_state}|{expected_event}; last={row!r}"
    )


def main():
    appname = "ash_317_snapshot_worker"
    with (
        Session(appname=appname) as worker,
        Session() as sampler,
        Session() as observer,
    ):
        worker_pid = int(worker.sql("select pg_backend_pid()"))
        observer.sql(
            "truncate ash.sample, ash.rollup_1m, ash.rollup_1h; "
            "update ash.config set sampling_enabled = true, "
            "include_bg_workers = false, sample_interval = interval '1 second'"
        )

        # Structural check: take_sample() must clear the stats snapshot and read
        # pg_stat_activity exactly once (ignoring comments).
        observer.sql(
            r"""
            do $$
            declare
              v_def text := lower(pg_get_functiondef('ash.take_sample()'::regprocedure));
              v_no_comments text;
              v_reads int;
            begin
              v_no_comments := regexp_replace(v_def, '/\*.*?\*/', ' ', 'gs');
              v_no_comments := regexp_replace(v_no_comments, '--[^\n]*', ' ', 'g');
              select count(*) into v_reads
              from regexp_matches(v_no_comments, '\yfrom\s+pg_stat_activity\y', 'g');
              assert v_reads = 1,
                format('#317: expected exactly 1 pg_stat_activity scan, got %s', v_reads);
              assert v_no_comments ~ '\ypg_stat_clear_snapshot\s*\(\)',
                '#317: take_sample() must call pg_stat_clear_snapshot()';
            end $$
            """
        )

        # Behavioral check (#317): worker starts idle in transaction so sampler's
        # first pg_stat_activity read in the transaction caches state='idle in transaction'.
        worker.sql("begin; select 1")
        wait_for_worker(observer, appname, "idle in transaction", "ClientRead")

        sampler.sql("begin")
        cached = sampler.sql(
            "select state || '|' || coalesce(wait_event, '') "
            f"from pg_stat_activity where pid = {worker_pid}"
        )
        assert cached == "idle in transaction|ClientRead", (
            f"precondition failed: expected idle in transaction|ClientRead, got {cached!r}"
        )

        # Transition worker to active + Timeout:PgSleep while sampler keeps its tx open.
        worker.send("select pg_sleep(10)")
        try:
            wait_for_worker(observer, appname, "active", "PgSleep")
            rows_inserted = int(sampler.sql("select ash.take_sample()"))
            assert rows_inserted >= 1, f"expected >= 1 sample row, got {rows_inserted}"
            sampler.sql("commit")
        finally:
            observer.sql(f"select pg_cancel_backend({worker_pid})")
            # Drain the canceled command so the worker exits cleanly.
            worker.process.stdin.close()
            worker.process.wait(timeout=10)
            worker.process.stdout.close()
            worker.process = None

        # Recorded sample must pair state='active' with Timeout:PgSleep, never the
        # stale 'idle in transaction' state with Timeout:PgSleep.
        pairs = observer.sql(
            """
            with decoded as (
              select -s.data[i] as wait_id, s.data[i + 1] as backends
              from ash.sample as s
              cross join lateral generate_subscripts(s.data, 1) as i
              where s.data[i] < 0
            )
            select m.state || '|' || m.type || ':' || m.event || '|' || sum(d.backends)
            from decoded as d
            join ash.wait_event_map as m on m.id = d.wait_id
            group by m.state, m.type, m.event
            order by m.state, m.type, m.event
            """
        )
        pair_lines = [line for line in pairs.splitlines() if line]
        assert any(line.startswith("active|Timeout:PgSleep|") for line in pair_lines), (
            f"#317: expected active|Timeout:PgSleep in sample, got {pair_lines!r}"
        )
        assert not any(
            line.startswith("idle in transaction|Timeout:PgSleep|")
            for line in pair_lines
        ), f"#317: stale idle-in-transaction state paired with PgSleep: {pair_lines!r}"

    # Multi-database check from the single pg_stat_activity scan.
    with Session() as probe:
        current_db = probe.sql("select current_database()")
    other_db = "template1" if current_db == "postgres" else "postgres"
    with (
        Session(appname="ash_317_db1") as w1,
        Session(appname="ash_317_db2", database=other_db) as w2,
        Session() as sampler,
    ):
        sampler.sql("truncate ash.sample")
        w1.sql("begin; select 1")
        w2.sql("begin; select 1")
        wait_for_worker(sampler, "ash_317_db1", "idle in transaction", "ClientRead")
        wait_for_worker(sampler, "ash_317_db2", "idle in transaction", "ClientRead")
        inserted = int(sampler.sql("select ash.take_sample()"))
        assert inserted >= 2, (
            f"#317 multi-db: expected >= 2 database sample rows, got {inserted}"
        )
        distinct_dbs = int(sampler.sql("select count(distinct datid) from ash.sample"))
        assert distinct_dbs >= 2, (
            f"#317 multi-db: expected >= 2 distinct datids in ash.sample, got {distinct_dbs}"
        )
        w1.sql("rollback")
        w2.sql("rollback")

    # Aborted-transaction state + debug_logging + include_bg_workers check on the
    # single-snapshot path (use psql without ON_ERROR_STOP so 1/0 leaves the
    # backend idle in transaction (aborted)).
    with Session() as sampler:
        sampler.sql(
            "truncate ash.sample; "
            "update ash.config set include_bg_workers = true, debug_logging = true"
        )
    env = os.environ.copy()
    env["PGAPPNAME"] = "ash_317_aborted"
    aborted = subprocess.Popen(
        [os.environ.get("PSQL", "psql"), "-XqAt"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
        env=env,
    )
    try:
        aborted.stdin.write("begin;\nselect 1/0;\n\\echo ready\n")
        aborted.stdin.flush()
        while True:
            line = aborted.stdout.readline()
            assert line, "aborted worker exited unexpectedly"
            if line.strip() == "ready":
                break
        with Session() as sampler:
            wait_for_worker(
                sampler, "ash_317_aborted", "idle in transaction (aborted)", "ClientRead"
            )
            inserted = int(sampler.sql("select ash.take_sample()"))
            assert inserted >= 1, (
                f"#317 aborted tx: expected >= 1 sample row, got {inserted}"
            )
            aborted_rows = int(
                sampler.sql(
                    """
                    with decoded as (
                      select -s.data[i] as wait_id, s.data[i + 1] as backends
                      from ash.sample as s
                      cross join lateral generate_subscripts(s.data, 1) as i
                      where s.data[i] < 0
                    )
                    select coalesce(sum(d.backends), 0)
                    from decoded as d
                    join ash.wait_event_map as m on m.id = d.wait_id
                    where m.state = 'idle in transaction (aborted)'
                      and m.type = 'Client'
                      and m.event = 'ClientRead'
                    """
                )
            )
            assert aborted_rows >= 1, (
                f"#317 aborted tx: expected idle in transaction (aborted)|Client:ClientRead, got {aborted_rows}"
            )
    finally:
        try:
            aborted.stdin.write("rollback;\n\\q\n")
            aborted.stdin.flush()
            aborted.stdin.close()
        except BrokenPipeError:
            pass
        try:
            aborted.wait(timeout=10)
        except subprocess.TimeoutExpired:
            aborted.kill()
            aborted.wait(timeout=5)
        aborted.stdout.close()
        with Session() as cleanup:
            cleanup.sql(
                "update ash.config set include_bg_workers = false, debug_logging = false"
            )

    print("PASS: take_sample() single fresh snapshot and multi-db encoding (#317)")


if __name__ == "__main__":
    main()
