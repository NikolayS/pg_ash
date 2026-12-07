#!/usr/bin/env bash
# Issue #124: legacy canonical migrations (1.0->1.1, 1.1->1.2, 1.2->1.3,
# 1.3->1.4) must enforce ON_ERROR_ROLLBACK off, ON_ERROR_STOP on, and
# transactional atomicity so mid-migration errors fail nonzero and roll back
# every prior statement (including early version stamps).

set -Eeuo pipefail
IFS=$'\n\t'

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
readonly SCRIPT_DIR
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
readonly REPO_ROOT

PGHOST="${PGHOST:-localhost}"
PGPORT="${PGPORT:-5432}"
PGUSER="${PGUSER:-postgres}"
export PGHOST PGPORT PGUSER PAGER=cat

readonly DB_PREFIX="ash_leg_atom_${BASHPID:-$$}"
readonly DB_10_CANON="${DB_PREFIX}_10c"
readonly DB_10_ROOT="${DB_PREFIX}_10r"
readonly DB_11="${DB_PREFIX}_11"
readonly DB_12="${DB_PREFIX}_12"
readonly DB_HAPPY="${DB_PREFIX}_ok"

psql_admin() {
  psql --no-psqlrc --set=ON_ERROR_STOP=1 --dbname=postgres "$@"
}

psql_q() {
  local db="$1"; shift
  psql --no-psqlrc --tuples-only --no-align --set=ON_ERROR_STOP=1 --dbname="${db}" --command="$*"
}

cleanup() {
  local db
  for db in "${DB_10_CANON}" "${DB_10_ROOT}" "${DB_11}" "${DB_12}" "${DB_HAPPY}"; do
    psql_admin --command="drop database if exists ${db} with (force);" >/dev/null 2>&1 || true
  done
}
trap cleanup EXIT

fail() {
  printf 'FAIL: %s\n' "$*" >&2
  exit 1
}

recreate_db() {
  local db="$1"
  psql_admin --command="drop database if exists ${db} with (force);" >/dev/null
  psql_admin --command="create database ${db};" >/dev/null
}

# 1. 1.0 -> 1.1 canonical (with caller ON_ERROR_STOP=0 and ON_ERROR_ROLLBACK=on)
recreate_db "${DB_10_CANON}"
psql --no-psqlrc --set=ON_ERROR_STOP=1 --dbname="${DB_10_CANON}" \
  --file="${REPO_ROOT}/sql/ash-1.0.sql" >/dev/null
before_hash="$(psql_q "${DB_10_CANON}" "select md5(pg_get_functiondef('ash.take_sample()'::regprocedure));")"
psql --no-psqlrc --set=ON_ERROR_STOP=1 --dbname="${DB_10_CANON}" --command="
  drop function ash._pg_cron_available();
  create function ash._pg_cron_available() returns integer language sql as 'select 0';
" >/dev/null

set +e
psql --no-psqlrc --set=ON_ERROR_STOP=0 --set=ON_ERROR_ROLLBACK=on \
  --dbname="${DB_10_CANON}" \
  --file="${REPO_ROOT}/sql/migrations/ash-1.0-to-1.1.sql" >/dev/null 2>&1
rc=$?
set -e
[[ "${rc}" -ne 0 ]] || fail "1.0->1.1 canonical exited 0 despite mid-migration error"
after_hash="$(psql_q "${DB_10_CANON}" "select md5(pg_get_functiondef('ash.take_sample()'::regprocedure));")"
[[ "${before_hash}" == "${after_hash}" ]] || fail "1.0->1.1 canonical committed ash.take_sample() change before error"
has_ver="$(psql_q "${DB_10_CANON}" "select exists (select 1 from information_schema.columns where table_schema='ash' and table_name='config' and column_name='version');")"
[[ "${has_ver}" == "f" ]] || fail "1.0->1.1 canonical left ash.config.version behind after rollback"

# 2. 1.0 -> 1.1 root wrapper
recreate_db "${DB_10_ROOT}"
psql --no-psqlrc --set=ON_ERROR_STOP=1 --dbname="${DB_10_ROOT}" \
  --file="${REPO_ROOT}/sql/ash-1.0.sql" >/dev/null
before_hash="$(psql_q "${DB_10_ROOT}" "select md5(pg_get_functiondef('ash.take_sample()'::regprocedure));")"
psql --no-psqlrc --set=ON_ERROR_STOP=1 --dbname="${DB_10_ROOT}" --command="
  drop function ash._pg_cron_available();
  create function ash._pg_cron_available() returns integer language sql as 'select 0';
" >/dev/null

set +e
psql --no-psqlrc --dbname="${DB_10_ROOT}" \
  --file="${REPO_ROOT}/sql/ash-1.0-to-1.1.sql" >/dev/null 2>&1
rc=$?
set -e
[[ "${rc}" -ne 0 ]] || fail "1.0->1.1 root wrapper exited 0 despite mid-migration error"
after_hash="$(psql_q "${DB_10_ROOT}" "select md5(pg_get_functiondef('ash.take_sample()'::regprocedure));")"
[[ "${before_hash}" == "${after_hash}" ]] || fail "1.0->1.1 root wrapper committed ash.take_sample() change before error"

# 3. 1.1 -> 1.2 canonical (error after the version stamp must roll back version to 1.1)
recreate_db "${DB_11}"
psql --no-psqlrc --set=ON_ERROR_STOP=1 --dbname="${DB_11}" \
  --file="${REPO_ROOT}/sql/ash-1.0.sql" >/dev/null
psql --no-psqlrc --set=ON_ERROR_STOP=1 --dbname="${DB_11}" \
  --file="${REPO_ROOT}/sql/migrations/ash-1.0-to-1.1.sql" >/dev/null
psql --no-psqlrc --set=ON_ERROR_STOP=1 --dbname="${DB_11}" --command="
  create function ash.uninstall(text) returns integer language sql as 'select 0';
" >/dev/null

set +e
psql --no-psqlrc --set=ON_ERROR_STOP=0 --set=ON_ERROR_ROLLBACK=on \
  --dbname="${DB_11}" \
  --file="${REPO_ROOT}/sql/migrations/ash-1.1-to-1.2.sql" >/dev/null 2>&1
rc=$?
set -e
[[ "${rc}" -ne 0 ]] || fail "1.1->1.2 canonical exited 0 despite mid-migration error"
state11="$(psql_q "${DB_11}" "select version || '|' || (select value from ash.status() where metric = 'version') || '|' || (to_regprocedure('ash.uninstall()') is not null) from ash.config;")"
[[ "${state11}" == "1.1|1.1|true" ]] || fail "1.1->1.2 rollback left unexpected state: ${state11}"

# 4. 1.2 -> 1.3 canonical (error after the version stamp must roll back version & debug_logging)
recreate_db "${DB_12}"
psql --no-psqlrc --set=ON_ERROR_STOP=1 --dbname="${DB_12}" \
  --file="${REPO_ROOT}/sql/ash-1.0.sql" >/dev/null
psql --no-psqlrc --set=ON_ERROR_STOP=1 --dbname="${DB_12}" \
  --file="${REPO_ROOT}/sql/migrations/ash-1.0-to-1.1.sql" >/dev/null
psql --no-psqlrc --set=ON_ERROR_STOP=1 --dbname="${DB_12}" \
  --file="${REPO_ROOT}/sql/migrations/ash-1.1-to-1.2.sql" >/dev/null
psql --no-psqlrc --set=ON_ERROR_STOP=1 --dbname="${DB_12}" --command="
  create function ash.set_debug_logging(boolean) returns integer language sql as 'select 0';
" >/dev/null

set +e
psql --no-psqlrc --set=ON_ERROR_STOP=0 --set=ON_ERROR_ROLLBACK=on \
  --dbname="${DB_12}" \
  --file="${REPO_ROOT}/sql/migrations/ash-1.2-to-1.3.sql" >/dev/null 2>&1
rc=$?
set -e
[[ "${rc}" -ne 0 ]] || fail "1.2->1.3 canonical exited 0 despite mid-migration error"
state12="$(psql_q "${DB_12}" "select version || '|' || exists (select 1 from information_schema.columns where table_schema='ash' and table_name='config' and column_name='debug_logging') from ash.config;")"
[[ "${state12}" == "1.2|false" ]] || fail "1.2->1.3 rollback left unexpected state: ${state12}"

# 5. Happy-path canonical chain 1.0 -> 1.1 -> 1.2 -> 1.3 -> 1.4
recreate_db "${DB_HAPPY}"
psql --no-psqlrc --dbname="${DB_HAPPY}" --file="${REPO_ROOT}/sql/ash-1.0.sql" >/dev/null
psql --no-psqlrc --dbname="${DB_HAPPY}" --file="${REPO_ROOT}/sql/migrations/ash-1.0-to-1.1.sql" >/dev/null
psql --no-psqlrc --dbname="${DB_HAPPY}" --file="${REPO_ROOT}/sql/migrations/ash-1.1-to-1.2.sql" >/dev/null
psql --no-psqlrc --dbname="${DB_HAPPY}" --file="${REPO_ROOT}/sql/migrations/ash-1.2-to-1.3.sql" >/dev/null
psql --no-psqlrc --dbname="${DB_HAPPY}" --file="${REPO_ROOT}/sql/migrations/ash-1.3-to-1.4.sql" >/dev/null

printf 'Issue #124 legacy canonical migration atomicity PASSED\n'
