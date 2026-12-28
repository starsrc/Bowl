#!/usr/bin/env bash
set -euo pipefail

BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common/lib.sh
source "${BENCH_DIR}/common/lib.sh"

ALL_SUITES="pjdfstest fio mdtest juicefs-bench lifecycle storage prism"
SUITES="${SUITES:-${ALL_SUITES}}"

BENCH_OBS_DIR="${BENCH_RESULTS_DIR}/obs"
BENCH_OBS_SAMPLE_INTERVAL_S="${BENCH_OBS_SAMPLE_INTERVAL_S:-5}"
BENCH_OBS_PPROF="${BENCH_OBS_PPROF:-0}"
BENCH_OBS_FLIGHT="${BENCH_OBS_FLIGHT:-0}"
BENCH_OBS_FLIGHT_ALWAYS="${BENCH_OBS_FLIGHT_ALWAYS:-0}"

SAMPLER_PID=""

stop_obs_sampler() {
  if [[ -n "${SAMPLER_PID}" ]]; then
    kill "${SAMPLER_PID}" 2>/dev/null || true
    wait "${SAMPLER_PID}" 2>/dev/null || true
    SAMPLER_PID=""
  fi
}

trap stop_obs_sampler EXIT INT TERM

file_size_bytes() {
  local path="$1"
  if [[ ! -f "${path}" ]]; then
    printf '0\n'
    return 0
  fi
  wc -c < "${path}" | tr -d '[:space:]'
}

slice_log_range() {
  local src="$1"
  local start_off="$2"
  local end_off="$3"
  local dst="$4"
  mkdir -p "$(dirname "${dst}")"
  if [[ ! -f "${src}" || "${end_off}" -le "${start_off}" ]]; then
    : > "${dst}"
    return 0
  fi
  local len=$((end_off - start_off))
  tail -c "+$((start_off + 1))" "${src}" 2>/dev/null | head -c "${len}" > "${dst}" 2>/dev/null || true
}

start_obs_sampler() {
  local out_csv="$1"
  mkdir -p "$(dirname "${out_csv}")"
  printf 'ts_utc,bowld_pid,active_sandboxes,vhostblk_inflight,vhostblk_read_ops,vhostblk_write_ops,ext4_writes,ext4_cow_faults,obj_put_ops,obj_read_ops,auto_flush_ok,auto_flush_err,shutdown_flush_ok,replay_inc,replay_fallback,pg_acquired,pg_empty_acquire,goroutines,heap_alloc_bytes,gc_cycles,rss_kb,cpu_ticks\n' > "${out_csv}"

  if [[ -z "${BOWL_ADMIN_ADDR:-}" ]]; then
    return 0
  fi

  (
    set +e
    local tmp_prom="${out_csv}.prom.tmp"
    trap 'rm -f "${tmp_prom}"; exit 0' EXIT INT TERM
    while true; do
      local ts pid rss_kb cpu_ticks
      ts="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
      pid="$(get_bowld_pid || true)"
      rss_kb="0"
      cpu_ticks="0"
      if [[ -n "${pid}" && -r "/proc/${pid}/status" ]]; then
        rss_kb="$(awk '/^VmRSS:/ {print $2; exit}' "/proc/${pid}/status" 2>/dev/null || echo 0)"
      fi
      if [[ -n "${pid}" && -r "/proc/${pid}/stat" ]]; then
        cpu_ticks="$(awk '{print $14 + $15; exit}' "/proc/${pid}/stat" 2>/dev/null || echo 0)"
      fi
      if fetch_bowld_admin_endpoint "/metrics" "${tmp_prom}" "GET" 3; then
        awk -v ts="${ts}" -v pid="${pid:-0}" -v rss="${rss_kb:-0}" -v cpu="${cpu_ticks:-0}" '
          BEGIN {
            active=0; inflight=0; vread=0; vwrite=0; ewrites=0; ecow=0;
            oput=0; oread=0; afok=0; aferr=0; sfok=0; rinc=0; rfb=0;
            pgacq=0; pgempty=0; gor=0; heap=0; gccyc=0;
          }
          /^bowl_sandboxes_active / { active=$2 }
          /^bowl_vhostblk_inflight / { inflight=$2 }
          /^bowl_vhostblk_ops_total\{op="read",result="ok"\} / { vread=$2 }
          /^bowl_vhostblk_ops_total\{op="write",result="ok"\} / { vwrite=$2 }
          /^bowl_ext4blk_writes_total / { ewrites=$2 }
          /^bowl_ext4blk_cow_faults_total / { ecow=$2 }
          /^bowl_objectstore_ops_total\{op="put",result="ok"\} / { oput=$2 }
          /^bowl_objectstore_ops_total\{op="read_at",result="ok"\} / { oread+=$2 }
          /^bowl_objectstore_ops_total\{op="read_batch",result="ok"\} / { oread+=$2 }
          /^bowl_sandbox_flushes_total\{kind="auto",result="ok"\} / { afok=$2 }
          /^bowl_sandbox_flushes_total\{kind="auto",result="error"\} / { aferr=$2 }
          /^bowl_sandbox_flushes_total\{kind="shutdown",result="ok"\} / { sfok=$2 }
          /^bowl_volume_replay_total\{mode="incremental"\} / { rinc=$2 }
          /^bowl_volume_replay_total\{mode="full_fallback"\} / { rfb=$2 }
          /^bowl_pgx_pool_acquired_conns / { pgacq=$2 }
          /^bowl_pgx_pool_empty_acquire_total / { pgempty=$2 }
          /^bowl_go_goroutines / { gor=$2 }
          /^bowl_go_heap_alloc_bytes / { heap=$2 }
          /^bowl_go_gc_cycles_total / { gccyc=$2 }
          END {
            printf "%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s\n",
              ts, pid, active, inflight, vread, vwrite, ewrites, ecow,
              oput, oread, afok, aferr, sfok, rinc, rfb,
              pgacq, pgempty, gor, heap, gccyc, rss, cpu;
          }
        ' "${tmp_prom}" >> "${out_csv}" 2>/dev/null || true
      fi
      sleep "${BENCH_OBS_SAMPLE_INTERVAL_S}"
    done
  ) &
  SAMPLER_PID=$!
}

capture_pg_snapshot() {
  local out_file="$1"
  mkdir -p "$(dirname "${out_file}")"
  if ! command -v psql >/dev/null 2>&1 || [[ -z "${BOWL_DATABASE_URL:-}" ]]; then
    return 0
  fi
  {
    printf '# pg_snapshot_utc=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    printf '\n## layer.pending_object_deletes\n'
    psql "${BOWL_DATABASE_URL}" -X -P pager=off -c \
      "SELECT count(*) AS pending_count, min(created_at_ns) AS oldest_ns, max(created_at_ns) AS newest_ns FROM layer.pending_object_deletes;" \
      2>&1 || true

    printf '\n## volume.layer_cache_pending_object_deletes\n'
    psql "${BOWL_DATABASE_URL}" -X -P pager=off -c \
      "SELECT count(*) AS pending_count FROM volume.layer_cache_pending_object_deletes;" \
      2>&1 || true

    printf '\n## volume.branches\n'
    psql "${BOWL_DATABASE_URL}" -X -P pager=off -c \
      "SELECT count(*) AS total_branches, count(*) FILTER (WHERE upper_layer_id <> '') AS with_upper, COALESCE(sum(upper_bytes), 0) AS total_upper_bytes FROM volume.branches;" \
      2>&1 || true

    printf '\n## volume.mounts\n'
    psql "${BOWL_DATABASE_URL}" -X -P pager=off -c \
      "SELECT mode, count(*) AS total_rows, count(*) FILTER (WHERE expires_at_ns > (extract(epoch from now()) * 1000000000)::bigint) AS active_rows FROM volume.mounts GROUP BY mode ORDER BY mode;" \
      2>&1 || true

    printf '\n## pg_stat_user_tables\n'
    psql "${BOWL_DATABASE_URL}" -X -P pager=off -c \
      "SELECT schemaname || '.' || relname AS table_name, n_live_tup, n_dead_tup, pg_total_relation_size(relid) AS total_bytes, pg_size_pretty(pg_total_relation_size(relid)) AS total_pretty FROM pg_stat_user_tables ORDER BY pg_total_relation_size(relid) DESC LIMIT 15;" \
      2>&1 || true
  } > "${out_file}" 2>&1 || true
}

capture_pprof_snapshots() {
  local suite="$1"
  if [[ "$(normalize_bool "${BENCH_OBS_PPROF}")" != "true" || -z "${BOWL_ADMIN_ADDR:-}" ]]; then
    return 0
  fi
  local pprof_dir="${BENCH_OBS_DIR}/pprof"
  mkdir -p "${pprof_dir}"
  fetch_bowld_admin_endpoint "/debug/pprof/heap" "${pprof_dir}/${suite}_heap.pb.gz" "GET" 15 || true
  fetch_bowld_admin_endpoint "/debug/pprof/goroutine" "${pprof_dir}/${suite}_goroutine.pb.gz" "GET" 15 || true
}

capture_flight_recorder() {
  local suite="$1"
  local rc="$2"
  if [[ "$(normalize_bool "${BENCH_OBS_FLIGHT}")" != "true" || -z "${BOWL_ADMIN_ADDR:-}" ]]; then
    return 0
  fi
  if [[ "${rc}" -eq 0 && "$(normalize_bool "${BENCH_OBS_FLIGHT_ALWAYS}")" != "true" ]]; then
    return 0
  fi
  local trace_dir="${BENCH_OBS_DIR}/traces"
  mkdir -p "${trace_dir}"
  if ! fetch_bowld_admin_endpoint "/debug/flight-recorder" "${trace_dir}/${suite}_flight.out" "POST" 15; then
    log_info "flight recorder capture skipped for ${suite} (disabled or cooldown)"
  fi
}

suite_direct_io_mode() {
  local suite="$1"
  case "${suite}" in
    fio)
      normalize_bool "${FIO_BLOCK_DIRECT_IO:-true}"
      ;;
    prism)
      normalize_bool "${PRISM_BLOCK_DIRECT_IO:-false}"
      ;;
    *)
      normalize_bool "${BENCH_DEFAULT_BLOCK_DIRECT_IO:-false}"
      ;;
  esac
}

record_suite_run() {
  local suite="$1" rc="$2" dur="$3"
  local tsv="${BENCH_RESULTS_DIR}/suite_runs.tsv"
  local tmp="${tsv}.tmp"
  touch "${tsv}"
  awk -F'\t' -v s="${suite}" 'NF > 0 && $1 != s' "${tsv}" > "${tmp}"
  printf '%s\t%d\t%d\n' "${suite}" "${rc}" "${dur}" >> "${tmp}"
  mv "${tmp}" "${tsv}"
}

run_suite() {
  local suite="$1"
  local start_ts end_ts rc=0
  local suite_direct_io
  suite_direct_io="$(suite_direct_io_mode "${suite}")"

  local metrics_dir="${BENCH_OBS_DIR}/metrics"
  local logs_dir="${BENCH_OBS_DIR}/logs"
  local ts_dir="${BENCH_OBS_DIR}/timeseries"
  local pg_dir="${BENCH_OBS_DIR}/pg"
  mkdir -p "${metrics_dir}" "${logs_dir}" "${ts_dir}" "${pg_dir}"

  local metrics_before="${metrics_dir}/${suite}_before.prom"
  local metrics_after="${metrics_dir}/${suite}_after.prom"
  local metrics_json="${BENCH_RESULTS_DIR}/${suite}_metrics.json"
  local metrics_md="${BENCH_RESULTS_DIR}/${suite}_metrics.md"
  local suite_log="${logs_dir}/${suite}_bowld.jsonl"
  local suite_ts="${ts_dir}/${suite}.csv"
  local suite_pg="${pg_dir}/${suite}_after.txt"
  rm -f "${metrics_before}" "${metrics_after}" "${metrics_json}" "${metrics_md}" "${suite_log}" "${suite_ts}" "${suite_pg}"

  # Align bowld direct-io mode BEFORE taking before-metrics baseline so suite startup doesn't restart bowld mid-suite.
  BOWL_VOLUME_BLOCK_DIRECT_IO="${suite_direct_io}" ensure_bowld_running

  local pid_before log_offset_before
  pid_before="$(get_bowld_pid || true)"
  log_offset_before="$(file_size_bytes "${BOWLD_LOG_FILE}")"

  if [[ -n "${BOWL_ADMIN_ADDR:-}" ]]; then
    fetch_bowld_metrics "${metrics_before}" || true
  fi
  start_obs_sampler "${suite_ts}"

  start_ts="$(date +%s)"
  log_info "=== starting suite: ${suite} (block_direct_io=${suite_direct_io}, bowld_pid=${pid_before:-unknown}) ==="

  case "${suite}" in
    pjdfstest|fio|mdtest|juicefs-bench|prism)
      BOWL_VOLUME_BLOCK_DIRECT_IO="${suite_direct_io}" "${BENCH_DIR}/${suite}/run.sh" || rc=$?
      ;;
    lifecycle|storage)
      BOWL_VOLUME_BLOCK_DIRECT_IO="${suite_direct_io}" python3 "${BENCH_DIR}/${suite}/run.py" || rc=$?
      ;;
    *)
      log_err "unknown benchmark suite: ${suite}"
      rc=2
      ;;
  esac

  end_ts="$(date +%s)"
  stop_obs_sampler

  local pid_after log_offset_after
  pid_after="$(get_bowld_pid || true)"
  log_offset_after="$(file_size_bytes "${BOWLD_LOG_FILE}")"
  slice_log_range "${BOWLD_LOG_FILE}" "${log_offset_before}" "${log_offset_after}" "${suite_log}"

  if [[ -n "${BOWL_ADMIN_ADDR:-}" ]]; then
    fetch_bowld_metrics "${metrics_after}" || true
    if [[ -s "${metrics_after}" ]]; then
      local diff_args=("${metrics_before}" "${metrics_after}" "${metrics_json}" "${metrics_md}" --suite "${suite}")
      if [[ -z "${pid_before}" || "${pid_before}" != "${pid_after}" || ! -s "${metrics_before}" ]]; then
        log_info "bowld PID changed during ${suite} (${pid_before:-none} -> ${pid_after:-none}); computing metrics with --reset-baseline"
        diff_args+=(--reset-baseline)
      fi
      if ! python3 "${BENCH_DIR}/common/metrics_diff.py" "${diff_args[@]}"; then
        log_info "metrics diff failed for suite ${suite} (non-fatal)"
        rm -f "${metrics_json}" "${metrics_md}"
      fi
    fi
  fi

  capture_pg_snapshot "${suite_pg}"
  capture_pprof_snapshots "${suite}"
  capture_flight_recorder "${suite}" "${rc}"

  local dur=$((end_ts - start_ts))
  if [[ "${rc}" -eq 0 ]]; then
    log_info "=== completed suite: ${suite} (${dur}s) ==="
  else
    log_err "=== FAILED suite: ${suite} (exit=${rc}, ${dur}s) ==="
  fi
  record_suite_run "${suite}" "${rc}" "${dur}"
  return "${rc}"
}

build_summary() {
  local summary_md="${BENCH_RESULTS_DIR}/SUMMARY.md"
  local status_json="${BENCH_RESULTS_DIR}/summary_status.json"

  {
    printf '# Bowl Filesystem Benchmark Summary\n\n'
    printf 'Generated at (UTC): `%s`\n\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    if [[ -f "${BENCH_RESULTS_DIR}/machine_spec.md" ]]; then
      cat "${BENCH_RESULTS_DIR}/machine_spec.md"
      printf '\n'
    fi

    printf '## Suite Execution Overview\n\n'
    printf '| Suite | Status | Duration (s) |\n'
    printf '| --- | --- | ---: |\n'
    while IFS=$'\t' read -r s rc dur; do
      [[ -z "${s}" ]] && continue
      local st="PASS"
      [[ "${rc}" -ne 0 ]] && st="FAIL (exit ${rc})"
      printf '| `%s` | %s | %s |\n' "${s}" "${st}" "${dur}"
    done < "${BENCH_RESULTS_DIR}/suite_runs.tsv"
    printf '\n'

    local suite summary_suites=""
    for suite in ${ALL_SUITES} ${SUITES}; do
      case " ${summary_suites} " in
        *" ${suite} "*) ;;
        *) summary_suites="${summary_suites:+${summary_suites} }${suite}" ;;
      esac
    done
    for suite in ${summary_suites}; do
      if [[ -f "${BENCH_RESULTS_DIR}/${suite}.md" ]]; then
        cat "${BENCH_RESULTS_DIR}/${suite}.md"
        printf '\n'
      fi
      if [[ -f "${BENCH_RESULTS_DIR}/${suite}_metrics.md" ]]; then
        cat "${BENCH_RESULTS_DIR}/${suite}_metrics.md"
        printf '\n'
      fi
    done
  } > "${summary_md}"

  python3 - "${BENCH_RESULTS_DIR}/suite_runs.tsv" "${status_json}" <<'PY'
import json
import sys

tsv_path, out_path = sys.argv[1], sys.argv[2]
rows = []
with open(tsv_path, encoding="utf-8") as f:
    for line in f:
        line = line.strip()
        if not line:
            continue
        suite, rc, dur = line.split("\t")
        rows.append({"suite": suite, "exit_code": int(rc), "duration_s": int(dur)})
with open(out_path, "w", encoding="utf-8") as f:
    json.dump({"suites": rows, "all_passed": all(r["exit_code"] == 0 for r in rows)}, f, indent=2)
    f.write("\n")
PY

  log_info "combined benchmark summary written to ${summary_md}"
}

main() {
  mkdir -p "${BENCH_RESULTS_DIR}" "${BENCH_OBS_DIR}/logs"
  touch "${BENCH_RESULTS_DIR}/suite_runs.tsv"

  load_volumes_env
  ensure_bowld_running
  collect_machine_spec "${BENCH_RESULTS_DIR}"

  local overall_rc=0 suite
  for suite in ${SUITES}; do
    if ! run_suite "${suite}"; then
      overall_rc=1
    fi
  done

  if [[ -f "${BOWLD_LOG_FILE}" ]]; then
    cp -f "${BOWLD_LOG_FILE}" "${BENCH_OBS_DIR}/logs/bowld.jsonl" 2>/dev/null || true
  fi

  build_summary

  if [[ -f "${BENCH_DIR}/common/analyze_obs.py" ]]; then
    if ! python3 "${BENCH_DIR}/common/analyze_obs.py" "${BENCH_RESULTS_DIR}" "${BENCH_RESULTS_DIR}/OBS_REPORT.md"; then
      log_info "analyze_obs.py failed (non-fatal)"
    fi
  fi

  exit "${overall_rc}"
}

main "$@"
