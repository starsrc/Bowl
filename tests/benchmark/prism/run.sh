#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export BOWL_VOLUME_BLOCK_DIRECT_IO="${PRISM_BLOCK_DIRECT_IO:-false}"
# shellcheck source=../common/lib.sh
source "${SCRIPT_DIR}/../common/lib.sh"

PRISM_VENV_DIR="${PRISM_VENV_DIR:-/opt/bench/prism-venv}"
PRISM_BIN="${PRISM_BIN:-${PRISM_VENV_DIR}/bin/prism}"
PRISM_CASES_FILE="${PRISM_CASES_FILE:-${SCRIPT_DIR}/cases.tsv}"
PRISM_REPEATS="${PRISM_REPEATS:-3}"
PRISM_TIERS="${PRISM_TIERS:-A B}"
PRISM_ENABLE_CONDA="${PRISM_ENABLE_CONDA:-0}"
PRISM_CONDA_SPEC="${PRISM_CONDA_SPEC:-}"
PRISM_CASE_TIMEOUT_S="${PRISM_CASE_TIMEOUT_S:-300}"
PRISM_CASES="${PRISM_CASES:-}"
PRISM_GENERATE_REPORT="${PRISM_GENERATE_REPORT:-1}"
GLOO_SOCKET_IFNAME="${GLOO_SOCKET_IFNAME:-lo}"

if [[ "${PRISM_ENABLE_CONDA}" == "1" ]]; then
  case " ${PRISM_TIERS} " in
    *" C "*) ;;
    *) PRISM_TIERS="${PRISM_TIERS} C" ;;
  esac
fi

SB_WORK="/bench/work/prism"
RUN_TS="$(date +%s)"
SB_ID="sb-bench-prism-${RUN_TS}"
SB_BRANCH="bench-prism-${RUN_TS}"
SB_CREATED=0

LOG_DIR="${BENCH_RESULTS_DIR}/raw/prism"
rm -rf "${LOG_DIR}"
mkdir -p "${LOG_DIR}/sandbox"

cleanup() {
  set +e
  if [[ "${SB_CREATED}" -eq 1 ]]; then
    sb_cleanup "${SB_ID}" "${BENCH_BASE_VOL_ID}" "${SB_BRANCH}"
  fi
  sync
}
trap cleanup EXIT INT TERM

ensure_bowld_running
load_volumes_env
mkdir -p "${BENCH_RESULTS_DIR}"

if [[ ! -x "${PRISM_BIN}" ]]; then
  log_err "PRISM binary not found at ${PRISM_BIN} (run tests/benchmark/common/setup_host.sh first)"
  exit 1
fi

PRISM_VERSION="$("${PRISM_BIN}" --version 2>/dev/null | head -n1 || echo "unknown")"

tier_enabled() {
  local tier="$1"
  case " ${PRISM_TIERS} " in
    *" ${tier} "*) return 0 ;;
    *) return 1 ;;
  esac
}

case_selected() {
  local cid="$1" sc="$2"
  if [[ -z "${PRISM_CASES}" ]]; then
    return 0
  fi
  local norm=" ${PRISM_CASES//,/ } "
  case "${norm}" in
    *" ${cid} "*|*" ${sc} "*) return 0 ;;
    *) return 1 ;;
  esac
}

write_skip_marker() {
  local path="$1" cid="$2" sc="$3" reason="$4"
  python3 - "${path}" "${cid}" "${sc}" "${reason}" <<'PY'
import json, sys
out, cid, sc, reason = sys.argv[1:5]
with open(out, "w", encoding="utf-8") as f:
    json.dump({"case_id": cid, "scenario": sc, "status": "skipped", "reason": reason}, f, indent=2)
    f.write("\n")
PY
}

write_runner_error() {
  local path="$1" cid="$2" sc="$3" rc="$4" err_log="$5"
  python3 - "${path}" "${cid}" "${sc}" "${rc}" "${err_log}" <<'PY'
import json, pathlib, sys
out, cid, sc, rc_s, err_log = sys.argv[1:6]
rc = int(rc_s)
msg = ""
p = pathlib.Path(err_log)
if p.exists():
    lines = [ln.strip() for ln in p.read_text(encoding="utf-8", errors="replace").splitlines() if ln.strip()]
    msg = "; ".join(lines[-5:])[:500]
kind = "timeout" if rc == 124 else "runner_error"
if not msg:
    msg = f"prism exited with code {rc} without writing a record"
with open(out, "w", encoding="utf-8") as f:
    json.dump(
        {
            "case_id": cid,
            "scenario": sc,
            "status": "failed",
            "exit_code": rc,
            "error": {"kind": kind, "message": msg},
            "phases": [],
            "semantics": [],
        },
        f,
        indent=2,
    )
    f.write("\n")
PY
}

is_valid_json() {
  local path="$1"
  [[ -s "${path}" ]] && python3 -c "import json, sys; json.load(open(sys.argv[1], encoding='utf-8'))" "${path}" >/dev/null 2>&1
}

skip_reason_for_case() {
  local tier="$1" has_torch="$2" has_conda="$3"
  if ! tier_enabled "${tier}"; then
    printf 'tier %s disabled (PRISM_TIERS=%s)' "${tier}" "${PRISM_TIERS}"
    return 0
  fi
  if [[ "${tier}" == "B" && "${has_torch}" -ne 1 ]]; then
    printf 'missing optional dependency: torch/numpy'
    return 0
  fi
  if [[ "${tier}" == "C" && "${has_conda}" -ne 1 ]]; then
    printf 'requires conda + offline PRISM_CONDA_SPEC'
    return 0
  fi
  return 1
}

run_case_sandbox() {
  local cid="$1" family="$2" tier="$3" sc="$4" ranks="$5" params="$6"
  local reason
  if reason="$(skip_reason_for_case "${tier}" "${GUEST_HAS_TORCH}" "${GUEST_HAS_CONDA}")"; then
    echo "[prism][sandbox] SKIP ${cid} (${sc}): ${reason}"
    write_skip_marker "${LOG_DIR}/sandbox/${cid}.skip.meta" "${cid}" "${sc}" "${reason}"
    return 0
  fi

  local set_args_q=""
  if [[ -n "${params}" && "${params}" != "-" ]]; then
    local kv
    for kv in ${params}; do
      set_args_q+=" --set $(printf '%q' "${kv}")"
    done
  fi
  if [[ "${sc}" == "workflow.conda" && -n "${PRISM_CONDA_SPEC}" ]]; then
    set_args_q+=" --set $(printf '%q' "spec=${PRISM_CONDA_SPEC}")"
  fi

  local rep
  for rep in $(seq 1 "${PRISM_REPEATS}"); do
    local work_dir="${SB_WORK}/${cid}_r${rep}"
    local rec_out="${LOG_DIR}/sandbox/${cid}__r${rep}.json"
    local err_out="${LOG_DIR}/sandbox/${cid}__r${rep}.err.meta"
    local err_log="${LOG_DIR}/sandbox/${cid}__r${rep}.stderr.log"

    drop_caches_sandbox "${SB_ID}"
    echo "[prism][sandbox] Running ${cid} (${sc}, ranks=${ranks}, rep=${rep}/${PRISM_REPEATS})..."

    local cmd_body
    if [[ "${ranks}" -gt 1 ]]; then
      cmd_body="'${PRISM_BIN}' launch --ranks '${ranks}' -- '${PRISM_BIN}' run '${sc}' --target '${work_dir}'${set_args_q} --out /tmp/prism-out"
    else
      cmd_body="'${PRISM_BIN}' run '${sc}' --target '${work_dir}'${set_args_q} --out /tmp/prism-out"
    fi

    local rc=0
    sb_exec "${SB_ID}" "
      set -u
      ip link set lo up 2>/dev/null || true
      rm -rf '${work_dir}' /tmp/prism-out /tmp/prism.stderr
      mkdir -p '${work_dir}' /tmp/prism-out
      rc=0
      GLOO_SOCKET_IFNAME='${GLOO_SOCKET_IFNAME}' \
        timeout --signal=TERM --kill-after=15 '${PRISM_CASE_TIMEOUT_S}' \
        ${cmd_body} > /dev/null 2> /tmp/prism.stderr || rc=\$?
      rec=\$(ls -1 /tmp/prism-out/*.json 2>/dev/null | head -n1 || true)
      if [ -n \"\${rec}\" ] && [ -s \"\${rec}\" ]; then
        cat \"\${rec}\"
      fi
      if [ -s /tmp/prism.stderr ]; then
        cat /tmp/prism.stderr >&2
      fi
      rm -rf '${work_dir}' /tmp/prism-out /tmp/prism.stderr
      sync
      exit \${rc}
    " > "${rec_out}" 2> "${err_log}" || rc=$?

    if ! is_valid_json "${rec_out}"; then
      rm -f "${rec_out}"
      write_runner_error "${err_out}" "${cid}" "${sc}" "${rc}" "${err_log}"
    fi
    if [[ "${rc}" -ne 0 ]]; then
      echo "[prism][sandbox] WARN ${cid} rep=${rep} exited ${rc} (continuing)"
    fi
  done
}

run_all_cases() {
  local fn="$1"
  local cid family tier sc ranks params
  while IFS=$'\t' read -r cid family tier sc ranks params; do
    [[ -z "${cid}" || "${cid}" == \#* || "${cid}" == "case_id" ]] && continue
    if ! case_selected "${cid}" "${sc}"; then
      continue
    fi
    "${fn}" "${cid}" "${family}" "${tier}" "${sc}" "${ranks}" "${params}"
  done < "${PRISM_CASES_FILE}"
}

echo "[prism] === Bowl Sandbox (${SB_ID}, ${BENCH_SB_VCPU}C/${BENCH_SB_MEM_MIB}MiB, tiers='${PRISM_TIERS}', repeats=${PRISM_REPEATS}, block_direct_io=${BOWL_VOLUME_BLOCK_DIRECT_IO}, version='${PRISM_VERSION}') ==="
sb_create_from_base "${SB_ID}" "${SB_BRANCH}" "${BENCH_SB_VCPU}" "${BENCH_SB_MEM_MIB}"
SB_CREATED=1

sb_exec "${SB_ID}" '
  [ -e /dev/fd ] || ln -snf /proc/self/fd /dev/fd
  [ -e /dev/stdin ] || ln -snf /proc/self/fd/0 /dev/stdin
  [ -e /dev/stdout ] || ln -snf /proc/self/fd/1 /dev/stdout
  [ -e /dev/stderr ] || ln -snf /proc/self/fd/2 /dev/stderr
' >/dev/null

if ! sb_exec "${SB_ID}" "test -x '${PRISM_BIN}'" >/dev/null 2>&1; then
  log_err "PRISM binary not found inside guest at ${PRISM_BIN} (re-run tests/benchmark/common/prepare_volumes.sh)"
  exit 1
fi

GUEST_HAS_TORCH=0
if sb_exec "${SB_ID}" "'${PRISM_VENV_DIR}/bin/python' -c 'import torch, numpy'" >/dev/null 2>&1; then
  GUEST_HAS_TORCH=1
fi
GUEST_HAS_CONDA=0
if sb_exec "${SB_ID}" "command -v conda >/dev/null 2>&1 && test -n '${PRISM_CONDA_SPEC}' && test -r '${PRISM_CONDA_SPEC}'" >/dev/null 2>&1; then
  GUEST_HAS_CONDA=1
fi

run_all_cases run_case_sandbox

if [[ "${PRISM_GENERATE_REPORT}" == "1" ]]; then
  if find "${LOG_DIR}/sandbox" -maxdepth 1 -type f -name '*.json' | grep -q .; then
    mkdir -p "${BENCH_RESULTS_DIR}/prism-report/sandbox"
    "${PRISM_BIN}" report "${LOG_DIR}/sandbox" --out "${BENCH_RESULTS_DIR}/prism-report/sandbox" \
      > "${BENCH_RESULTS_DIR}/prism-report/sandbox/report.txt" 2>&1 || true
  fi
fi

parse_rc=0
python3 "${SCRIPT_DIR}/parse_prism.py" \
  --cases-file "${PRISM_CASES_FILE}" \
  --sandbox-dir "${LOG_DIR}/sandbox" \
  --prism-version "${PRISM_VERSION}" \
  --repeats "${PRISM_REPEATS}" \
  --tiers "${PRISM_TIERS}" \
  --block-direct-io "${BOWL_VOLUME_BLOCK_DIRECT_IO}" \
  --out-json "${BENCH_RESULTS_DIR}/prism.json" \
  --out-md "${BENCH_RESULTS_DIR}/prism.md" || parse_rc=$?

echo "[prism] Done -> ${BENCH_RESULTS_DIR}/prism.{json,md} (parse_rc=${parse_rc})"
exit "${parse_rc}"
