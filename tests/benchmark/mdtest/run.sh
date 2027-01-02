#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../common/lib.sh"

MDTEST_BIN="${MDTEST_BIN:-/opt/bowl/tools/bench/bin/mdtest}"
MDTEST_ITERS="${MDTEST_ITERS:-3}"
MDTEST_NP_MAX="${MDTEST_NP_MAX:-${BENCH_SB_VCPU}}"
SB_WORK="/bench/work/mdtest"
LOG_DIR="${BENCH_RESULTS_DIR}/raw/mdtest/sandbox"
SB_ID=""

trap 'sb_rm "${SB_ID}"' EXIT INT TERM

ensure_bowld_running
ensure_bench_env
mkdir -p "${BENCH_RESULTS_DIR}" "${LOG_DIR}"

SB_ID="$(sb_create)"
echo "[mdtest] === Bowl Sandbox (${SB_ID}, ${BENCH_SB_VCPU}C/${BENCH_SB_MEM_MIB}MiB) ==="

if [[ -z "${MPI_FLAGS_STR:-}" ]]; then
  MPI_VER="$(sb_exec "${SB_ID}" 'mpirun --version 2>&1')"
  if printf '%s\n' "${MPI_VER}" | grep -qE 'Open MPI\) ([5-9]|[1-9][0-9]+)\.'; then
    MPI_FLAGS_STR='--allow-run-as-root --oversubscribe --mca btl self,sm,tcp --mca btl_tcp_if_include lo'
  else
    MPI_FLAGS_STR='--allow-run-as-root --oversubscribe --mca btl self,vader,tcp --mca oob_tcp_if_include lo --mca btl_tcp_if_include lo'
  fi
fi

run_case() {
  local case_id="$1"
  local np="$2"
  shift 2
  local dir="${SB_WORK}/${case_id}"
  local extra_args=""
  local arg
  for arg in "$@"; do
    extra_args+=" $(printf '%q' "${arg}")"
  done
  drop_caches_sandbox "${SB_ID}"
  echo "[mdtest][sandbox] Running ${case_id} (np=${np})..."
  sb_exec "${SB_ID}" "
    set -eu
    ulimit -n 65535
    mkdir -p '${dir}'
    mpirun ${MPI_FLAGS_STR} \
      -np '${np}' '${MDTEST_BIN}' -d '${dir}' -i '${MDTEST_ITERS}'${extra_args} 2>&1
    rm -rf '${dir}'
    sync
  " > "${LOG_DIR}/${case_id}.txt"
}

# 1. Single-process flat metadata ceiling (40k peak inodes)
run_case flat_serial_np1 1 -n 20000 -u
# 2. Parallel flat per-rank dir metadata throughput (160k peak inodes at np=8)
run_case flat_parallel_np8 "${MDTEST_NP_MAX}" -n 10000 -u
# 3. Parallel shared-directory lock/HTree contention (64k peak inodes at np=8)
run_case flat_shared_np8 "${MDTEST_NP_MAX}" -n 4000
# 4. Hierarchical tree (depth=3, branch=4 => 85 dirs/rank x 50 items => ~68k peak inodes)
run_case tree_parallel_np8 "${MDTEST_NP_MAX}" -z 3 -b 4 -I 50 -u
# 5. Small-file 4 KiB write+fsync/stat/read/remove (32k files = 128 MiB at np=8)
run_case small_4k_sync_np8 "${MDTEST_NP_MAX}" -F -n 4000 -w 4096 -e 4096 -y -u

python3 "${SCRIPT_DIR}/parse_mdtest.py" \
  --sandbox-dir "${LOG_DIR}" \
  --out-json "${BENCH_RESULTS_DIR}/mdtest.json" \
  --out-md "${BENCH_RESULTS_DIR}/mdtest.md"

echo "[mdtest] Done -> ${BENCH_RESULTS_DIR}/mdtest.{json,md}"
