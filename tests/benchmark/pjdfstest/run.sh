#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../common/lib.sh"

SB_ID=""
TMP_OUT="$(mktemp -d)"

cleanup() {
  sb_rm "${SB_ID}"
  rm -rf "${TMP_OUT}"
}
trap cleanup EXIT INT TERM

ensure_bowld_running
ensure_bench_env
mkdir -p "${BENCH_RESULTS_DIR}"

SB_ID="$(sb_create)"
echo "[pjdfstest] === Bowl Sandbox (${SB_ID}, ${BENCH_SB_VCPU}C/${BENCH_SB_MEM_MIB}MiB) ==="
drop_caches_sandbox "${SB_ID}"

SB_TAP="${TMP_OUT}/sandbox.tap"
sb_exec "${SB_ID}" "
set -eu
ulimit -n 65535
mkdir -p -m 0755 /bench/work/pjdfstest
cd /bench/work/pjdfstest
t0=\$(date +%s%N)
rc=0
prove -rv /opt/bowl/tools/bench/pjdfstest/tests 2>&1 || rc=\$?
t1=\$(date +%s%N)
printf 'BENCH_ELAPSED_NS=%s BENCH_EXIT_CODE=%s\n' \"\$((t1 - t0))\" \"\${rc}\"
" > "${SB_TAP}"

python3 "${SCRIPT_DIR}/parse_tap.py" \
  --sandbox "${SB_TAP}" \
  --out-json "${BENCH_RESULTS_DIR}/pjdfstest.json" \
  --out-md "${BENCH_RESULTS_DIR}/pjdfstest.md"

echo "[pjdfstest] Done -> ${BENCH_RESULTS_DIR}/pjdfstest.{json,md}"
