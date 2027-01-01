#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../common/lib.sh"

FIO_BIN="${FIO_BIN:-/opt/bowl/tools/bench/bin/fio}"
FIO_RUNTIME="${FIO_RUNTIME:-25}"
FIO_RAMP_TIME="${FIO_RAMP_TIME:-5}"
FIO_JOBS="${FIO_JOBS:-${BENCH_SB_VCPU}}"
FIO_PAR_SIZE="${FIO_PAR_SIZE:-4G}"
FIO_BUF_SIZE="${FIO_BUF_SIZE:-4G}"
FIO_QD1_READ_SIZE="${FIO_QD1_READ_SIZE:-8G}"
FIO_QD1_WRITE_SIZE="${FIO_QD1_WRITE_SIZE:-1G}"
FIO_QD1_SYNC_SIZE="${FIO_QD1_SYNC_SIZE:-1G}"

TIME_BASED_ARGS=(
  --time_based=1
  --runtime="${FIO_RUNTIME}"
  --ramp_time="${FIO_RAMP_TIME}"
  --norandommap=1
)

SB_WORK="/bench/work/fio"
SB_ID=""
TMP_OUT="$(mktemp -d)"
mkdir -p "${TMP_OUT}/sandbox"

cleanup() {
  sb_rm "${SB_ID}"
  rm -rf "${TMP_OUT}"
}
trap cleanup EXIT INT TERM

ensure_bowld_running
ensure_bench_env
mkdir -p "${BENCH_RESULTS_DIR}"

SB_ID="$(sb_create)"
echo "[fio] === Bowl Sandbox (${SB_ID}, ${BENCH_SB_VCPU}C/${BENCH_SB_MEM_MIB}MiB) ==="

clean_work() {
  sb_exec "${SB_ID}" "rm -rf '${SB_WORK}' && mkdir -p '${SB_WORK}' && sync"
}

prep_qd1() {
  local fname="$1"
  local fsize="$2"
  sb_exec "${SB_ID}" "
    set -eu
    ulimit -n 65535
    '${FIO_BIN}' --name=prep_qd1 --directory='${SB_WORK}' --filename_format='${fname}' \
      --rw=write --bs=1M --size='${fsize}' --direct=1 \
      --ioengine=libaio --iodepth=32 --end_fsync=1 >/dev/null
  "
}

run_fio() {
  local job="$1"
  shift
  local out_file="${TMP_OUT}/sandbox/${job}.json"
  local extra_args=""
  local arg
  for arg in "$@"; do
    extra_args+=" $(printf '%q' "${arg}")"
  done
  echo "[fio][sandbox] Running ${job}..."
  sb_exec "${SB_ID}" "
    set -eu
    ulimit -n 65535
    '${FIO_BIN}' \
      --name='${job}' \
      --directory='${SB_WORK}' \
      --group_reporting=1 \
      --randrepeat=0 \
      --lat_percentiles=1 \
      --output-format=json \
      --output='/tmp/fio-${job}.json'${extra_args} >/dev/null
    cat '/tmp/fio-${job}.json'
    rm -f '/tmp/fio-${job}.json'
  " > "${out_file}"
}

uring_ok=0
if sb_exec "${SB_ID}" "mkdir -p '${SB_WORK}' && '${FIO_BIN}' --name=probe --filename='${SB_WORK}/.fio-uring-probe' --size=4k --rw=read --direct=1 --ioengine=io_uring --output-format=json >/dev/null 2>&1" >/dev/null 2>&1; then
  uring_ok=1
fi

# --- Group A: 32 GiB (8 x 4G) O_DIRECT single-pass seq throughput & time-based peak random IOPS ---
clean_work
drop_caches_sandbox "${SB_ID}"
run_fio seq_write_1m \
  --filename_format='fio-32g.$jobnum' --rw=write --bs=1M --direct=1 \
  --ioengine=libaio --iodepth=32 --numjobs="${FIO_JOBS}" --size="${FIO_PAR_SIZE}" --end_fsync=1

drop_caches_sandbox "${SB_ID}"
run_fio seq_read_1m \
  --filename_format='fio-32g.$jobnum' --rw=read --bs=1M --direct=1 \
  --ioengine=libaio --iodepth=32 --numjobs="${FIO_JOBS}" --size="${FIO_PAR_SIZE}"

drop_caches_sandbox "${SB_ID}"
run_fio seq_write_128k \
  --filename_format='fio-32g.$jobnum' --rw=write --bs=128k --direct=1 \
  --ioengine=libaio --iodepth=32 --numjobs="${FIO_JOBS}" --size="${FIO_PAR_SIZE}" --end_fsync=1

drop_caches_sandbox "${SB_ID}"
run_fio seq_read_128k \
  --filename_format='fio-32g.$jobnum' --rw=read --bs=128k --direct=1 \
  --ioengine=libaio --iodepth=32 --numjobs="${FIO_JOBS}" --size="${FIO_PAR_SIZE}"

drop_caches_sandbox "${SB_ID}"
run_fio rand_write_4k_peak \
  "${TIME_BASED_ARGS[@]}" \
  --filename_format='fio-32g.$jobnum' --rw=randwrite --bs=4k --direct=1 \
  --ioengine=libaio --iodepth=64 --numjobs="${FIO_JOBS}" --size="${FIO_PAR_SIZE}" --end_fsync=1

drop_caches_sandbox "${SB_ID}"
run_fio rand_read_4k_peak \
  "${TIME_BASED_ARGS[@]}" \
  --filename_format='fio-32g.$jobnum' --rw=randread --bs=4k --direct=1 \
  --ioengine=libaio --iodepth=64 --numjobs="${FIO_JOBS}" --size="${FIO_PAR_SIZE}"

drop_caches_sandbox "${SB_ID}"
run_fio rand_rw_4k_70_30 \
  "${TIME_BASED_ARGS[@]}" \
  --filename_format='fio-32g.$jobnum' --rw=randrw --rwmixread=70 --bs=4k --direct=1 \
  --ioengine=libaio --iodepth=64 --numjobs="${FIO_JOBS}" --size="${FIO_PAR_SIZE}" --end_fsync=1

if [[ "${uring_ok}" -eq 1 ]]; then
  drop_caches_sandbox "${SB_ID}"
  run_fio rand_read_4k_peak_uring \
    "${TIME_BASED_ARGS[@]}" \
    --filename_format='fio-32g.$jobnum' --rw=randread --bs=4k --direct=1 \
    --ioengine=io_uring --iodepth=64 --numjobs="${FIO_JOBS}" --size="${FIO_PAR_SIZE}"
else
  printf '{"skipped": true, "reason": "io_uring unavailable in sandbox kernel"}\n' > "${TMP_OUT}/sandbox/rand_read_4k_peak_uring.json"
fi

# --- Group B: QD1 Single-Stream Latency (O_DIRECT on pre-written files) ---
clean_work
echo "[fio][sandbox] Pre-creating ${FIO_QD1_READ_SIZE} file for QD1 read latency..."
prep_qd1 'fio-qd1.dat' "${FIO_QD1_READ_SIZE}"
drop_caches_sandbox "${SB_ID}"
run_fio rand_read_4k_lat \
  "${TIME_BASED_ARGS[@]}" \
  --filename_format='fio-qd1.dat' --rw=randread --bs=4k --direct=1 \
  --ioengine=libaio --iodepth=1 --numjobs=1 --size="${FIO_QD1_READ_SIZE}"

if [[ "${uring_ok}" -eq 1 ]]; then
  drop_caches_sandbox "${SB_ID}"
  run_fio rand_read_4k_lat_uring \
    "${TIME_BASED_ARGS[@]}" \
    --filename_format='fio-qd1.dat' --rw=randread --bs=4k --direct=1 \
    --ioengine=io_uring --iodepth=1 --numjobs=1 --size="${FIO_QD1_READ_SIZE}"
else
  printf '{"skipped": true, "reason": "io_uring unavailable in sandbox kernel"}\n' > "${TMP_OUT}/sandbox/rand_read_4k_lat_uring.json"
fi

clean_work
echo "[fio][sandbox] Pre-creating ${FIO_QD1_WRITE_SIZE} file for QD1 write latency..."
prep_qd1 'fio-qd1-w.dat' "${FIO_QD1_WRITE_SIZE}"
drop_caches_sandbox "${SB_ID}"
run_fio rand_write_4k_lat \
  "${TIME_BASED_ARGS[@]}" \
  --filename_format='fio-qd1-w.dat' --rw=randwrite --bs=4k --direct=1 --overwrite=1 \
  --ioengine=libaio --iodepth=1 --numjobs=1 --size="${FIO_QD1_WRITE_SIZE}" --end_fsync=1

clean_work
echo "[fio][sandbox] Pre-creating ${FIO_QD1_SYNC_SIZE} file for QD1 durable fdatasync latency..."
prep_qd1 'fio-qd1-sync.dat' "${FIO_QD1_SYNC_SIZE}"
drop_caches_sandbox "${SB_ID}"
run_fio rand_write_4k_fdatasync_lat \
  "${TIME_BASED_ARGS[@]}" \
  --filename_format='fio-qd1-sync.dat' --rw=randwrite --bs=4k --direct=1 --overwrite=1 \
  --ioengine=libaio --iodepth=1 --numjobs=1 --size="${FIO_QD1_SYNC_SIZE}" --fdatasync=1

# --- Group C: 32 GiB (8 x 4G) Buffered VFS I/O (single-pass) ---
clean_work
drop_caches_sandbox "${SB_ID}"
run_fio seq_write_1m_buf \
  --filename_format='fio-buf.$jobnum' --rw=write --bs=1M --direct=0 \
  --ioengine=psync --iodepth=1 --numjobs="${FIO_JOBS}" --size="${FIO_BUF_SIZE}" --end_fsync=1

drop_caches_sandbox "${SB_ID}"
run_fio seq_read_1m_buf \
  --filename_format='fio-buf.$jobnum' --rw=read --bs=1M --direct=0 \
  --ioengine=psync --iodepth=1 --numjobs="${FIO_JOBS}" --size="${FIO_BUF_SIZE}"

python3 "${SCRIPT_DIR}/parse_fio.py" \
  --sandbox-dir "${TMP_OUT}/sandbox" \
  --out-json "${BENCH_RESULTS_DIR}/fio.json" \
  --out-md "${BENCH_RESULTS_DIR}/fio.md"

echo "[fio] Done -> ${BENCH_RESULTS_DIR}/fio.{json,md}"
