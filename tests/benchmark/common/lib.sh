#!/usr/bin/env bash
set -euo pipefail

BENCH_COMMON_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BENCH_ROOT_DIR="$(cd "${BENCH_COMMON_DIR}/.." && pwd)"
BOWL_REPO_ROOT="$(cd "${BENCH_ROOT_DIR}/../.." && pwd)"

export BENCH_DATA_DIR="${BENCH_DATA_DIR:-/mnt/bench-data}"
export BOWL_DATA_DIR="${BOWL_DATA_DIR:-${BENCH_DATA_DIR}/bowl-data}"
export BENCH_RESULTS_DIR="${BENCH_RESULTS_DIR:-${BENCH_DATA_DIR}/results}"
export BOWL_SOCK="${BOWL_SOCK:-/tmp/bowl/bowld.sock}"
export BOWL_DATABASE_URL="${BOWL_DATABASE_URL:-postgres://postgres:postgres@127.0.0.1:5432/bowl?sslmode=disable}"

export BENCH_ENV_NAME="${BENCH_ENV_NAME:-bench}"
export BENCH_ENV_VERSION="${BENCH_ENV_VERSION:-v1}"
export BENCH_AGENT_LAYER_REF="${BENCH_AGENT_LAYER_REF:-local://bowl-agent:v1}"

export BENCH_SB_VCPU="${BENCH_SB_VCPU:-8}"
export BENCH_SB_MEM_MIB="${BENCH_SB_MEM_MIB:-16384}"
export BENCH_SB_ROOTFS_SIZE_BYTES="${BENCH_SB_ROOTFS_SIZE_BYTES:-68719476736}"
export BENCH_SB_TIMEOUT_SEC="${BENCH_SB_TIMEOUT_SEC:-3600}"

export BOWL_SANDBOX_MAX_NBD_DEVICES="${BOWL_SANDBOX_MAX_NBD_DEVICES:-64}"
export BOWL_BUILD_VCPU="${BOWL_BUILD_VCPU:-4}"
export BOWL_BUILD_MEM_MIB="${BOWL_BUILD_MEM_MIB:-2048}"
export BOWL_BUILD_ROOTFS_SIZE_BYTES="${BOWL_BUILD_ROOTFS_SIZE_BYTES:-8589934592}"
export BOWL_BUILD_TIMEOUT_SEC="${BOWL_BUILD_TIMEOUT_SEC:-900}"
export BOWL_SANDBOX_MAX_TIMEOUT_SEC="${BOWL_SANDBOX_MAX_TIMEOUT_SEC:-7200}"

export BOWL_BIN="${BOWL_BIN:-${BOWL_REPO_ROOT}/bin/bowl}"
export BOWLD_BIN="${BOWLD_BIN:-${BOWL_REPO_ROOT}/bin/bowld}"
export BOWL_AGENT_BIN="${BOWL_AGENT_BIN:-${BOWL_REPO_ROOT}/bin/bowl-agent}"
export FIRECRACKER_BIN="${FIRECRACKER_BIN:-/usr/local/bin/firecracker}"
export BOWL_KERNEL_IMAGE="${BOWL_KERNEL_IMAGE:-/var/lib/bowl-bench/vmlinux}"
export BOWLD_LOG_FILE="${BOWLD_LOG_FILE:-/tmp/bowl/bowld.log}"
export BOWLD_PID_FILE="${BOWLD_PID_FILE:-/tmp/bowl/bowld.pid}"
export BENCH_BOWLD_NUMA_NODE="${BENCH_BOWLD_NUMA_NODE:-0}"
export BOWL_ADMIN_ADDR="${BOWL_ADMIN_ADDR-127.0.0.1:9090}"
export BOWL_LOG_LEVEL="${BOWL_LOG_LEVEL:-info}"
export BOWL_LOG_FORMAT="${BOWL_LOG_FORMAT:-json}"

log_info() {
  printf '[%s] [INFO] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >&2
}

log_err() {
  printf '[%s] [ERROR] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >&2
}

bowl_cmd() {
  "${BOWL_BIN}" --config "" --socket "${BOWL_SOCK}" "$@"
}

verify_bowld_health() {
  local health_json status
  health_json="$(bowl_cmd --json health 2>/dev/null)" || return 1
  status="$(printf '%s' "${health_json}" | jq -r '.status // empty')"
  [[ "${status}" == "ok" ]]
}

stop_bowld() {
  local pid=""
  if [[ -f "${BOWLD_PID_FILE}" ]]; then
    pid="$(tr -d '[:space:]' < "${BOWLD_PID_FILE}" 2>/dev/null || true)"
  fi
  if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
    log_info "stopping bowld (pid=${pid})"
    kill -TERM "${pid}" 2>/dev/null || true
    local i
    for i in $(seq 1 50); do
      kill -0 "${pid}" 2>/dev/null || break
      sleep 0.2
    done
    if kill -0 "${pid}" 2>/dev/null; then
      kill -KILL "${pid}" 2>/dev/null || true
    fi
  fi
  rm -f "${BOWLD_PID_FILE}" "${BOWL_SOCK}"
}

ensure_bowld_running() {
  if [[ -S "${BOWL_SOCK}" ]] && verify_bowld_health; then
    return 0
  fi

  if [[ ! -x "${BOWLD_BIN}" ]]; then
    log_err "bowld binary not found or not executable: ${BOWLD_BIN}"
    return 1
  fi
  if [[ ! -x "${FIRECRACKER_BIN}" ]]; then
    log_err "firecracker binary not found or not executable: ${FIRECRACKER_BIN}"
    return 1
  fi
  if [[ ! -f "${BOWL_KERNEL_IMAGE}" ]]; then
    log_err "guest kernel image not found: ${BOWL_KERNEL_IMAGE}"
    return 1
  fi
  if [[ ! -e /dev/kvm ]]; then
    log_err "/dev/kvm is missing; Firecracker sandboxes require KVM"
    return 1
  fi

  local last_nbd="/dev/nbd$((BOWL_SANDBOX_MAX_NBD_DEVICES - 1))"
  if [[ ! -e /dev/nbd0 ]]; then
    modprobe nbd "nbds_max=${BOWL_SANDBOX_MAX_NBD_DEVICES}"
  fi
  if [[ ! -e /dev/nbd0 || ! -e "${last_nbd}" ]]; then
    log_err "NBD devices /dev/nbd0..${last_nbd} unavailable (run: modprobe nbd nbds_max=${BOWL_SANDBOX_MAX_NBD_DEVICES})"
    return 1
  fi
  if [[ ! -e /dev/net/tun ]]; then
    log_err "/dev/net/tun is missing; sandbox networking requires TUN/TAP"
    return 1
  fi
  if [[ "$(cat /proc/sys/net/ipv4/ip_forward 2>/dev/null || echo 0)" != "1" ]]; then
    sysctl -w net.ipv4.ip_forward=1 >/dev/null
  fi

  mkdir -p "$(dirname "${BOWL_SOCK}")" "$(dirname "${BOWLD_LOG_FILE}")" "${BOWL_DATA_DIR}"
  stop_bowld >/dev/null 2>&1 || true

  local bowld_args=(
    --config ""
    --database-url "${BOWL_DATABASE_URL}"
    --data-dir "${BOWL_DATA_DIR}"
    --unix-socket "${BOWL_SOCK}"
    --sandbox-firecracker-bin "${FIRECRACKER_BIN}"
    --sandbox-kernel-image-path "${BOWL_KERNEL_IMAGE}"
    --sandbox-agent-layer-ref "${BENCH_AGENT_LAYER_REF}"
    --sandbox-max-nbd-devices "${BOWL_SANDBOX_MAX_NBD_DEVICES}"
    --sandbox-default-vcpu "${BOWL_BUILD_VCPU}"
    --sandbox-default-memory-mb "${BOWL_BUILD_MEM_MIB}"
    --sandbox-default-rootfs-size-bytes "${BOWL_BUILD_ROOTFS_SIZE_BYTES}"
    --sandbox-default-timeout-sec "${BOWL_BUILD_TIMEOUT_SEC}"
    --sandbox-max-timeout-sec "${BOWL_SANDBOX_MAX_TIMEOUT_SEC}"
    --log-level "${BOWL_LOG_LEVEL}"
    --log-format "${BOWL_LOG_FORMAT}"
  )
  if [[ -n "${BOWL_ADMIN_ADDR}" ]]; then
    bowld_args+=(--observability-admin-addr "${BOWL_ADMIN_ADDR}")
  fi

  local numa_prefix=()
  local numa_desc="unbound"
  if [[ -n "${BENCH_BOWLD_NUMA_NODE}" && "${BENCH_BOWLD_NUMA_NODE}" != "none" ]] && command -v numactl >/dev/null 2>&1; then
    local numa_nodes
    numa_nodes="$(lscpu 2>/dev/null | awk -F: '/NUMA node\(s\)/ {gsub(/[^0-9]/,"",$2); print $2; exit}' || true)"
    if [[ -n "${numa_nodes}" && "${numa_nodes}" -gt 1 && -d "/sys/devices/system/node/node${BENCH_BOWLD_NUMA_NODE}" ]]; then
      numa_prefix=(numactl "--cpunodebind=${BENCH_BOWLD_NUMA_NODE}" "--membind=${BENCH_BOWLD_NUMA_NODE}")
      numa_desc="node=${BENCH_BOWLD_NUMA_NODE}"
    fi
  fi

  log_info "starting bowld (data_dir=${BOWL_DATA_DIR}, socket=${BOWL_SOCK}, nbd=${BOWL_SANDBOX_MAX_NBD_DEVICES}, numa=${numa_desc})"
  nohup ${numa_prefix[@]+"${numa_prefix[@]}"} "${BOWLD_BIN}" "${bowld_args[@]}" \
    >>"${BOWLD_LOG_FILE}" 2>&1 < /dev/null &
  local pid=$!
  printf '%s\n' "${pid}" > "${BOWLD_PID_FILE}"

  local i
  for i in $(seq 1 100); do
    if ! kill -0 "${pid}" 2>/dev/null; then
      log_err "bowld exited unexpectedly during startup; tail of ${BOWLD_LOG_FILE}:"
      tail -n 40 "${BOWLD_LOG_FILE}" >&2 || true
      return 1
    fi
    if [[ -S "${BOWL_SOCK}" ]] && verify_bowld_health; then
      log_info "bowld ready (pid=${pid}, numa=${numa_desc})"
      return 0
    fi
    sleep 0.2
  done

  log_err "timed out waiting for bowld health; tail of ${BOWLD_LOG_FILE}:"
  tail -n 40 "${BOWLD_LOG_FILE}" >&2 || true
  return 1
}

ensure_bench_env() {
  if ! bowl_cmd env inspect "${BENCH_ENV_NAME}" "${BENCH_ENV_VERSION}" >/dev/null 2>&1; then
    log_err "env ${BENCH_ENV_NAME}:${BENCH_ENV_VERSION} not found (run tests/benchmark/common/prepare_env.sh first)"
    return 1
  fi
}

sb_create() {
  local vcpu="${1:-${BENCH_SB_VCPU}}"
  local mem_mib="${2:-${BENCH_SB_MEM_MIB}}"
  local rootfs_bytes="${3:-${BENCH_SB_ROOTFS_SIZE_BYTES}}"
  local timeout_sec="${4:-${BENCH_SB_TIMEOUT_SEC}}"
  bowl_cmd -q sandbox create "${BENCH_ENV_NAME}:${BENCH_ENV_VERSION}" \
    --vcpu "${vcpu}" \
    --memory-mb "${mem_mib}" \
    --rootfs-size "${rootfs_bytes}" \
    --timeout "${timeout_sec}"
}

sb_rm() {
  local sb_id="${1:-}"
  [[ -n "${sb_id}" ]] || return 0
  bowl_cmd sandbox rm "${sb_id}" >/dev/null 2>&1 || true
}

sb_exec() {
  local sb_id="$1"
  local script="$2"
  bowl_cmd sandbox exec "${sb_id}" --cmd "${script}" < /dev/null
}

drop_caches_sandbox() {
  local sb_id="$1"
  sb_exec "${sb_id}" 'sync && echo 3 > /proc/sys/vm/drop_caches'
  sync
  echo 3 > /proc/sys/vm/drop_caches
  sleep 1
}

collect_machine_spec() {
  local results_dir="${1:-${BENCH_RESULTS_DIR}}"
  mkdir -p "${results_dir}"

  local out_json="${results_dir}/machine_spec.json"
  local out_md="${results_dir}/machine_spec.md"

  local imds="http://100.100.100.200/latest/meta-data"
  local provider region az instance_type instance_id
  region="$(curl -fsS --max-time 2 "${imds}/region-id" 2>/dev/null || echo "unknown")"
  az="$(curl -fsS --max-time 2 "${imds}/zone-id" 2>/dev/null || echo "unknown")"
  instance_type="$(curl -fsS --max-time 2 "${imds}/instance/instance-type" 2>/dev/null || echo "unknown")"
  instance_id="$(curl -fsS --max-time 2 "${imds}/instance-id" 2>/dev/null || echo "unknown")"
  if [[ "${instance_id}" != "unknown" && -n "${instance_id}" ]]; then
    provider="Alibaba Cloud"
  else
    provider="${BENCH_HOST_PROVIDER:-Self-Hosted}"
    region="${BENCH_REGION_LABEL:-local}"
    az="n/a"
    instance_type="${BENCH_INSTANCE_LABEL:-$(systemd-detect-virt 2>/dev/null || echo "host")}"
    instance_id="$(hostname -s 2>/dev/null || echo "unknown")"
  fi

  local os_pretty host_kernel arch cpu_model vcpus numa_nodes governor mem_total_kb kvm_status
  os_pretty="$(. /etc/os-release 2>/dev/null && printf '%s' "${PRETTY_NAME:-unknown}" || echo "unknown")"
  host_kernel="$(uname -r)"
  arch="$(uname -m)"
  cpu_model="$(lscpu 2>/dev/null | awk -F: '/Model name/ {gsub(/^[ \t]+/,"",$2); print $2; exit}' || echo "unknown")"
  vcpus="$(nproc 2>/dev/null || echo "0")"
  numa_nodes="$(lscpu 2>/dev/null | awk -F: '/NUMA node\(s\)/ {gsub(/^[ \t]+/,"",$2); print $2; exit}' || echo "unknown")"
  governor="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo "n/a")"
  mem_total_kb="$(awk '/MemTotal:/ {print $2}' /proc/meminfo 2>/dev/null || echo "0")"
  kvm_status="missing"
  if [[ -e /dev/kvm ]]; then
    kvm_status="present ($(ls -l /dev/kvm | awk '{print $1, $3, $4}'))"
  fi

  local data_src data_fstype data_opts data_size_bytes data_dev_base
  data_src="$(findmnt -no SOURCE --target "${BENCH_DATA_DIR}" 2>/dev/null || echo "unknown")"
  data_fstype="$(findmnt -no FSTYPE --target "${BENCH_DATA_DIR}" 2>/dev/null || echo "unknown")"
  data_opts="$(findmnt -no OPTIONS --target "${BENCH_DATA_DIR}" 2>/dev/null || echo "unknown")"
  data_size_bytes="$(lsblk -bdno SIZE "${data_src}" 2>/dev/null | head -n1 || echo "0")"
  data_dev_base="$(basename "${data_src}")"
  if [[ -e "/sys/class/block/${data_dev_base}/partition" ]]; then
    data_dev_base="$(basename "$(readlink -f "/sys/class/block/${data_dev_base}/..")")"
  fi

  local q_sched q_nr q_ra q_lbs q_pbs q_rot
  q_sched="$(cat "/sys/block/${data_dev_base}/queue/scheduler" 2>/dev/null || echo "n/a")"
  q_nr="$(cat "/sys/block/${data_dev_base}/queue/nr_requests" 2>/dev/null || echo "n/a")"
  q_ra="$(cat "/sys/block/${data_dev_base}/queue/read_ahead_kb" 2>/dev/null || echo "n/a")"
  q_lbs="$(cat "/sys/block/${data_dev_base}/queue/logical_block_size" 2>/dev/null || echo "n/a")"
  q_pbs="$(cat "/sys/block/${data_dev_base}/queue/physical_block_size" 2>/dev/null || echo "n/a")"
  q_rot="$(cat "/sys/block/${data_dev_base}/queue/rotational" 2>/dev/null || echo "n/a")"

  local fc_ver guest_kernel_str pg_ver go_ver bowl_sha fio_ver mdtest_ver pjdfs_sha
  fc_ver="$("${FIRECRACKER_BIN}" --version 2>/dev/null | head -n1 || echo "unknown")"
  guest_kernel_str="$(strings "${BOWL_KERNEL_IMAGE}" 2>/dev/null | grep -m1 '^Linux version ' || echo "unknown")"
  pg_ver="$(psql "${BOWL_DATABASE_URL}" -Atc 'SHOW server_version;' 2>/dev/null || psql -U postgres -Atc 'SHOW server_version;' 2>/dev/null || echo "unknown")"
  go_ver="$(go version 2>/dev/null || echo "unknown")"
  bowl_sha="$(git -C "${BOWL_REPO_ROOT}" rev-parse --short=12 HEAD 2>/dev/null || tr -d '[:space:]' < "${BOWL_REPO_ROOT}/.bench_git_sha" 2>/dev/null || echo "unknown")"
  [[ -z "${bowl_sha}" ]] && bowl_sha="unknown"
  fio_ver="$(fio --version 2>/dev/null | head -n1 || echo "unknown")"
  mdtest_ver="$(mdtest -h 2>&1 | grep -m1 -E 'mdtest|IOR' || echo "ior-4.0.0")"
  pjdfs_sha="$(git -C /opt/bench/pjdfstest rev-parse --short=12 HEAD 2>/dev/null || cat /opt/bench/pjdfstest/.bench_commit 2>/dev/null || echo "unknown")"

  SPEC_PROVIDER="${provider}" \
  SPEC_REGION="${region}" \
  SPEC_AZ="${az}" \
  SPEC_INSTANCE_TYPE="${instance_type}" \
  SPEC_INSTANCE_ID="${instance_id}" \
  SPEC_OS_PRETTY="${os_pretty}" \
  SPEC_HOST_KERNEL="${host_kernel}" \
  SPEC_ARCH="${arch}" \
  SPEC_CPU_MODEL="${cpu_model}" \
  SPEC_VCPUS="${vcpus}" \
  SPEC_NUMA_NODES="${numa_nodes}" \
  SPEC_GOVERNOR="${governor}" \
  SPEC_MEM_TOTAL_KB="${mem_total_kb}" \
  SPEC_KVM_STATUS="${kvm_status}" \
  SPEC_DATA_SRC="${data_src}" \
  SPEC_DATA_DEV_BASE="${data_dev_base}" \
  SPEC_DATA_SIZE_BYTES="${data_size_bytes}" \
  SPEC_DATA_FSTYPE="${data_fstype}" \
  SPEC_DATA_OPTS="${data_opts}" \
  SPEC_Q_SCHED="${q_sched}" \
  SPEC_Q_NR="${q_nr}" \
  SPEC_Q_RA="${q_ra}" \
  SPEC_Q_LBS="${q_lbs}" \
  SPEC_Q_PBS="${q_pbs}" \
  SPEC_Q_ROT="${q_rot}" \
  SPEC_FC_VER="${fc_ver}" \
  SPEC_GUEST_KERNEL="${guest_kernel_str}" \
  SPEC_PG_VER="${pg_ver}" \
  SPEC_GO_VER="${go_ver}" \
  SPEC_BOWL_SHA="${bowl_sha}" \
  SPEC_FIO_VER="${fio_ver}" \
  SPEC_MDTEST_VER="${mdtest_ver}" \
  SPEC_PJDFS_SHA="${pjdfs_sha}" \
  python3 - "${out_json}" "${out_md}" <<'PY'
import datetime
import json
import os
import sys

out_json, out_md = sys.argv[1], sys.argv[2]
e = os.environ

def to_int(key, default=0):
    val = e.get(key, "").strip()
    return int(val) if val.isdigit() else default

mem_gib = round(to_int("SPEC_MEM_TOTAL_KB") / (1024 * 1024), 2)
disk_gib = round(to_int("SPEC_DATA_SIZE_BYTES") / (1024 ** 3), 2)
rootfs_gib = round(to_int("BENCH_SB_ROOTFS_SIZE_BYTES", 68719476736) / (1024 ** 3), 2)
env_ref = f"{e.get('BENCH_ENV_NAME', 'bench')}:{e.get('BENCH_ENV_VERSION', 'v1')}"

spec = {
    "collected_at_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "cloud": {
        "provider": e.get("SPEC_PROVIDER", "unknown"),
        "region": e.get("SPEC_REGION", "unknown"),
        "zone": e.get("SPEC_AZ", "unknown"),
        "instance_type": e.get("SPEC_INSTANCE_TYPE", "unknown"),
        "instance_id": e.get("SPEC_INSTANCE_ID", "unknown"),
    },
    "compute": {
        "os": e.get("SPEC_OS_PRETTY", "unknown"),
        "host_kernel": e.get("SPEC_HOST_KERNEL", "unknown"),
        "arch": e.get("SPEC_ARCH", "unknown"),
        "cpu_model": e.get("SPEC_CPU_MODEL", "unknown"),
        "vcpus": to_int("SPEC_VCPUS"),
        "numa_nodes": e.get("SPEC_NUMA_NODES", "unknown"),
        "cpu_governor": e.get("SPEC_GOVERNOR", "n/a"),
        "mem_total_gib": mem_gib,
        "kvm": e.get("SPEC_KVM_STATUS", "missing"),
    },
    "storage": {
        "mount_point": e.get("BENCH_DATA_DIR", "/mnt/bench-data"),
        "source_device": e.get("SPEC_DATA_SRC", "unknown"),
        "block_device": e.get("SPEC_DATA_DEV_BASE", "unknown"),
        "capacity_gib": disk_gib,
        "fstype": e.get("SPEC_DATA_FSTYPE", "unknown"),
        "mount_options": e.get("SPEC_DATA_OPTS", "unknown"),
        "queue_scheduler": e.get("SPEC_Q_SCHED", "n/a"),
        "queue_nr_requests": e.get("SPEC_Q_NR", "n/a"),
        "queue_read_ahead_kb": e.get("SPEC_Q_RA", "n/a"),
        "logical_block_size": e.get("SPEC_Q_LBS", "n/a"),
        "physical_block_size": e.get("SPEC_Q_PBS", "n/a"),
        "rotational": e.get("SPEC_Q_ROT", "n/a"),
    },
    "stack": {
        "bowl_commit": e.get("SPEC_BOWL_SHA", "unknown"),
        "go_version": e.get("SPEC_GO_VER", "unknown"),
        "postgres_version": e.get("SPEC_PG_VER", "unknown"),
        "firecracker_version": e.get("SPEC_FC_VER", "unknown"),
        "guest_kernel": e.get("SPEC_GUEST_KERNEL", "unknown"),
        "env": env_ref,
        "agent_layer_ref": e.get("BENCH_AGENT_LAYER_REF", "local://bowl-agent:v1"),
        "sandbox_vcpu": to_int("BENCH_SB_VCPU", 8),
        "sandbox_mem_mib": to_int("BENCH_SB_MEM_MIB", 16384),
        "sandbox_rootfs_size_bytes": to_int("BENCH_SB_ROOTFS_SIZE_BYTES", 68719476736),
        "sandbox_timeout_sec": to_int("BENCH_SB_TIMEOUT_SEC", 3600),
        "max_nbd_devices": to_int("BOWL_SANDBOX_MAX_NBD_DEVICES", 64),
    },
    "tools": {
        "fio": e.get("SPEC_FIO_VER", "unknown"),
        "mdtest": e.get("SPEC_MDTEST_VER", "unknown"),
        "pjdfstest_commit": e.get("SPEC_PJDFS_SHA", "unknown"),
    },
}

with open(out_json, "w", encoding="utf-8") as f:
    json.dump(spec, f, indent=2)
    f.write("\n")

lines = [
    "## Test Environment & Hardware Specification",
    "",
    f"- **Collected At (UTC)**: `{spec['collected_at_utc']}`",
    f"- **Host / Region / Zone**: `{spec['cloud']['provider']}` / `{spec['cloud']['region']}` / `{spec['cloud']['zone']}`",
    f"- **Instance Type / ID**: `{spec['cloud']['instance_type']}` (`{spec['cloud']['instance_id']}`)",
    f"- **OS / Host Kernel / Arch**: `{spec['compute']['os']}` / `{spec['compute']['host_kernel']}` / `{spec['compute']['arch']}`",
    f"- **CPU / vCPUs / NUMA / Governor**: `{spec['compute']['cpu_model']}` / `{spec['compute']['vcpus']}` vCPUs / NUMA `{spec['compute']['numa_nodes']}` / governor `{spec['compute']['cpu_governor']}`",
    f"- **Host Memory / KVM**: `{spec['compute']['mem_total_gib']} GiB` / `{spec['compute']['kvm']}`",
    f"- **Data Disk / Mount**: `{spec['storage']['source_device']}` (`{spec['storage']['capacity_gib']} GiB`), FS `{spec['storage']['fstype']}` (`{spec['storage']['mount_options']}`)",
    f"- **Block Queue**: scheduler=`{spec['storage']['queue_scheduler']}`, nr_requests=`{spec['storage']['queue_nr_requests']}`, read_ahead_kb=`{spec['storage']['queue_read_ahead_kb']}`, lbs=`{spec['storage']['logical_block_size']}`, pbs=`{spec['storage']['physical_block_size']}`, rotational=`{spec['storage']['rotational']}`",
    f"- **Bowl / Go / PostgreSQL**: commit `{spec['stack']['bowl_commit']}` / `{spec['stack']['go_version']}` / PostgreSQL `{spec['stack']['postgres_version']}`",
    f"- **Firecracker / Guest Kernel**: `{spec['stack']['firecracker_version']}` / `{spec['stack']['guest_kernel']}`",
    f"- **Sandbox Spec**: `{spec['stack']['sandbox_vcpu']} vCPU / {spec['stack']['sandbox_mem_mib']} MiB RAM / {rootfs_gib:g} GiB NBD+COWDisk` (env `{spec['stack']['env']}`, max_nbd=`{spec['stack']['max_nbd_devices']}`)",
    f"- **Benchmark Tools**: `{spec['tools']['fio']}`, `{spec['tools']['mdtest']}`, `pjdfstest@{spec['tools']['pjdfstest_commit']}`",
    "",
]
with open(out_md, "w", encoding="utf-8") as f:
    f.write("\n".join(lines))
PY

  log_info "machine spec saved to ${out_json} and ${out_md}"
}
