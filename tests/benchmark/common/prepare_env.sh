#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib.sh
source "${SCRIPT_DIR}/lib.sh"

PJDFSTEST_DIR="${PJDFSTEST_DIR:-/opt/bench/pjdfstest}"
TMP_DIR=""
SMOKE_SB_ID=""

cleanup() {
  sb_rm "${SMOKE_SB_ID}"
  [[ -z "${TMP_DIR}" ]] || rm -rf "${TMP_DIR}"
}

trap cleanup EXIT INT TERM

detect_base_distro() {
  local os_id="" ver_id=""
  if [[ -r /etc/os-release ]]; then
    # shellcheck disable=SC1091
    . /etc/os-release
    os_id="${ID:-}"
    ver_id="${VERSION_ID:-}"
  fi

  local default_image="" default_libaio=""
  case "${os_id}:${ver_id}" in
    debian:13*)
      default_image="oci://docker.io/library/debian:13-slim"
      default_libaio="libaio1t64"
      ;;
    debian:12*)
      default_image="oci://docker.io/library/debian:12-slim"
      default_libaio="libaio1"
      ;;
    ubuntu:24.*|ubuntu:25.*|ubuntu:26.*)
      default_image="oci://docker.io/library/ubuntu:${ver_id}"
      default_libaio="libaio1t64"
      ;;
    ubuntu:22.*|ubuntu:20.*)
      default_image="oci://docker.io/library/ubuntu:${ver_id}"
      default_libaio="libaio1"
      ;;
    *)
      if [[ -z "${BENCH_BASE_IMAGE:-}" ]]; then
        log_err "unsupported host distro '${os_id}:${ver_id}'; set BENCH_BASE_IMAGE (and BENCH_LIBAIO_PKG) explicitly"
        return 1
      fi
      default_libaio="libaio1t64"
      ;;
  esac

  BASE_IMAGE="${BENCH_BASE_IMAGE:-${default_image}}"
  [[ "${BASE_IMAGE}" == *://* ]] || BASE_IMAGE="oci://${BASE_IMAGE}"
  LIBAIO_PKG="${BENCH_LIBAIO_PKG:-${default_libaio}}"
}

build_bowl_binaries() {
  log_info "building bowl, bowld, and static bowl-agent"
  mkdir -p "${BOWL_REPO_ROOT}/bin"
  (
    cd "${BOWL_REPO_ROOT}"
    CGO_ENABLED=0 go build -mod=vendor -o "${BOWLD_BIN}" ./cmd/bowld
    CGO_ENABLED=0 go build -mod=vendor -o "${BOWL_BIN}" ./cmd/bowl
    CGO_ENABLED=0 GOOS=linux go build -mod=vendor -o "${BOWL_AGENT_BIN}" ./cmd/bowl-agent
  )
}

build_agent_layer() {
  local ctx="${TMP_DIR}/agent-ctx"
  local envfile="${TMP_DIR}/agent.Envfile"
  mkdir -p "${ctx}"
  cp -a "${BOWL_AGENT_BIN}" "${ctx}/bowl-agent"

  cat > "${envfile}" <<EOF
TOOL AS ${BENCH_AGENT_LAYER_REF}
  PREFIX /opt/bowl/tools/bowl-agent
  ABI static
  COPY ./bowl-agent /opt/bowl/tools/bowl-agent/bin/bowl-agent
  PATH /opt/bowl/tools/bowl-agent/bin
EOF

  log_info "building agent layer ${BENCH_AGENT_LAYER_REF}"
  bowl_cmd layer build -f "${envfile}" --context "${ctx}"
}

apply_bench_env() {
  local bin
  for bin in /usr/local/bin/fio /usr/local/bin/mdtest "${PJDFSTEST_DIR}/pjdfstest"; do
    if [[ ! -x "${bin}" ]]; then
      log_err "required host benchmark binary missing: ${bin} (run setup_host.sh first)"
      return 1
    fi
  done

  log_info "pulling base image ${BASE_IMAGE}"
  bowl_cmd layer pull "${BASE_IMAGE}"

  local ctx="${TMP_DIR}/bench-ctx"
  local envfile="${TMP_DIR}/bench.Envfile"
  mkdir -p "${ctx}/bin"
  cp -a /usr/local/bin/fio "${ctx}/bin/fio"
  cp -a /usr/local/bin/mdtest "${ctx}/bin/mdtest"
  cp -a "${PJDFSTEST_DIR}" "${ctx}/pjdfstest"
  rm -rf "${ctx}/pjdfstest/.git"

  cat > "${envfile}" <<EOF
ROOTFS ${BASE_IMAGE} AS local://bench-rootfs:v1
  RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends perl libtest-harness-perl openmpi-bin acl attr iproute2 ${LIBAIO_PKG} liburing2 libnuma1 zlib1g procps ca-certificates && rm -rf /var/lib/apt/lists/* && mkdir -p /bench/work && chmod 0755 /bench /bench/work && printf '127.0.0.1 localhost bowl-sandbox\n' > /etc/hosts

TOOL AS local://bench-tools:v1
  PREFIX /opt/bowl/tools/bench
  ABI glibc
  PATH /opt/bowl/tools/bench/bin
  COPY ./bin/fio /opt/bowl/tools/bench/bin/fio
  COPY ./bin/mdtest /opt/bowl/tools/bench/bin/mdtest
  COPY ./pjdfstest /opt/bowl/tools/bench/pjdfstest

WORKDIR /bench/work
EOF

  if bowl_cmd env inspect "${BENCH_ENV_NAME}" "${BENCH_ENV_VERSION}" >/dev/null 2>&1; then
    log_info "removing existing env ${BENCH_ENV_NAME}:${BENCH_ENV_VERSION} before re-apply"
    bowl_cmd env rm "${BENCH_ENV_NAME}" "${BENCH_ENV_VERSION}" >/dev/null
  fi

  log_info "applying env ${BENCH_ENV_NAME}:${BENCH_ENV_VERSION} (base=${BASE_IMAGE}, libaio=${LIBAIO_PKG})"
  bowl_cmd env apply "${BENCH_ENV_NAME}" "${BENCH_ENV_VERSION}" -f "${envfile}" --context "${ctx}"
}

run_smoke_test() {
  log_info "running live sandbox smoke test (${BENCH_ENV_NAME}:${BENCH_ENV_VERSION})"
  SMOKE_SB_ID="$(sb_create 2 2048 "${BOWL_BUILD_ROOTFS_SIZE_BYTES}" 300)"

  sb_exec "${SMOKE_SB_ID}" '
    set -eu
    uname -a
    findmnt /
    test -d /bench/work
    fio --version
    prove --version
    test -x /opt/bowl/tools/bench/pjdfstest/pjdfstest
    if mpirun --version 2>&1 | grep -qE "Open MPI\) [5-9]\."; then
      mpi_flags="--allow-run-as-root --oversubscribe --mca btl self,sm,tcp --mca btl_tcp_if_include lo"
    else
      mpi_flags="--allow-run-as-root --oversubscribe --mca btl self,vader,tcp --mca oob_tcp_if_include lo --mca btl_tcp_if_include lo"
    fi
    mpirun ${mpi_flags} -np 2 mdtest -n 10 -d /bench/work/smoke-md >/dev/null
    rm -rf /bench/work/smoke-md
  '

  sb_rm "${SMOKE_SB_ID}"
  SMOKE_SB_ID=""
  log_info "smoke test passed"
}

main() {
  TMP_DIR="$(mktemp -d)"
  detect_base_distro
  stop_bowld >/dev/null 2>&1 || true
  build_bowl_binaries
  ensure_bowld_running
  build_agent_layer
  apply_bench_env
  run_smoke_test
  log_info "prepare_env.sh complete (${BENCH_ENV_NAME}:${BENCH_ENV_VERSION})"
}

main "$@"
