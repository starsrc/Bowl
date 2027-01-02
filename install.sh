#!/usr/bin/env bash
set -euo pipefail

# Bowl end-to-end installer for Linux hosts.
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/starsrc/Bowl/main/install.sh | bash
#   bash install.sh --check-only

BOWL_REPO_URL="${BOWL_REPO_URL:-https://github.com/starsrc/Bowl.git}"
BOWL_RELEASE_BASE_URL="${BOWL_RELEASE_BASE_URL:-https://github.com/starsrc/Bowl/releases}"
BOWL_VERSION="${BOWL_VERSION:-latest}"
BOWL_FROM_SOURCE="${BOWL_FROM_SOURCE:-0}"
BOWL_REF="${BOWL_REF:-}"
BOWL_SRC_DIR="${BOWL_SRC_DIR:-}"
BOWL_BIN_DIR="${BOWL_BIN_DIR:-/usr/local/bin}"
BOWL_DATA_DIR="${BOWL_DATA_DIR:-/var/lib/bowl/data}"
BOWL_KERNEL_IMAGE="${BOWL_KERNEL_IMAGE:-/var/lib/bowl/vmlinux}"
BOWL_CONFIG_FILE="${BOWL_CONFIG_FILE:-/etc/bowl/bowl.yaml}"
BOWL_DATABASE_URL="${BOWL_DATABASE_URL:-}"
BOWL_GO_VERSION="${BOWL_GO_VERSION:-1.26.5}"
BOWL_FIRECRACKER_VERSION="${BOWL_FIRECRACKER_VERSION:-v1.11.0}"

# Internal override for isolated testing (empty on real hosts).
SYS_ROOT="${BOWL_SYS_ROOT:-}"

CHECK_ONLY=0
SUDO=""
PKG_MGR=""
HOST_ARCH=""
GO_ARCH=""
FC_ARCH=""
TMP_WORK_DIR=""
EFFECTIVE_DB_URL=""
CONFIG_CREATED=0
INSTALLED_VERSION=""

# --- Logging (auto-degrades when non-TTY or NO_COLOR is set) ---

if [[ -t 2 && -z "${NO_COLOR:-}" && "${TERM:-}" != "dumb" ]]; then
  C_RESET=$'\033[0m'
  C_BLUE=$'\033[1;34m'
  C_GREEN=$'\033[1;32m'
  C_RED=$'\033[1;31m'
else
  C_RESET=""
  C_BLUE=""
  C_GREEN=""
  C_RED=""
fi

log_info() { printf '%s[bowl-install]%s %s\n' "${C_BLUE}" "${C_RESET}" "$*" >&2; }
log_ok()   { printf '%s[bowl-install]%s %s\n' "${C_GREEN}" "${C_RESET}" "$*" >&2; }
log_err()  { printf '%s[bowl-install] ERROR:%s %s\n' "${C_RED}" "${C_RESET}" "$*" >&2; }

die() {
  log_err "$*"
  exit 1
}

cleanup() {
  if [[ -n "${TMP_WORK_DIR}" && -d "${TMP_WORK_DIR}" ]]; then
    rm -rf "${TMP_WORK_DIR}"
  fi
}
trap cleanup EXIT

usage() {
  cat <<EOF
Bowl Installer

Usage:
  curl -fsSL https://raw.githubusercontent.com/starsrc/Bowl/main/install.sh | bash
  bash install.sh [--check-only] [--help]

Options:
  --check-only    Run host OS/hardware compatibility checks and exit without installing.
  -h, --help      Show this help message and exit.

Environment variables (all optional):
  BOWL_VERSION              Release tag to install (e.g. v0.1.0), or 'latest' (default: ${BOWL_VERSION})
  BOWL_FROM_SOURCE          Set to 1 to force building from source instead of prebuilt release binaries
  BOWL_RELEASE_BASE_URL     GitHub Releases base URL (default: ${BOWL_RELEASE_BASE_URL})
  BOWL_REPO_URL             Git repository URL for source builds (default: ${BOWL_REPO_URL})
  BOWL_REF                  Git branch, tag, or commit to build from source (forces source build when set)
  BOWL_SRC_DIR              Existing local Bowl source directory (forces source build, skips git clone)
  BOWL_BIN_DIR              Install directory for binaries (default: ${BOWL_BIN_DIR})
  BOWL_DATA_DIR             Default bowld data_dir (default: ${BOWL_DATA_DIR})
  BOWL_KERNEL_IMAGE         Guest vmlinux kernel path (default: ${BOWL_KERNEL_IMAGE})
  BOWL_CONFIG_FILE          Unified bowl.yaml path (default: ${BOWL_CONFIG_FILE})
  BOWL_DATABASE_URL         External PostgreSQL URL (skips local PostgreSQL setup)
  BOWL_GO_VERSION           Minimum / installed Go version for source builds (default: ${BOWL_GO_VERSION})
  BOWL_FIRECRACKER_VERSION  Firecracker release version (default: ${BOWL_FIRECRACKER_VERSION})
EOF
}

parse_args() {
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --check-only)
        CHECK_ONLY=1
        shift
        ;;
      -h|--help)
        usage
        exit 0
        ;;
      *)
        die "Unknown argument: $1 (run with --help for usage)"
        ;;
    esac
  done
}

# --- Helpers ---

run_root() {
  if [[ -n "${SUDO}" ]]; then
    "${SUDO}" "$@"
  else
    "$@"
  fi
}

version_ge() {
  # Returns 0 if semver $1 >= $2 (numeric major.minor.patch).
  local a="$1" b="$2"
  local a1 a2 a3 b1 b2 b3
  IFS='.' read -r a1 a2 a3 <<< "${a}"
  IFS='.' read -r b1 b2 b3 <<< "${b}"
  a1="${a1%%[^0-9]*}"; a2="${a2%%[^0-9]*}"; a3="${a3%%[^0-9]*}"
  b1="${b1%%[^0-9]*}"; b2="${b2%%[^0-9]*}"; b3="${b3%%[^0-9]*}"
  a1="${a1:-0}"; a2="${a2:-0}"; a3="${a3:-0}"
  b1="${b1:-0}"; b2="${b2:-0}"; b3="${b3:-0}"

  if (( 10#${a1} != 10#${b1} )); then (( 10#${a1} > 10#${b1} )); return; fi
  if (( 10#${a2} != 10#${b2} )); then (( 10#${a2} > 10#${b2} )); return; fi
  (( 10#${a3} >= 10#${b3} ))
}

has_char_device() {
  local dev="$1"
  if [[ -z "${SYS_ROOT}" ]]; then
    [[ -c "${dev}" ]]
  else
    [[ -e "${SYS_ROOT}${dev}" ]]
  fi
}

is_valid_kernel_image() {
  local path="$1"
  [[ -f "${path}" ]] || return 1
  local magic
  if [[ "${FC_ARCH}" == "aarch64" ]]; then
    # ARM64 Linux kernel Image header magic "ARM\x64" at byte offset 56 (or ELF64).
    magic="$(od -An -tx1 -j56 -N4 "${path}" 2>/dev/null | tr -d ' \n\r\t')"
    [[ "${magic}" == "41524d64" ]] && return 0
  fi
  magic="$(od -An -tx1 -N5 "${path}" 2>/dev/null | tr -d ' \n\r\t')"
  [[ "${magic}" == "7f454c4602" ]]
}

kernel_image_version() {
  local path="$1"
  [[ -f "${path}" ]] || return 1
  grep -aEo 'Linux version [0-9]+\.[0-9]+\.[0-9]+' "${path}" 2>/dev/null | head -n 1 | awk '{print $3}' || true
}

discover_firecracker_ci_kernel_618() {
  local s3="$1"
  local arch="$2"
  local start_after=""
  local all_prefixes=""

  while true; do
    local url="${s3}?list-type=2&prefix=firecracker-ci/202&delimiter=/"
    if [[ -n "${start_after}" ]]; then
      url="${url}&start-after=${start_after}"
    fi
    local xml
    xml="$(curl -fsSL "${url}")" || return 1
    local page_prefixes
    page_prefixes="$(printf '%s' "${xml}" \
      | grep -Eo '<Prefix>firecracker-ci/202[^<]+/</Prefix>' \
      | sed -E 's|^<Prefix>||; s|</Prefix>$||' || true)"
    if [[ -n "${page_prefixes}" ]]; then
      all_prefixes="${all_prefixes:+${all_prefixes}$'\n'}${page_prefixes}"
      start_after="$(printf '%s\n' "${page_prefixes}" | tail -n 1)"
    fi
    if ! printf '%s' "${xml}" | grep -q '<IsTruncated>true</IsTruncated>'; then
      break
    fi
    [[ -n "${page_prefixes}" ]] || break
  done

  local pfx kernel_key=""
  while IFS= read -r pfx; do
    [[ -z "${pfx}" ]] && continue
    kernel_key="$(curl -fsSL "${s3}?list-type=2&prefix=${pfx}${arch}/vmlinux-6.18." \
      | grep -Eo "<Key>${pfx}${arch}/vmlinux-6\.18\.[0-9]+</Key>" \
      | sed -E 's|^<Key>||; s|</Key>$||' \
      | sort -V \
      | tail -n 1 || true)"
    if [[ -n "${kernel_key}" ]]; then
      printf '%s\n' "${kernel_key}"
      return 0
    fi
  done < <(printf '%s\n' "${all_prefixes}" | sort -Vr)

  return 1
}

# --- Step 1: Host environment & hardware compatibility checks ---

check_environment() {
  log_info "Checking host environment and hardware compatibility..."

  local os_name
  os_name="$(uname -s)"
  if [[ "${os_name}" != "Linux" ]]; then
    die "Unsupported OS '${os_name}'. Bowl requires Linux with KVM (/dev/kvm), TUN/TAP (/dev/net/tun), and nftables (nf_tables) to run sandboxes."
  fi

  HOST_ARCH="$(uname -m)"
  case "${HOST_ARCH}" in
    x86_64)
      GO_ARCH="amd64"
      FC_ARCH="x86_64"
      ;;
    aarch64|arm64)
      GO_ARCH="arm64"
      FC_ARCH="aarch64"
      ;;
    *)
      die "Unsupported CPU architecture '${HOST_ARCH}'. Bowl requires 64-bit Linux on x86_64 or aarch64."
      ;;
  esac

  local failures=0

  # Kernel version check (>= 4.14 required by Firecracker + nftables + memfd_create)
  local kernel_rel kernel_mm
  kernel_rel="$(uname -r)"
  kernel_mm="$(printf '%s' "${kernel_rel}" | sed -E 's/^([0-9]+\.[0-9]+).*/\1/')"
  if [[ ! "${kernel_mm}" =~ ^[0-9]+\.[0-9]+$ ]]; then
    log_err "Unable to parse Linux kernel version from 'uname -r': ${kernel_rel}"
    failures=$((failures + 1))
  elif ! version_ge "${kernel_mm}.0" "4.14.0"; then
    log_err "Unsupported Linux kernel '${kernel_rel}'. Bowl requires Linux >= 4.14 (recommended >= 5.10) for Firecracker and nftables network isolation."
    failures=$((failures + 1))
  fi

  # Hardware virtualization / KVM check
  if ! has_char_device "/dev/kvm"; then
    if [[ "${FC_ARCH}" == "x86_64" ]]; then
      local cpuinfo="${SYS_ROOT}/proc/cpuinfo"
      if [[ -r "${cpuinfo}" ]] && ! grep -Eq '\b(vmx|svm)\b' "${cpuinfo}"; then
        log_err "Hardware virtualization (Intel VT-x / AMD-V) is not available on this CPU or not exposed by your hypervisor, and /dev/kvm is missing. Enable virtualization in BIOS/UEFI, enable nested virtualization, or use a bare-metal / KVM-enabled host."
      else
        log_err "/dev/kvm is missing. Firecracker sandboxes require KVM hardware virtualization. Load the KVM module (e.g. 'sudo modprobe kvm_intel' or 'sudo modprobe kvm_amd') or expose /dev/kvm to this host/container."
      fi
    else
      log_err "/dev/kvm is missing. Firecracker sandboxes require KVM hardware virtualization (ARM64 EL2 / nested KVM). Ensure KVM is enabled in the kernel and /dev/kvm is exposed."
    fi
    failures=$((failures + 1))
  fi

  # TUN/TAP device check (required for Firecracker TAP networking)
  if ! has_char_device "/dev/net/tun"; then
    log_err "/dev/net/tun is missing. Bowl sandbox networking requires Linux TUN/TAP support. Enable it with 'sudo modprobe tun' or expose /dev/net/tun to this host/container."
    failures=$((failures + 1))
  fi

  # nf_tables check (required for NetNS/host nftables firewall & 1:1 NAT)
  if ! { [[ -d "${SYS_ROOT}/sys/module/nf_tables" ]] \
    || { [[ -r "${SYS_ROOT}/proc/modules" ]] && grep -Eq '^nf_tables\b' "${SYS_ROOT}/proc/modules"; } \
    || { [[ -r "${SYS_ROOT}/lib/modules/${kernel_rel}/modules.builtin" ]] && grep -Eq '(^|/)nf_tables\.ko' "${SYS_ROOT}/lib/modules/${kernel_rel}/modules.builtin"; } \
    || { [[ -r "${SYS_ROOT}/boot/config-${kernel_rel}" ]] && grep -Eq '^CONFIG_NF_TABLES=[ym]' "${SYS_ROOT}/boot/config-${kernel_rel}"; } \
    || { [[ -z "${SYS_ROOT}" ]] && command -v modinfo >/dev/null 2>&1 && modinfo nf_tables >/dev/null 2>&1; } \
    || { [[ -z "${SYS_ROOT}" ]] && command -v nft >/dev/null 2>&1 && nft list tables >/dev/null 2>&1; }; }; then
    log_err "Linux nf_tables support was not detected. Bowl sandbox networking requires kernel nf_tables (CONFIG_NF_TABLES=y/m). Load it with 'sudo modprobe nf_tables' or use a kernel with nf_tables enabled."
    failures=$((failures + 1))
  fi

  # IPv4 forwarding check (required for NetNS veth <-> host routing & 1:1 NAT)
  local ip_fwd_file="${SYS_ROOT}/proc/sys/net/ipv4/ip_forward"
  if [[ ! -r "${ip_fwd_file}" ]] || [[ "$(tr -d '[:space:]' < "${ip_fwd_file}")" != "1" ]]; then
    log_err "IPv4 forwarding is disabled (${ip_fwd_file} != 1). Bowl sandbox networking requires net.ipv4.ip_forward=1. Enable it with 'sudo sysctl -w net.ipv4.ip_forward=1' (and persist in /etc/sysctl.d/99-bowl.conf)."
    failures=$((failures + 1))
  fi

  if (( failures > 0 )); then
    die "Host compatibility check failed with ${failures} issue(s) above. Aborting before making any changes."
  fi

  log_ok "Host environment compatible: Linux ${kernel_rel} (${FC_ARCH}), /dev/kvm, /dev/net/tun, nf_tables, net.ipv4.ip_forward=1."
}

# --- Step 2: Privilege & package manager detection ---

setup_privileges() {
  if [[ "$(id -u)" -eq 0 ]]; then
    SUDO=""
  elif command -v sudo >/dev/null 2>&1; then
    SUDO="sudo"
  else
    die "Root privileges or 'sudo' are required to install dependencies and binaries into ${BOWL_BIN_DIR}. Re-run as root or install sudo."
  fi
}

detect_pkg_mgr() {
  if command -v apt-get >/dev/null 2>&1; then
    PKG_MGR="apt"
  elif command -v dnf >/dev/null 2>&1; then
    PKG_MGR="dnf"
  elif command -v yum >/dev/null 2>&1; then
    PKG_MGR="yum"
  else
    PKG_MGR=""
  fi
}

# --- Step 3: Auto-install missing software dependencies ---

install_system_packages() {
  local need_pg=0
  if [[ -z "${BOWL_DATABASE_URL}" ]]; then
    if ! command -v psql >/dev/null 2>&1 || { ! command -v postgres >/dev/null 2>&1 && ! compgen -G '/usr/lib/postgresql/*/bin/postgres' >/dev/null; }; then
      need_pg=1
    fi
  fi

  local missing_pkgs=()
  command -v curl >/dev/null 2>&1    || missing_pkgs+=("curl")
  command -v tar >/dev/null 2>&1     || missing_pkgs+=("tar")
  command -v openssl >/dev/null 2>&1 || missing_pkgs+=("openssl")
  if [[ ! -e "${SYS_ROOT}/etc/ssl/certs/ca-certificates.crt" && ! -e "${SYS_ROOT}/etc/pki/tls/certs/ca-bundle.crt" ]]; then
    missing_pkgs+=("ca-certificates")
  fi

  if (( need_pg == 1 )); then
    case "${PKG_MGR}" in
      apt)     missing_pkgs+=("postgresql" "postgresql-client") ;;
      dnf|yum) missing_pkgs+=("postgresql-server" "postgresql") ;;
      *)       missing_pkgs+=("postgresql") ;;
    esac
  fi

  if (( ${#missing_pkgs[@]} == 0 )); then
    log_ok "Required system packages already installed."
    return 0
  fi

  if [[ -z "${PKG_MGR}" ]]; then
    die "Missing required packages (${missing_pkgs[*]}), and no supported package manager (apt-get, dnf, yum) was found. Install them manually and re-run."
  fi

  log_info "Installing missing system packages via ${PKG_MGR}: ${missing_pkgs[*]}"
  case "${PKG_MGR}" in
    apt)
      run_root env DEBIAN_FRONTEND=noninteractive apt-get update -qq
      run_root env DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends "${missing_pkgs[@]}"
      ;;
    dnf)
      run_root dnf install -y -q "${missing_pkgs[@]}"
      ;;
    yum)
      run_root yum install -y -q "${missing_pkgs[@]}"
      ;;
  esac
  log_ok "System packages installed."
}

install_go() {
  export PATH="/usr/local/go/bin:${PATH}"

  if command -v go >/dev/null 2>&1; then
    local cur_ver
    cur_ver="$(go version | awk '{print $3}' | sed 's/^go//')"
    if [[ "${cur_ver}" =~ ^[0-9]+\.[0-9]+(\.[0-9]+)?$ ]] && version_ge "${cur_ver}" "${BOWL_GO_VERSION}"; then
      log_ok "Go ${cur_ver} already satisfies >= ${BOWL_GO_VERSION}."
      return 0
    fi
    log_info "Upgrading Go from ${cur_ver} to ${BOWL_GO_VERSION} (${GO_ARCH})..."
  else
    log_info "Installing Go ${BOWL_GO_VERSION} (${GO_ARCH})..."
  fi

  local tarball="${TMP_WORK_DIR}/go${BOWL_GO_VERSION}.linux-${GO_ARCH}.tar.gz"
  curl -fsSL "https://go.dev/dl/go${BOWL_GO_VERSION}.linux-${GO_ARCH}.tar.gz" -o "${tarball}"
  run_root rm -rf /usr/local/go
  run_root tar -C /usr/local -xzf "${tarball}"
  rm -f "${tarball}"

  run_root install -d -m 0755 "${BOWL_BIN_DIR}"
  run_root ln -sf /usr/local/go/bin/go "${BOWL_BIN_DIR}/go"
  run_root ln -sf /usr/local/go/bin/gofmt "${BOWL_BIN_DIR}/gofmt"
  log_ok "Installed $(go version)."
}

install_firecracker() {
  local fc_bin="${BOWL_BIN_DIR}/firecracker"
  local jailer_bin="${BOWL_BIN_DIR}/jailer"
  local want_ver="${BOWL_FIRECRACKER_VERSION#v}"

  if [[ -x "${fc_bin}" && -x "${jailer_bin}" ]] && "${fc_bin}" --version 2>/dev/null | grep -q "${want_ver}"; then
    log_ok "Firecracker ${BOWL_FIRECRACKER_VERSION} and jailer already installed."
    return 0
  fi

  log_info "Installing Firecracker ${BOWL_FIRECRACKER_VERSION} and jailer (${FC_ARCH})..."
  local fc_dir="${TMP_WORK_DIR}/firecracker"
  mkdir -p "${fc_dir}"
  local url="https://github.com/firecracker-microvm/firecracker/releases/download/${BOWL_FIRECRACKER_VERSION}/firecracker-${BOWL_FIRECRACKER_VERSION}-${FC_ARCH}.tgz"
  curl -fsSL "${url}" -o "${fc_dir}/fc.tgz"
  tar -xzf "${fc_dir}/fc.tgz" -C "${fc_dir}"

  local rel_dir="${fc_dir}/release-${BOWL_FIRECRACKER_VERSION}-${FC_ARCH}"
  run_root install -d -m 0755 "${BOWL_BIN_DIR}"
  run_root install -m 0755 "${rel_dir}/firecracker-${BOWL_FIRECRACKER_VERSION}-${FC_ARCH}" "${fc_bin}"
  run_root install -m 0755 "${rel_dir}/jailer-${BOWL_FIRECRACKER_VERSION}-${FC_ARCH}" "${jailer_bin}"
  rm -rf "${fc_dir}"
  log_ok "Installed $("${fc_bin}" --version | head -n1)."
}

install_guest_kernel() {
  if is_valid_kernel_image "${BOWL_KERNEL_IMAGE}"; then
    local existing_ver
    existing_ver="$(kernel_image_version "${BOWL_KERNEL_IMAGE}")"
    if [[ "${existing_ver}" == 6.18.* ]]; then
      log_ok "Guest kernel ${existing_ver} already installed at ${BOWL_KERNEL_IMAGE}."
      return 0
    fi
    log_info "Replacing guest kernel at ${BOWL_KERNEL_IMAGE} (found ${existing_ver:-unknown}, require 6.18.*)..."
  fi

  log_info "Downloading Firecracker CI guest kernel (vmlinux-6.18.*, ${FC_ARCH})..."
  local s3="https://s3.amazonaws.com/spec.ccfc.min"
  local kernel_key=""
  kernel_key="$(discover_firecracker_ci_kernel_618 "${s3}" "${FC_ARCH}" || true)"

  if [[ -z "${kernel_key}" ]]; then
    die "Failed to discover a Firecracker CI vmlinux-6.18.* kernel for ${FC_ARCH} from ${s3}."
  fi

  local tmp_kernel="${TMP_WORK_DIR}/vmlinux"
  curl -fsSL "${s3}/${kernel_key}" -o "${tmp_kernel}"
  if ! is_valid_kernel_image "${tmp_kernel}"; then
    die "Downloaded guest kernel (${s3}/${kernel_key}) is not a valid uncompressed ${FC_ARCH} vmlinux image."
  fi
  local dl_ver
  dl_ver="$(kernel_image_version "${tmp_kernel}")"
  if [[ "${dl_ver}" != 6.18.* ]]; then
    die "Downloaded guest kernel (${s3}/${kernel_key}) reported version '${dl_ver:-unknown}', expected 6.18.*."
  fi

  run_root install -d -m 0755 "$(dirname "${BOWL_KERNEL_IMAGE}")"
  run_root install -m 0644 "${tmp_kernel}" "${BOWL_KERNEL_IMAGE}"
  rm -f "${tmp_kernel}"
  log_ok "Installed guest kernel (${kernel_key}, version ${dl_ver}) -> ${BOWL_KERNEL_IMAGE}."
}

setup_postgres() {
  if [[ -n "${BOWL_DATABASE_URL}" ]]; then
    EFFECTIVE_DB_URL="${BOWL_DATABASE_URL}"
    log_info "Using provided BOWL_DATABASE_URL; skipping local PostgreSQL setup."
    return 0
  fi

  log_info "Configuring local PostgreSQL for Bowl..."

  # RHEL/Fedora/CentOS require initdb and password auth on localhost TCP.
  local pg_hba_changed=0
  if [[ "${PKG_MGR}" == "dnf" || "${PKG_MGR}" == "yum" ]]; then
    if ! run_root test -f /var/lib/pgsql/data/PG_VERSION; then
      if command -v postgresql-setup >/dev/null 2>&1; then
        run_root postgresql-setup --initdb >/dev/null
      else
        run_root su - postgres -c "initdb -D /var/lib/pgsql/data" >/dev/null
      fi
    fi
    local hba="/var/lib/pgsql/data/pg_hba.conf"
    if run_root test -f "${hba}" && run_root grep -Eq '^[[:space:]]*host[[:space:]]+all[[:space:]]+all[[:space:]]+127\.0\.0\.1/32[[:space:]]+ident' "${hba}"; then
      run_root sed -i -E 's/^([[:space:]]*host[[:space:]]+all[[:space:]]+all[[:space:]]+127\.0\.0\.1\/32[[:space:]]+)ident/\1scram-sha-256/' "${hba}"
      pg_hba_changed=1
    fi
  fi

  if command -v systemctl >/dev/null 2>&1 && [[ -d /run/systemd/system ]]; then
    run_root systemctl enable --now postgresql >/dev/null 2>&1 || run_root systemctl restart postgresql
    if (( pg_hba_changed == 1 )); then
      run_root systemctl reload postgresql >/dev/null 2>&1 || run_root systemctl restart postgresql
    fi
  elif command -v service >/dev/null 2>&1; then
    run_root service postgresql start >/dev/null 2>&1 || run_root service postgresql restart
    if (( pg_hba_changed == 1 )); then
      run_root service postgresql reload >/dev/null 2>&1 || run_root service postgresql restart
    fi
  else
    die "Unable to start PostgreSQL service (neither systemd nor 'service' is available)."
  fi

  # Wait briefly for PostgreSQL to accept connections.
  local ready=0 i
  for (( i = 1; i <= 20; i++ )); do
    if run_root su - postgres -c "psql -Atc 'SELECT 1'" >/dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 0.5
  done
  if (( ready == 0 )); then
    die "PostgreSQL service did not become ready in time."
  fi

  # Preserve existing credentials if bowl.yaml already exists.
  if run_root test -f "${BOWL_CONFIG_FILE}"; then
    log_ok "PostgreSQL is running; preserving existing config at ${BOWL_CONFIG_FILE}."
    return 0
  fi

  local db_pass
  db_pass="$(openssl rand -hex 16)"

  if run_root su - postgres -c "psql -tAc \"SELECT 1 FROM pg_roles WHERE rolname='bowl'\"" | grep -qx '1'; then
    run_root su - postgres -c "psql -v ON_ERROR_STOP=1 -c \"SET password_encryption = 'scram-sha-256'; ALTER ROLE bowl WITH LOGIN PASSWORD '${db_pass}';\"" >/dev/null
  else
    run_root su - postgres -c "psql -v ON_ERROR_STOP=1 -c \"SET password_encryption = 'scram-sha-256'; CREATE ROLE bowl WITH LOGIN PASSWORD '${db_pass}';\"" >/dev/null
  fi

  if ! run_root su - postgres -c "psql -tAc \"SELECT 1 FROM pg_database WHERE datname='bowl'\"" | grep -qx '1'; then
    run_root su - postgres -c "createdb -O bowl bowl"
  fi

  EFFECTIVE_DB_URL="postgres://bowl:${db_pass}@127.0.0.1:5432/bowl?sslmode=disable"
  if ! psql "${EFFECTIVE_DB_URL}" -Atc 'SELECT 1;' >/dev/null 2>&1; then
    die "Failed to verify PostgreSQL connection for role 'bowl' on 127.0.0.1:5432/bowl."
  fi
  log_ok "PostgreSQL database 'bowl' is ready."
}

# --- Step 4: Install Bowl binaries (prebuilt release preferred, source build fallback) ---

verify_sha256() {
  local file="$1"
  local expected="$2"
  local actual=""
  if command -v sha256sum >/dev/null 2>&1; then
    actual="$(sha256sum "${file}" | awk '{print $1}')"
  elif command -v shasum >/dev/null 2>&1; then
    actual="$(shasum -a 256 "${file}" | awk '{print $1}')"
  elif command -v openssl >/dev/null 2>&1; then
    actual="$(openssl dgst -sha256 "${file}" | awk '{print $NF}')"
  else
    die "No SHA256 tool found (sha256sum, shasum, or openssl) to verify release artifact."
  fi
  if [[ "${actual}" != "${expected}" ]]; then
    die "SHA256 mismatch for $(basename "${file}"): expected ${expected}, got ${actual}."
  fi
}

resolve_latest_release_tag() {
  local eff_url=""
  eff_url="$(curl -fsSLI -o /dev/null -w '%{url_effective}' "${BOWL_RELEASE_BASE_URL}/latest" 2>/dev/null || true)"
  if [[ "${eff_url}" =~ /releases/tag/([^/?#]+)$ ]]; then
    printf '%s' "${BASH_REMATCH[1]}"
    return 0
  fi
  return 1
}

install_binaries_from_dir() {
  local bin_dir="$1"
  run_root install -d -m 0755 "${BOWL_BIN_DIR}" "${BOWL_DATA_DIR}"
  run_root install -m 0755 "${bin_dir}/bowld" "${BOWL_BIN_DIR}/bowld"
  run_root install -m 0755 "${bin_dir}/bowl" "${BOWL_BIN_DIR}/bowl"
  run_root install -m 0755 "${bin_dir}/bowl-agent" "${BOWL_BIN_DIR}/bowl-agent"

  "${BOWL_BIN_DIR}/bowld" --version >/dev/null
  "${BOWL_BIN_DIR}/bowl" --version >/dev/null
  INSTALLED_VERSION="$("${BOWL_BIN_DIR}/bowl" -q version 2>/dev/null || "${BOWL_BIN_DIR}/bowl" --version)"

  log_ok "Installed bowld, bowl, and bowl-agent (${INSTALLED_VERSION}) to ${BOWL_BIN_DIR}."
}

install_bowl_release() {
  local tag="$1"
  local asset="bowl_${tag}_linux_${GO_ARCH}.tar.gz"
  local dl_base="${BOWL_RELEASE_BASE_URL}/download/${tag}"
  local rel_dir="${TMP_WORK_DIR}/bowl-release"
  mkdir -p "${rel_dir}"

  log_info "Downloading Bowl ${tag} prebuilt binaries (${asset})..."
  curl -fsSL "${dl_base}/${asset}" -o "${rel_dir}/${asset}"
  curl -fsSL "${dl_base}/checksums.txt" -o "${rel_dir}/checksums.txt"

  local expected_sha
  expected_sha="$(awk -v f="${asset}" '$2 == f || $2 == ("*" f) { print $1; exit }' "${rel_dir}/checksums.txt")"
  if [[ -z "${expected_sha}" ]]; then
    die "Checksum entry for ${asset} not found in ${dl_base}/checksums.txt."
  fi
  verify_sha256 "${rel_dir}/${asset}" "${expected_sha}"
  log_ok "Verified SHA256 checksum for ${asset}."

  tar -xzf "${rel_dir}/${asset}" -C "${rel_dir}"
  [[ -f "${rel_dir}/bowld" && -f "${rel_dir}/bowl" && -f "${rel_dir}/bowl-agent" ]] \
    || die "Release archive ${asset} is missing one or more required binaries (bowld, bowl, bowl-agent)."

  install_binaries_from_dir "${rel_dir}"
}

ensure_git() {
  if command -v git >/dev/null 2>&1; then
    return 0
  fi
  if [[ -z "${PKG_MGR}" ]]; then
    die "git is required to build Bowl from source, and no supported package manager was found."
  fi
  log_info "Installing git via ${PKG_MGR}..."
  case "${PKG_MGR}" in
    apt)
      run_root env DEBIAN_FRONTEND=noninteractive apt-get update -qq
      run_root env DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends git
      ;;
    dnf) run_root dnf install -y -q git ;;
    yum) run_root yum install -y -q git ;;
  esac
}

build_and_install_bowl() {
  install_go

  local src_dir=""
  local ref="${BOWL_REF:-main}"
  if [[ -n "${BOWL_SRC_DIR}" ]]; then
    [[ -f "${BOWL_SRC_DIR}/go.mod" ]] || die "BOWL_SRC_DIR (${BOWL_SRC_DIR}) does not contain go.mod."
    src_dir="${BOWL_SRC_DIR}"
    log_info "Building Bowl from local source: ${src_dir}"
  else
    ensure_git
    src_dir="${TMP_WORK_DIR}/bowl-src"
    log_info "Fetching Bowl source (${BOWL_REPO_URL} @ ${ref})..."
    if ! git clone --depth 1 --branch "${ref}" "${BOWL_REPO_URL}" "${src_dir}" >/dev/null 2>&1; then
      rm -rf "${src_dir}"
      git clone "${BOWL_REPO_URL}" "${src_dir}" >/dev/null
      git -C "${src_dir}" checkout "${ref}" >/dev/null
    fi
  fi

  local mod_flags=()
  if [[ -f "${src_dir}/vendor/modules.txt" ]]; then
    mod_flags=(-mod=vendor)
  fi

  local out_dir="${TMP_WORK_DIR}/bin"
  mkdir -p "${out_dir}"

  local build_ver="${ref}"
  local build_commit=""
  local build_date=""
  build_commit="$(git -C "${src_dir}" rev-parse --short=12 HEAD 2>/dev/null || true)"
  build_date="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  local ldflags="-s -w -X github.com/starsrc/bowl/pkg/version.Version=${build_ver} -X github.com/starsrc/bowl/pkg/version.Commit=${build_commit} -X github.com/starsrc/bowl/pkg/version.Date=${build_date}"

  log_info "Building bowld, bowl, and bowl-agent from source..."
  (
    cd "${src_dir}"
    CGO_ENABLED=0 go build ${mod_flags[@]+"${mod_flags[@]}"} -ldflags "${ldflags}" -o "${out_dir}/bowld" ./cmd/bowld
    CGO_ENABLED=0 go build ${mod_flags[@]+"${mod_flags[@]}"} -ldflags "${ldflags}" -o "${out_dir}/bowl" ./cmd/bowl
    CGO_ENABLED=0 GOOS=linux GOARCH="${GO_ARCH}" go build ${mod_flags[@]+"${mod_flags[@]}"} -ldflags "${ldflags}" -o "${out_dir}/bowl-agent" ./cmd/bowl-agent
  )

  install_binaries_from_dir "${out_dir}"
}

install_bowl() {
  if [[ -n "${BOWL_SRC_DIR}" || "${BOWL_FROM_SOURCE}" == "1" || -n "${BOWL_REF}" ]]; then
    build_and_install_bowl
    return 0
  fi

  local tag="${BOWL_VERSION}"
  if [[ "${tag}" == "latest" ]]; then
    if tag="$(resolve_latest_release_tag)"; then
      install_bowl_release "${tag}"
      return 0
    fi
    log_info "No published GitHub Release found at ${BOWL_RELEASE_BASE_URL}; falling back to building from source."
    build_and_install_bowl
    return 0
  fi

  install_bowl_release "${tag}"
}

# --- Step 5: Write unified default configuration ---

write_default_config() {
  if run_root test -f "${BOWL_CONFIG_FILE}"; then
    log_ok "Existing config preserved at ${BOWL_CONFIG_FILE}."
    return 0
  fi

  local tmp_cfg="${TMP_WORK_DIR}/bowl.yaml"
  cat > "${tmp_cfg}" <<EOF
# Unified Bowl configuration (generated by install.sh)
# Precedence: CLI flags > BOWL_* environment variables > bowl.yaml > built-in defaults

data_dir: "${BOWL_DATA_DIR}"
unix_socket: "/tmp/bowl/bowld.sock"

database:
  url: "${EFFECTIVE_DB_URL}"

sandbox:
  firecracker_bin: "${BOWL_BIN_DIR}/firecracker"
  kernel_image_path: "${BOWL_KERNEL_IMAGE}"
  network:
    host_cidr: "10.11.0.0/16"
    vrt_cidr: "10.12.0.0/16"
    global_deny_out:
      - "169.254.0.0/16"
      - "127.0.0.0/8"
      - "100.64.0.0/10"
    dns_upstreams: []
    manage_docker_fwd: true
EOF

  local cfg_dir
  cfg_dir="$(dirname "${BOWL_CONFIG_FILE}")"
  run_root install -d -m 0755 "${cfg_dir}"

  # Allow both root (bowld) and the invoking user (bowl CLI) to read bowl.yaml without world-read permissions.
  local cfg_gid=""
  if [[ -n "${SUDO}" ]]; then
    cfg_gid="$(id -g)"
  elif [[ -n "${SUDO_GID:-}" && "${SUDO_GID}" != "0" ]]; then
    cfg_gid="${SUDO_GID}"
  fi

  if [[ -n "${cfg_gid}" ]]; then
    run_root install -m 0640 -o 0 -g "${cfg_gid}" "${tmp_cfg}" "${BOWL_CONFIG_FILE}"
  else
    run_root install -m 0600 -o 0 -g 0 "${tmp_cfg}" "${BOWL_CONFIG_FILE}"
  fi

  CONFIG_CREATED=1
  log_ok "Wrote unified configuration to ${BOWL_CONFIG_FILE}."
}

print_summary() {
  cat <<EOF

Bowl installation complete!

Installed components:
  bowld        ${BOWL_BIN_DIR}/bowld
  bowl         ${BOWL_BIN_DIR}/bowl
  bowl-agent   ${BOWL_BIN_DIR}/bowl-agent
  firecracker  ${BOWL_BIN_DIR}/firecracker
  jailer       ${BOWL_BIN_DIR}/jailer
  vmlinux      ${BOWL_KERNEL_IMAGE}
  data_dir     ${BOWL_DATA_DIR}
  config       ${BOWL_CONFIG_FILE}$(if (( CONFIG_CREATED == 0 )); then printf ' (existing, unchanged)'; fi)

Next steps:
  1. Start the daemon (loads ${BOWL_CONFIG_FILE} automatically):
       sudo bowld

  2. In another terminal, verify health and pull a base layer:
       sudo bowl health
       sudo bowl layer pull oci://alpine:latest
EOF
}

main() {
  parse_args "$@"
  check_environment
  if (( CHECK_ONLY == 1 )); then
    exit 0
  fi

  setup_privileges
  detect_pkg_mgr
  TMP_WORK_DIR="$(mktemp -d)"

  install_system_packages
  install_firecracker
  install_guest_kernel
  setup_postgres
  install_bowl
  write_default_config
  print_summary
}

main "$@"
