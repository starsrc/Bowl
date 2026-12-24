# Contributing to Bowl

Thanks for your interest in contributing to Bowl. We value focused, well-tested changes that follow **YAGNI** and **KISS**.

## Before Opening a PR

- **Small bug fixes and docs**: Feel free to open a PR directly.
- **New features or architectural changes**: Open an issue first and wait for alignment. If an issue is labeled `status/needs-decision`, hold off on submitting a PR until maintainers finalize the design.
- **Good places to start**: Look for issues labeled [`good first issue`](https://github.com/starsrc/Bowl/labels/good%20first%20issue) or [`help wanted`](https://github.com/starsrc/Bowl/labels/help%20wanted).

## Local Development

Bowl is written in Go and uses PostgreSQL for control-plane metadata.

### macOS or Hosts Without KVM (`--driver mock`)

```bash
go build -o ./bin/bowld ./cmd/bowld
go build -o ./bin/bowl ./cmd/bowl
export BOWL_DATABASE_URL="postgres://bowl:bowl@127.0.0.1:5432/bowl?sslmode=disable"
export BOWL_EGRESS_MASTER_KEY="$(openssl rand -hex 32)"
./bin/bowld --data-dir ./data --driver mock
```

### Verification Before Submitting

```bash
go vet ./...
BOWL_TEST_DATABASE_URL="postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable" go test -count=1 ./...
bash -n install.sh
```

## Issue Types & Labels

Bowl separates **Issue Types** (single-select on issues) from **Labels** (orthogonal metadata and automation):

| Layer | Examples | Purpose |
| :--- | :--- | :--- |
| **Issue Types** (Issues only) | `Bug`, `Feature`, `Task` | Mutually exclusive issue classification (set via Issue Forms) |
| **`kind/*`** (PRs only) | `kind/feature`, `kind/bug`, `kind/perf`, `kind/docs`, `kind/chore` | Drives auto-generated release notes (`.github/release.yml`) |
| **`area/*`** | `area/sandbox`, `area/volume`, `area/image`, `area/network`, `area/cli`, `area/obs`, `area/install`, `area/ci` | Subsystem ownership (auto-applied on PRs by `.github/labeler.yml`) |
| **`status/*`** | `status/needs-triage`, `status/needs-info`, `status/needs-decision`, `status/blocked` | Exception gates only — normal progress is tracked via Draft PRs and Milestones |
| **Impact & Release** | `breaking-change`, `security`, `do-not-merge`, `skip-changelog` | High-signal release and merge guards |
| **Maintainer Automation** | `agent/ready`, `agent/needs-human`, `ci/full`, `dependencies` | Maintainer-gated coding agent dispatch and full KVM/E2E CI |

## AI-Assisted Contributions

AI coding tools are welcome, provided **a human contributor owns the result**:

- Understand, test, and verify every line you submit.
- Keep diffs scoped to the issue — avoid drive-by refactors or unrequested abstractions.
- Automated repo agents only run on issues explicitly gated by maintainers with `agent/ready`.

## Security

Do **not** report security vulnerabilities in public issues. See [SECURITY.md](./SECURITY.md).

## Code of Conduct

All participants are expected to follow our [Code of Conduct](./CODE_OF_CONDUCT.md).
