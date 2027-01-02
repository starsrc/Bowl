# Security Policy

## Reporting a Vulnerability

Bowl manages isolated Firecracker sandboxes, durable disks, egress policies, and proxy-side secret injection. We take security issues seriously.

**Please do not report security vulnerabilities through public GitHub issues or pull requests.**

Instead, report them privately using [GitHub Security Advisories](https://github.com/starsrc/Bowl/security/advisories/new).

Include as much of the following as possible:

- Affected component (`sandbox`, `volume`, `egress/secrets`, `ingress`, `cli/daemon`, or `install.sh`)
- Bowl version / commit hash and host kernel version
- Minimal reproduction steps or proof-of-concept
- Potential impact (e.g., sandbox escape, secret leakage, privilege escalation)

## Response Expectations

- We aim to acknowledge receipt within **72 hours**.
- We will coordinate a fix and disclosure timeline with you before publishing any advisory.
