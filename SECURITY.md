# Security Policy

## Supported Versions

Security updates are applied to the `main` branch and the latest tagged release of `GroepOnline/Smart-load-orchestra`.

| Version | Supported |
| --- | --- |
| `main` (HEAD) | Yes |
| Latest release tag | Yes |
| Older releases | No |

## Reporting a Vulnerability

ChefGroep / GroepOnline takes the security of `Smart-load-orchestra` seriously. If you discover a security vulnerability, **please do not open a public GitHub issue**.

Instead, report it responsibly using one of the following channels:

1. **GitHub Security Advisories (preferred):** Open a private vulnerability report via the repository's **Security -> Advisories -> Report a vulnerability** page.
2. **Email:** Send an encrypted or plain-text report to `security@chefgroep.nl` with `[SECURITY] Smart-load-orchestra` in the subject line.

Please include:
- A clear description of the vulnerability and affected component(s).
- Steps to reproduce or a minimal proof of concept.
- Potential impact and any suggested remediation.

## Response Timeline

- **Acknowledgement:** Within 2 business days.
- **Triage & Assessment:** Within 5 business days.
- **Remediation & Disclosure:** Coordinated with the reporter once a verified fix is released.

## Scope & Hardening

- Never commit credentials, tokens, private keys, or raw webhook signing secrets (`whsec_...`) to git history.
- Untrusted HTTP request fields must be sanitized before structured logging.
- All CI workflows follow least-privilege permissions (`permissions: {}` at workflow level with job-scoped grants).
