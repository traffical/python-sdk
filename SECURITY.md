# Security Policy

## Supported versions

The Traffical Python SDK is pre-1.0. Security fixes are released against the
latest published `0.x` version only. Please upgrade to the most recent release
before reporting an issue.

| Version | Supported |
| ------- | --------- |
| latest `0.x` | ✅ |
| older `0.x`  | ❌ |

## Reporting a vulnerability

Please report suspected vulnerabilities privately — do **not** open a public
issue or pull request for a security problem.

- Use GitHub's **private vulnerability reporting** ("Report a vulnerability" on
  the repository's Security tab), or
- Email **security@traffical.io** with a description, affected version, and
  reproduction steps.

We aim to acknowledge reports within 3 business days and to ship a fix or
mitigation for confirmed issues as promptly as severity warrants. Please give us
a reasonable window to remediate before any public disclosure.

## Scope notes

- **Never commit real credentials.** API keys (`sk_*`) belong in environment
  variables or a secrets manager, never in source, fixtures, or tests.
- The SDK fails open: configuration/network errors degrade to
  `local_config`/defaults rather than raising into caller code. Report any input
  (malformed bundle, event payload, or context) that can crash `decide()`,
  `get_params()`, `track()`, or `track_exposure()` instead of degrading safely.
