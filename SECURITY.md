# Security Policy

## Supported Versions

| Version | Supported |
| --- | --- |
| `0.7.x` | Yes |

## Reporting a Vulnerability

Please **do not** report security vulnerabilities through public GitHub issues.

Instead, report them privately via [GitHub Security Advisories](https://github.com/jafreck/celeborn-worker-rs/security/advisories/new) on this repository. Include:

- A description of the vulnerability and its impact
- Reproduction steps or a minimal proof of concept
- Affected crate(s), transport mode(s), or configuration options

## Security Scope

`celeborn-worker-rs` enforces `unsafe_code = "forbid"` across all crates in the workspace. Security-sensitive surfaces include:

- Netty-compatible TCP frame parsing, allocation bounds, and stream lifecycle (`celeborn-transport`, `celeborn-fetch`)
- PKCS#12 mTLS configuration and TLS protocol enforcement (`celeborn-transport`, `celeborn-http`)
- SASL `DIGEST-MD5` authentication, per-application authorization, and secret revocation (`celeborn-transport`, `celeborn-rpc`, `celeborn-worker`)
- Remote storage credentials and SigV4 / HDFS integration (`celeborn-storage`)
- HTTP REST and Prometheus endpoints (`celeborn-http`)
