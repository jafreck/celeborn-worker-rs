# Security Policy

## Supported Versions

| Version | Apache Celeborn Target | Supported |
| --- | --- | --- |
| `0.1.x` | `0.7.0` | Yes |

## Reporting a Vulnerability

Please **do not** report security vulnerabilities through public GitHub issues.

Instead, report them privately via [GitHub Security Advisories](https://github.com/jafreck/celeborn-worker-rs/security/advisories/new) on this repository. Include:

- A description of the vulnerability and its impact
- Reproduction steps or a minimal proof of concept
- Affected module(s), transport mode(s), or configuration options

## Security Scope

`celeborn-worker-rs` enforces `unsafe_code = "forbid"` across the entire crate. Security-sensitive surfaces include:

- Netty-compatible TCP frame parsing, allocation bounds, and stream lifecycle (`transport`, `fetch`)
- PKCS#12 mTLS configuration and TLS protocol enforcement (`transport`, `http`)
- SASL `DIGEST-MD5` authentication, per-application authorization, and secret revocation (`transport`, `rpc`, `worker`)
- Remote storage credentials and SigV4 / HDFS integration (`storage`)
- HTTP REST and Prometheus endpoints (`http`)
