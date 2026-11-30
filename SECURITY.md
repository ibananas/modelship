# Security policy

Security fixes target the current release. Use matching CLI and daemon versions;
older development databases, configurations and IPC versions may be incompatible.

## Reporting a vulnerability

Use **Security → Report a vulnerability** on the repository page when private
vulnerability reporting is enabled. Include the affected version, a minimal
reproducer, expected and observed behavior, and the potential impact.

If private reporting is unavailable, open an issue requesting a private reporting
channel. Wait for a maintainer to provide that channel before sharing exploit
details. Do not include real access tokens, bootstrap keys, private keys, model
contents, database dumps or logs containing sensitive information in public issues.

## Operating ModelShip

Read the [credential and TLS guide](docs/credentials-and-security.md),
[recovery guide](docs/recovery.md) and [known limitations](docs/known-limitations.md)
before exposing an HTTPS listener. Verify peer TLS identities and keep ModelShip
home directories, credentials and backups private.
