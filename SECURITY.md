# Security policy

MeterStore keeps settlement-relevant metering data for years. A row that reads
back different from what was written, a read that crosses a tenant, or an
erased subject that becomes linkable again is a security bug, not only a
correctness one.

## Reporting a vulnerability

Report privately through
[GitHub security advisories](https://github.com/hupe1980/meterstore/security/advisories/new).
Do not open a public issue, discussion or pull request for a vulnerability
until a fix is released. Include the version, the feature set, the deployment
shape (PostgreSQL version, catalogue type) and the smallest reproduction you
have.

A wrong regulatory reading — a clause, a deadline, a code list — is not a
vulnerability; report it as a public issue citing the publication.

## Supported versions

Until 1.0, only the latest release receives fixes. A fix ships as a new release;
there are no backports.

## Scope

In scope: the `meterstore` library, the `meterstore` CLI, the Flight SQL service
and the Iceberg REST façade it builds, and the stored form they write — the
PostgreSQL schema and the Iceberg tables.

Out of scope, because the deployment owns them:

- **Authentication and TLS on the serving surfaces.** The library returns a
  service rather than binding a port; both surfaces are read-only and
  unauthenticated by design. See [the CLI reference](site/content/docs/cli.md).
- **PostgreSQL, the catalogue and the object store** themselves, their
  credentials and their encryption at rest.
- **Vulnerabilities in dependencies** that MeterStore does not reach; report
  those upstream. `cargo-deny` runs in CI against the pinned lockfile.

## What the crate defends, and where it says so

Each boundary is stated once, on the page linked:

| Boundary | Stated in |
|---|---|
| Credentials, SQL injection, caller-supplied SQL, least privilege, transport, at rest, serving surfaces, supply chain | [General security posture](site/content/docs/privacy.md#general-security-posture) |
| Verified TLS by default for PostgreSQL; HTTPS-only REST catalogues | [Encrypted connections](site/content/docs/configuration.md#encrypted-connections) |
| A refused write (`IntegrityViolation`) versus a broken invariant (`InvariantViolated`), and what to retry | [Errors, and which to retry](site/content/docs/operations.md#errors-and-which-to-retry) |
| Reader pins: a live query keeps the partitions it planned against | [Architecture](site/content/docs/architecture.md) |
| Pseudonymisation, erasure by collection year, keeping a subject erased | [Privacy and retention](site/content/docs/privacy.md) |
| Confining a session to one tenant's rows | [Confining a session](site/content/docs/querying.md#confining-a-session) |
