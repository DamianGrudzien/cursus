# Security policy

## Supported versions

Security fixes go into the latest release line. While Cursus is at 0.x, that is the most recent
0.y.z release.

## Reporting a vulnerability

Please report vulnerabilities privately through GitHub's
[security advisories](https://github.com/DamianGrudzien/cursus/security/advisories/new) for this
repository, not in a public issue. Include the affected version, the setup (storage, broker) and,
if you can, a way to reproduce it. You'll get an answer within a week; once a fix is released, the
advisory is published with credit to you unless you prefer otherwise.

## Scope notes

- The outbox table or collection holds every event's payload and headers until cleanup; protect it
  like the business data. Payloads can be encrypted at rest with an `OutboxPayloadTransformer`;
  headers are stored as given.
- `OutboxAdministration` (requeueing `DEAD` events) has no endpoint of its own. If you expose it,
  put it behind your application's authorization.
- The `_outbox_topic` / `_outbox_routing_key` override headers are honored only when explicitly
  enabled; leave them off if event headers can come from untrusted input.
- Runtime dependencies (Jackson, the Kafka client, the MongoDB driver, …) come in through your
  Quarkus platform BOM: keep Quarkus up to date to get their security fixes.
