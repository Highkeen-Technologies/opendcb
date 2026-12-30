# FAQ and Troubleshooting

## Is this free?

Yes. OpenDCB is Apache 2.0, every dependency it pulls in is free, and
`opendcb-conductor-bridge`'s one external server dependency (Conductor OSS)
is free at every tier too. This is a deliberate contrast with Axon
Server, which has paid tiers for things like clustering and its
`JdbcTokenStore` equivalent — OpenDCB exists specifically to fill that gap
without requiring Axon Server at all.

## Do I need Axon Server?

No. OpenDCB's whole storage layer runs against a plain PostgreSQL database
and your own JVM — no Axon Server, ever. `opendcb-axon-spring-boot-routing`
gives you multi-instance scaling via Axon's own free `JdbcTokenStore`
instead.

## Which databases are supported today?

Only PostgreSQL, via `eventstore-postgres`. `eventstore-mysql` and
`eventstore-mongo` are design templates in the roadmap — documented shape
and locking strategy, no working code. See
[Choosing a Storage Provider](setup/choosing-a-storage-provider.md).

## Why isn't my event appending?

Work through these in order:

1. **Is the schema created?** By default OpenDCB creates the `events`/
   `event_tags` tables (or `scheduled_event`/`saga_correlation` for those
   modules) automatically on first connection. If you've set
   `autoCreateSchema=false` anywhere, confirm the tables actually exist.
2. **Is your conflict predicate matching unexpectedly?** `appendAtomically`
   rejects the append (throwing `ConcurrentAppendConflictException`) if
   your predicate matches any event in the checked tail. A predicate that's
   broader than intended will reject appends that should have succeeded.
3. **Is the connection actually pointed at the right database?** Especially
   relevant if you're relying on the Spring Boot starter's fallback to your
   application's primary `DataSource` — check the `INFO` log line it emits
   when it does this, and confirm that's really the database you meant.

## Why does my event processor fail with "No transactional executor bound to the given processing context"?

A `JdbcTokenStore` is registered without a transaction manager to provide its
connection. In plain Java, register
`OpenDcbAxonPostgres.transactionManager(dataSource)` as the
`TransactionManager` component — see
[Projections and Queries](module-guides/projections-and-queries.md).

## Does this support event upcasting/schema evolution?

No. Axon offers event transformation (its name for upcasting) only in its
commercially licensed framework, which OpenDCB does not depend on; the free
Axon Framework has nothing to integrate with as of 5.4.
`integrations/eventstore-axon` documents this as a known
limitation rather than a bug. In practice, avoid non-backward-compatible
changes to an event's shape once it's published. See
[Axon Integration](module-guides/axon-integration.md#a-known-limitation-no-event-upcasting-yet)
for more.

## What if I need Kafka instead of RabbitMQ?

Not built yet. `outbox-relay-rabbitmq` is the only working transport today;
`outbox-relay-kafka` is on the roadmap but has no code. `outbox-relay-core`'s
`Publisher` interface is transport-agnostic, so implementing your own Kafka
publisher against it today is straightforward if you need it before the
official module exists — follow `RabbitMqPublisher`'s shape (retryable vs.
non-retryable exception handling) as the reference.

## Why did Vault silently create a new Transit key instead of failing?

This is real, documented HashiCorp Vault Transit behavior, not an OpenDCB
bug: the `encrypt` endpoint auto-creates ("auto-vivifies") a named Transit
key on first use if it doesn't already exist, rather than rejecting the
request. If `opendcb-data-protection-vault`'s `VaultMasterKeyProvider` is
configured with a typo'd or otherwise wrong Transit key name, `wrapKey`
does **not** fail — Vault just mints a new key under that name and encrypts
against it, so a misconfiguration silently succeeds against the wrong key
instead of failing loudly.

**Fix it before production**: restrict the Vault token's ACL policy to
deny `create` on `transit/keys/*`, allowing only `update` on
`transit/encrypt/<your-key>` and `transit/decrypt/<your-key>`. With that
policy in place, a wrong key name fails immediately on the first `wrapKey`
call instead of silently creating an unintended key. See
[Data Protection and Key Management](module-guides/data-protection-and-key-management.md#vault)
for the full explanation and the exact policy HCL.

## What's next

See [Module and Package Reference](reference/module-and-package-reference.md)
for the status of every module at a glance.
