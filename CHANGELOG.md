# Changelog

Notes for versions before 1.5.0 are on the
[releases page](https://github.com/Highkeen-Technologies/opendcb/releases).

## 1.5.0 (not yet released)

Modules that depend on Axon are `1.5.0-axon5.4`, built against Axon Framework 5.4.3 like
`1.4.0-axon5.4`.

### Changed

- Loading an entity and checking an append for conflicts now look up events by tag in PostgreSQL. Before,
  both read every event (the conflict check: every event after the consistency marker) and filtered them in
  Java, so they became slower with every event stored, whichever entity it belonged to.

  Criteria with an alternative that names no tags, such as one naming only event types, still read every
  event in the range. Streaming to event processors is unchanged.

### Added

- `EventStoreStorage.readByTags(...)`, an `appendAtomically(...)` overload taking tag filters, and the record
  `TagFilter`. Both methods have defaults, so existing storage implementations keep working, at their
  previous speed.
- The index `idx_event_tags_key_value_position`.

### Upgrading from 1.4.0

1. **Upgrade all OpenDCB modules together.** No stored data or table columns change, and instances running
   1.4.0 and 1.5.0 can share a database.
2. **Create the new index.** If OpenDCB creates your schema (`autoCreateSchema`, on by default), it does this
   at the first start. Appends have to wait while PostgreSQL builds it, so with a large event log, or if you
   manage the schema yourself, create it beforehand:

   ```sql
   CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_event_tags_key_value_position
       ON event_tags (tag_key, tag_value, position);
   ```

   `CONCURRENTLY` lets appends continue, but cannot run inside a transaction, which is where migration tools
   run scripts by default. Leave the word out if blocking appends for a moment is fine.
3. **Optionally drop the old index**, which the new one makes redundant:

   ```sql
   DROP INDEX CONCURRENTLY IF EXISTS idx_event_tags_key_value;
   ```

   OpenDCB never drops it. It does create it again at the next start if `autoCreateSchema` is on, so this is
   only worthwhile if you manage the schema yourself.
4. **If you wrap an `EventStoreStorage`** in a class of your own, pass on the two new methods as well.
   Otherwise the wrapper uses their defaults and still reads every event.
5. **After importing many events at once**, run `ANALYZE events, event_tags;`. Until PostgreSQL has
   statistics on them, which it otherwise gathers by itself after a while, it can choose a slow plan for
   criteria with several tags.
