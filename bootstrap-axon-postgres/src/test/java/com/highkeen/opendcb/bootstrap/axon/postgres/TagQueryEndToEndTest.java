/*
 * Copyright the OpenDCB contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.highkeen.opendcb.bootstrap.axon.postgres;

import com.highkeen.opendcb.eventstore.core.EventStoreStorage;
import com.highkeen.opendcb.eventstore.core.StoredEvent;
import com.highkeen.opendcb.eventstore.postgres.PostgresEventStoreStorage;
import com.highkeen.opendcb.integrations.axon.AbstractDcbEventStorageEngine;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventsourcing.eventstore.AppendCondition;
import org.axonframework.eventsourcing.eventstore.AppendEventsTransactionRejectedException;
import org.axonframework.eventsourcing.eventstore.ConsistencyMarker;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine.AppendTransaction;
import org.axonframework.eventsourcing.eventstore.GenericTaggedEventMessage;
import org.axonframework.eventsourcing.eventstore.GlobalIndexConsistencyMarker;
import org.axonframework.eventsourcing.eventstore.SourcingCondition;
import org.axonframework.eventsourcing.eventstore.TaggedEventMessage;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventstreaming.EventCriteria;
import org.axonframework.messaging.eventstreaming.Tag;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Sourcing and conflict checks by tag, from Axon's criteria down to a real PostgreSQL.
 */
@Testcontainers
class TagQueryEndToEndTest {

    private static final int RACE_REPETITIONS = 25;

    @Container
    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16");

    private final EventStorageEngine engine = OpenDcbAxonPostgres.engine(newDataSource(), false);

    @BeforeAll
    static void createSchema() {
        new PostgresEventStoreStorage(newDataSource()).ensureSchema();
    }

    @BeforeEach
    void clearTables() throws SQLException {
        execute("TRUNCATE TABLE event_tags, events RESTART IDENTITY CASCADE");
    }

    @Test
    void sourcesByOneTag_byTwoTags_andByAlternatives() {
        appendSample(engine);

        assertSourced(List.of("1", "3", "4"), EventCriteria.havingTags("order", "O-1"));
        assertSourced(List.of("3"), EventCriteria.havingTags("order", "O-1", "customer", "C-1"));
        // Event 3 matches both alternatives.
        assertSourced(List.of("1", "2", "3", "4"), EventCriteria.either(
                EventCriteria.havingTags("order", "O-1"), EventCriteria.havingTags("customer", "C-1")));
        assertSourced(List.of("3", "5"), EventCriteria.either(
                EventCriteria.havingTags("order", "O-1", "customer", "C-1"), EventCriteria.havingTags("order", "O-2")));
        assertSourced(List.of(), EventCriteria.havingTags("order", "unknown"));
    }

    @Test
    void sourcesByTagAndType() {
        appendSample(engine);

        assertSourced(List.of("4"),
                EventCriteria.havingTags("order", "O-1").andBeingOneOfTypes("com.example.Shipped"));
        assertSourced(List.of("1", "3", "5"), EventCriteria.either(
                EventCriteria.havingTags("order", "O-1").andBeingOneOfTypes("com.example.Placed"),
                EventCriteria.havingTags("order", "O-2")));
    }

    @Test
    void sourcesEverythingThatMatches_whenAnAlternativeHasNoTags() {
        appendSample(engine);

        assertSourced(List.of("1", "2", "3", "4", "5", "6"), EventCriteria.havingAnyTag());
        assertSourced(List.of("4", "6"), EventCriteria.havingAnyTag().andBeingOneOfTypes("com.example.Shipped"));
        assertSourced(List.of("4", "5", "6"), EventCriteria.either(
                EventCriteria.havingTags("order", "O-2"),
                EventCriteria.havingAnyTag().andBeingOneOfTypes("com.example.Shipped")));
        // flatten() gives no hint of the first alternative here.
        assertSourced(List.of("1", "2", "3", "4", "5", "6"), EventCriteria.either(
                EventCriteria.havingAnyTag(), EventCriteria.havingTags("order", "O-2")));
    }

    @Test
    void conflictCheckSeesAnAlternativeWithoutTags() {
        append(engine, AppendCondition.none(), event("1", "com.example.Placed"));

        assertRejected(AppendCondition.withCriteria(EventCriteria.either(
                EventCriteria.havingAnyTag(), EventCriteria.havingTags("order", "O-1"))));
        assertRejected(AppendCondition.withCriteria(EventCriteria.either(
                EventCriteria.havingAnyTag().andBeingOneOfTypes("com.example.Placed"),
                EventCriteria.havingTags("order", "O-1"))));
    }

    @Test
    void conflictCheckHonoursTagsTypesAndMarker() {
        append(engine, AppendCondition.none(), event("1", "com.example.Placed", Tag.of("order", "O-1")));
        EventCriteria order = EventCriteria.havingTags("order", "O-1");

        assertRejected(AppendCondition.withCriteria(order));
        assertRejected(AppendCondition.withCriteria(
                EventCriteria.havingTags("order", "O-1").andBeingOneOfTypes("com.example.Placed")));

        append(engine, AppendCondition.withCriteria(EventCriteria.havingTags("order", "O-2")), event("2", "T"));
        append(engine, AppendCondition.withCriteria(EventCriteria.havingTags("order", "O-1", "customer", "C-1")),
                event("3", "T"));
        append(engine, AppendCondition.withCriteria(
                EventCriteria.havingTags("order", "O-1").andBeingOneOfTypes("com.example.Shipped")), event("4", "T"));
        append(engine, AppendCondition.withCriteria(order).withMarker(source(engine, order).marker()),
                event("5", "T"));
    }

    @Test
    void markerIsTheEndOfTheLog_evenIfNothingMatches() {
        appendSample(engine);

        assertEquals(6L, GlobalIndexConsistencyMarker.position(
                source(engine, EventCriteria.havingTags("order", "O-1")).marker()));
        assertEquals(6L, GlobalIndexConsistencyMarker.position(
                source(engine, EventCriteria.havingTags("order", "unknown")).marker()));
    }

    @Test
    void tagValuesAreTakenLiterally() {
        List<String> values = List.of("it's", "say \"hi\"", " a  b ", "a b", "'; DROP TABLE events; --", "%", "_",
                "back\\slash", "$1 ? ::text", "Zoë", "কলকাতা", "東京", "Ελλάδα", "😀", "");
        for (String value : values) {
            append(engine, AppendCondition.withCriteria(EventCriteria.havingTags("näme's", value)),
                    event(value, "T", Tag.of("näme's", value)));
        }
        for (String value : values) {
            assertSourced(List.of(value), EventCriteria.havingTags("näme's", value));
            assertRejected(AppendCondition.withCriteria(EventCriteria.havingTags("näme's", value)));
        }
    }

    @Test
    void ofTwoSimultaneousAppendsForTheSameNewTag_exactlyOneSucceeds() throws Exception {
        for (int i = 0; i < RACE_REPETITIONS; i++) {
            Tag tag = Tag.of("name", "same-" + i);

            List<Throwable> failures = race(tag, tag);

            assertEquals(1, failures.size(), "repetition " + i);
            assertInstanceOf(AppendEventsTransactionRejectedException.class, failures.getFirst());
            assertEquals(1, source(engine, EventCriteria.havingTags(tag)).payloads().size());
        }
    }

    @Test
    void twoSimultaneousAppendsForDifferentTagsBothSucceed() throws Exception {
        for (int i = 0; i < RACE_REPETITIONS; i++) {
            assertEquals(List.of(), race(Tag.of("name", "left-" + i), Tag.of("name", "right-" + i)),
                    "repetition " + i);
        }
    }

    @Test
    void storageWithOnlyTheOriginalMethodsBehavesTheSame() {
        EventStorageEngine old = new AbstractDcbEventStorageEngine(
                new OriginalMethodsOnly(new PostgresEventStoreStorage(newDataSource())), new JacksonConverter());
        appendSample(old);

        EventCriteria criteria = EventCriteria.either(
                EventCriteria.havingTags("order", "O-1", "customer", "C-1"), EventCriteria.havingTags("order", "O-2"));
        assertEquals(List.of("3", "5"), source(old, criteria).payloads());
        CompletionException rejected = assertThrows(CompletionException.class,
                () -> append(old, AppendCondition.withCriteria(criteria), event("7", "T")));
        assertInstanceOf(AppendEventsTransactionRejectedException.class, rejected.getCause());
        append(old, AppendCondition.withCriteria(EventCriteria.havingTags("order", "O-3")), event("7", "T"));
    }

    @Test
    void readsOnlyTheEventsItNeeds_outOf100000() throws SQLException {
        // Entity "hot" has 200 events spread over the log; each event also has one of three tenants.
        execute("""
                INSERT INTO events (event_id, message_type, payload_class, payload_json, metadata_json, occurred_at)
                SELECT 'e' || i, 'T#0.0.1', 'java.lang.String', '"' || i || '"', '{}', now()
                FROM generate_series(1, 100000) i""");
        execute("""
                INSERT INTO event_tags (position, tag_key, tag_value)
                SELECT i, 'entity', CASE WHEN i % 500 = 0 THEN 'hot' ELSE 'e' || i % 5000 END
                FROM generate_series(1, 100000) i
                UNION ALL SELECT i, 'tenant', 't' || i % 3 FROM generate_series(1, 100000) i""");
        execute("ANALYZE events, event_tags");
        RowCountingDataSource counting = new RowCountingDataSource(newDataSource());
        EventStorageEngine countingEngine = OpenDcbAxonPostgres.engine(counting, false);

        EventCriteria hot = EventCriteria.havingTags("entity", "hot");
        assertEquals(200, source(countingEngine, hot).payloads().size());
        assertRowsRead(counting, 200);

        EventCriteria either = EventCriteria.either(hot, EventCriteria.havingTags("entity", "e7"));
        assertEquals(220, source(countingEngine, either).payloads().size());
        assertRowsRead(counting, 220);

        EventCriteria hotOfTenant = EventCriteria.havingTags("entity", "hot", "tenant", "t1");
        assertEquals(67, source(countingEngine, hotOfTenant).payloads().size());
        assertRowsRead(counting, 67);

        // From the start of the log, the conflict check finds the 20 events of "e7", none of type "Other".
        append(countingEngine, AppendCondition.withCriteria(
                EventCriteria.havingTags("entity", "e7").andBeingOneOfTypes("Other")), event("new", "T"));
        assertRowsRead(counting, 20);
    }

    /**
     * {@code events} rows must be the matching ones, plus a few that are read to find the highest position
     * and to plan the query. {@code event_tags} rows are looked at a few times per event (to find it, to
     * check its second tag, to load its tags), so they get more slack.
     */
    private static void assertRowsRead(RowCountingDataSource dataSource, long events) {
        long eventRows = dataSource.takeRowsRead("events");
        assertTrue(eventRows >= events && eventRows <= events + 10, eventRows + " rows of events read for " + events);
        long tagRows = dataSource.takeRowsRead("event_tags");
        assertTrue(tagRows <= 2000, tagRows + " rows of event_tags read for " + events);
    }

    /** Lets two engines source their tag, and then append an event with it at the same time. */
    private static List<Throwable> race(Tag left, Tag right) throws Exception {
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch go = new CountDownLatch(1);
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            List<Future<Optional<Throwable>>> results = new ArrayList<>();
            for (Tag tag : List.of(left, right)) {
                results.add(executor.submit(sourceThenAppend(tag, ready, go)));
            }
            try {
                assertTrue(ready.await(30, TimeUnit.SECONDS));
            } finally {
                go.countDown();
            }
            List<Throwable> failures = new ArrayList<>();
            for (Future<Optional<Throwable>> result : results) {
                result.get(30, TimeUnit.SECONDS).ifPresent(failures::add);
            }
            return failures;
        }
    }

    private static Callable<Optional<Throwable>> sourceThenAppend(Tag tag, CountDownLatch ready, CountDownLatch go) {
        return () -> {
            EventStorageEngine own = OpenDcbAxonPostgres.engine(newDataSource(), false);
            EventCriteria criteria = EventCriteria.havingTags(tag);
            Sourced sourced = source(own, criteria);
            assertEquals(List.of(), sourced.payloads());
            ready.countDown();
            go.await();
            try {
                append(own, AppendCondition.withCriteria(criteria).withMarker(sourced.marker()),
                        event(tag.value(), "T", tag));
                return Optional.empty();
            } catch (CompletionException e) {
                return Optional.of(e.getCause());
            }
        };
    }

    private static void appendSample(EventStorageEngine engine) {
        append(engine, AppendCondition.none(),
                event("1", "com.example.Placed", Tag.of("order", "O-1")),
                event("2", "com.example.Placed", Tag.of("customer", "C-1")),
                event("3", "com.example.Placed", Tag.of("order", "O-1"), Tag.of("customer", "C-1")),
                event("4", "com.example.Shipped", Tag.of("order", "O-1"), Tag.of("customer", "C-2")),
                event("5", "com.example.Placed", Tag.of("order", "O-2")),
                event("6", "com.example.Shipped"));
    }

    private void assertSourced(List<String> expectedPayloads, EventCriteria criteria) {
        assertEquals(expectedPayloads, source(engine, criteria).payloads(), criteria.toString());
    }

    private void assertRejected(AppendCondition condition) {
        CompletionException rejected = assertThrows(
                CompletionException.class, () -> append(engine, condition, event("rejected", "T")));
        assertInstanceOf(AppendEventsTransactionRejectedException.class, rejected.getCause());
    }

    private static Sourced source(EventStorageEngine engine, EventCriteria criteria) {
        MessageStream<EventMessage> stream = engine.source(SourcingCondition.conditionFor(criteria));
        List<String> payloads = new ArrayList<>();
        while (true) {
            MessageStream.Entry<EventMessage> entry = stream.next().orElseThrow();
            ConsistencyMarker marker = entry.getResource(ConsistencyMarker.RESOURCE_KEY);
            if (marker != null) {
                return new Sourced(payloads, marker);
            }
            payloads.add((String) entry.message().payload());
        }
    }

    private static void append(EventStorageEngine engine, AppendCondition condition, TaggedEventMessage<?>... events) {
        AppendTransaction<?> transaction = engine.appendEvents(condition, null, List.of(events)).join();
        transaction.commit().join();
    }

    private static TaggedEventMessage<?> event(String payload, String type, Tag... tags) {
        return new GenericTaggedEventMessage<>(
                new GenericEventMessage(new MessageType(type), payload), Set.of(tags));
    }

    private static void execute(String sql) throws SQLException {
        try (Connection connection = newDataSource().getConnection();
                Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private static PGSimpleDataSource newDataSource() {
        PGSimpleDataSource dataSource = new PGSimpleDataSource();
        dataSource.setUrl(POSTGRES.getJdbcUrl());
        dataSource.setUser(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());
        return dataSource;
    }

    private record Sourced(List<String> payloads, ConsistencyMarker marker) {
    }

    /** A storage written against the port as it was before 1.5.0. */
    private record OriginalMethodsOnly(EventStoreStorage delegate) implements EventStoreStorage {

        @Override
        public long appendAtomically(List<StoredEvent> events, long conflictCheckFromPositionExclusive,
                                     Predicate<StoredEvent> conflictsIfMatched) {
            return delegate.appendAtomically(events, conflictCheckFromPositionExclusive, conflictsIfMatched);
        }

        @Override
        public List<StoredEvent> readRange(long fromPositionExclusive, Long toPositionInclusiveOrNull,
                                           int maxBatchSize) {
            return delegate.readRange(fromPositionExclusive, toPositionInclusiveOrNull, maxBatchSize);
        }

        @Override
        public long maxPosition() {
            return delegate.maxPosition();
        }

        @Override
        public long minPosition() {
            return delegate.minPosition();
        }

        @Override
        public Optional<Long> positionAtOrAfter(Instant at) {
            return delegate.positionAtOrAfter(at);
        }
    }
}
