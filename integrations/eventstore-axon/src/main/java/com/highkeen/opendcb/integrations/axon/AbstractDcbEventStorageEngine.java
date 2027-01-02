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
package com.highkeen.opendcb.integrations.axon;

import com.highkeen.opendcb.eventstore.core.EventStoreStorage;
import com.highkeen.opendcb.eventstore.core.StoredEvent;
import com.highkeen.opendcb.eventstore.core.StoredEvent.StoredTag;
import com.highkeen.opendcb.eventstore.core.TagFilter;
import org.axonframework.common.infra.ComponentDescriptor;
import org.axonframework.conversion.ConversionException;
import org.axonframework.conversion.Converter;
import org.axonframework.eventsourcing.eventstore.AppendCondition;
import org.axonframework.eventsourcing.eventstore.AppendEventsTransactionRejectedException;
import org.axonframework.eventsourcing.eventstore.ConsistencyMarker;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.GlobalIndexConsistencyMarker;
import org.axonframework.eventsourcing.eventstore.GlobalIndexPosition;
import org.axonframework.eventsourcing.eventstore.Position;
import org.axonframework.eventsourcing.eventstore.SourcingCondition;
import org.axonframework.eventsourcing.eventstore.SourcingStrategy;
import org.axonframework.eventsourcing.eventstore.TaggedEventMessage;
import org.axonframework.eventsourcing.eventstore.TerminalEventMessage;
import org.axonframework.messaging.core.Context;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.SimpleEntry;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.streaming.token.GlobalSequenceTrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventstreaming.EventCriterion;
import org.axonframework.messaging.eventstreaming.EventsCondition;
import org.axonframework.messaging.eventstreaming.StreamingCondition;
import org.axonframework.messaging.eventstreaming.Tag;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * Adapts a framework-agnostic {@link EventStoreStorage} (from {@code eventstore-core}) to Axon
 * Framework 5's {@link EventStorageEngine} SPI.
 *
 * <p>This is where Axon's storage SPI meets OpenDCB's storage port — see {@code
 * docs/ARCHITECTURE.md}. All persistence is delegated to the {@link EventStoreStorage}
 * given at construction; this class only translates between Axon's types ({@link
 * TaggedEventMessage}, {@link AppendCondition}, {@link ConsistencyMarker}, {@link MessageStream},
 * {@link EventsCondition}) and {@link StoredEvent}.
 *
 * <h2>Payload (de)serialization</h2>
 *
 * <p>Payloads are (de)serialized via Axon's real {@link Converter} SPI — {@code
 * converter.convert(payload, String.class)} on write, {@code converter.convert(json,
 * payloadClass)} on read — keyed by the payload's fully-qualified class name (stored as {@link
 * StoredEvent#payloadClass()}). No upcaster is applied: as of Axon Framework 5.4.3, event
 * transformation is only available in Axoniq's commercially licensed framework, which this toolkit
 * must not depend on; {@code org.axonframework} itself has no SPI to wire up. See {@code
 * docs/ROADMAP.md}'s open questions section. Changes the {@link Converter} cannot absorb (renaming a
 * payload class, restructuring its fields) are therefore unsupported.
 *
 * <h2>Deliberate simplification: position/marker numbering</h2>
 *
 * <p>{@link StoredEvent#position()} values are used directly as Axon's {@link GlobalIndexPosition}
 * / {@link GlobalSequenceTrackingToken} index values and as {@link GlobalIndexConsistencyMarker}
 * values, with no offset translation between the two spaces. Both are treated purely as opaque,
 * monotonically increasing {@code long}s used for pagination and conflict-checking, and {@code
 * EventStoreStorage} providers are expected to hand out strictly increasing positions — so no
 * translation is required for this to be internally consistent.
 *
 * <h2>Sourcing and conflict checks: reading by tag</h2>
 *
 * <p>The tags in a condition's criteria are handed to the storage as {@link TagFilter}s, so that it can
 * look up the events instead of reading them all. Event types are not: they only decide which of the
 * events found are used. Criteria with an alternative that names no tags, such as one naming only event
 * types, still make the storage read every event in the range. So does {@link
 * #stream(StreamingCondition)}, always.
 *
 * <h2>Streaming: how consumers learn about new events</h2>
 *
 * <p>{@link #stream(StreamingCondition)} returns a {@link MessageStream} that queries {@link
 * EventStoreStorage#readRange} whenever its buffer is empty. A callback registered through {@link
 * MessageStream#setCallback(Runnable)} is invoked right after an append made through this engine, and
 * within one poll interval ({@link #DEFAULT_POLL_INTERVAL} unless configured) after an append made by
 * another JVM. While any stream has a callback, that costs one {@link EventStoreStorage#maxPosition()}
 * query per interval for the whole engine.
 *
 * <p>Deliberate simplification: callbacks do not look at the stream's criteria, so one may be invoked
 * when only non-matching events were appended. The {@link MessageStream#setCallback(Runnable)}
 * contract allows this.
 */
public class AbstractDcbEventStorageEngine implements EventStorageEngine {

    /** A type no event has; see {@link #tagFilters}. */
    private static final QualifiedName UNKNOWN_TYPE = new QualifiedName("com.highkeen.opendcb.UnknownType");

    private static final int SOURCING_BATCH_SIZE = Integer.MAX_VALUE;
    private static final int STREAMING_BATCH_SIZE = 256;
    private static final int STREAMING_MAX_BATCHES_PER_READ = 16;

    /** How often the store is checked for events appended by other JVMs, unless configured otherwise. */
    public static final Duration DEFAULT_POLL_INTERVAL = Duration.ofMillis(100);

    private final EventStoreStorage storage;
    private final Converter converter;
    private final AppendNotifier appendNotifier;

    public AbstractDcbEventStorageEngine(EventStoreStorage storage, Converter converter) {
        this(storage, converter, DEFAULT_POLL_INTERVAL);
    }

    /**
     * @param storage      the storage to persist events in and read them from.
     * @param converter    the {@link Converter} used to (de)serialize event payloads.
     * @param pollInterval how often to check the store for events appended by other JVMs while event streams are
     *                     open. Appends made through this engine are noticed immediately regardless.
     */
    public AbstractDcbEventStorageEngine(EventStoreStorage storage, Converter converter, Duration pollInterval) {
        this.storage = Objects.requireNonNull(storage, "storage must not be null");
        this.converter = Objects.requireNonNull(converter, "converter must not be null");
        this.appendNotifier = new AppendNotifier(storage::maxPosition, pollInterval);
    }

    @Override
    public CompletableFuture<AppendTransaction<?>> appendEvents(AppendCondition condition,
                                                                 @Nullable ProcessingContext context,
                                                                 List<TaggedEventMessage<?>> events) {
        List<StoredEvent> toAppend = events.stream().map(this::toStoredEvent).toList();
        long conflictCheckFromPositionExclusive = GlobalIndexConsistencyMarker.position(condition.consistencyMarker());

        return CompletableFuture.completedFuture(new AppendTransaction<Long>() {

            private final AtomicBoolean committed = new AtomicBoolean(false);

            @Override
            public CompletableFuture<Long> commit() {
                if (committed.getAndSet(true)) {
                    return CompletableFuture.failedFuture(
                            new IllegalStateException("This append transaction was already committed or rolled back."));
                }
                if (toAppend.isEmpty()) {
                    return CompletableFuture.completedFuture(null);
                }
                try {
                    Predicate<StoredEvent> conflicts = storedEvent -> matches(storedEvent, condition);
                    Set<TagFilter> tagFilters = tagFilters(condition);
                    long lastAppendedPosition = tagFilters.isEmpty()
                            ? storage.appendAtomically(toAppend, conflictCheckFromPositionExclusive, conflicts)
                            : storage.appendAtomically(
                                    toAppend, conflictCheckFromPositionExclusive, conflicts, tagFilters);
                    appendNotifier.appended(lastAppendedPosition);
                    return CompletableFuture.completedFuture(lastAppendedPosition);
                } catch (EventStoreStorage.ConcurrentAppendConflictException e) {
                    return CompletableFuture.failedFuture(
                            AppendEventsTransactionRejectedException.conflictingEventsDetected(condition.consistencyMarker()));
                }
            }

            @Override
            public void rollback() {
                if (committed.getAndSet(true)) {
                    throw new UnsupportedOperationException(
                            "Cannot roll back an append transaction that has already been committed — "
                                    + "events are durably persisted once appendAtomically() returns.");
                }
            }

            @Override
            public CompletableFuture<ConsistencyMarker> afterCommit(Long commitResult) {
                ConsistencyMarker marker = commitResult == null
                        ? ConsistencyMarker.ORIGIN
                        : new GlobalIndexConsistencyMarker(commitResult);
                return CompletableFuture.completedFuture(marker);
            }
        });
    }

    @Override
    public MessageStream<EventMessage> source(SourcingCondition condition, @Nullable ProcessingContext context) {
        long startPositionExclusive = switch (condition.strategy()) {
            case SourcingStrategy.Absolute(Position position) -> Math.max(0, GlobalIndexPosition.toIndex(position));
            default -> throw new UnsupportedOperationException(
                    "Unsupported sourcing strategy: " + condition.strategy());
        };
        long endPositionInclusive = storage.maxPosition();

        List<StoredEvent> matched = startPositionExclusive >= endPositionInclusive
                ? List.of()
                : readCandidates(startPositionExclusive, endPositionInclusive, condition)
                        .stream()
                        .filter(storedEvent -> matches(storedEvent, condition))
                        .toList();

        List<EventMessage> messages = new ArrayList<>(matched.size() + 1);
        for (StoredEvent storedEvent : matched) {
            messages.add(toEventMessage(storedEvent));
        }
        messages.add(TerminalEventMessage.INSTANCE);

        ConsistencyMarker terminalMarker = new GlobalIndexConsistencyMarker(endPositionInclusive);
        return MessageStream.fromIterable(messages, message -> message == TerminalEventMessage.INSTANCE
                ? ConsistencyMarker.addToContext(Context.empty(), terminalMarker)
                : Context.empty());
    }

    @Override
    public MessageStream<EventMessage> stream(StreamingCondition condition) {
        long startPositionExclusive = Math.max(-1, condition.position().position().orElse(-1));
        return new PollingEventMessageStream(startPositionExclusive, condition);
    }

    @Override
    public CompletableFuture<TrackingToken> firstToken() {
        return CompletableFuture.completedFuture(new GlobalSequenceTrackingToken(storage.minPosition() - 1));
    }

    @Override
    public CompletableFuture<TrackingToken> latestToken() {
        return CompletableFuture.completedFuture(new GlobalSequenceTrackingToken(storage.maxPosition()));
    }

    @Override
    public CompletableFuture<TrackingToken> tokenAt(Instant at) {
        return storage.positionAtOrAfter(at)
                .map(position -> (TrackingToken) new GlobalSequenceTrackingToken(position - 1))
                .map(CompletableFuture::completedFuture)
                .orElseGet(this::latestToken);
    }

    @Override
    public void describeTo(ComponentDescriptor descriptor) {
        descriptor.describeProperty("storage", storage.getClass().getName());
    }

    private List<StoredEvent> readCandidates(long fromPositionExclusive, long toPositionInclusive,
                                             EventsCondition condition) {
        Set<TagFilter> tagFilters = tagFilters(condition);
        return tagFilters.isEmpty()
                ? storage.readRange(fromPositionExclusive, toPositionInclusive, SOURCING_BATCH_SIZE)
                : storage.readByTags(fromPositionExclusive, toPositionInclusive, tagFilters);
    }

    /**
     * Returns filters that select at least every event matching the condition, or an empty set if tags alone
     * cannot do that.
     */
    private static Set<TagFilter> tagFilters(EventsCondition condition) {
        // flatten() leaves out alternatives that match every event, as in either(havingAnyTag(), ...), so
        // they have to be detected by asking for an event that nothing else would match.
        if (condition.matches(UNKNOWN_TYPE, Set.of())) {
            return Set.of();
        }
        Set<TagFilter> filters = new HashSet<>();
        for (EventCriterion criterion : condition.criteria().flatten()) {
            if (criterion.tags().isEmpty()) {
                return Set.of();
            }
            filters.add(new TagFilter(criterion.tags().stream()
                    .map(tag -> new StoredTag(tag.key(), tag.value()))
                    .collect(Collectors.toUnmodifiableSet())));
        }
        return filters;
    }

    private static boolean matches(StoredEvent storedEvent, EventsCondition condition) {
        QualifiedName type = MessageType.fromString(storedEvent.messageType()).qualifiedName();
        Set<Tag> tags = storedEvent.tags().stream()
                .map(storedTag -> new Tag(storedTag.key(), storedTag.value()))
                .collect(Collectors.toUnmodifiableSet());
        return condition.matches(type, tags);
    }

    private StoredEvent toStoredEvent(TaggedEventMessage<?> tagged) {
        EventMessage event = tagged.event();
        Object payload = event.payload();
        String payloadClass = payload != null ? payload.getClass().getName() : null;
        String payloadJson;
        try {
            payloadJson = payload != null ? converter.convert(payload, String.class) : null;
        } catch (ConversionException e) {
            throw new IllegalStateException(
                    "Failed to serialize payload of event [" + event.identifier() + "] to JSON.", e);
        }
        Set<StoredTag> tags = tagged.tags().stream()
                .map(tag -> new StoredTag(tag.key(), tag.value()))
                .collect(Collectors.toUnmodifiableSet());
        return new StoredEvent(
                0L,
                event.identifier(),
                event.type().toString(),
                payloadClass,
                payloadJson,
                new HashMap<>(event.metadata()),
                tags,
                event.timestamp());
    }

    private EventMessage toEventMessage(StoredEvent storedEvent) {
        MessageType type = MessageType.fromString(storedEvent.messageType());
        return new GenericEventMessage(
                storedEvent.eventId(),
                type,
                deserializePayload(storedEvent),
                storedEvent.metadata(),
                storedEvent.timestamp());
    }

    private @Nullable Object deserializePayload(StoredEvent storedEvent) {
        if (storedEvent.payloadClass() == null) {
            return null;
        }
        try {
            Class<?> payloadType = Class.forName(storedEvent.payloadClass());
            return converter.convert(storedEvent.payloadJson(), payloadType);
        } catch (ClassNotFoundException | ConversionException e) {
            throw new IllegalStateException(
                    "Failed to deserialize payload of event [" + storedEvent.eventId() + "] with declared class ["
                            + storedEvent.payloadClass() + "].", e);
        }
    }

    /**
     * Infinite, poll-based {@link MessageStream} backed by repeated {@link EventStoreStorage#readRange}
     * calls, whose callback is driven by the engine's {@link AppendNotifier}.
     */
    private final class PollingEventMessageStream implements MessageStream<EventMessage>, AppendNotifier.Listener {

        private final EventsCondition condition;
        private final Deque<StoredEvent> buffer = new ArrayDeque<>();
        private long rawCursor;
        private volatile boolean closed = false;
        private Runnable callback;
        private long signalledPosition;

        private PollingEventMessageStream(long startPositionExclusive, EventsCondition condition) {
            this.rawCursor = startPositionExclusive;
            this.signalledPosition = startPositionExclusive;
            this.condition = condition;
        }

        private synchronized void fillBufferIfNeeded() {
            if (closed || !buffer.isEmpty()) {
                return;
            }
            // A whole batch may hold nothing that matches, which does not mean the stream has caught up.
            for (int i = 0; i < STREAMING_MAX_BATCHES_PER_READ; i++) {
                List<StoredEvent> batch = storage.readRange(rawCursor, null, STREAMING_BATCH_SIZE);
                for (StoredEvent storedEvent : batch) {
                    rawCursor = storedEvent.position();
                    if (matches(storedEvent, condition)) {
                        buffer.addLast(storedEvent);
                    }
                }
                if (!buffer.isEmpty() || batch.size() < STREAMING_BATCH_SIZE) {
                    return;
                }
            }
            // Gave up to not block the consumer for too long; have the next poll call it back to read on.
            signalledPosition = rawCursor;
        }

        @Override
        public synchronized Optional<Entry<EventMessage>> next() {
            if (closed) {
                return Optional.empty();
            }
            fillBufferIfNeeded();
            StoredEvent storedEvent = buffer.pollFirst();
            return storedEvent == null ? Optional.empty() : Optional.of(toEntry(storedEvent));
        }

        @Override
        public synchronized Optional<Entry<EventMessage>> peek() {
            if (closed) {
                return Optional.empty();
            }
            fillBufferIfNeeded();
            return buffer.isEmpty() ? Optional.empty() : Optional.of(toEntry(buffer.peekFirst()));
        }

        @Override
        public void setCallback(Runnable callback) {
            synchronized (this) {
                this.callback = callback;
                if (!closed) {
                    appendNotifier.register(this);
                }
            }
            if (closed || hasNextAvailable()) {
                callback.run();
            }
        }

        @Override
        public void onPosition(long maxPosition) {
            Runnable toRun;
            synchronized (this) {
                if (closed || maxPosition <= signalledPosition) {
                    return;
                }
                signalledPosition = maxPosition;
                toRun = callback;
            }
            // Outside the lock: the callback is the consumer's code.
            toRun.run();
        }

        @Override
        public Optional<Throwable> error() {
            return Optional.empty();
        }

        @Override
        public boolean isCompleted() {
            return closed;
        }

        @Override
        public synchronized boolean hasNextAvailable() {
            if (closed) {
                return false;
            }
            fillBufferIfNeeded();
            return !buffer.isEmpty();
        }

        @Override
        public synchronized void close() {
            closed = true;
            buffer.clear();
            appendNotifier.deregister(this);
        }

        private Entry<EventMessage> toEntry(StoredEvent storedEvent) {
            EventMessage message = toEventMessage(storedEvent);
            Context context = TrackingToken.addToContext(
                    Context.empty(), new GlobalSequenceTrackingToken(storedEvent.position()));
            return new SimpleEntry<>(message, context);
        }
    }
}
