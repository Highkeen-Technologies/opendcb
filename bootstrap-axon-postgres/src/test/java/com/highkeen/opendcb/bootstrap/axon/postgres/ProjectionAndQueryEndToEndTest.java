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

import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.messaging.commandhandling.gateway.CommandGateway;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.transaction.TransactionManager;
import org.axonframework.messaging.core.unitofwork.transaction.jdbc.JdbcTransactionalExecutorProvider;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.axonframework.messaging.eventhandling.configuration.EventProcessorModule;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.queryhandling.QueryUpdateEmitter;
import org.axonframework.messaging.queryhandling.annotation.QueryHandler;
import org.axonframework.messaging.queryhandling.configuration.QueryHandlingModule;
import org.axonframework.messaging.queryhandling.gateway.QueryGateway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Flux;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs a real pooled streaming event processor and query handlers over OpenDCB, with the event store, the token store
 * and the read model all in a real PostgreSQL database and no Spring involved.
 */
@Testcontainers
class ProjectionAndQueryEndToEndTest {

    @Container
    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16");

    private final PGSimpleDataSource dataSource = new PGSimpleDataSource();

    record FindOwner(String accountId) {
    }

    record OwnerView(String accountId, String ownerName) {
    }

    /**
     * The read model has no unique key on purpose: handling an event twice, or losing one, shows up in the row count.
     */
    static class OwnerProjection {

        private final JdbcTransactionalExecutorProvider connections;
        private final AtomicInteger failuresLeft;

        OwnerProjection(PGSimpleDataSource dataSource, int failures) {
            this.connections = new JdbcTransactionalExecutorProvider(dataSource);
            this.failuresLeft = new AtomicInteger(failures);
        }

        @EventHandler
        CompletableFuture<Void> on(AccountOpened event, ProcessingContext context, QueryUpdateEmitter emitter) {
            return connections.getTransactionalExecutor(context).apply(connection -> {
                try (PreparedStatement insert =
                             connection.prepareStatement("INSERT INTO owner_view VALUES (?, ?)")) {
                    insert.setString(1, event.accountId());
                    insert.setString(2, event.ownerName());
                    insert.executeUpdate();
                }
                if (failuresLeft.getAndDecrement() > 0) {
                    throw new IllegalStateException("simulated failure after writing the read model");
                }
                emitter.emit(FindOwner.class, query -> query.accountId().equals(event.accountId()),
                        new OwnerView(event.accountId(), event.ownerName()));
                return null;
            });
        }

        @QueryHandler
        CompletableFuture<OwnerView> handle(FindOwner query, ProcessingContext context) {
            return connections.getTransactionalExecutor(context).apply(connection -> {
                try (PreparedStatement select =
                             connection.prepareStatement("SELECT owner_name FROM owner_view WHERE account_id = ?")) {
                    select.setString(1, query.accountId());
                    try (ResultSet row = select.executeQuery()) {
                        return row.next() ? new OwnerView(query.accountId(), row.getString(1)) : null;
                    }
                }
            });
        }
    }

    @BeforeEach
    void startWithAnEmptyDatabase() throws SQLException {
        dataSource.setUrl(POSTGRES.getJdbcUrl());
        dataSource.setUser(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute("DROP SCHEMA public CASCADE");
            statement.execute("CREATE SCHEMA public");
            statement.execute("CREATE TABLE owner_view (account_id TEXT NOT NULL, owner_name TEXT NOT NULL)");
        }
    }

    @Test
    void queriesSeeNewEventsWithoutWaitingForAxonsFallbackTimer() throws Exception {
        AxonConfiguration configuration = start(new OwnerProjection(dataSource, 0));
        try {
            // Let the processor go idle: only then does it depend on being told about new events.
            Thread.sleep(2000);
            int rounds = 5;
            long totalNanos = 0;
            for (int i = 0; i < rounds; i++) {
                open(configuration, "acct-" + i, "Owner " + i);
                long appended = System.nanoTime();
                assertEquals("Owner " + i, awaitOwner(configuration, "acct-" + i).ownerName());
                totalNanos += System.nanoTime() - appended;
                Thread.sleep(300);
            }
            // Relying on the fallback timer (every 2.5 seconds) takes about 2 seconds per event.
            long averageMillis = TimeUnit.NANOSECONDS.toMillis(totalNanos / rounds);
            assertTrue(averageMillis < 1000, "projection lagged " + averageMillis + " ms on average");
        } finally {
            configuration.shutdown();
        }
    }

    @Test
    void eventsAppendedByAnotherJvmAreNoticedToo() throws Exception {
        AxonConfiguration reader = start(new OwnerProjection(dataSource, 0));
        AxonConfiguration writer = AccountEntity.configurer()
                .registerEventStorageEngine(c -> OpenDcbAxonPostgres.engine(dataSource, false))
                .start();
        try {
            Thread.sleep(2000);
            long totalNanos = 0;
            for (int i = 0; i < 5; i++) {
                open(writer, "acct-" + i, "Owner " + i);
                long appended = System.nanoTime();
                awaitOwner(reader, "acct-" + i);
                totalNanos += System.nanoTime() - appended;
                Thread.sleep(300);
            }
            long averageMillis = TimeUnit.NANOSECONDS.toMillis(totalNanos / 5);
            assertTrue(averageMillis < 1000, "projection lagged " + averageMillis + " ms on average");
        } finally {
            writer.shutdown();
            reader.shutdown();
        }
    }

    @Test
    void subscriptionQueryReceivesTheUpdate() {
        AxonConfiguration configuration = start(new OwnerProjection(dataSource, 0));
        try {
            CompletableFuture<OwnerView> firstResult = Flux.from(configuration.getComponent(QueryGateway.class)
                    .subscriptionQuery(new FindOwner("acct-1"), OwnerView.class)).next().toFuture();

            open(configuration, "acct-1", "Ada Lovelace");

            assertEquals(new OwnerView("acct-1", "Ada Lovelace"),
                    firstResult.orTimeout(20, TimeUnit.SECONDS).join());
        } finally {
            configuration.shutdown();
        }
    }

    @Test
    void progressSurvivesARestart() throws Exception {
        AxonConfiguration first = start(new OwnerProjection(dataSource, 0));
        try {
            open(first, "acct-1", "Ada Lovelace");
            awaitOwner(first, "acct-1");
        } finally {
            first.shutdown();
        }

        AxonConfiguration second = start(new OwnerProjection(dataSource, 0));
        try {
            open(second, "acct-2", "Grace Hopper");
            awaitOwner(second, "acct-2");
        } finally {
            second.shutdown();
        }

        assertEquals(2, rowCount(), "the first event must not have been handled again after the restart");
    }

    @Test
    void readModelIsRolledBackTogetherWithTheTokenWhenAHandlerFails() throws Exception {
        AxonConfiguration configuration = start(new OwnerProjection(dataSource, 1));
        try {
            open(configuration, "acct-1", "Ada Lovelace");
            awaitOwner(configuration, "acct-1");
        } finally {
            configuration.shutdown();
        }

        assertEquals(1, rowCount(), "the failed attempt's row must be gone, and the retry's row present");
    }

    private AxonConfiguration start(OwnerProjection projection) {
        var processor = EventProcessorModule.pooledStreaming("owners")
                .eventHandlingComponents(components -> components.autodetected("owners", c -> projection))
                .notCustomized();
        return AccountEntity.configurer()
                .registerEventStorageEngine(c -> OpenDcbAxonPostgres.engine(dataSource))
                .componentRegistry(registry -> registry
                        .registerComponent(TransactionManager.class, c -> OpenDcbAxonPostgres.transactionManager(dataSource))
                        .registerComponent(TokenStore.class, c -> OpenDcbAxonPostgres.tokenStore(dataSource)))
                .registerQueryHandlingModule(QueryHandlingModule.named("owners")
                        .queryHandlers()
                        .autodetectedQueryHandlingComponent(c -> projection)
                        .build())
                .messaging(messaging -> messaging.eventProcessing(
                        processing -> processing.pooledStreaming(pooled -> pooled.processor(processor))))
                .start();
    }

    private static void open(AxonConfiguration configuration, String accountId, String ownerName) {
        configuration.getComponent(CommandGateway.class).sendAndWait(new OpenAccount(accountId, ownerName));
    }

    private static OwnerView awaitOwner(AxonConfiguration configuration, String accountId) throws Exception {
        QueryGateway queries = configuration.getComponent(QueryGateway.class);
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            OwnerView view = queries.query(new FindOwner(accountId), OwnerView.class).get(10, TimeUnit.SECONDS);
            if (view != null) {
                return view;
            }
            Thread.sleep(10);
        }
        throw new AssertionError("account " + accountId + " never appeared in the read model");
    }

    private int rowCount() throws SQLException {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet count = statement.executeQuery("SELECT count(*) FROM owner_view")) {
            count.next();
            return count.getInt(1);
        }
    }
}
