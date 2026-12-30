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

import com.highkeen.opendcb.eventstore.postgres.PostgresEventStoreStorage;
import com.highkeen.opendcb.integrations.axon.AbstractDcbEventStorageEngine;
import com.highkeen.opendcb.integrations.axon.JdbcTransactionManager;
import org.axonframework.conversion.Converter;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.messaging.core.unitofwork.transaction.TransactionManager;
import org.axonframework.messaging.core.unitofwork.transaction.jdbc.JdbcTransactionalExecutorProvider;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.JdbcTokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.JdbcTokenStoreConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.PostgresTokenTableFactory;

import javax.sql.DataSource;
import java.time.Duration;

/**
 * Zero-boilerplate factory gluing {@code integrations/eventstore-axon} and {@code eventstore-postgres} together, so
 * a plain Java/Quarkus/Micronaut consumer gets a working {@link EventStorageEngine} in one call instead of
 * hand-assembling {@link PostgresEventStoreStorage} and {@link AbstractDcbEventStorageEngine} every project.
 *
 * <p>Per docs/ARCHITECTURE.md's "Bootstrap modules" section, this is the one module in the toolkit allowed to depend
 * on both an {@code integrations/eventstore-<framework>} module and a specific {@code eventstore-<provider>}
 * module.
 */
public final class OpenDcbAxonPostgres {

    private OpenDcbAxonPostgres() {
    }

    /**
     * Builds an {@link EventStorageEngine} backed by PostgreSQL, creating the schema if it does not already exist.
     *
     * @param dataSource the {@link DataSource} to connect to PostgreSQL with.
     * @return a ready-to-use {@link EventStorageEngine}.
     */
    public static EventStorageEngine engine(DataSource dataSource) {
        return engine(dataSource, true);
    }

    /**
     * Builds an {@link EventStorageEngine} backed by PostgreSQL.
     *
     * @param dataSource      the {@link DataSource} to connect to PostgreSQL with.
     * @param autoCreateSchema whether to create the {@code events}/{@code event_tags} schema if it does not already
     *                         exist. Set to {@code false} when schema management is handled externally (e.g. via a
     *                         migration tool).
     * @return a ready-to-use {@link EventStorageEngine}.
     */
    public static EventStorageEngine engine(DataSource dataSource, boolean autoCreateSchema) {
        return engine(dataSource, autoCreateSchema, new JacksonConverter());
    }

    /**
     * Builds an {@link EventStorageEngine} backed by PostgreSQL, using the given {@link Converter} for payload
     * (de)serialization instead of the default {@link JacksonConverter}.
     *
     * @param dataSource      the {@link DataSource} to connect to PostgreSQL with.
     * @param autoCreateSchema whether to create the {@code events}/{@code event_tags} schema if it does not already
     *                         exist. Set to {@code false} when schema management is handled externally (e.g. via a
     *                         migration tool).
     * @param converter        the {@link Converter} used to (de)serialize event payloads.
     * @return a ready-to-use {@link EventStorageEngine}.
     */
    public static EventStorageEngine engine(DataSource dataSource, boolean autoCreateSchema, Converter converter) {
        return engine(dataSource, autoCreateSchema, converter, AbstractDcbEventStorageEngine.DEFAULT_POLL_INTERVAL);
    }

    /**
     * Builds an {@link EventStorageEngine} backed by PostgreSQL, checking for events appended by other JVMs at the
     * given interval while event processors are running.
     *
     * @param dataSource      the {@link DataSource} to connect to PostgreSQL with.
     * @param autoCreateSchema whether to create the {@code events}/{@code event_tags} schema if it does not already
     *                         exist.
     * @param converter        the {@link Converter} used to (de)serialize event payloads.
     * @param pollInterval     how often to check for events appended by other JVMs. Events appended through the
     *                         returned engine are noticed immediately regardless.
     * @return a ready-to-use {@link EventStorageEngine}.
     */
    public static EventStorageEngine engine(DataSource dataSource, boolean autoCreateSchema, Converter converter,
                                            Duration pollInterval) {
        PostgresEventStoreStorage storage = new PostgresEventStoreStorage(dataSource);
        if (autoCreateSchema) {
            storage.ensureSchema();
        }
        return new AbstractDcbEventStorageEngine(storage, converter, pollInterval);
    }

    /**
     * Builds the {@link TransactionManager} that a {@link #tokenStore(DataSource) token store} needs when Spring is not
     * around to provide one. Register it as the {@code TransactionManager} component of the Axon configuration.
     *
     * @param dataSource the {@link DataSource} holding the token table, and ideally the read models too: event
     *                   handlers can then update them in the same transaction.
     * @return a {@link TransactionManager} giving each unit of work one JDBC transaction.
     */
    public static TransactionManager transactionManager(DataSource dataSource) {
        return new JdbcTransactionManager(dataSource);
    }

    /**
     * Builds a {@link TokenStore} that persists event processor progress in PostgreSQL, creating its table if it does
     * not already exist. Requires a {@link #transactionManager(DataSource) transaction manager} for the same
     * {@link DataSource}.
     *
     * @param dataSource the {@link DataSource} to connect to PostgreSQL with.
     * @return a ready-to-use {@link TokenStore}.
     */
    public static TokenStore tokenStore(DataSource dataSource) {
        return tokenStore(dataSource, true);
    }

    /**
     * Builds a {@link TokenStore} that persists event processor progress in PostgreSQL. Requires a
     * {@link #transactionManager(DataSource) transaction manager} for the same {@link DataSource}.
     *
     * @param dataSource       the {@link DataSource} to connect to PostgreSQL with.
     * @param autoCreateSchema whether to create the token table if it does not already exist.
     * @return a ready-to-use {@link TokenStore}.
     */
    public static TokenStore tokenStore(DataSource dataSource, boolean autoCreateSchema) {
        JdbcTokenStore tokenStore = new JdbcTokenStore(
                new JdbcTransactionalExecutorProvider(dataSource),
                new JacksonConverter(),
                JdbcTokenStoreConfiguration.DEFAULT);
        if (autoCreateSchema) {
            tokenStore.createSchema(PostgresTokenTableFactory.INSTANCE);
        }
        return tokenStore;
    }
}
