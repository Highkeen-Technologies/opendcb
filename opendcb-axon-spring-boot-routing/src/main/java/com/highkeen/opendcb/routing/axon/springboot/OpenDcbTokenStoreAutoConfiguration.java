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
package com.highkeen.opendcb.routing.axon.springboot;

import com.highkeen.opendcb.integrations.axon.JdbcTransactionManager;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.messaging.core.unitofwork.transaction.TransactionManager;
import org.axonframework.messaging.core.unitofwork.transaction.jdbc.JdbcTransactionalExecutorProvider;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.GenericTokenTableFactory;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.JdbcTokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.JdbcTokenStoreConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.PostgresTokenTableFactory;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.TokenTableFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;

/**
 * Wires Axon Framework 5's own free {@link JdbcTokenStore} against whichever {@link DataSource} the
 * event store is actually using, so {@code PooledStreamingEventProcessor} segments can be
 * claimed/rebalanced across multiple JVM instances without Axon Server.
 *
 * <p>This module deliberately depends only on {@code eventstore-core} and
 * {@code integrations/eventstore-axon} — never on {@code opendcb-axon-spring-boot-starter} or
 * {@code bootstrap-axon-postgres} (see {@code docs/ARCHITECTURE.md}'s module dependency order).
 * The {@code openDcbEventStoreDataSource} bean that the starter module creates is therefore looked
 * up by bean name at runtime via {@link BeanFactory}, never referenced as a Java type.
 *
 * <p>Simplification versus what a "real" Axon-Spring-integrated token store would do: the
 * {@link org.axonframework.conversion.Converter} used to de-/serialize tokens is a plain
 * {@link JacksonConverter} with a default {@link tools.jackson.databind.ObjectMapper}, not Axon's
 * Spring-aware {@code GeneralConverter}/{@code SpringDataSourceConnectionProvider} combination —
 * those live in Axon's own {@code extensions/spring} modules, which are off-limits here for the
 * same dependency-boundary reason. {@link JacksonConverter} is transitively available via
 * {@code axon-messaging}'s compile dependency on {@code axon-conversion}, so this requires no
 * additional dependency.
 *
 * <p>The token table is created (when {@link OpenDcbRoutingProperties#isAutoCreateSchema()} is
 * {@code true}) via the factory matching the database actually connected to: {@link
 * PostgresTokenTableFactory} for PostgreSQL, {@link GenericTokenTableFactory} for anything else.
 *
 * <p>The token store takes its connection from the transaction of the active processing context, which
 * is why {@link OpenDcbTransactionManagerAutoConfiguration} accompanies this class.
 */
@AutoConfiguration(
        after = DataSourceAutoConfiguration.class,
        afterName = "com.highkeen.opendcb.springboot.axon.OpenDcbPostgresAutoConfiguration"
)
@EnableConfigurationProperties(OpenDcbRoutingProperties.class)
public class OpenDcbTokenStoreAutoConfiguration {

    /**
     * Name of the {@link DataSource} bean {@code opendcb-axon-spring-boot-starter} creates for the
     * event store. Looked up by name only — this module must not take a compile-time dependency on
     * the module that defines it.
     */
    static final String EVENT_STORE_DATASOURCE_BEAN_NAME = "openDcbEventStoreDataSource";

    private static final Logger log = LoggerFactory.getLogger(OpenDcbTokenStoreAutoConfiguration.class);

    @Bean
    @ConditionalOnMissingBean(TokenStore.class)
    @Conditional(OnAnyDataSourceCondition.class)
    public TokenStore openDcbTokenStore(BeanFactory beanFactory, OpenDcbRoutingProperties properties) {
        DataSource dataSource = resolveDataSource(beanFactory);

        JdbcTokenStore tokenStore = new JdbcTokenStore(
                new JdbcTransactionalExecutorProvider(dataSource),
                new JacksonConverter(),
                JdbcTokenStoreConfiguration.DEFAULT);

        if (properties.isAutoCreateSchema()) {
            tokenStore.createSchema(tokenTableFactory(dataSource));
        }
        return tokenStore;
    }

    /**
     * The token store runs on the connection of whatever {@link TransactionManager} is active, so its table must be in
     * that same database. A transaction manager other than OpenDCB's own is Spring's, working on the application's
     * {@link DataSource} rather than the event store's — which is also where the application's read models are.
     */
    private static DataSource resolveDataSource(BeanFactory beanFactory) {
        TransactionManager transactionManager = beanFactory.getBeanProvider(TransactionManager.class).getIfUnique();
        if (transactionManager != null && !(transactionManager instanceof JdbcTransactionManager)) {
            DataSource applicationDataSource = beanFactory.getBeanProvider(DataSource.class).getIfUnique();
            if (applicationDataSource != null) {
                log.info("Keeping event processor tokens in the application's DataSource, as that is what its "
                        + "transaction manager works on.");
                return applicationDataSource;
            }
        }
        return resolveEventStoreDataSource(beanFactory);
    }

    /** PostgreSQL has no BLOB type, which is what the generic factory declares the token column as. */
    private static TokenTableFactory tokenTableFactory(DataSource dataSource) {
        try (Connection connection = dataSource.getConnection()) {
            return "PostgreSQL".equals(connection.getMetaData().getDatabaseProductName())
                    ? PostgresTokenTableFactory.INSTANCE
                    : GenericTokenTableFactory.INSTANCE;
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to determine which database the token table is for", e);
        }
    }

    static DataSource resolveEventStoreDataSource(BeanFactory beanFactory) {
        if (beanFactory.containsBean(EVENT_STORE_DATASOURCE_BEAN_NAME)) {
            log.info("Sharing the event store's DataSource ('{}' bean) for the Axon JdbcTokenStore.",
                    EVENT_STORE_DATASOURCE_BEAN_NAME);
            return beanFactory.getBean(EVENT_STORE_DATASOURCE_BEAN_NAME, DataSource.class);
        }

        log.info("No '{}' bean found; using the application's primary DataSource for the Axon "
                + "JdbcTokenStore. If this is not the same database as your event store, token "
                + "coordination will silently produce meaningless results — configure a dedicated "
                + "event store DataSource named '{}' instead.",
                EVENT_STORE_DATASOURCE_BEAN_NAME, EVENT_STORE_DATASOURCE_BEAN_NAME);
        return beanFactory.getBeanProvider(DataSource.class).getObject();
    }
}
