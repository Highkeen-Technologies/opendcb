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
package com.highkeen.opendcb.springboot.axon;

import org.axonframework.extension.spring.messaging.unitofwork.SpringTransactionManager;
import org.axonframework.messaging.core.unitofwork.transaction.TransactionManager;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.axonframework.messaging.eventhandling.gateway.EventGateway;
import org.axonframework.messaging.queryhandling.annotation.QueryHandler;
import org.axonframework.messaging.queryhandling.gateway.QueryGateway;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import javax.sql.DataSource;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Starts a real Spring Boot application with this starter, {@code opendcb-axon-spring-boot-routing} and Axon's own
 * Spring Boot starter on the classpath, and has it project an event and answer a query against real PostgreSQL. The
 * application itself contains no Axon or OpenDCB configuration.
 */
@Testcontainers
class SpringBootProjectionEndToEndTest {

    @Container
    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16");

    public record AccountOpened(String accountId, String ownerName) {
    }

    public record FindOwner(String accountId) {
    }

    public record OwnerView(String ownerName) {
    }

    public static class OwnerProjection {

        private final JdbcTemplate jdbc;

        OwnerProjection(JdbcTemplate jdbc) {
            this.jdbc = jdbc;
            jdbc.execute("CREATE TABLE owner_view (account_id TEXT PRIMARY KEY, owner_name TEXT NOT NULL)");
        }

        @EventHandler
        public void on(AccountOpened event) {
            jdbc.update("INSERT INTO owner_view VALUES (?, ?)", event.accountId(), event.ownerName());
        }

        @QueryHandler
        public OwnerView handle(FindOwner query) {
            List<String> names = jdbc.queryForList(
                    "SELECT owner_name FROM owner_view WHERE account_id = ?", String.class, query.accountId());
            return names.isEmpty() ? null : new OwnerView(names.getFirst());
        }
    }

    @Configuration
    @EnableAutoConfiguration
    static class Application {

        @Bean
        OwnerProjection ownerProjection(JdbcTemplate jdbc) {
            return new OwnerProjection(jdbc);
        }
    }

    @Test
    void projectsEventsAndAnswersQueries() throws Exception {
        String database = createDatabase("shared");

        verifyProjection(database, database);
    }

    @Test
    void worksWithASeparateDatabaseForTheEventStore() throws Exception {
        String application = createDatabase("application");
        String events = createDatabase("eventstore");

        verifyProjection(application, events,
                "opendcb.eventstore.datasource.url=" + events,
                "opendcb.eventstore.datasource.username=" + POSTGRES.getUsername(),
                "opendcb.eventstore.datasource.password=" + POSTGRES.getPassword());
    }

    private static String createDatabase(String name) {
        new JdbcTemplate(dataSource(POSTGRES.getJdbcUrl())).execute("CREATE DATABASE " + name);
        return "jdbc:postgresql://" + POSTGRES.getHost() + ":" + POSTGRES.getFirstMappedPort() + "/" + name;
    }

    private static DataSource dataSource(String url) {
        return new DriverManagerDataSource(url, POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    private static void verifyProjection(String applicationUrl, String eventStoreUrl, String... properties)
            throws Exception {
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(Application.class)
                .web(WebApplicationType.NONE)
                .properties(properties)
                .properties(
                        "spring.datasource.url=" + applicationUrl,
                        "spring.datasource.username=" + POSTGRES.getUsername(),
                        "spring.datasource.password=" + POSTGRES.getPassword())
                .run()) {
            // Spring's transactions must win over the plain JDBC ones, or JdbcTemplate would not take part in them.
            assertThat(context.getBean(TransactionManager.class)).isInstanceOf(SpringTransactionManager.class);

            context.getBean(EventGateway.class).publish(List.of(new AccountOpened("acct-1", "Ada Lovelace")))
                    .get(20, TimeUnit.SECONDS);

            QueryGateway queries = context.getBean(QueryGateway.class);
            OwnerView view = null;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (view == null && System.nanoTime() < deadline) {
                view = queries.query(new FindOwner("acct-1"), OwnerView.class).get(10, TimeUnit.SECONDS);
                Thread.sleep(10);
            }
            assertThat(view).isEqualTo(new OwnerView("Ada Lovelace"));

            assertThat(new JdbcTemplate(dataSource(eventStoreUrl))
                    .queryForObject("SELECT count(*) FROM events", Integer.class)).isEqualTo(1);
            assertThat(context.getBean(JdbcTemplate.class).queryForObject(
                    "SELECT count(*) FROM TokenEntry WHERE token IS NOT NULL AND processorName <> '__config'",
                    Integer.class)).isPositive();
        }
    }
}
