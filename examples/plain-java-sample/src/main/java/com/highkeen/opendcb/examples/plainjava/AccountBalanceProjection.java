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
package com.highkeen.opendcb.examples.plainjava;

import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.transaction.jdbc.JdbcTransactionalExecutorProvider;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.axonframework.messaging.queryhandling.QueryUpdateEmitter;
import org.axonframework.messaging.queryhandling.annotation.QueryHandler;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.CompletableFuture;

/**
 * The read side: event handlers keep the {@code account_balance} table up to date, and a query handler reads it.
 * Queries never touch the event store.
 *
 * <p>Every statement runs on the connection of the active processing context. The event processor stores its progress
 * on that same connection, so a balance and the fact that its event was handled are committed together: a crash can
 * neither lose a deposit nor count it twice.
 */
class AccountBalanceProjection {

    private final JdbcTransactionalExecutorProvider connections;

    AccountBalanceProjection(DataSource dataSource) {
        this.connections = new JdbcTransactionalExecutorProvider(dataSource);
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TABLE IF NOT EXISTS account_balance (
                        account_id TEXT PRIMARY KEY,
                        owner_name TEXT NOT NULL,
                        balance    NUMERIC NOT NULL
                    )""");
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to create the account_balance table", e);
        }
    }

    @EventHandler
    CompletableFuture<Void> on(AccountOpened event, ProcessingContext context, QueryUpdateEmitter emitter) {
        return connections.getTransactionalExecutor(context).apply(connection -> {
            try (PreparedStatement insert =
                         connection.prepareStatement("INSERT INTO account_balance VALUES (?, ?, 0)")) {
                insert.setString(1, event.accountId());
                insert.setString(2, event.ownerName());
                insert.executeUpdate();
            }
            emitUpdate(connection, event.accountId(), emitter);
            return null;
        });
    }

    @EventHandler
    CompletableFuture<Void> on(MoneyDeposited event, ProcessingContext context, QueryUpdateEmitter emitter) {
        return connections.getTransactionalExecutor(context).apply(connection -> {
            try (PreparedStatement update = connection.prepareStatement(
                    "UPDATE account_balance SET balance = balance + ? WHERE account_id = ?")) {
                update.setBigDecimal(1, event.amount());
                update.setString(2, event.accountId());
                update.executeUpdate();
            }
            emitUpdate(connection, event.accountId(), emitter);
            return null;
        });
    }

    @QueryHandler
    CompletableFuture<AccountBalance> handle(FindAccountBalance query, ProcessingContext context) {
        return connections.getTransactionalExecutor(context)
                .apply(connection -> find(connection, query.accountId()));
    }

    /** Pushes the new balance to open subscription queries for this account, once the transaction has committed. */
    private static void emitUpdate(Connection connection, String accountId, QueryUpdateEmitter emitter)
            throws SQLException {
        emitter.emit(FindAccountBalance.class, query -> query.accountId().equals(accountId),
                find(connection, accountId));
    }

    private static AccountBalance find(Connection connection, String accountId) throws SQLException {
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT owner_name, balance FROM account_balance WHERE account_id = ?")) {
            select.setString(1, accountId);
            try (ResultSet row = select.executeQuery()) {
                if (!row.next()) {
                    return null;
                }
                BigDecimal balance = row.getBigDecimal("balance");
                return new AccountBalance(accountId, row.getString("owner_name"), balance);
            }
        }
    }
}
