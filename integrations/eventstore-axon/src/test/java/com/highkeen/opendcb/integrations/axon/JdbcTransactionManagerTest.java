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

import org.axonframework.messaging.core.EmptyApplicationContext;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.TransactionalUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.transaction.jdbc.JdbcTransactionalExecutorProvider;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Checks when connections are opened, committed, rolled back and closed, by recording the calls made on a stub.
 * {@code bootstrap-axon-postgres} covers the same class against real PostgreSQL.
 */
class JdbcTransactionManagerTest {

    private final List<String> calls = new ArrayList<>();
    private boolean failCommit;
    private final DataSource dataSource = stub(DataSource.class);

    @Test
    void sharesOneConnectionPerUnitOfWork_andCommitsIt() throws Exception {
        inUnitOfWork(context -> connection(context).thenCombine(connection(context), (first, second) -> {
            assertSame(first, second);
            return null;
        })).get();

        assertEquals(List.of("getConnection", "setAutoCommit(false)", "commit", "setAutoCommit(true)", "close"), calls);
    }

    @Test
    void rollsBackWhenTheUnitOfWorkFails() {
        assertThrows(ExecutionException.class, () -> inUnitOfWork(context -> connection(context)
                .thenCompose(c -> CompletableFuture.failedFuture(new IllegalStateException("handler failed")))).get());

        assertEquals(List.of("getConnection", "setAutoCommit(false)", "rollback", "setAutoCommit(true)", "close"), calls);
    }

    @Test
    void failedCommitFailsTheUnitOfWork_andStillClosesTheConnection() {
        failCommit = true;

        assertThrows(ExecutionException.class, () -> inUnitOfWork(this::connection).get());

        assertEquals(List.of("getConnection", "setAutoCommit(false)", "commit", "rollback", "setAutoCommit(true)",
                "close"), calls);
    }

    @Test
    void opensNoConnectionWhenNothingAsksForOne() throws Exception {
        inUnitOfWork(context -> CompletableFuture.completedFuture(null)).get();

        assertEquals(List.of(), calls);
    }

    private CompletableFuture<Connection> connection(ProcessingContext context) {
        return new JdbcTransactionalExecutorProvider(dataSource).getTransactionalExecutor(context).apply(c -> c);
    }

    private <R> CompletableFuture<R> inUnitOfWork(Function<ProcessingContext, CompletableFuture<R>> action) {
        return new TransactionalUnitOfWorkFactory(
                new JdbcTransactionManager(dataSource),
                new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE))
                .create().executeWithResult(action);
    }

    private <T> T stub(Class<T> type) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (proxy, method, args) -> {
            switch (method.getName()) {
                case "getAutoCommit":
                    return true;
                case "equals":
                    return proxy == args[0];
                case "hashCode":
                    return System.identityHashCode(proxy);
                case "toString":
                    return "stub " + type.getSimpleName();
                default:
                    calls.add(method.getName() + (args == null ? "" : "(" + args[0] + ")"));
            }
            if (method.getName().equals("commit") && failCommit) {
                throw new SQLException("connection lost");
            }
            return method.getName().equals("getConnection") ? stub(Connection.class) : null;
        }));
    }
}
