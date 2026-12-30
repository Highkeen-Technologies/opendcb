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

import org.axonframework.common.jdbc.ConnectionExecutor;
import org.axonframework.messaging.core.unitofwork.ProcessingLifecycle;
import org.axonframework.messaging.core.unitofwork.transaction.Transaction;
import org.axonframework.messaging.core.unitofwork.transaction.TransactionManager;
import org.axonframework.messaging.core.unitofwork.transaction.jdbc.JdbcTransactionalExecutorProvider;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;

/**
 * Plain JDBC {@link TransactionManager} for applications that do not use Spring.
 *
 * <p>Axon's {@code JdbcTokenStore} takes its connection from the active processing context, and fails when nothing
 * put one there. Axon only ships an implementation that does so as part of its Spring extension. This class fills
 * that gap: each unit of work gets one connection, shared by everything that asks the context for it, committed when
 * the unit of work commits and rolled back when it fails.
 *
 * <p>Event handlers that write their read model through the same connection therefore get their changes and the
 * processor's progress stored atomically. Obtain it with
 * {@code new JdbcTransactionalExecutorProvider(dataSource).getTransactionalExecutor(processingContext)}.
 *
 * <p>The connection is opened on first use, so units of work that never touch JDBC do not take one from the pool.
 *
 * <h2>Deliberate simplification: appends are not part of this transaction</h2>
 *
 * <p>{@link AbstractDcbEventStorageEngine} appends events in a transaction of its own, guarded by the storage
 * provider's append lock. A command handler that also writes through this transaction manager's connection does not
 * get those writes and its events committed atomically.
 */
public final class JdbcTransactionManager implements TransactionManager {

    private final DataSource dataSource;

    public JdbcTransactionManager(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
    }

    @Override
    public void attachToProcessingLifecycle(ProcessingLifecycle processingLifecycle) {
        processingLifecycle.runOnPreInvocation(context -> {
            LazyTransaction transaction = new LazyTransaction();
            ConnectionExecutor executor = new ConnectionExecutor(transaction::connection);
            context.putResource(JdbcTransactionalExecutorProvider.SUPPLIER_KEY, () -> executor);
            context.runOnCommit(c -> transaction.commit());
            context.onError((c, phase, error) -> transaction.rollback());
        });
    }

    /**
     * Starts a transaction that is not bound to a processing context. Nothing can obtain its connection, so
     * committing or rolling it back has no effect; JDBC work must run in a unit of work instead.
     */
    @Override
    public Transaction startTransaction() {
        return new LazyTransaction();
    }

    private final class LazyTransaction implements Transaction {

        private Connection connection;
        private boolean restoreAutoCommit;
        private boolean concluded;

        private synchronized Connection connection() throws SQLException {
            if (concluded) {
                throw new IllegalStateException("The transaction of this processing context has already ended.");
            }
            if (connection == null) {
                Connection opened = dataSource.getConnection();
                try {
                    restoreAutoCommit = opened.getAutoCommit();
                    opened.setAutoCommit(false);
                } catch (SQLException e) {
                    opened.close();
                    throw e;
                }
                connection = opened;
            }
            return connection;
        }

        @Override
        public synchronized void commit() {
            if (concluded) {
                return;
            }
            concluded = true;
            if (connection == null) {
                return;
            }
            try {
                connection.commit();
            } catch (SQLException e) {
                IllegalStateException failure = new IllegalStateException("Failed to commit the JDBC transaction", e);
                rollbackQuietly(failure);
                throw failure;
            } finally {
                close();
            }
        }

        @Override
        public synchronized void rollback() {
            if (concluded) {
                return;
            }
            concluded = true;
            if (connection == null) {
                return;
            }
            try {
                connection.rollback();
            } catch (SQLException e) {
                throw new IllegalStateException("Failed to roll back the JDBC transaction", e);
            } finally {
                close();
            }
        }

        private void rollbackQuietly(Exception cause) {
            try {
                connection.rollback();
            } catch (SQLException e) {
                cause.addSuppressed(e);
            }
        }

        private void close() {
            try (Connection toClose = connection) {
                if (restoreAutoCommit) {
                    toClose.setAutoCommit(true);
                }
            } catch (SQLException e) {
                System.getLogger(JdbcTransactionManager.class.getName())
                        .log(System.Logger.Level.WARNING, "Failed to close a JDBC connection", e);
            }
        }
    }
}
