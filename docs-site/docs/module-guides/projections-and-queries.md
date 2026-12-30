# Projections and Queries

Commands change state by appending events. Queries read state — and they
should never have to replay events to do it. In between sits a
**projection**: event handlers that keep an ordinary database table (the
**read model**) up to date.

```mermaid
flowchart LR
    ES[(Event store)] --> P[Event processor]
    P --> EH["@EventHandler"]
    EH --> RM[(Read model table)]
    QG[QueryGateway] --> QH["@QueryHandler"]
    QH --> RM
```

Event processors, `@EventHandler`, `@QueryHandler` and the `QueryGateway`
are all Axon Framework's own, free features. OpenDCB supplies what they
stand on: the event stream, durable progress, and transactions.

A complete, runnable version of everything below is in
`examples/plain-java-sample`.

## Write the projection

```java
class AccountBalanceProjection {

    private final JdbcTransactionalExecutorProvider connections;

    AccountBalanceProjection(DataSource dataSource) {
        this.connections = new JdbcTransactionalExecutorProvider(dataSource);
    }

    @EventHandler
    CompletableFuture<Void> on(MoneyDeposited event, ProcessingContext context) {
        return connections.getTransactionalExecutor(context).apply(connection -> {
            try (PreparedStatement update = connection.prepareStatement(
                    "UPDATE account_balance SET balance = balance + ? WHERE account_id = ?")) {
                update.setBigDecimal(1, event.amount());
                update.setString(2, event.accountId());
                update.executeUpdate();
            }
            return null;
        });
    }

    @QueryHandler
    CompletableFuture<AccountBalance> handle(FindAccountBalance query, ProcessingContext context) {
        return connections.getTransactionalExecutor(context).apply(connection -> { /* SELECT ... */ });
    }
}
```

Using the connection from the `ProcessingContext` matters. The event
processor saves its progress on that same connection, so the balance and
"this deposit has been handled" are committed together. With a connection of
your own, a crash between the two commits would count a deposit twice.

## Wire it up in plain Java

```java
var projection = new AccountBalanceProjection(dataSource);

var eventProcessor = EventProcessorModule.pooledStreaming("account-balances")
        .eventHandlingComponents(components -> components.autodetected("AccountBalance", c -> projection))
        .notCustomized();

var queryHandlers = QueryHandlingModule.named("AccountBalance")
        .queryHandlers()
        .autodetectedQueryHandlingComponent(c -> projection)
        .build();

AxonConfiguration configuration = EventSourcingConfigurer.create()
        .registerEventStorageEngine(c -> OpenDcbAxonPostgres.engine(dataSource))
        .componentRegistry(registry -> registry
                .registerComponent(TransactionManager.class, c -> OpenDcbAxonPostgres.transactionManager(dataSource))
                .registerComponent(TokenStore.class, c -> OpenDcbAxonPostgres.tokenStore(dataSource)))
        .registerQueryHandlingModule(queryHandlers)
        .messaging(messaging -> messaging.eventProcessing(
                processing -> processing.pooledStreaming(pooled -> pooled.processor(eventProcessor))))
        .start();
```

The token store remembers how far the processor got. Register it **together
with** the transaction manager: without one, the processor fails to start.
Leave both out and Axon keeps progress in memory, handling every event
again after each restart.

## Or let Spring Boot do it

With these three on the classpath, a projection bean is all you write:

| Dependency | Provides |
|---|---|
| `com.highkeen.opendcb:opendcb-axon-spring-boot-starter` | The event store |
| `com.highkeen.opendcb:opendcb-axon-spring-boot-routing` | The token store |
| `org.axonframework.extensions.spring:axon-spring-boot-starter` | Discovery of handler beans, gateways, Spring transactions |

```java
@Component
class OwnerProjection {

    private final JdbcTemplate jdbc;

    OwnerProjection(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @EventHandler
    void on(AccountOpened event) {
        jdbc.update("INSERT INTO owner_view VALUES (?, ?)", event.accountId(), event.ownerName());
    }

    @QueryHandler
    OwnerView handle(FindOwner query) { /* ... */ }
}
```

`JdbcTemplate` takes part in the processor's transaction by itself, so there
is no need to pass connections around.

If you leave out Axon's own Spring Boot starter and build an
`EventSourcingConfigurer` yourself, register the `TokenStore` and
`TransactionManager` beans from the routing module on it, as in the plain
Java example.

## Ask a question

```java
QueryGateway queries = configuration.getComponent(QueryGateway.class);

// One answer
queries.query(new FindAccountBalance(accountId), AccountBalance.class);

// The current answer, then every change to it
Flux.from(queries.subscriptionQuery(new FindAccountBalance(accountId), AccountBalance.class));
```

For a subscription query to receive changes, the event handler has to
announce them. Add a `QueryUpdateEmitter` parameter:

```java
emitter.emit(FindAccountBalance.class, query -> query.accountId().equals(event.accountId()), newBalance);
```

`Flux` comes from Project Reactor, which Axon does not pull in for you: add
`io.projectreactor:reactor-core` to use it.

## Things to know

- **The read model lags slightly behind.** A command returns once its events
  are stored, before projections have seen them. The processor is told
  about events appended in the same JVM right away, and finds those of other
  instances within 100 milliseconds by default — see
  `opendcb.eventstore.pollInterval` in
  [Configuration Properties](../reference/configuration-properties.md), or
  the `OpenDcbAxonPostgres.engine(...)` overload taking a `Duration`. If you
  need to wait for a change, use a subscription query rather than a sleep.
- **Queries stay within one JVM.** Axon's free `SimpleQueryBus` only reaches
  handlers and subscribers in the same instance. Plain queries are fine with
  several instances, since each reads the same table. But an update emitted
  on instance A does not reach a subscription query opened on instance B.
  Axon's distributed query bus is part of its commercial offering.
- **Entities are not read models.** Load an entity to decide on a command;
  query a projection to show something to a user.
