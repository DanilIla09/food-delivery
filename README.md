# Dala Eats: a food ordering system

Final project for Data-Intensive Application Development.
Team: Danil Ilachshuk, Alimhan Zhambulov

A customer picks dishes, the order is paid, cooked and delivered, and the status changes live on the
screen. Behind it are six services that share no tables and talk through Kafka.

![Architecture](docs/architecture.svg)

## Run

Needs Docker with about 2 GB of free memory.

```bash
./demo.sh up
```

Open http://localhost:8080. The **System** tab shows shards, replicas, Kafka leaders and live events.
Customers: `alice` (shard 0), `dana` (shard 1), `poor-carl` (shard 1, not enough money for most dishes).

```bash
./demo.sh test
```

`./demo.sh` without arguments lists every demonstration.

## How an order travels

```mermaid
sequenceDiagram
    participant C as Customer
    participant O as Order
    participant P as Payment
    participant K as Kitchen
    participant D as Delivery
    C->>O: POST /orders (Idempotency-Key)
    O-->>C: 201, id, consistency token
    O--)P: OrderCreated
    O--)K: OrderCreated
    P--)K: PaymentCompleted
    alt portions available
        K--)O: StockReserved
        K--)D: OrderReady (after cooking)
        D--)O: CourierAssigned, OrderDelivered
    else sold out, or cancelled by the customer
        K--)P: StockRejected / TicketCancelled
        P--)O: PaymentRefunded (compensation)
    end
```

This is a **saga by choreography**: there is no distributed transaction and no coordinator. Every step
is a local transaction, and a failed step is compensated by a refund.

## Where each course topic is

| Topic | What we did | Where |
|---|---|---|
| Foundations | Reliability: failures under load. Scalability: shards, partitions, 2 instances of Order. Maintainability: small services, shared library | `tools/load.py`, `docker-compose.yml` |
| Data models | Documents for menus (read as a whole), relations for money, stock and orders | `seed/`, `db/*.sql` |
| Query languages | SQL with window functions and CTEs, MongoDB aggregation and text search | `services/analytics.py`, `services/catalog.py` |
| Storage, retrieval | Composite and partial indexes, keyset pagination, separate read model (CQRS) | `db/*.sql`, `./demo.sh explain` |
| Encoding | JSON outside, Avro with schema ids inside, `OrderCreated` v1 and v2 live together | `common/codec.py`, `schemas/` |
| Replication | PostgreSQL streaming replicas with read-your-writes, Kafka with 3 copies | `infra/postgres/node.sh`, `services/order.py` |
| Partitioning | Orders by customer through 64 buckets, Kafka by order id | `common/sharding.py` |
| Transactions | Atomic check-and-update, `FOR UPDATE` in a fixed order, `SKIP LOCKED`, outbox | `services/payment.py`, `kitchen.py`, `delivery.py` |
| Distributed systems | Retries, timeouts, idempotency on every hop, failover | `common/messaging.py`, `common/pg.py` |
| Consistency, consensus | Saga, consistency tokens, Raft quorum in Kafka | `./demo.sh kill-broker` |
| Events | Outbox, idempotent consumers, dead letter queue, replay | `common/messaging.py` |

## Decisions and their price

**PostgreSQL for orders and money.** We need multi-row transactions and constraints. The price is that
sharding is our own code.

**MongoDB for the catalog.** A menu is always read together with its restaurant. The order copies the
name and price, so later menu changes do not rewrite history.

**Shard by customer, not by order or restaurant.** "My orders" and the idempotency check stay on one
shard, and a popular restaurant does not create a hot shard. The price: orders of one restaurant need
scatter-gather over all shards.

**Kafka, not direct calls.** Payment can be down for a while, and orders are still accepted and wait in
the log. New readers, such as Analytics, need no change in other services. The price: statuses are
eventually consistent. The only synchronous call is Order to Catalog, because prices cannot come from
the client.

**At-least-once delivery plus deduplication.** The outbox may publish an event twice, and each consumer
stores the event id in the same transaction as the effect, so the effect happens once.

**Asynchronous database replication.** Writes do not wait for the replica and survive its loss. The
price: if a primary dies, its last moments may not have reached the replica.

## Guarantees

| Data | Guarantee |
|---|---|
| Inside one service | ACID, READ COMMITTED with explicit row locks |
| Between services | Eventual consistency. `./demo.sh check` proves that money, orders and analytics agree |
| Reading your own order | Read-your-writes: the replica is used only if it has replayed your write |
| Events of one order | Ordered within a topic. Between topics they may overtake, so statuses only move forward |
| Acknowledged events | Written to at least 2 of 3 brokers |

## What happens on failure

| Failure | Behaviour |
|---|---|
| Kafka broker or Raft leader dies | New leaders are elected, work continues. With two brokers dead, writes stop, and events wait in the outbox |
| Shard primary dies | That shard rejects writes with 503 until the replica is promoted, reads continue from the replica. The other shard is not affected |
| Payment, Kitchen or Delivery dies | Orders are accepted and continue when it returns |
| Catalog dies | New orders get 503, existing ones continue |
| Service crashes in the middle of an event | The transaction rolls back, Kafka delivers the event again |
| Client loses the answer and retries | The same order is returned |
| Broken message | Three attempts, then the dead letter topic, the partition goes on |

Measured on a laptop (Docker with 2 CPUs and 4 GB): 2,000 orders at 150 to 170 orders/s, p95 about 500 ms. With
the Raft leader and a shard primary killed during a steady 25 orders/s, all 2,000 orders were accepted
and settled, and 2 requests had to be retried.

## Known limits

- No authentication: the customer is chosen from a list.
- Database failover is started by hand. In production this is a job for Patroni with a consensus store,
  which also protects from two primaries at once.
- Moving buckets to a new shard is designed, but there is no migration tool.
- MongoDB and the server with the four smaller databases have no replica here, to fit on a laptop.
- Old rows in `outbox` and `inbox` are not cleaned up.

## Layout

```
common/     shared library: Avro codec, outbox, consumer, sharding
services/   the six services
db/         SQL schemas            schemas/   Avro schemas
infra/      PostgreSQL, nginx      web/       user interface
tools/      bootstrap, load, consistency check, demos
tests/      unit and end-to-end tests
```
