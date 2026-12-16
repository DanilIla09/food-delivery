"""Event-driven plumbing shared by the services: emit -> outbox -> Kafka -> consumer."""
import asyncio
import logging
import os
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.errors import KafkaError

from . import codec, pg

log = logging.getLogger("messaging")
BOOTSTRAP = os.getenv("KAFKA", "localhost:9092")

TOPIC_OF = {
    "OrderCreated": "orders", "OrderCancelRequested": "orders",
    "PaymentCompleted": "payments", "PaymentFailed": "payments", "PaymentRefunded": "payments",
    "StockReserved": "kitchen", "StockRejected": "kitchen", "OrderReady": "kitchen",
    "TicketCancelled": "kitchen", "CancelRejected": "kitchen",
    "CourierAssigned": "delivery", "OrderDelivered": "delivery",
}
TOPICS = ["orders", "payments", "kitchen", "delivery"]
DLQ = "dead-letters"


@dataclass
class Event:
    type: str
    data: dict
    schema_id: int
    topic: str
    partition: int
    offset: int

    @property
    def id(self) -> uuid.UUID:
        return uuid.UUID(self.data["event_id"])

    @property
    def order_id(self) -> uuid.UUID:
        return uuid.UUID(self.data["order_id"])


# ---------------------------------------------------------------- producing

async def emit(conn, event_type: str, order_id, customer_id: str, **fields) -> uuid.UUID:
    """Store an event in the outbox. Must run inside the caller's transaction."""
    assert conn.is_in_transaction(), "emit() outside a transaction would lose atomicity"
    event_id = uuid.uuid4()
    payload = codec.encode(event_type, {
        "event_id": str(event_id), "occurred_at": datetime.now(timezone.utc),
        "order_id": str(order_id), "customer_id": customer_id, **fields})
    await conn.execute(
        "INSERT INTO outbox (topic, key, event_type, payload) VALUES ($1, $2, $3, $4)",
        TOPIC_OF[event_type], str(order_id), event_type, payload)
    return event_id


async def start_producer() -> AIOKafkaProducer:
    while True:
        # acks=all + min.insync.replicas=2: an acknowledged event is on 2+ brokers.
        # Idempotence: producer retries cannot duplicate or reorder a partition.
        producer = AIOKafkaProducer(
            bootstrap_servers=BOOTSTRAP, acks="all", enable_idempotence=True, linger_ms=5)
        try:
            await producer.start()
            return producer
        except KafkaError as e:
            log.warning("waiting for Kafka: %s", e)
            await producer.stop()
            await asyncio.sleep(1)


async def relay_once(pool, producer) -> int:
    async with pool.acquire() as conn, conn.transaction():
        # Only one relay per database at a time, otherwise two instances could
        # publish events of the same order out of order.
        if not await conn.fetchval("SELECT pg_try_advisory_xact_lock(7001)"):
            return 0
        rows = await conn.fetch(
            "SELECT id, topic, key, payload FROM outbox"
            " WHERE published_at IS NULL ORDER BY id LIMIT 500")
        if not rows:
            return 0
        acks = [await producer.send(r["topic"], key=r["key"].encode(), value=r["payload"])
                for r in rows]
        await asyncio.gather(*acks)
        # A crash before this commit means the batch is sent again: at-least-once.
        await conn.execute("UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])",
                           [r["id"] for r in rows])
        return len(rows)


async def relay(pool, producer):
    """Background loop: outbox -> Kafka."""
    while True:
        if not await relay_once(pool, producer):
            await asyncio.sleep(0.15)


# ---------------------------------------------------------------- consuming

async def first_time(conn, event: Event) -> bool:
    """Idempotent consumer: True once per event id. Same transaction as the effect."""
    assert conn.is_in_transaction()
    return bool(await conn.fetchval(
        "INSERT INTO inbox (event_id, event_type) VALUES ($1, $2)"
        " ON CONFLICT DO NOTHING RETURNING true", event.id, event.type))


async def _process(msg, group, handler, producer):
    failures = 0
    while True:
        try:
            event_type, sid, data = codec.decode(msg.value)
            await handler(Event(event_type, data, sid, msg.topic, msg.partition, msg.offset))
            return
        except pg.TRANSIENT as e:
            # Database down or deadlock: the event is fine, so wait instead of skipping it.
            log.warning("%s: retrying %s/%s@%s: %r", group, msg.topic, msg.partition, msg.offset, e)
            await asyncio.sleep(1)
        except Exception as e:
            failures += 1
            if failures < 3:
                await asyncio.sleep(0.2 * 2 ** failures)
                continue
            # Poison message: park it, so it does not block the partition forever.
            log.error("%s: to DLQ %s/%s@%s: %r", group, msg.topic, msg.partition, msg.offset, e)
            await producer.send_and_wait(DLQ, key=msg.key, value=msg.value, headers=[
                ("consumer", group.encode()), ("error", repr(e)[:500].encode()),
                ("source", f"{msg.topic}/{msg.partition}/{msg.offset}".encode())])
            return


async def consume(group: str, topics: list[str], handler, producer):
    """Background loop. Partitions run in parallel, events inside one in order."""
    consumer = AIOKafkaConsumer(
        *topics, bootstrap_servers=BOOTSTRAP, group_id=group, enable_auto_commit=False,
        auto_offset_reset="earliest", session_timeout_ms=10000, metadata_max_age_ms=10000)
    await consumer.start()

    async def run_partition(tp: TopicPartition, messages):
        for msg in messages:
            await _process(msg, group, handler, producer)
        return tp, messages[-1].offset + 1

    try:
        while True:
            batch = await consumer.getmany(timeout_ms=500, max_records=200)
            if batch:
                done = await asyncio.gather(*(run_partition(tp, m) for tp, m in batch.items()))
                # Offsets are committed only after the effects are in the database.
                await consumer.commit(dict(done))
    finally:
        await consumer.stop()
