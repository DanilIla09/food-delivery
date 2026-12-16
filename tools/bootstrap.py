"""One-shot, idempotent preparation: Kafka topics, SQL schemas, seed data."""
import asyncio
import json
import logging
import os
from pathlib import Path

from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import KafkaError, TopicAlreadyExistsError
from pymongo import AsyncMongoClient

from common import messaging, pg

logging.basicConfig(level=logging.INFO, format="%(message)s")
log = logging.getLogger("bootstrap")
ROOT = Path(__file__).parent.parent
RESTAURANTS = json.loads((ROOT / "seed/restaurants.json").read_text())


async def topics():
    wanted = [NewTopic(t, num_partitions=6, replication_factor=3) for t in messaging.TOPICS]
    wanted.append(NewTopic(messaging.DLQ, num_partitions=1, replication_factor=3))
    while True:
        admin = AIOKafkaAdminClient(bootstrap_servers=messaging.BOOTSTRAP)
        try:
            await admin.start()
            existing = await admin.list_topics()
            for topic in wanted:
                if topic.name not in existing:
                    r = await admin.create_topics([topic])
                    code = r.topic_errors[0][1]
                    if code not in (0, TopicAlreadyExistsError.errno):
                        raise KafkaError(f"{topic.name}: {r.topic_errors}")
            log.info("kafka topics ready")
            return
        except (KafkaError, OSError) as e:
            log.info("waiting for Kafka: %r", e)
            await asyncio.sleep(2)
        finally:
            await admin.close()


async def schema(dsn: str, service: str, target: str = "any"):
    pool = await pg.connect(dsn, target=target, max_size=1)
    async with pool.acquire() as conn:
        await conn.execute((ROOT / "db/_messaging.sql").read_text())
        await conn.execute((ROOT / f"db/{service}.sql").read_text())
        if service == "kitchen":
            await conn.executemany(
                "INSERT INTO stock VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
                [(d["dish_id"], r["_id"], d["name"], 1 if "limited" in d["tags"] else 100_000)
                 for r in RESTAURANTS for d in r["menu"]])
        elif service == "delivery":
            await conn.execute("INSERT INTO couriers (id, name) SELECT n, 'Courier ' || n"
                               " FROM generate_series(1, 200) n ON CONFLICT DO NOTHING")
        elif service == "payment":
            for customer, money in (("alice", 50_000), ("dana", 50_000), ("poor-carl", 1_000)):
                async with conn.transaction():
                    if await conn.fetchval("INSERT INTO accounts VALUES ($1, $2)"
                                           " ON CONFLICT DO NOTHING RETURNING true", customer, money):
                        await conn.execute("INSERT INTO ledger (customer_id, kind, amount)"
                                           " VALUES ($1, 'TOPUP', $2)", customer, money)
    await pool.close()
    log.info("schema ready: %s %s", service, dsn.split("@")[-1])


async def catalog():
    col = AsyncMongoClient(os.environ["MONGO"]).catalog.restaurants
    for r in RESTAURANTS:
        await col.replace_one({"_id": r["_id"]}, r, upsert=True)
    await col.create_index([("cuisine", 1), ("rating", -1)])
    await col.create_index("menu.tags")
    await col.create_index([("name", "text"), ("menu.name", "text")])
    log.info("catalog ready")


async def main():
    await asyncio.gather(
        topics(), catalog(),
        *(schema(dsn, "order", "primary") for dsn in pg.shard_dsns()),
        *(schema(pg.core_dsn(s), s) for s in ("payment", "kitchen", "delivery", "analytics")))


asyncio.run(main())
