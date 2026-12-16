"""Analytics: a read model built from every event. Knows no other service's database."""
import asyncpg
from aiokafka.admin import AIOKafkaAdminClient

from common import messaging, pg
from common.service import create_app

db: asyncpg.Pool


async def on_event(event):
    d = event.data
    at = d["occurred_at"]
    async with db.acquire() as conn, conn.transaction():
        payload = {k: v.isoformat() if k == "occurred_at" else v for k, v in d.items()}
        new = await conn.fetchval(
            'INSERT INTO event_log (event_id, topic, partition, "offset", schema_id, event_type,'
            " order_id, payload, occurred_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)"
            " ON CONFLICT DO NOTHING RETURNING true",
            event.id, event.topic, event.partition, event.offset, event.schema_id, event.type,
            event.order_id, payload, at)
        if not new:
            return
        # Upserts: OrderDelivered may be read before OrderCreated (another topic).
        if event.type == "OrderCreated":
            await conn.execute(
                "INSERT INTO order_facts (order_id, customer_id, restaurant_id, total, created_at)"
                " VALUES ($1, $2, $3, $4, $5) ON CONFLICT (order_id) DO UPDATE SET"
                " customer_id = $2, restaurant_id = $3, total = $4, created_at = $5",
                event.order_id, d["customer_id"], d["restaurant_id"], d["total"], at)
            await conn.executemany(
                "INSERT INTO order_fact_items VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
                [(event.order_id, i["dish_id"], i["name"], i["qty"], i["price"]) for i in d["items"]])
        elif event.type == "OrderDelivered":
            await conn.execute(
                "INSERT INTO order_facts (order_id, delivered_at) VALUES ($1, $2)"
                " ON CONFLICT (order_id) DO UPDATE SET delivered_at = $2", event.order_id, at)
        elif event.type in ("PaymentFailed", "PaymentRefunded"):
            await conn.execute(
                "INSERT INTO order_facts (order_id, cancelled_at, cancel_reason) VALUES ($1, $2, $3)"
                " ON CONFLICT (order_id) DO UPDATE SET cancelled_at = $2, cancel_reason = $3",
                event.order_id, at, d["reason"])


async def dead_letters_loop():
    """Keep failed messages where a person can look at them."""
    consumer = messaging.AIOKafkaConsumer(
        messaging.DLQ, bootstrap_servers=messaging.BOOTSTRAP, group_id="dead-letters",
        enable_auto_commit=False, auto_offset_reset="earliest", metadata_max_age_ms=10000)
    await consumer.start()
    try:
        async for msg in consumer:
            h = {k: v.decode() for k, v in msg.headers}
            topic, partition, offset = h["source"].split("/")
            await db.execute(
                'INSERT INTO dead_letters (topic, partition, "offset", consumer, error, payload)'
                " VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING",
                topic, int(partition), int(offset), h["consumer"], h["error"], msg.value)
            await consumer.commit()
    finally:
        await consumer.stop()


async def startup(app):
    global db
    db = await pg.connect(pg.core_dsn("analytics"))
    producer = await messaging.start_producer()
    return {"consumer": lambda: messaging.consume("analytics", messaging.TOPICS, on_event, producer),
            "dead-letters": dead_letters_loop}


app = create_app("analytics", startup)


@app.get("/stats")
async def stats():
    totals = await db.fetchrow("""
        SELECT count(*) AS orders, count(delivered_at) AS delivered, count(cancelled_at) AS cancelled,
               coalesce(sum(total) FILTER (WHERE delivered_at IS NOT NULL), 0)::bigint AS revenue,
               percentile_cont(0.5) WITHIN GROUP
                   (ORDER BY extract(epoch FROM delivered_at - created_at)) AS median_seconds
        FROM order_facts""")
    restaurants = await db.fetch("""
        SELECT restaurant_id, count(*) AS orders, sum(total)::bigint AS revenue,
               round(100.0 * sum(total) / sum(sum(total)) OVER (), 1)::float AS share
        FROM order_facts WHERE delivered_at IS NOT NULL AND restaurant_id IS NOT NULL
        GROUP BY restaurant_id ORDER BY revenue DESC""")
    dishes = await db.fetch("""
        WITH ranked AS (
            SELECT f.restaurant_id, i.name, sum(i.qty) AS sold,
                   rank() OVER (PARTITION BY f.restaurant_id ORDER BY sum(i.qty) DESC) AS place
            FROM order_fact_items i JOIN order_facts f USING (order_id)
            WHERE f.delivered_at IS NOT NULL
            GROUP BY f.restaurant_id, i.name)
        SELECT restaurant_id, name, sold FROM ranked WHERE place = 1 ORDER BY sold DESC""")
    return {"totals": dict(totals), "restaurants": [dict(r) for r in restaurants],
            "top_dish_by_restaurant": [dict(r) for r in dishes]}


@app.get("/events")
async def events(limit: int = 40):
    return [dict(r) for r in await db.fetch(
        'SELECT event_type, order_id, topic, partition, "offset", schema_id, payload, occurred_at'
        " FROM event_log ORDER BY received_at DESC LIMIT $1", min(limit, 200))]


@app.get("/dead-letters")
async def dead_letters():
    return [dict(r) for r in await db.fetch(
        'SELECT topic, partition, "offset", consumer, error, received_at'
        " FROM dead_letters ORDER BY received_at DESC LIMIT 50")]


@app.get("/kafka")
async def kafka():
    """Partition leaders and in-sync replicas, for the System page."""
    admin = AIOKafkaAdminClient(bootstrap_servers=messaging.BOOTSTRAP, request_timeout_ms=5000)
    await admin.start()
    try:
        info = await admin.describe_cluster()
        topics = await admin.describe_topics(messaging.TOPICS)
    finally:
        await admin.close()
    return {"brokers": sorted(b["node_id"] for b in info["brokers"]),
            "topics": [{"topic": t["topic"], "partitions": sorted(
                ({"id": p["partition"], "leader": p["leader"], "replicas": p["replicas"],
                  "isr": p["isr"]} for p in t["partitions"]), key=lambda p: p["id"])}
                for t in sorted(topics, key=lambda t: t["topic"])]}
