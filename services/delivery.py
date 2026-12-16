"""Delivery: gives ready orders to free couriers."""
import asyncio
import os

import asyncpg

from common import messaging, pg
from common.service import create_app

DELIVERY_SECONDS = float(os.getenv("DELIVERY_SECONDS", "8"))
db: asyncpg.Pool


async def on_event(event):
    if event.type != "OrderReady":
        return
    async with db.acquire() as conn, conn.transaction():
        if await messaging.first_time(conn, event):
            await conn.execute(
                "INSERT INTO deliveries (order_id, customer_id, address) VALUES ($1, $2, $3)",
                event.order_id, event.data["customer_id"], event.data["address"])


async def assign_one() -> bool:
    async with db.acquire() as conn, conn.transaction():
        # The table works as a queue. SKIP LOCKED: parallel workers take different
        # orders and different couriers instead of waiting for each other.
        order = await conn.fetchrow(
            "SELECT order_id, customer_id FROM deliveries WHERE status = 'WAITING'"
            " ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED")
        if not order:
            return False
        courier = await conn.fetchrow(
            "SELECT id, name FROM couriers WHERE NOT busy ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED")
        if not courier:
            return False                        # everyone is busy, the order keeps waiting
        await conn.execute("UPDATE couriers SET busy = true WHERE id = $1", courier["id"])
        await conn.execute(
            "UPDATE deliveries SET status = 'ASSIGNED', courier_id = $2,"
            " arrives_at = now() + make_interval(secs => $3) WHERE order_id = $1",
            order["order_id"], courier["id"], DELIVERY_SECONDS)
        await messaging.emit(conn, "CourierAssigned", order["order_id"], order["customer_id"],
                             courier_id=courier["id"], courier_name=courier["name"])
        return True


async def complete_arrived() -> int:
    async with db.acquire() as conn, conn.transaction():
        rows = await conn.fetch(
            "SELECT order_id, customer_id, courier_id FROM deliveries"
            " WHERE status = 'ASSIGNED' AND arrives_at <= now() LIMIT 100 FOR UPDATE SKIP LOCKED")
        for r in rows:
            await conn.execute("UPDATE deliveries SET status = 'DELIVERED' WHERE order_id = $1", r["order_id"])
            await conn.execute("UPDATE couriers SET busy = false WHERE id = $1", r["courier_id"])
            await messaging.emit(conn, "OrderDelivered", r["order_id"], r["customer_id"],
                                 courier_id=r["courier_id"])
        return len(rows)


async def dispatch_loop():
    while True:
        done = await complete_arrived()
        if not await assign_one() and not done:
            await asyncio.sleep(0.3)


async def startup(app):
    global db
    db = await pg.connect(pg.core_dsn("delivery"))
    producer = await messaging.start_producer()
    return {"relay": lambda: messaging.relay(db, producer),
            "consumer": lambda: messaging.consume("delivery", ["kitchen"], on_event, producer),
            "dispatch": dispatch_loop}


app = create_app("delivery", startup)


@app.get("/couriers")
async def couriers():
    return dict(await db.fetchrow(
        "SELECT count(*) FILTER (WHERE NOT busy) AS free, count(*) FILTER (WHERE busy) AS busy,"
        " (SELECT count(*) FROM deliveries WHERE status = 'WAITING') AS orders_waiting FROM couriers"))
