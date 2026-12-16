"""Order service: accepts orders and tracks their status. Two PostgreSQL shards."""
import asyncio
import os
import uuid
from datetime import datetime

import asyncpg
import httpx
from fastapi import Header, HTTPException, Response
from pydantic import BaseModel, Field

from common import messaging, pg, sharding
from common.service import create_app

CATALOG = os.getenv("CATALOG_URL", "http://catalog:8000")

# Status an event leads to, and how far along each status is. Events of one order
# come from several topics and may overtake each other, so the status only ever
# moves to a higher rank: any arrival order converges to the same result.
STATUS_AFTER = {
    "PaymentCompleted": "PAID", "StockReserved": "COOKING", "OrderReady": "READY",
    "CourierAssigned": "DELIVERING", "OrderDelivered": "DELIVERED",
    "PaymentFailed": "CANCELLED", "StockRejected": "CANCELLING",
    "TicketCancelled": "CANCELLING", "PaymentRefunded": "CANCELLED",
}
RANK = {s: i for i, s in enumerate(
    ["CREATED", "PAID", "COOKING", "READY", "DELIVERING", "DELIVERED", "CANCELLING", "CANCELLED"])}

writers: list[asyncpg.Pool] = []    # primaries
readers: list[asyncpg.Pool] = []    # replicas, or the primary if a replica is down


def next_status(current: str, event_type: str) -> str:
    new = STATUS_AFTER.get(event_type, current)
    return new if RANK[new] > RANK[current] else current


async def on_event(event: messaging.Event):
    pool = writers[sharding.shard_of_bucket(sharding.bucket_of_order(event.order_id))]
    async with pool.acquire() as conn, conn.transaction():
        if not await messaging.first_time(conn, event):
            return
        current = await conn.fetchval(
            "SELECT status FROM orders WHERE id = $1 FOR UPDATE", event.order_id)
        if current is None:
            raise LookupError(f"unknown order {event.order_id}")
        status = next_status(current, event.type)
        reason = event.data.get("reason")
        await conn.execute(
            "UPDATE orders SET status = $2, cancel_reason = coalesce(cancel_reason, $3),"
            " updated_at = now() WHERE id = $1",
            event.order_id, status, reason if RANK[status] >= RANK["CANCELLING"] else None)
        await conn.execute(
            "INSERT INTO order_history (event_id, order_id, event_type, status, at)"
            " VALUES ($1, $2, $3, $4, $5)",
            event.id, event.order_id, event.type, status, event.data["occurred_at"])


async def startup(app):
    app.state.http = httpx.AsyncClient(base_url=CATALOG, timeout=2)
    producer = await messaging.start_producer()
    for dsn in pg.shard_dsns():
        writers.append(await pg.connect(dsn, target="primary"))
        readers.append(await pg.connect(dsn, target="prefer-standby"))
    loops = {f"relay-{i}": lambda p=p: messaging.relay(p, producer) for i, p in enumerate(writers)}
    loops["consumer"] = lambda: messaging.consume(
        "order", ["payments", "kitchen", "delivery"], on_event, producer)
    return loops


app = create_app("order", startup)


# ---------------------------------------------------------------- writes

class Item(BaseModel):
    dish_id: str
    qty: int = Field(ge=1, le=20)


class NewOrder(BaseModel):
    customer_id: str = Field(min_length=1, max_length=64)
    restaurant_id: str
    items: list[Item] = Field(min_length=1, max_length=30)
    address: str = Field(min_length=3, max_length=200)
    comment: str = Field("", max_length=300)


async def fetch_restaurant(restaurant_id: str) -> dict:
    """Synchronous call: an order cannot be priced without the catalog."""
    for attempt in range(3):
        try:
            r = await app.state.http.get(f"/restaurants/{restaurant_id}")
            if r.status_code == 404:
                raise HTTPException(404, "restaurant not found")
            r.raise_for_status()
            return r.json()
        except httpx.HTTPError:
            await asyncio.sleep(0.1 * 2 ** attempt)
    raise HTTPException(503, "catalog unavailable, try again")


@app.post("/orders", status_code=201)
async def create_order(body: NewOrder, response: Response,
                       idempotency_key: str = Header(min_length=8, max_length=100)):
    restaurant = await fetch_restaurant(body.restaurant_id)
    menu = {d["dish_id"]: d for d in restaurant["menu"]}
    qty: dict[str, int] = {}
    for item in body.items:
        if item.dish_id not in menu:
            raise HTTPException(422, f"no such dish: {item.dish_id}")
        qty[item.dish_id] = qty.get(item.dish_id, 0) + item.qty
    items = [{"dish_id": d, "name": menu[d]["name"], "price": menu[d]["price"], "qty": q}
             for d, q in qty.items()]               # prices come from us, not from the client
    total = sum(i["price"] * i["qty"] for i in items)

    order_id = sharding.new_order_id(body.customer_id)
    bucket = sharding.bucket_of_order(order_id)
    shard = sharding.shard_of_bucket(bucket)
    async with writers[shard].acquire() as conn:
        async with conn.transaction():              # order + items + event: all or nothing
            created = await conn.fetchval(
                "INSERT INTO orders (id, bucket, customer_id, restaurant_id, restaurant_name,"
                " status, total, address, comment, idempotency_key)"
                " VALUES ($1, $2, $3, $4, $5, 'CREATED', $6, $7, $8, $9)"
                " ON CONFLICT (customer_id, idempotency_key) DO NOTHING RETURNING id",
                order_id, bucket, body.customer_id, body.restaurant_id, restaurant["name"],
                total, body.address, body.comment, idempotency_key)
            if created:
                await conn.executemany(
                    "INSERT INTO order_items (order_id, dish_id, name, price, qty)"
                    " VALUES ($1, $2, $3, $4, $5)",
                    [(order_id, i["dish_id"], i["name"], i["price"], i["qty"]) for i in items])
                event_id = await messaging.emit(
                    conn, "OrderCreated", order_id, body.customer_id,
                    restaurant_id=body.restaurant_id, address=body.address,
                    total=total, items=items, comment=body.comment)
                await conn.execute(
                    "INSERT INTO order_history VALUES ($1, $2, 'OrderCreated', 'CREATED', now())",
                    event_id, order_id)
            else:                                   # a retry: return the first result
                response.status_code = 200
                order_id = await conn.fetchval(
                    "SELECT id FROM orders WHERE customer_id = $1 AND idempotency_key = $2",
                    body.customer_id, idempotency_key)
        token = await conn.fetchval("SELECT pg_current_wal_lsn()::text")
    return {"id": order_id, "shard": shard, "consistency_token": token}


@app.post("/orders/{order_id}/cancel", status_code=202)
async def cancel_order(order_id: uuid.UUID):
    """Only a request: whether it is still possible is decided by the kitchen."""
    pool = writers[sharding.shard_of_bucket(sharding.bucket_of_order(order_id))]
    async with pool.acquire() as conn, conn.transaction():
        row = await conn.fetchrow(
            "SELECT customer_id, status, cancel_requested FROM orders WHERE id = $1 FOR UPDATE",
            order_id)
        if not row:
            raise HTTPException(404, "order not found")
        if row["cancel_requested"]:
            return {"status": "already requested"}
        if RANK[row["status"]] > RANK["COOKING"]:
            raise HTTPException(409, f"too late: order is {row['status']}")
        event_id = await messaging.emit(conn, "OrderCancelRequested", order_id, row["customer_id"])
        await conn.execute(
            "UPDATE orders SET cancel_requested = true, updated_at = now() WHERE id = $1", order_id)
        await conn.execute(
            "INSERT INTO order_history VALUES ($1, $2, 'OrderCancelRequested', $3, now())",
            event_id, order_id, row["status"])
    return {"status": "requested"}


# ---------------------------------------------------------------- reads

ORDER_JSON = """
    SELECT o.*, (SELECT jsonb_agg(jsonb_build_object(
                    'dish_id', i.dish_id, 'name', i.name, 'price', i.price, 'qty', i.qty))
                 FROM order_items i WHERE i.order_id = o.id) AS items
    FROM orders o """


async def read(shard: int, token: str | None, response: Response, sql: str, *args):
    """Read from the replica, but never from one that is behind the caller's write.

    The token is the WAL position returned by POST /orders. If the replica has not
    replayed it yet, read the primary: read-your-writes on top of async replication.
    """
    async with readers[shard].acquire() as conn:
        is_replica, fresh = await conn.fetchrow(
            "SELECT pg_is_in_recovery(), NOT pg_is_in_recovery() OR $1::text IS NULL"
            " OR pg_last_wal_replay_lsn() >= $1::text::pg_lsn", token)
        if fresh:
            response.headers["X-Read-From"] = "replica" if is_replica else "primary"
            return await conn.fetch(sql, *args)
    response.headers["X-Read-From"] = "primary"
    async with writers[shard].acquire() as conn:
        return await conn.fetch(sql, *args)


@app.get("/orders/{order_id}")
async def get_order(order_id: uuid.UUID, response: Response,
                    x_consistency_token: str | None = Header(None, pattern=r"^[0-9A-F]+/[0-9A-F]+$")):
    shard = sharding.shard_of_bucket(sharding.bucket_of_order(order_id))
    rows = await read(shard, x_consistency_token, response, ORDER_JSON + "WHERE o.id = $1", order_id)
    if not rows:
        raise HTTPException(404, "order not found")
    history = await read(shard, x_consistency_token, response,
                         "SELECT event_type, status, at FROM order_history"
                         " WHERE order_id = $1 ORDER BY at", order_id)
    return {**rows[0], "shard": shard, "history": [dict(h) for h in history]}


@app.get("/customers/{customer_id}/orders")
async def customer_orders(customer_id: str, response: Response, before: datetime | None = None,
                          limit: int = 20,
                          x_consistency_token: str | None = Header(None, pattern=r"^[0-9A-F]+/[0-9A-F]+$")):
    """One shard, one index range. Keyset pagination instead of OFFSET."""
    shard = sharding.shard_of_bucket(sharding.bucket_of_customer(customer_id))
    rows = await read(shard, x_consistency_token, response, ORDER_JSON +
                      "WHERE o.customer_id = $1 AND ($2::timestamptz IS NULL OR o.created_at < $2)"
                      " ORDER BY o.created_at DESC, o.id DESC LIMIT $3",
                      customer_id, before, min(limit, 100))
    return [{**r, "shard": shard} for r in rows]


@app.get("/restaurants/{restaurant_id}/orders")
async def restaurant_orders(restaurant_id: str, response: Response, limit: int = 20):
    """Not the sharding key, so scatter-gather: ask every shard and merge."""
    limit = min(limit, 100)
    parts = await asyncio.gather(*(
        read(s, None, response, ORDER_JSON +
             "WHERE o.restaurant_id = $1 ORDER BY o.created_at DESC LIMIT $2", restaurant_id, limit)
        for s in range(len(readers))))
    merged = [{**r, "shard": s} for s, rows in enumerate(parts) for r in rows]
    return sorted(merged, key=lambda r: r["created_at"], reverse=True)[:limit]


@app.get("/cluster")
async def cluster():
    """State of every database node, for the System page."""
    async def node(host):
        try:
            conn = await asyncpg.connect(f"postgresql://orders:orders@{host}/orders", timeout=2)
        except (OSError, asyncio.TimeoutError, asyncpg.PostgresError):
            return {"host": host, "role": "down"}
        try:
            row = await conn.fetchrow("""
                SELECT CASE WHEN pg_is_in_recovery() THEN 'replica' ELSE 'primary' END AS role,
                       CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn()
                            ELSE pg_current_wal_lsn() END::text AS lsn,
                       (SELECT count(*) FROM orders) AS orders,
                       (SELECT client_addr IS NOT NULL FROM pg_stat_replication LIMIT 1) AS streaming,
                       (SELECT replay_lag::text FROM pg_stat_replication LIMIT 1) AS replay_lag""")
            return {"host": host, **row}
        finally:
            await conn.close()

    shards = [s.split(",") for s in os.environ["ORDER_SHARDS"].split(";")]
    nodes = await asyncio.gather(*(asyncio.gather(*map(node, s)) for s in shards))
    return [{"shard": i, "nodes": nodes[i],
             "buckets": [b for b in range(sharding.BUCKETS) if sharding.shard_of_bucket(b) == i]}
            for i in range(len(shards))]
