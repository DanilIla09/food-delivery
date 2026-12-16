"""Kitchen: reserves portions, cooks, and decides whether a cancel is still possible."""
import asyncio
import os

import asyncpg
from fastapi import HTTPException
from pydantic import BaseModel, Field

from common import messaging, pg
from common.service import create_app

COOK_SECONDS = float(os.getenv("COOK_SECONDS", "6"))
db: asyncpg.Pool


async def reserve(conn, ticket) -> str | None:
    """Take portions from stock. Returns the reason if it is impossible."""
    need = {i["dish_id"]: i["qty"] for i in ticket["items"]}
    # Pessimistic locking. Rows are always locked in the same order (by dish id),
    # so two orders with the same dishes cannot deadlock.
    rows = await conn.fetch(
        "SELECT dish_id, name, available FROM stock WHERE dish_id = ANY($1::text[])"
        " ORDER BY dish_id FOR UPDATE", list(need))
    have = {r["dish_id"]: r for r in rows}
    for dish, qty in need.items():
        if dish not in have or have[dish]["available"] < qty:
            return f"sold out: {have[dish]['name'] if dish in have else dish}"
    await change_stock(conn, ticket["items"], -1)
    return None


async def change_stock(conn, items, sign: int):
    await conn.executemany(
        "UPDATE stock SET available = available + $2 WHERE dish_id = $1",
        [(i["dish_id"], sign * i["qty"]) for i in sorted(items, key=lambda i: i["dish_id"])])


async def set_status(conn, ticket, status: str):
    await conn.execute(
        "UPDATE tickets SET status = $2, updated_at = now(),"
        " ready_at = CASE WHEN $2 = 'COOKING' THEN now() + make_interval(secs => $3) END"
        " WHERE order_id = $1", ticket["order_id"], status, COOK_SECONDS)


async def advance(conn, event):
    """Move the ticket forward using everything known about the order so far."""
    ticket = await conn.fetchrow("SELECT * FROM tickets WHERE order_id = $1 FOR UPDATE", event.order_id)
    order_id, customer, status = ticket["order_id"], ticket["customer_id"], ticket["status"]

    if status == "WAITING" and ticket["paid"] and ticket["items"]:
        if ticket["cancel_requested"]:
            await set_status(conn, ticket, "CANCELLED")
            await messaging.emit(conn, "TicketCancelled", order_id, customer, reason="cancelled by customer")
        elif reason := await reserve(conn, ticket):
            await set_status(conn, ticket, "REJECTED")
            await messaging.emit(conn, "StockRejected", order_id, customer, reason=reason)
        else:
            await set_status(conn, ticket, "COOKING")
            await messaging.emit(conn, "StockReserved", order_id, customer)
    elif event.type == "OrderCancelRequested" and status == "COOKING":
        await change_stock(conn, ticket["items"], +1)
        await set_status(conn, ticket, "CANCELLED")
        await messaging.emit(conn, "TicketCancelled", order_id, customer, reason="cancelled by customer")
    elif event.type == "OrderCancelRequested" and status == "READY":
        await messaging.emit(conn, "CancelRejected", order_id, customer, reason="already cooked")


async def on_event(event):
    d = event.data
    if event.type not in ("OrderCreated", "OrderCancelRequested", "PaymentCompleted", "PaymentFailed"):
        return
    async with db.acquire() as conn, conn.transaction():
        if not await messaging.first_time(conn, event):
            return
        # Whichever event comes first creates the ticket.
        await conn.execute("INSERT INTO tickets (order_id, customer_id) VALUES ($1, $2)"
                           " ON CONFLICT DO NOTHING", event.order_id, d["customer_id"])
        if event.type == "OrderCreated":
            await conn.execute(
                "UPDATE tickets SET restaurant_id = $2, address = $3, items = $4 WHERE order_id = $1",
                event.order_id, d["restaurant_id"], d["address"], d["items"])
        elif event.type == "PaymentCompleted":
            await conn.execute("UPDATE tickets SET paid = true WHERE order_id = $1", event.order_id)
        elif event.type == "PaymentFailed":
            await conn.execute("UPDATE tickets SET status = 'CANCELLED' WHERE order_id = $1", event.order_id)
        else:
            await conn.execute("UPDATE tickets SET cancel_requested = true WHERE order_id = $1", event.order_id)
        await advance(conn, event)


async def cooking_loop():
    """Finish dishes whose time has come. The timer is in the database, not in
    memory, so a restart loses nothing; SKIP LOCKED lets several workers share it."""
    while True:
        async with db.acquire() as conn, conn.transaction():
            rows = await conn.fetch(
                "SELECT * FROM tickets WHERE status = 'COOKING' AND ready_at <= now()"
                " ORDER BY ready_at LIMIT 100 FOR UPDATE SKIP LOCKED")
            for t in rows:
                await set_status(conn, t, "READY")
                await messaging.emit(conn, "OrderReady", t["order_id"], t["customer_id"],
                                     restaurant_id=t["restaurant_id"], address=t["address"])
        if not rows:
            await asyncio.sleep(0.3)


async def startup(app):
    global db
    db = await pg.connect(pg.core_dsn("kitchen"))
    producer = await messaging.start_producer()
    return {"relay": lambda: messaging.relay(db, producer),
            "consumer": lambda: messaging.consume("kitchen", ["orders", "payments"], on_event, producer),
            "cooking": cooking_loop}


app = create_app("kitchen", startup)


@app.get("/stock/{restaurant_id}")
async def stock(restaurant_id: str):
    rows = await db.fetch("SELECT dish_id, available FROM stock WHERE restaurant_id = $1", restaurant_id)
    return {r["dish_id"]: r["available"] for r in rows}


class StockUpdate(BaseModel):
    available: int = Field(ge=0, le=1_000_000)


@app.put("/stock/{dish_id}")
async def set_stock(dish_id: str, body: StockUpdate):
    """Restaurant staff: portions available today."""
    ok = await db.fetchval("UPDATE stock SET available = $2 WHERE dish_id = $1 RETURNING true",
                           dish_id, body.available)
    if not ok:
        raise HTTPException(404, "no such dish")
    return {"dish_id": dish_id, "available": body.available}
