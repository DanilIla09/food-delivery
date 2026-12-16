"""Payment: balances, charges and refunds (the compensating step of the saga)."""
import asyncpg
from fastapi import HTTPException
from pydantic import BaseModel, Field

from common import messaging, pg
from common.service import create_app

db: asyncpg.Pool


async def charge(conn, event):
    amount, customer = event.data["total"], event.data["customer_id"]
    # Check and change in ONE statement: the row lock makes concurrent charges queue
    # up, so there is no lost update even at READ COMMITTED.
    ok = await conn.fetchval(
        "UPDATE accounts SET balance = balance - $2"
        " WHERE customer_id = $1 AND balance >= $2 RETURNING true", customer, amount)
    await conn.execute(
        "INSERT INTO payments (order_id, customer_id, amount, status) VALUES ($1, $2, $3, $4)",
        event.order_id, customer, amount, "CHARGED" if ok else "FAILED")
    if not ok:
        await messaging.emit(conn, "PaymentFailed", event.order_id, customer,
                             reason="insufficient funds")
        return
    await conn.execute(
        "INSERT INTO ledger (customer_id, order_id, kind, amount) VALUES ($1, $2, 'CHARGE', $3)",
        customer, event.order_id, -amount)
    await messaging.emit(conn, "PaymentCompleted", event.order_id, customer, amount=amount)


async def refund(conn, event):
    row = await conn.fetchrow(
        "UPDATE payments SET status = 'REFUNDED', updated_at = now()"
        " WHERE order_id = $1 AND status = 'CHARGED' RETURNING customer_id, amount", event.order_id)
    if not row:
        return                              # nothing was charged, or already refunded
    customer, amount = row
    await conn.execute(
        "UPDATE accounts SET balance = balance + $2 WHERE customer_id = $1", customer, amount)
    await conn.execute(
        "INSERT INTO ledger (customer_id, order_id, kind, amount) VALUES ($1, $2, 'REFUND', $3)",
        customer, event.order_id, amount)
    await messaging.emit(conn, "PaymentRefunded", event.order_id, customer,
                         amount=amount, reason=event.data["reason"])


HANDLERS = {"OrderCreated": charge, "StockRejected": refund, "TicketCancelled": refund}


async def on_event(event):
    handler = HANDLERS.get(event.type)
    if not handler:
        return
    async with db.acquire() as conn, conn.transaction():
        if await messaging.first_time(conn, event):
            await handler(conn, event)


async def startup(app):
    global db
    db = await pg.connect(pg.core_dsn("payment"))
    producer = await messaging.start_producer()
    return {"relay": lambda: messaging.relay(db, producer),
            "consumer": lambda: messaging.consume("payment", ["orders", "kitchen"], on_event, producer)}


app = create_app("payment", startup)


class TopUp(BaseModel):
    amount: int = Field(gt=0, le=10_000_000)


@app.post("/accounts/{customer_id}/topup")
async def topup(customer_id: str, body: TopUp):
    async with db.acquire() as conn, conn.transaction():
        balance = await conn.fetchval(
            "INSERT INTO accounts (customer_id, balance) VALUES ($1, $2) ON CONFLICT (customer_id)"
            " DO UPDATE SET balance = accounts.balance + EXCLUDED.balance RETURNING balance",
            customer_id, body.amount)
        await conn.execute("INSERT INTO ledger (customer_id, kind, amount) VALUES ($1, 'TOPUP', $2)",
                           customer_id, body.amount)
    return {"customer_id": customer_id, "balance": balance}


@app.get("/accounts/{customer_id}")
async def account(customer_id: str):
    balance = await db.fetchval("SELECT balance FROM accounts WHERE customer_id = $1", customer_id)
    if balance is None:
        raise HTTPException(404, "no such account")
    ledger = await db.fetch(
        "SELECT kind, amount, order_id, at,"
        " sum(amount) OVER (ORDER BY id) AS balance_after"     # window function: running balance
        " FROM ledger WHERE customer_id = $1 ORDER BY id DESC LIMIT 20", customer_id)
    return {"customer_id": customer_id, "balance": balance, "ledger": [dict(r) for r in ledger]}
