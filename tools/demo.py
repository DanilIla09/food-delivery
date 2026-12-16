"""Small demonstrations: python -m tools.demo race|poison|schema|explain|duplicate"""
import asyncio
import json
import sys
import uuid
from datetime import datetime, timezone

import httpx

from common import codec, messaging, pg, sharding


async def race():
    """Five customers order the last portion at the same moment."""
    dish = "sushi-go.chef-special"
    async with httpx.AsyncClient(base_url="http://gateway/api", timeout=15) as http:
        await http.put(f"/kitchen/stock/{dish}", json={"available": 1})
        names = [f"racer-{uuid.uuid4().hex[:4]}" for _ in range(5)]
        for n in names:
            await http.post(f"/payment/accounts/{n}/topup", json={"amount": 10_000})
        print("stock: 1, customers: 5, everyone has 10000, price 7900")
        rs = await asyncio.gather(*(http.post("/order/orders", headers={"Idempotency-Key": uuid.uuid4().hex}, json={
            "customer_id": n, "restaurant_id": "sushi-go", "address": "Race street 1",
            "items": [{"dish_id": dish, "qty": 1}]}) for n in names))
        for n, r in zip(names, rs):
            while (o := (await http.get(f"/order/orders/{r.json()['id']}")).json())["status"] not in ("COOKING", "CANCELLED"):
                await asyncio.sleep(0.2)
            b = (await http.get(f"/payment/accounts/{n}")).json()["balance"]
            print(f"  {n}: {o['status']:9} balance {b:5}  {' > '.join(h['event_type'] for h in o['history'])}")
        print("stock left:", (await http.get("/kitchen/stock/sushi-go")).json()[dish])


async def poison():
    """A broken message goes to the dead letter topic, the partition keeps working."""
    producer = await messaging.start_producer()
    m = await producer.send_and_wait("orders", value=b"this is not avro")
    await producer.stop()
    print(f"sent garbage to orders/{m.partition}@{m.offset}")
    await asyncio.sleep(4)
    async with httpx.AsyncClient(base_url="http://gateway/api") as http:
        for d in (await http.get("/analytics/dead-letters")).json():
            if (d["partition"], d["offset"]) == (m.partition, m.offset):
                print(f"  in DLQ: consumer={d['consumer']}, error={d['error']}")


async def schema():
    """One event, two schema versions, two formats."""
    event = {"event_id": str(uuid.uuid4()), "occurred_at": datetime.now(timezone.utc),
             "order_id": str(sharding.new_order_id("alice")), "customer_id": "alice", "restaurant_id": "steppe",
             "address": "Abay 1", "total": 2400, "comment": "no onions",
             "items": [{"dish_id": "steppe.manty", "name": "Manty", "qty": 1, "price": 2400}]}
    raw = codec.encode("OrderCreated", event)
    print(f"JSON: {len(json.dumps(event, default=str))} bytes, Avro: {len(raw)} bytes")
    print("first bytes:", raw[:12].hex(" "), " <- 00 = magic, next 4 = schema id")
    old = codec.encode("OrderCreated", event, version=1)
    print("written with v1, read by current code: comment =", repr(codec.decode(old)[2]["comment"]), "(default)")
    print("written with v2, read by current code: comment =", repr(codec.decode(raw)[2]["comment"]))


async def explain():
    """The same query with and without its index, on 200 000 temporary rows."""
    pool = await pg.connect(pg.shard_dsns()[0], target="primary", max_size=1)
    async with pool.acquire() as c:
        await c.execute("""
            CREATE TEMP TABLE t AS SELECT n AS id, 'customer-' || n % 5000 AS customer_id,
                now() - n * interval '1 minute' AS created_at, 2400 AS total FROM generate_series(1, 200000) n;
            ANALYZE t""")
        sql = ("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) SELECT * FROM t"
               " WHERE customer_id = 'customer-42' ORDER BY created_at DESC LIMIT 20")
        for title, ddl in (("WITHOUT INDEX", "SELECT 1"),
                           ("WITH INDEX (customer_id, created_at DESC)",
                            "CREATE INDEX ON t (customer_id, created_at DESC)")):
            await c.execute(ddl)
            print(f"\n--- {title}")
            print("\n".join(r[0] for r in await c.fetch(sql)))
    await pool.close()


async def duplicate():
    """Publish a real, already processed event again and look at the balance."""
    for dsn in pg.shard_dsns():
        pool = await pg.connect(dsn, target="primary", max_size=1)
        row = await pool.fetchrow("SELECT o.payload, o.key, r.customer_id FROM outbox o JOIN orders r ON r.id::text = o.key"
                                  " WHERE o.event_type = 'OrderCreated' AND r.status = 'DELIVERED' LIMIT 1")
        await pool.close()
        if row:
            break
    else:
        return print("no delivered orders yet, place one first")
    core = await pg.connect(pg.core_dsn("payment"), max_size=1)
    balance = lambda: core.fetchval("SELECT balance FROM accounts WHERE customer_id = $1", row["customer_id"])
    print(f"{row['customer_id']}: balance before {await balance()}")
    producer = await messaging.start_producer()
    for _ in range(3):
        await producer.send_and_wait("orders", key=row["key"].encode(), value=row["payload"])
    await producer.stop()
    print("sent the same OrderCreated 3 more times")
    await asyncio.sleep(2)
    print(f"{row['customer_id']}: balance after  {await balance()}")


asyncio.run({"race": race, "poison": poison, "schema": schema, "explain": explain, "duplicate": duplicate}[sys.argv[1]]())
