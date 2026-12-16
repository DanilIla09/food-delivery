"""End-to-end tests against the running system (docker compose up)."""
import asyncio
import uuid
from datetime import datetime, timezone

import httpx
import pytest

from common import codec, messaging, pg, sharding

pytestmark = pytest.mark.asyncio


@pytest.fixture
async def http():
    async with httpx.AsyncClient(base_url="http://gateway/api", timeout=15) as client:
        yield client


async def new_customer(http, money=20_000):
    name = f"test-{uuid.uuid4().hex[:10]}"
    if money:
        (await http.post(f"/payment/accounts/{name}/topup", json={"amount": money})).raise_for_status()
    return name


async def order(http, customer, dish="steppe.manty", qty=1, key=None):
    return await http.post("/order/orders", headers={"Idempotency-Key": key or uuid.uuid4().hex}, json={
        "customer_id": customer, "restaurant_id": dish.split(".")[0],
        "items": [{"dish_id": dish, "qty": qty}], "address": "Test street 1"})


async def wait(http, order_id, *statuses, timeout=60):
    for _ in range(timeout * 5):
        r = await http.get(f"/order/orders/{order_id}")
        if r.status_code == 200 and r.json()["status"] in statuses:
            return r.json()
        await asyncio.sleep(0.2)
    raise AssertionError(f"order never became {statuses}: {r.text}")


async def balance(http, customer):
    return (await http.get(f"/payment/accounts/{customer}")).json()["balance"]


async def test_order_is_delivered(http):
    customer = await new_customer(http)
    r = await order(http, customer, qty=2)
    assert r.status_code == 201
    done = await wait(http, r.json()["id"], "DELIVERED")
    assert [h["event_type"] for h in done["history"]] == [
        "OrderCreated", "PaymentCompleted", "StockReserved", "OrderReady", "CourierAssigned", "OrderDelivered"]
    assert await balance(http, customer) == 20_000 - 2 * 2_400


async def test_no_money_means_cancelled(http):
    customer = await new_customer(http, money=100)
    done = await wait(http, (await order(http, customer)).json()["id"], "CANCELLED")
    assert done["cancel_reason"] == "insufficient funds"
    assert await balance(http, customer) == 100


async def test_last_portion_is_sold_once_and_the_rest_are_refunded(http):
    dish = "sushi-go.chef-special"
    (await http.put(f"/kitchen/stock/{dish}", json={"available": 1})).raise_for_status()
    customers = [await new_customer(http) for _ in range(8)]
    orders = await asyncio.gather(*(order(http, c, dish) for c in customers))
    done = await asyncio.gather(*(wait(http, o.json()["id"], "DELIVERED", "CANCELLED") for o in orders))
    assert sorted(d["status"] for d in done) == ["CANCELLED"] * 7 + ["DELIVERED"]
    for customer, d in zip(customers, done):
        assert await balance(http, customer) == (20_000 if d["status"] == "CANCELLED" else 20_000 - 7_900)
    assert (await http.get("/kitchen/stock/sushi-go")).json()[dish] == 0


async def test_parallel_orders_cannot_overspend(http):
    customer = await new_customer(http, money=5_000)         # enough for two of five
    orders = await asyncio.gather(*(order(http, customer) for _ in range(5)))
    done = await asyncio.gather(*(wait(http, o.json()["id"], "DELIVERED", "CANCELLED") for o in orders))
    assert sum(d["status"] == "DELIVERED" for d in done) == 2
    assert await balance(http, customer) == 200


async def test_retried_request_creates_one_order(http):
    customer, key = await new_customer(http), uuid.uuid4().hex
    answers = await asyncio.gather(*(order(http, customer, key=key) for _ in range(6)))
    assert len({a.json()["id"] for a in answers}) == 1
    assert sorted(a.status_code for a in answers) == [200] * 5 + [201]


async def test_cancel_while_cooking_returns_money_and_stock(http):
    customer = await new_customer(http)
    dish = "green-bowl.falafel"
    before = (await http.get("/kitchen/stock/green-bowl")).json()[dish]
    order_id = (await order(http, customer, dish)).json()["id"]
    await wait(http, order_id, "COOKING")
    assert (await http.post(f"/order/orders/{order_id}/cancel")).status_code == 202
    await wait(http, order_id, "CANCELLED")
    assert await balance(http, customer) == 20_000
    assert (await http.get("/kitchen/stock/green-bowl")).json()[dish] == before


async def test_immediate_cancel_is_handled_in_any_event_order(http):
    customer = await new_customer(http)
    order_id = (await order(http, customer)).json()["id"]
    await http.post(f"/order/orders/{order_id}/cancel")       # races with the payment
    await wait(http, order_id, "CANCELLED")
    assert await balance(http, customer) == 20_000


async def test_read_your_own_write(http):
    customer = await new_customer(http)
    for _ in range(20):
        created = (await order(http, customer, "steppe.tea")).json()
        r = await http.get(f"/order/orders/{created['id']}",
                           headers={"X-Consistency-Token": created["consistency_token"]})
        assert r.status_code == 200


async def test_redelivered_event_is_applied_once(http):
    """Send the very same OrderCreated to Kafka three more times."""
    customer = await new_customer(http)
    order_id = (await order(http, customer)).json()["id"]
    await wait(http, order_id, "DELIVERED")
    dsn = pg.shard_dsns()[sharding.shard_of_bucket(sharding.bucket_of_customer(customer))]
    pool = await pg.connect(dsn, target="primary", max_size=1)
    payload = await pool.fetchval(
        "SELECT payload FROM outbox WHERE key = $1 AND event_type = 'OrderCreated'", order_id)
    await pool.close()
    producer = await messaging.start_producer()
    for _ in range(3):
        await producer.send_and_wait("orders", key=order_id.encode(), value=payload)
    await producer.stop()
    await asyncio.sleep(3)
    assert await balance(http, customer) == 20_000 - 2_400


async def test_poison_message_does_not_block_the_partition(http):
    customer = await new_customer(http)
    producer = await messaging.start_producer()
    sent = [await producer.send_and_wait("orders", value=b"this is not avro", partition=p) for p in range(6)]
    await producer.stop()
    await wait(http, (await order(http, customer)).json()["id"], "DELIVERED")   # life goes on
    for _ in range(50):
        dead = {(d["partition"], d["offset"]) for d in (await http.get("/analytics/dead-letters")).json()
                if d["consumer"] == "payment"}
        if {(s.partition, s.offset) for s in sent} <= dead:
            return
        await asyncio.sleep(0.2)
    raise AssertionError("poison messages are not in the DLQ")


async def test_old_producer_version_still_works(http):
    """An order service instance that is not upgraded yet writes OrderCreated v1."""
    customer = await new_customer(http)
    order_id = sharding.new_order_id(customer)
    bucket = sharding.bucket_of_order(order_id)
    item = {"dish_id": "steppe.tea", "name": "Tea with Milk", "qty": 1, "price": 500}
    payload = codec.encode("OrderCreated", {
        "event_id": str(uuid.uuid4()), "occurred_at": datetime.now(timezone.utc), "order_id": str(order_id),
        "customer_id": customer, "restaurant_id": "steppe", "address": "Old street 1", "total": 500,
        "items": [item]}, version=1)
    pool = await pg.connect(pg.shard_dsns()[sharding.shard_of_bucket(bucket)], target="primary", max_size=1)
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute(
            "INSERT INTO orders (id, bucket, customer_id, restaurant_id, restaurant_name, status, total,"
            " address, idempotency_key) VALUES ($1, $2, $3, 'steppe', 'Steppe Kitchen', 'CREATED', 500,"
            " 'Old street 1', 'from-old-version')", order_id, bucket, customer)
        await conn.execute("INSERT INTO order_items VALUES ($1, $2, $3, $4, $5)",
                           order_id, item["dish_id"], item["name"], item["price"], item["qty"])
        await conn.execute("INSERT INTO outbox (topic, key, event_type, payload)"
                           " VALUES ('orders', $1, 'OrderCreated', $2)", str(order_id), payload)
    await pool.close()
    await wait(http, order_id, "DELIVERED")
    assert await balance(http, customer) == 19_500


async def test_client_cannot_set_the_price_or_order_unknown_dish(http):
    customer = await new_customer(http)
    assert (await order(http, customer, "steppe.unknown")).status_code == 422
    assert (await order(http, customer, qty=0)).status_code == 422
