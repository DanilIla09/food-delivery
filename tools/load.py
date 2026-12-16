"""Load generator: python -m tools.load [orders] [parallel clients] [seconds to spread them over]

A failed request is retried with the same Idempotency-Key, as a real client would,
so it is safe to kill brokers and databases while this is running.
"""
import asyncio
import random
import sys
import time
import uuid

import httpx

from tools import check

TOTAL = int(sys.argv[1]) if len(sys.argv) > 1 else 1000
CLIENTS = int(sys.argv[2]) if len(sys.argv) > 2 else 20
SECONDS = float(sys.argv[3]) if len(sys.argv) > 3 else 0        # 0 = as fast as possible
DISHES = ["steppe.manty", "steppe.tea", "burger-lab.classic", "pizza-nova.margherita", "green-bowl.falafel"]


async def main() -> bool:
    latencies, retries, lost = [], 0, 0
    begin = time.perf_counter()
    queue = iter(range(TOTAL))
    run = uuid.uuid4().hex[:6]

    async def client(http, n):
        nonlocal retries, lost
        customer = f"load-{run}-{n}"
        await http.post(f"/payment/accounts/{customer}/topup", json={"amount": 10_000_000})
        for number in queue:
            await asyncio.sleep(max(0, begin + SECONDS * number / TOTAL - time.perf_counter()))
            dish, key = random.choice(DISHES), uuid.uuid4().hex
            for attempt in range(60):
                start = time.perf_counter()
                try:
                    r = await http.post("/order/orders", headers={"Idempotency-Key": key}, json={
                        "customer_id": customer, "restaurant_id": dish.split(".")[0],
                        "items": [{"dish_id": dish, "qty": 1}], "address": "Load street 1"})
                    if r.status_code in (200, 201):
                        latencies.append((time.perf_counter() - start) * 1000)
                        break
                except httpx.HTTPError:
                    pass
                retries += 1
                await asyncio.sleep(1)
            else:
                lost += 1

    limits = httpx.Limits(max_connections=CLIENTS)
    async with httpx.AsyncClient(base_url="http://gateway/api", timeout=15, limits=limits) as http:
        start = time.perf_counter()
        await asyncio.gather(*(client(http, n) for n in range(CLIENTS)))
        took = time.perf_counter() - start
    latencies.sort()
    pct = lambda p: latencies[min(int(len(latencies) * p), len(latencies) - 1)]
    print(f"{len(latencies)} orders accepted in {took:.1f} s = {len(latencies) / took:.0f} orders/s, {CLIENTS} clients")
    print(f"latency ms: p50 {pct(.5):.0f}, p95 {pct(.95):.0f}, p99 {pct(.99):.0f}")
    print(f"retried requests: {retries}, not accepted at all: {lost}")
    print("waiting for all orders to be delivered...")
    ok = await check.main()
    print(f"everything settled {time.perf_counter() - start:.0f} s after the start")
    return ok and not lost


sys.exit(0 if asyncio.run(main()) else 1)
