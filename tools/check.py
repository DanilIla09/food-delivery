"""Cross-service consistency check. Each service commits on its own, so this is
the proof that the saga really converges: run it when no orders are in flight."""
import asyncio
import sys

from common import pg


async def wait_until_settled(seconds=180) -> int:
    """Wait for every order to reach a final status. Returns how many did not."""
    pools = [await pg.connect(d, target="primary", max_size=1) for d in pg.shard_dsns()]
    try:
        for _ in range(seconds):
            left = sum([await p.fetchval(
                "SELECT count(*) FROM orders WHERE status NOT IN ('DELIVERED', 'CANCELLED')") for p in pools])
            if not left:
                return 0
            await asyncio.sleep(1)
        return left
    finally:
        for p in pools:
            await p.close()


async def main() -> bool:
    left = await wait_until_settled()
    orders = {}
    for dsn in pg.shard_dsns():
        pool = await pg.connect(dsn, target="primary", max_size=1)
        for r in await pool.fetch("SELECT id, status, total FROM orders"):
            orders[r["id"]] = r
        await pool.close()
    payment = await pg.connect(pg.core_dsn("payment"), max_size=1)
    analytics = await pg.connect(pg.core_dsn("analytics"), max_size=1)
    payments = {r["order_id"]: r for r in await payment.fetch("SELECT order_id, status, amount FROM payments")}
    expected = {"DELIVERED": {"CHARGED"}, "CANCELLED": {"FAILED", "REFUNDED"}}
    final = [o for o in orders.values() if o["status"] in expected]

    async def analytics_differs() -> int:
        facts = {r["order_id"]: r for r in await analytics.fetch(
            "SELECT order_id, delivered_at, cancelled_at FROM order_facts")}
        return sum(o["id"] not in facts
                   or (o["status"] == "DELIVERED") != (facts[o["id"]]["delivered_at"] is not None)
                   or (o["status"] == "CANCELLED") != (facts[o["id"]]["cancelled_at"] is not None) for o in final)

    # The read model is eventually consistent: give it time to catch up, then judge.
    for _ in range(180):
        differs = await analytics_differs()
        if not differs:
            break
        await asyncio.sleep(1)
    checks = {
        "every order reached a final status": left,
        "delivered = charged once, cancelled = money returned": sum(
            payments[o["id"]]["status"] not in expected[o["status"]] if o["id"] in payments else 1 for o in final),
        "charged amount equals the order total": sum(
            payments[o["id"]]["amount"] != o["total"] for o in final if o["id"] in payments),
        "balance equals the sum of the ledger": await payment.fetchval(
            "SELECT count(*) FROM accounts a WHERE balance <> "
            "(SELECT coalesce(sum(amount), 0) FROM ledger l WHERE l.customer_id = a.customer_id)"),
        "analytics agrees with the order database": differs,
    }
    print(f"\n{len(orders)} orders checked")
    for name, violations in checks.items():
        print(f"  {'OK  ' if not violations else 'FAIL'} {name}" + (f": {violations} violations" if violations else ""))
    return not any(checks.values())


if __name__ == "__main__":
    sys.exit(0 if asyncio.run(main()) else 1)
