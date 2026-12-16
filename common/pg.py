"""PostgreSQL helpers."""
import asyncio
import json
import logging
import os

import asyncpg

log = logging.getLogger("pg")
logging.getLogger("asyncpg").setLevel(logging.CRITICAL)   # we log connection errors ourselves

# Errors that mean "the database is unavailable right now", not "the data is bad".
TRANSIENT = (
    OSError, asyncio.TimeoutError,
    asyncpg.PostgresConnectionError, asyncpg.InterfaceError, asyncpg.InternalClientError,
    asyncpg.CannotConnectNowError, asyncpg.AdminShutdownError, asyncpg.CrashShutdownError,
    asyncpg.ReadOnlySQLTransactionError, asyncpg.TooManyConnectionsError,
    asyncpg.DeadlockDetectedError, asyncpg.SerializationError,
)


async def _init(conn):
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def connect(dsn: str, *, target: str = "any", max_size: int = 10) -> asyncpg.Pool:
    """Open a pool, waiting for the database to come up.

    target="primary" with several hosts in the DSN makes the driver find the
    current primary itself, so after a failover new connections just go there.
    """
    while True:
        try:
            return await asyncpg.create_pool(
                dsn, target_session_attrs=target, init=_init, min_size=1, max_size=max_size,
                timeout=3, command_timeout=10, max_queries=2000, max_inactive_connection_lifetime=30)
        except TRANSIENT as e:
            log.warning("waiting for %s: %s", dsn.split("@")[-1], e)
            await asyncio.sleep(1)


def core_dsn(service: str) -> str:
    return f"postgresql://{service}:{service}@{os.getenv('PG_CORE', 'pg-core')}:5432/{service}"


def shard_dsns() -> list[str]:
    """ORDER_SHARDS="s0-a,s0-b;s1-a,s1-b" -> one multi-host DSN per shard."""
    return [f"postgresql://orders:orders@{nodes}/orders"
            for nodes in os.environ["ORDER_SHARDS"].split(";")]
