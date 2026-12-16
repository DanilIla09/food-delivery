"""Routing of orders to shards.

customer_id -> bucket (fixed, 64 of them) -> shard (routing table below)

With `hash % number_of_shards`, going from 2 to 3 shards would move about 2/3 of
all rows. With fixed buckets and an explicit table we decide what moves: giving
buckets 22-31 and 54-63 to a new shard moves only those 20 of 64 (about 1/3),
and a row never changes its bucket.

The bucket is also written into the last byte of the order id, so an order can
be found by id alone, without asking every shard.
"""
import uuid
import zlib

BUCKETS = 64
ROUTING = [(range(0, 32), 0), (range(32, 64), 1)]       # buckets -> shard number
_SHARD_OF = {b: shard for buckets, shard in ROUTING for b in buckets}
assert sorted(_SHARD_OF) == list(range(BUCKETS)), "every bucket needs exactly one shard"


def bucket_of_customer(customer_id: str) -> int:
    return zlib.crc32(customer_id.encode()) % BUCKETS   # stable, unlike Python's hash()


def new_order_id(customer_id: str) -> uuid.UUID:
    raw = bytearray(uuid.uuid4().bytes)
    raw[15] = bucket_of_customer(customer_id)
    return uuid.UUID(bytes=bytes(raw))


def bucket_of_order(order_id: uuid.UUID) -> int:
    return order_id.bytes[15] % BUCKETS


def shard_of_bucket(bucket: int) -> int:
    return _SHARD_OF[bucket]
