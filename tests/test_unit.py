"""Pure logic: no containers needed."""
import itertools
import json
import uuid
from collections import Counter
from datetime import datetime, timezone

import pytest

from common import codec, sharding
from services.order import next_status


def event(**fields):
    return {"event_id": str(uuid.uuid4()), "occurred_at": datetime.now(timezone.utc),
            "order_id": str(uuid.uuid4()), "customer_id": "alice", **fields}


ORDER = dict(restaurant_id="steppe", address="Abay 1", total=2400,
             items=[{"dish_id": "steppe.manty", "name": "Manty", "qty": 1, "price": 2400}])


def test_new_reader_understands_old_event():
    event_type, schema_id, data = codec.decode(codec.encode("OrderCreated", event(**ORDER), version=1))
    assert (event_type, schema_id) == ("OrderCreated", 1)
    assert data["comment"] == ""                    # filled in from the default in v2


def test_old_reader_understands_new_event():
    import io
    import fastavro
    raw = codec.encode("OrderCreated", event(**ORDER, comment="no onions"), version=2)
    data = fastavro.schemaless_reader(io.BytesIO(raw[5:]), codec._BY_ID[2][2], codec._BY_ID[1][2])
    assert "comment" not in data and data["total"] == 2400


def test_avro_is_smaller_than_json():
    e = event(**ORDER, comment="")
    assert len(codec.encode("OrderCreated", e)) < len(json.dumps(e, default=str)) * 0.65


@pytest.mark.parametrize("raw", [b"", b"hello", b"\x00\x00\x00\x03\xe7abc"])
def test_garbage_is_rejected(raw):
    with pytest.raises(ValueError):
        codec.decode(raw)


def test_order_id_leads_to_the_shard_of_its_customer():
    for i in range(500):
        customer = f"customer-{i}"
        assert sharding.bucket_of_order(sharding.new_order_id(customer)) == sharding.bucket_of_customer(customer)


def test_load_is_spread_evenly():
    shards = Counter(sharding.shard_of_bucket(sharding.bucket_of_customer(f"customer-{i}"))
                     for i in range(10_000))
    assert min(shards.values()) > 4_500


@pytest.mark.parametrize("events, final", [
    (["PaymentCompleted", "StockReserved", "OrderReady", "CourierAssigned", "OrderDelivered"], "DELIVERED"),
    (["PaymentCompleted", "StockRejected", "PaymentRefunded"], "CANCELLED"),
])
def test_status_does_not_depend_on_arrival_order(events, final):
    for order in itertools.permutations(events):
        status = "CREATED"
        for e in order:
            status = next_status(status, e)
        assert status == final
