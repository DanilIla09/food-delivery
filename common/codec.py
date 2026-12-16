"""Binary event format: Avro with a schema id in front.

    byte 0      magic byte (0)
    bytes 1-4   schema id, big-endian  -> schemas/registry.json
    bytes 5...  Avro body (no field names, so it is much smaller than JSON)

The reader takes the WRITER's schema by id and resolves it against its own
newest schema (the READER's schema). That is what lets old and new versions of
the services run side by side during a rolling upgrade.
"""
import io
import json
import struct
from pathlib import Path

import fastavro

_DIR = Path(__file__).parent.parent / "schemas"
_BY_ID: dict[int, tuple[str, int, dict]] = {}     # id -> (type, version, schema)
_LATEST: dict[str, tuple[int, int]] = {}          # type -> (version, id)

for _id, _e in json.loads((_DIR / "registry.json").read_text()).items():
    _schema = fastavro.parse_schema(json.loads((_DIR / _e["file"]).read_text()))
    _BY_ID[int(_id)] = (_e["type"], _e["version"], _schema)
    if _e["version"] > _LATEST.get(_e["type"], (0, 0))[0]:
        _LATEST[_e["type"]] = (_e["version"], int(_id))


def schema_id(event_type: str, version: int | None = None) -> int:
    if version is None:
        return _LATEST[event_type][1]
    return next(i for i, (t, v, _) in _BY_ID.items() if (t, v) == (event_type, version))


def encode(event_type: str, data: dict, version: int | None = None) -> bytes:
    sid = schema_id(event_type, version)
    out = io.BytesIO()
    out.write(struct.pack(">bI", 0, sid))
    fastavro.schemaless_writer(out, _BY_ID[sid][2], data)
    return out.getvalue()


def decode(raw: bytes) -> tuple[str, int, dict]:
    """Returns (event type, writer's schema id, data in the newest schema)."""
    if len(raw) < 5 or raw[0] != 0:
        raise ValueError("not an event: bad magic byte")
    sid = struct.unpack(">I", raw[1:5])[0]
    if sid not in _BY_ID:
        raise ValueError(f"unknown schema id {sid}")
    event_type, _, writer = _BY_ID[sid]
    reader = _BY_ID[_LATEST[event_type][1]][2]
    return event_type, sid, fastavro.schemaless_reader(io.BytesIO(raw[5:]), writer, reader)
