"""Raw store: every consumed message as received, in Parquet files partitioned by event time."""

import json
import time
import uuid
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from prometheus_client import Counter, Gauge

SCHEMA = pa.schema(
    [
        ("key", pa.binary()),
        ("raw_payload", pa.binary()),  # bytes exactly as consumed, nothing cleaned
        ("kafka_partition", pa.int32()),
        ("kafka_offset", pa.int64()),
        ("kafka_timestamp_ms", pa.int64()),
    ]
)

_root: Path | None = None
_last_flush_time: float | None = None
FILE_AGE = Gauge(
    "labsense_raw_newest_file_age_seconds", "Seconds since the newest raw Parquet file was written"
)
RAW_WRITTEN = Counter("labsense_raw_written_total", "Messages written to raw Parquet files")
RAW_DEDUPED = Counter(
    "labsense_raw_deduplicated_total", "Consumed messages skipped by raw store deduplication"
)


def _newest_file_age() -> float:
    if _last_flush_time is None:
        return float("nan")
    return max(0.0, time.time() - _last_flush_time)


FILE_AGE.set_function(_newest_file_age)


def event_time(payload: bytes, kafka_ms: int) -> datetime:
    """Event time from the body; when the body has none, the time Kafka stored the message."""
    try:
        return datetime.fromisoformat(json.loads(payload)["timestamp"])
    except (ValueError, KeyError, TypeError):
        return datetime.fromtimestamp(kafka_ms / 1000, UTC).replace(tzinfo=None)


def reading_key(payload: bytes) -> tuple[int, str] | None:
    """Sensor and time of a body, the same pair the quality gate treats as one reading."""
    try:
        body = json.loads(payload)
        return int(body["moteid"]), str(body["timestamp"])
    except (ValueError, KeyError, TypeError):
        return None


class RawWriter:
    def __init__(self, root: Path):
        global _root, _last_flush_time
        self.root = Path(root)
        _root = self.root
        _last_flush_time = None
        self.last_flush_time: float | None = None
        self.buffer: list = []
        self.first_added = 0.0
        self.written_count = 0
        self.deduped_count = 0
        # shortcut: the seen set lives in memory, so a restart forgets it; reload it from the store
        # when replays across restarts matter
        self.seen: set[tuple[int, str]] = set()

    def add(self, msg) -> bool:
        """Buffer the message unless that sensor and time was stored already; True if kept."""
        key = reading_key(msg.value() or b"")
        if key is not None:
            if key in self.seen:
                self.deduped_count += 1
                RAW_DEDUPED.inc()
                return False
            self.seen.add(key)
        if not self.buffer:
            self.first_added = time.monotonic()
        self.buffer.append(msg)
        return True

    def stats(self) -> dict[str, int]:
        """Exact message accounting for this writer session."""
        return {
            "written": self.written_count,
            "deduped": self.deduped_count,
            "buffered": len(self.buffer),
        }

    def due(self, max_seconds: float) -> bool:
        """True when the oldest buffered message has waited `max_seconds`."""
        return bool(self.buffer) and time.monotonic() - self.first_added >= max_seconds

    def flush(self) -> list[Path]:
        """Write the buffered messages, one file per date/hour partition. Returns the new files."""
        global _last_flush_time
        groups: dict[Path, list] = defaultdict(list)
        for msg in self.buffer:
            kafka_ms = msg.timestamp()[1]
            t = event_time(msg.value() or b"", kafka_ms)
            groups[Path(f"date={t:%Y-%m-%d}") / f"hour={t:%H}"].append((msg, kafka_ms))
        written = []
        for part, items in groups.items():
            folder = self.root / part
            folder.mkdir(parents=True, exist_ok=True)
            table = pa.table(
                {
                    "key": [m.key() for m, _ in items],
                    "raw_payload": [m.value() or b"" for m, _ in items],
                    "kafka_partition": [m.partition() for m, _ in items],
                    "kafka_offset": [m.offset() for m, _ in items],
                    "kafka_timestamp_ms": [ms for _, ms in items],
                },
                schema=SCHEMA,
            )
            path = folder / f"part-{uuid.uuid4().hex[:12]}.parquet"
            pq.write_table(table, path)
            written.append(path)
            self.written_count += len(items)
            RAW_WRITTEN.inc(len(items))
        self.buffer = []
        if written:
            now = time.time()
            self.last_flush_time = now
            _last_flush_time = now
        return written
