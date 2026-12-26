"""Regenerate the UUID fixtures with PyArrow 21.0.0. The project's PyArrow 5 can only read UUID annotations."""

from pathlib import Path
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq


def uuids(values):
    return pa.array([UUID(value).bytes if value is not None else None for value in values], type=pa.uuid())


def write(filename, columns):
    pq.write_table(
        pa.table(columns),
        Path(__file__).with_name(filename),
        row_group_size=2,
        compression=None,
        use_dictionary=False,
        store_schema=False,
    )


if __name__ == "__main__":
    # Each entry occupies a whole row group. Groups 2 and 3 swap the first three UUID fields' byte order.
    ids = [
        None,
        "10000001-1234-4321-8000-000000000001",
        "33221100-5544-7746-8899-aabbccddeeff",
        "00112233-4455-4677-8899-aabbccddeeff",
        "80000004-1234-4321-8000-000000000004",
        "90000005-1234-4321-8000-000000000005",
        "f0000006-1234-4321-8000-000000000006",
    ]
    write(
        "uuid.parquet",
        {
            "event_id": uuids([value for value in ids for _ in range(2)]),
            "attempt": pa.array(range(1, 2 * len(ids) + 1), type=pa.int32()),
        },
    )
    write(
        "uuid_mixed.parquet",
        {
            "n": pa.array([1, 2], type=pa.int32()),
            "ts": pa.array([1_718_323_200_000, 1_718_409_600_000], type=pa.timestamp("ms")),
            "id1": uuids(["00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000003"]),
            "id2": uuids(["00000000-0000-4000-8000-000000000002", "00000000-0000-4000-8000-000000000004"]),
        },
    )
