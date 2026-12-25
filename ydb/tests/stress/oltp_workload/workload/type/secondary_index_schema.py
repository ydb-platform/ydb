"""Reproducible row-table schemas for idx_test stress."""

import random
from collections import Counter
from copy import deepcopy
from dataclasses import dataclass, field

DEFAULT_ONLINE_PROBABILITY = 0.20

_TYPES = ("Uint32", "Uint64", "Int32", "Int64", "Uint8", "Bool", "Int8", "String", "Utf8")
_INDEX_COUNTS = (1, 2, 3, 8, 16)
_SERIAL_PROBABILITY = 0.30
_MIXED_PROBABILITY = 0.50


def _key_width(rng):
    return rng.choices((1, 2, 3, 4), weights=(50, 30, 15, 5))[0]


def _default_literal(rng, column_type):
    if column_type == "Bool":
        return rng.choice(("True", "False"))
    if column_type == "String":
        return '"default"'
    if column_type == "Utf8":
        return 'Utf8("default")'
    low, high = {"Uint8": (0, 255), "Int8": (-128, 127)}.get(
        column_type, (0 if column_type.startswith("U") else -1000, 1000)
    )
    return f"Cast({rng.randint(low, high)} AS {column_type})"


@dataclass
class IndexInfo:
    columns: list[int]
    cover: list[int]
    unique: bool = False

    def sql(self, number, names):
        kind = "UNIQUE " if self.unique else ""
        key = ", ".join(names[i] for i in self.columns)
        cover = ", ".join(names[i] for i in self.cover)
        suffix = f" COVER ({cover})" if cover else ""
        return f"INDEX idx{number} GLOBAL {kind}SYNC ON ({key}){suffix}"


@dataclass
class TableInfo:
    primary_key_size: int
    column_types: list[str]
    indexes: list[IndexInfo]
    not_null: set[int]
    defaults: dict[int, str]
    partitioned: bool
    online: bool
    column_names: tuple[str, ...] = ()
    expression_defaults: dict[int, str] = field(default_factory=dict)
    generated_stored: dict[int, str] = field(default_factory=dict)

    def create_sql(self, path):
        names = self.column_names or tuple(f"c{i}" for i in range(len(self.column_types)))
        definitions = []
        for i, column_type in enumerate(self.column_types):
            column = f"{names[i]} {column_type}"
            if i in self.not_null:
                column += " NOT NULL"
            if i in self.defaults:
                column += f" DEFAULT {self.defaults[i]}"
            elif i in self.expression_defaults:
                column += f" DEFAULT ({self.expression_defaults[i]})"
            elif i in self.generated_stored:
                column += f" GENERATED ALWAYS AS ({self.generated_stored[i]}) STORED"
            definitions.append(column)
        definitions.append(f"PRIMARY KEY ({', '.join(names[:self.primary_key_size])})")
        definitions.extend(index.sql(i, names) for i, index in enumerate(self.indexes))
        # Split inside idx_test's 0..99 key pool, including for composite keys.
        partitions = " WITH (PARTITION_AT_KEYS = ((25), (50), (75)))" if self.partitioned else ""
        body = ",\n    ".join(definitions)
        return f"CREATE TABLE IF NOT EXISTS `{path}` (\n    {body}\n){partitions};"

    def coverage(self):
        keys = Counter(i for index in self.indexes for i in index.columns if i >= self.primary_key_size)
        covers = {i for index in self.indexes for i in index.cover}
        stats = Counter({
            "tables": 1,
            f"columns_{len(self.column_types)}": 1,
            f"pk_{self.primary_key_size}": 1,
            f"indexes_{len(self.indexes)}": 1,
            "unique_tables": int(any(index.unique for index in self.indexes)),
            "cover_indexes": sum(bool(index.cover) for index in self.indexes),
            "shared_key_tables": int(any(count > 1 for count in keys.values())),
            "key_and_cover_tables": int(bool(keys.keys() & covers)),
            "default_tables": int(bool(self.defaults or self.expression_defaults)),
            "not_null_tables": int(bool(self.not_null) or "Serial" in self.column_types),
            "partitioned_tables": int(self.partitioned),
            "online_tables": int(self.online),
        })
        if self.expression_defaults:
            stats["expression_default_tables"] += 1
        if self.generated_stored:
            stats["generated_stored_tables"] += 1
        if "Serial" in self.column_types:
            serial = self.column_types.index("Serial")
            stats["serial_tables"] += 1
            stats["serial_pk"] += serial < self.primary_key_size
            stats["serial_key"] += serial in keys
            stats["serial_cover"] += serial in covers
        return stats


def _fixed(pk_size, columns, indexes, *, not_null=(), defaults=None, partitioned=False):
    # Keep the PK first, just like random tables, so both use the same DDL and coverage code.
    return TableInfo(pk_size, list(columns.values()), indexes, set(not_null), defaults or {},
                     partitioned, online=False, column_names=tuple(columns))


def _wide_table():
    columns = {"a": "Uint64", "b": "Utf8", "c": "Int32", "d": "Uint32", "shared_key": "Int32"}
    columns.update({f"c{i}": "Int32" for i in range(5, 32)})
    indexes = []
    for i in range(8):
        # Each pair shares its key but covers different data. c29..c31 stay unindexed.
        key = [4, 5 + i, i % 4]
        indexes.append(IndexInfo(key, [13 + i, 21 + i]))
        indexes.append(IndexInfo(key, [13 + i, 5 + (i + 1) % 8]))
    return _fixed(4, columns, indexes, not_null=(0, 4), defaults={4: "42", 13: "13"}, partitioned=True)


FIXED_SCHEMAS = {
    "cross_cover": _fixed(
        1, {"id": "Uint64", "a": "Int32", "b": "Utf8"},
        [IndexInfo([1], [2]), IndexInfo([2], [1])],
    ),
    "pk_overlap": _fixed(
        3, {"a": "Uint32", "b": "Int32", "c": "String", "d": "Utf8", "e": "Uint64"},
        [IndexInfo([1, 3], [4]), IndexInfo([2, 0, 3], [4])],
        not_null=(0,), partitioned=True,
    ),
    "nullable_unique": _fixed(
        1, {"id": "Uint64", "a": "Int32", "b": "Utf8", "c": "String"},
        [IndexInfo([1, 2], [3], unique=True)], not_null=(0,),
    ),
    "multiple_unique": _fixed(
        1, {"id": "Uint64", "a": "Int32", "b": "Utf8"},
        [IndexInfo([1], [2], unique=True), IndexInfo([2], [1], unique=True), IndexInfo([1, 2], [], unique=True)],
    ),
    "tenant_unique": _fixed(
        2, {"tenant": "Uint32", "id": "Uint64", "email": "Utf8", "name": "Utf8"},
        [IndexInfo([0, 2], [3], unique=True)], not_null=(0,), partitioned=True,
    ),
    "indexed_defaults": _fixed(
        1, {"id": "Uint64", "a": "Int32", "b": "Utf8", "c": "Bool"},
        [IndexInfo([1], [2, 3]), IndexInfo([2], [1])],
        not_null=(1,), defaults={1: "42", 2: 'Utf8("default")', 3: "True"},
    ),
    "serial_pk": _fixed(
        1, {"id": "Serial", "a": "Int32", "b": "Utf8", "c": "Int32"},
        [IndexInfo([1], [2]), IndexInfo([2, 1], [3])],
        not_null=(3,), defaults={3: "42"},
    ),
    "serial_key_cover": _fixed(
        1, {"id": "Uint64", "s": "Serial", "a": "Utf8", "b": "Int32"},
        [IndexInfo([1], [2]), IndexInfo([2], [1, 3])],
        not_null=(3,), defaults={3: "42"},
    ),
    "serial_unique": _fixed(
        1, {"id": "Uint64", "a": "Utf8", "s": "Serial", "b": "Int32"},
        [IndexInfo([1, 2], [3], unique=True), IndexInfo([3], [2])],
        not_null=(3,), defaults={3: "42"},
    ),
    "wide": _wide_table(),
}


def schema_schedule(seed):
    # Only the launcher consumes this stream. Thread timing and batch boundaries
    # must not change the mix or the random choices inside a table.
    rng = random.Random(f"{seed}/schema_schedule")
    while True:
        block = list(FIXED_SCHEMAS) + [None] * (4 * len(FIXED_SCHEMAS))
        rng.shuffle(block)
        yield from block


def _index(rng, pk_size, available, unique, *, key=None, cover=None, reuse=False):
    # Reserve the required columns before sampling the rest of the key. For
    # UNIQUE transfer, c0 must remain free to distinguish three different owners.
    candidates = [i for i in available if i != cover and not (reuse and i == 0)]
    width = min(_key_width(rng), len(candidates))
    columns = [] if key is None else [key]
    columns.extend(rng.sample([i for i in candidates if i != key], width - len(columns)))
    rng.shuffle(columns)
    # SchemeShard rejects only the exact PK order. Keep valid permutations.
    if columns == list(range(pk_size)):
        if pk_size == 1:
            columns[0] = rng.choice([i for i in candidates if i >= pk_size])
        else:
            columns[0], columns[1] = columns[1], columns[0]

    data = [] if cover is None else [cover]
    remaining = [i for i in available if i >= pk_size and i not in columns and i != cover]
    if data or (remaining and rng.random() < 0.60):
        size = rng.randint(1, min(4, len(remaining) + len(data)))
        data.extend(rng.sample(remaining, size - len(data)))
    return IndexInfo(columns, data, unique)


def _add_column_expressions(table):
    default = len(table.column_types)
    generated = default + 1
    names = table.column_names or tuple(f"c{i}" for i in range(default))
    table.column_names = (*names, "expression_default", "stored_value")
    table.column_types.extend(("Uint64", "Uint64"))
    table.not_null.update((default, generated))
    table.expression_defaults[default] = "COALESCE(RandomNumber(1) % 100ul, 0ul) + 100ul"
    table.generated_stored[generated] = "expression_default * 2ul + 1ul"
    table.indexes.extend((IndexInfo([default], [generated]), IndexInfo([generated], [default])))


def generate_table(
    seed, fixed_schema=None, *, online_probability=DEFAULT_ONLINE_PROBABILITY, disable_unique=False,
    enable_column_expressions=False,
):
    rng = random.Random(seed)
    table = deepcopy(FIXED_SCHEMAS[fixed_schema]) if fixed_schema is not None else _random_table(rng)
    table.online = rng.random() < online_probability
    if enable_column_expressions and (
        fixed_schema == "indexed_defaults"
        or (fixed_schema is None and len(table.indexes) + 2 <= max(_INDEX_COUNTS) and rng.random() < 0.5)
    ):
        _add_column_expressions(table)
    if disable_unique:
        # Preserve the same keys, COVER columns and online draw for a given seed.
        for index in table.indexes:
            index.unique = False
    return table


def _random_table(rng):
    size = rng.choices((4, 8, 16, 32), weights=(15, 50, 25, 10))[0]
    count = rng.choice(_INDEX_COUNTS)
    types = rng.choices(_TYPES, k=size)
    serial_role = None
    if rng.random() < _SERIAL_PROBABILITY:
        # Only four of the five equally likely index counts allow both roles.
        if count > 1 and rng.random() < 0.15 / 0.80:
            serial_role = "both"
        else:
            serial_role = rng.choices(("pk", "key", "cover"), weights=(25, 35, 25))[0]

    # Keep a non-Serial payload even on four-column tables.
    pk_size = min(_key_width(rng), size - (2 if serial_role in ("key", "cover", "both") else 1))
    non_pk = list(range(pk_size, size))
    serial = None
    if serial_role:
        serial = rng.choice(range(pk_size) if serial_role == "pk" else non_pk)
        types[serial] = "Serial"

    partitioned = rng.random() < 0.25
    if partitioned and types[0] != "Serial":
        types[0] = rng.choice(("Uint32", "Uint64", "Int32", "Int64"))

    unique = rng.random() < 0.30
    reuse = unique and rng.random() < 0.70
    with_defaults = rng.random() < 0.50
    payload = [i for i in non_pk if i != serial]
    # Use one mutable column to deliberately link two indexes. A Serial in
    # both roles must occur in different indexes, never in its own COVER.
    focus = serial if serial_role in ("key", "both") else rng.choice(payload)
    link = None
    if serial_role == "both":
        link = "cover"
    elif count > 1 and serial_role != "key":
        link = rng.choice((None, "key", "cover"))
    if reuse:
        # The C++ generator needs three distinct values in each varying part.
        for i in (0, focus):
            if types[i] == "Bool":
                types[i] = "Int32"

    indexes = []
    for i in range(count):
        key = cover = None
        if i == 0:
            if reuse or link or with_defaults or serial_role in ("key", "both"):
                key = focus
            if serial_role == "cover":
                cover = serial
        elif i == 1 and link == "key":
            key = focus
        elif i == 1 and link == "cover":
            cover = focus
        # Keep the sampled Serial role exclusive in unrelated indexes.
        available = [j for j in range(size) if j != serial or j < pk_size or j in (key, cover)]
        indexes.append(_index(
            rng, pk_size, available, unique and (i == 0 or rng.random() < 0.05),
            key=key, cover=cover, reuse=reuse and i == 0,
        ))

    defaults = {}
    if with_defaults:
        # A Serial key may be the only indexed payload. Give that index a
        # DEFAULT in its COVER so partial writes exercise both together.
        indexed = {j for index in indexes for j in index.columns + index.cover}
        candidates = [j for j in payload if j in indexed]
        if not candidates:
            candidates = [rng.choice(payload)]
            indexes[0].cover.extend(candidates)
        first = rng.choice(candidates)
        rest = [j for j in payload if j != first]
        for j in [first] + rng.sample(rest, rng.randint(0, len(rest))):
            defaults[j] = _default_literal(rng, types[j])

    # Serial is implicitly NOT NULL. Keep varying the other columns on these
    # tables, and allocate only the remaining share to tables without Serial.
    explicit_probability = _MIXED_PROBABILITY
    if serial is None:
        explicit_probability = (_MIXED_PROBABILITY - _SERIAL_PROBABILITY) / (1 - _SERIAL_PROBABILITY)
    not_null = set()
    if rng.random() < explicit_probability:
        ordinary = [i for i in range(size) if i != serial]
        not_null.update(rng.sample(ordinary, rng.randint(1, len(ordinary) - 1)))
    return TableInfo(pk_size, types, indexes, not_null, defaults, partitioned, online=False)
