def exercise_generated_column(client, table, column_type, add_column):
    table = f"`{table}`"
    definition = f"result Int32 NOT NULL GENERATED ALWAYS AS (key + 2 * COALESCE(payload, 0)) {column_type}"
    generated_column = "" if add_column else definition + ","
    client.query(f"""
        CREATE TABLE {table} (
            key Int32 NOT NULL,
            payload Int32,
            {generated_column}
            PRIMARY KEY (key)
        ) WITH (PARTITION_AT_KEYS = (32, 64));
    """, is_ddl=True)

    def insert_batch(start, stop):
        values = {key: key * 3 if key % 2 else None for key in range(start, stop)}
        rows = ", ".join(f"({key}, {value if value is not None else 'NULL'})" for key, value in values.items())
        client.query(f"INSERT INTO {table} (key, payload) VALUES {rows};", is_ddl=False)
        return values

    def check_rows(values):
        rows = client.query(f"SELECT key, payload, result FROM {table} ORDER BY key;", is_ddl=False)[0].rows
        assert [(row.key, row.payload, row.result) for row in rows] == [
            (key, payload, key + 2 * (payload or 0)) for key, payload in sorted(values.items())
        ]

    values = insert_batch(0, 96)
    if add_column:
        client.query(f"ALTER TABLE {table} ADD COLUMN {definition};", is_ddl=True)
    check_rows(values)

    values.update(insert_batch(96, 128))
    client.query(f"UPDATE {table} SET payload = payload + 100 WHERE key >= 32 AND key < 64;", is_ddl=False)
    for key in range(32, 64):
        if values[key] is not None:
            values[key] += 100
    client.query(f"UPSERT INTO {table} (key, payload) VALUES (0, 100), (1, NULL);", is_ddl=False)
    values.update({0: 100, 1: None})
    check_rows(values)

    rows = client.query(f"SELECT key FROM {table} WHERE result = 200 ORDER BY key;", is_ddl=False)[0].rows
    assert [row.key for row in rows] == [0]
