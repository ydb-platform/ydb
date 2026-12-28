--!syntax_v1
DECLARE $data AS List<Struct<id: UInt64, value: Utf8>>;

UPSERT INTO test_table
SELECT id, value FROM AS_TABLE($data)
RETURNING *;
