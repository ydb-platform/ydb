--!syntax_v1
DECLARE $data AS List<Struct<id: UInt64, value: Utf8?>>;

UPSERT INTO test_table_nullable
SELECT * FROM AS_TABLE($data)
RETURNING *;
