--!syntax_v1
DECLARE $data AS List<Struct<id: UInt64>>;

DELETE FROM test_table_nullable ON
SELECT * FROM AS_TABLE($data)
RETURNING *;
