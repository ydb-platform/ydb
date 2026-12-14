-- Parameter types supplied by the original SDK test.
DECLARE $p0_rows AS List<Struct<'c5':Int8>>;
DECLARE $p1_rows AS List<Struct<'c5':Int8>>;

DELETE FROM `/Root/DataShard` ON
SELECT * FROM AS_TABLE($p0_rows)
RETURNING c6, c1, c2, c5, c4, c3;

DELETE FROM `/Root/DataShard` ON
SELECT * FROM AS_TABLE($p1_rows)
RETURNING c5;
