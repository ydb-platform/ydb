--!syntax_v1
DECLARE $in AS List<Struct<Key: Uint32, Value1: String, Value2:Int32>>;
INSERT INTO `/Root/TwoShard` SELECT * FROM AS_TABLE($in)
