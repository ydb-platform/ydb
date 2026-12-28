--!syntax_v1
DECLARE $in AS List<Struct<Key: Uint32, Value1: String, Value2:Int32>>;
UPDATE `/Root/TwoShard` ON (Key, Value1, Value2) SELECT Key, Value1, Value2 FROM AS_TABLE($in)
