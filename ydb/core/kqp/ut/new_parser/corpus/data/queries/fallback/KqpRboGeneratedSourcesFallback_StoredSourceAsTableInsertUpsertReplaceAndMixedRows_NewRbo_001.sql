DECLARE $rows AS List<Struct<k:Int32,a:Int32>>;
UPSERT INTO TargetRows (k, a)
SELECT k, a FROM AS_TABLE($rows) WHERE k IN (11, 12);
