DECLARE $rows AS List<Struct<k:Int32,a:Int32>>;
REPLACE INTO TargetRows (k, a)
    SELECT k, a FROM AS_TABLE($rows) WHERE k < 0;
