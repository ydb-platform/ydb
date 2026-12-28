PRAGMA YqlSelect = 'force';
PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = 'true';
SELECT 1 FROM `/Root/foo` LIMIT 1;
