PRAGMA YqlSelect = 'force';
PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = 'false';
SELECT 1 FROM `/Root/foo` LIMIT 1;
