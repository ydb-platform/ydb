PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = "false";
PRAGMA ydb.DqHashOperatorsUseBlocks = "false";
SELECT COUNT(DISTINCT ps_suppkey), COUNT(*) FROM partsupp;
