PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = "false";
PRAGMA ydb.DqHashOperatorsUseBlocks = "true";
SELECT COUNT(DISTINCT ps_suppkey), COUNT(*) FROM partsupp;
