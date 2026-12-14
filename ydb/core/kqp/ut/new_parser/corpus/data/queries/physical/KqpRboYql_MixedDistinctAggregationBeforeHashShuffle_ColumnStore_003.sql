PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = "true";
PRAGMA ydb.DqHashOperatorsUseBlocks = "false";
SELECT COUNT(DISTINCT ps_suppkey), COUNT(*) FROM partsupp;
