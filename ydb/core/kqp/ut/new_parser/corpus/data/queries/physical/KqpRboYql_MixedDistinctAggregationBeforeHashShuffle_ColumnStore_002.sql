PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = "true";
PRAGMA ydb.DqHashOperatorsUseBlocks = "true";
SELECT COUNT(DISTINCT ps_suppkey), COUNT(*) FROM partsupp;
