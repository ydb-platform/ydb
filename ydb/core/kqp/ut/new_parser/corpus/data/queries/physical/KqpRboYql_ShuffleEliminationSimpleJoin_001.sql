PRAGMA ydb.CostBasedOptimizationLevel = "4";
PRAGMA ydb.OptShuffleElimination = "true";
PRAGMA ydb.OptimizerHints = 'JoinOrder((l o) c)';

SELECT c.c_custkey, o.o_orderkey, l.l_linenumber
FROM `/Root/customer` c
JOIN `/Root/orders` o ON c.c_custkey = o.o_custkey
JOIN `/Root/lineitem` l ON o.o_orderkey = l.l_orderkey
