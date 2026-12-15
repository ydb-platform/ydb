PRAGMA ydb.CostBasedOptimizationLevel = "4";
PRAGMA ydb.OptShuffleElimination = "true";
PRAGMA ydb.OptimizerHints = '
    JoinType(c o Shuffle)
    JoinOrder(c o)
';

SELECT c.c_custkey, o.o_orderkey
FROM `/Root/customer` AS c
JOIN `/Root/orders` AS o
    ON c.c_nationkey = o.o_custkey
