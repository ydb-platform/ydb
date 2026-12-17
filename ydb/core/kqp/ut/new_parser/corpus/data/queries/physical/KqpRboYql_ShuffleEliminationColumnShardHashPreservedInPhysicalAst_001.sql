PRAGMA ydb.CostBasedOptimizationLevel = "4";
PRAGMA ydb.OptShuffleElimination = "true";
PRAGMA ydb.OptimizerHints = '
    JoinType(a b Shuffle)
    JoinOrder(a b)
';

SELECT a.id, b.payload
FROM `/Root/a` AS a
JOIN `/Root/b` AS b ON a.id = b.k
