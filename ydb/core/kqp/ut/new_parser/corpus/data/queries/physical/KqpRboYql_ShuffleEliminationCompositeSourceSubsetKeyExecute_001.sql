PRAGMA ydb.CostBasedOptimizationLevel = "4";
PRAGMA ydb.OptShuffleElimination = "true";
PRAGMA ydb.OptimizerHints = '
    JoinType(b a Shuffle)
    JoinOrder(b a)
';

SELECT b.id, b.k, b.payload
FROM `/Root/b` AS b
JOIN `/Root/a` AS a ON b.id = a.id
ORDER BY b.id, b.k
