PRAGMA ydb.CostBasedOptimizationLevel = "4";
PRAGMA ydb.OptShuffleElimination = "true";
PRAGMA ydb.OptimizerHints = '
    JoinType(a b Shuffle)
    JoinType(a b c Shuffle)
    JoinOrder((a b) c)
';

SELECT a.k, b.payload, c.payload
FROM `/Root/a` AS a
JOIN `/Root/b` AS b ON a.k = b.k
JOIN `/Root/c` AS c ON a.k = c.k
