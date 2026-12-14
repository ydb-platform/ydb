PRAGMA ydb.CostBasedOptimizationLevel = "4";
PRAGMA ydb.OptShuffleElimination = "true";
PRAGMA ydb.OptimizerHints = '
    JoinType(a b Shuffle)
    JoinType(a b c Shuffle)
    JoinType(a b c d Shuffle)
    JoinOrder(((a b) c) d)
';

SELECT a.k, b.payload, c.payload, d.payload
FROM `/Root/a` AS a
JOIN `/Root/b` AS b ON a.k = b.k
JOIN `/Root/c` AS c ON a.k = c.k
JOIN `/Root/d` AS d ON a.k = d.k
