PRAGMA ydb.CostBasedOptimizationLevel = "4";
PRAGMA ydb.OptShuffleElimination = "true";
PRAGMA ydb.OptimizerHints = '
    JoinType(a b Shuffle)
    JoinType(a b c Shuffle)
    JoinType(a b c d Shuffle)
    JoinOrder(((a b) c) d)
';

SELECT a.id, b.payload, c.payload, d.payload
FROM `/Root/a` AS a
JOIN `/Root/b` AS b ON a.id = b.k
JOIN `/Root/c` AS c ON a.id = c.k
JOIN `/Root/d` AS d ON a.id = d.k
