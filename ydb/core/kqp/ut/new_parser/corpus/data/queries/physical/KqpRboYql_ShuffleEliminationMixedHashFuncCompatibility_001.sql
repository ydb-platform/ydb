PRAGMA ydb.CostBasedOptimizationLevel = "4";
PRAGMA ydb.OptShuffleElimination = "true";
PRAGMA ydb.OptimizerHints = '
    JoinType(a b Shuffle)
    JoinType(a b c Shuffle)
    JoinType(a b c i Shuffle)
    JoinType(a b c i d Shuffle)
    JoinType(e f Shuffle)
    JoinType(e f g Shuffle)
    JoinType(e f g h Shuffle)
    JoinType(a b c i d e f g h Shuffle)
    JoinOrder(((((a b) c) i) d) (((e f) g) h))
';

SELECT a.id, b.payload, c.payload, i.payload, d.payload, e.id, f.payload, g.payload, h.payload
FROM `/Root/a` AS a
JOIN `/Root/b` AS b ON a.id = b.k
JOIN `/Root/c` AS c ON a.id = c.k
JOIN `/Root/i` AS i ON a.id = i.k
JOIN `/Root/d` AS d ON a.k = d.k
JOIN `/Root/e` AS e ON a.k = e.k
JOIN `/Root/f` AS f ON e.id = f.k
JOIN `/Root/g` AS g ON e.k = g.k
JOIN `/Root/h` AS h ON e.k = h.k
