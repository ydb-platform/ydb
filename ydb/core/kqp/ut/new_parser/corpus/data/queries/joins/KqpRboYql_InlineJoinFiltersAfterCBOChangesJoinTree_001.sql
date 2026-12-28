PRAGMA YqlSelect = 'force';
PRAGMA ydb.CostBasedOptimizationLevel = '4';
PRAGMA ydb.OptimizerHints = 'JoinOrder(l (m r))';

SELECT count(*)
FROM `/Root/t1` AS l
INNER JOIN `/Root/t2` AS m
    ON l.a = m.a AND l.b < m.c
INNER JOIN `/Root/t1` AS r
    ON m.a = r.a;
