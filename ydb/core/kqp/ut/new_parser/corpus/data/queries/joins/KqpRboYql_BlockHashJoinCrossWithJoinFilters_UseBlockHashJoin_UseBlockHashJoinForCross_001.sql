PRAGMA ydb.CostBasedOptimizationLevel='0';
    PRAGMA ydb.HashJoinMode='grace';

PRAGMA AnsiImplicitCrossJoin;
SELECT t1.a, t2.a FROM `/Root/t1` AS t1, `/Root/t2` AS t2
WHERE t1.b > 0 AND t2.b > 10 AND t2.b > t1.b + 9
ORDER BY t1.a, t2.a;
