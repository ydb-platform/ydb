PRAGMA ydb.CostBasedOptimizationLevel='0';
SELECT t1.a AS a, t3.b AS t3b
FROM `/Root/t1` AS t1
    INNER JOIN (SELECT a, b FROM `/Root/t3` WHERE a = 1) AS t3 ON t1.d = t3.b
ORDER BY a, t3b;
