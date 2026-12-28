PRAGMA ydb.OptimizerHints = 'Rows(t6 # 100) Bytes(t6 # 1000)';
SELECT t6.a AS a
FROM `/Root/t6` AS t6
WHERE t6.a NOT IN (SELECT a FROM `/Root/t6` WHERE b = 2)
ORDER BY a;
