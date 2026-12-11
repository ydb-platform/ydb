PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000) Rows(t2 # 100) Bytes(t2 # 1000) Rows(t3 # 100) Bytes(t3 # 1000) Rows(t4 # 100) Bytes(t4 # 1000) Rows(t5 # 100) Bytes(t5 # 1000)';
SELECT t1.a AS a, COUNT(*) AS cnt, SUM(t3.d) AS total
FROM `/Root/t1` AS t1
    INNER JOIN `/Root/t3` AS t3 ON t1.c = t3.a
GROUP BY t1.a
ORDER BY a;
