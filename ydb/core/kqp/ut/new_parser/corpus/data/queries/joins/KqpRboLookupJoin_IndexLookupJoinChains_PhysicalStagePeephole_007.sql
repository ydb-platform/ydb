PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000) Rows(t2 # 100) Bytes(t2 # 1000) Rows(t3 # 100) Bytes(t3 # 1000) Rows(t4 # 100) Bytes(t4 # 1000) Rows(t5 # 100) Bytes(t5 # 1000)';
SELECT t4.b AS t4b, COUNT(*) AS cnt, SUM(t1.e * t3.d) AS total
FROM `/Root/t1` AS t1
    INNER JOIN `/Root/t2` AS t2 ON t1.b = t2.a
    INNER JOIN `/Root/t3` AS t3 ON t1.c = t3.a AND t1.d = t3.b
    INNER JOIN `/Root/t4` AS t4 ON t3.e = t4.a
WHERE t2.c = "x"
GROUP BY t4.b
ORDER BY t4b;
