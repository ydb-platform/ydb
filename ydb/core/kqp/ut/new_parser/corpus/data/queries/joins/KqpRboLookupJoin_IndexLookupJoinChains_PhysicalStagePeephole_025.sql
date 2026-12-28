PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000) Rows(t2 # 100) Bytes(t2 # 1000) Rows(t3 # 100) Bytes(t3 # 1000) Rows(t4 # 100) Bytes(t4 # 1000) Rows(t5 # 100) Bytes(t5 # 1000)';
SELECT t1.a AS a, t3.c AS t3c, t4.b AS t4b
FROM `/Root/t1` AS t1
    INNER JOIN `/Root/t3` AS t3 ON t1.c = t3.a AND t1.d = t3.b
    INNER JOIN `/Root/t4` AS t4 ON t3.e = t4.a
ORDER BY a;
