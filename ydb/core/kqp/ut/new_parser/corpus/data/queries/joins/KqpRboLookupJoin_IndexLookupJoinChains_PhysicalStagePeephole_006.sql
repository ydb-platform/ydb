PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000) Rows(t2 # 100) Bytes(t2 # 1000) Rows(t3 # 100) Bytes(t3 # 1000) Rows(t4 # 100) Bytes(t4 # 1000) Rows(t5 # 100) Bytes(t5 # 1000)';
SELECT t1.a AS a, t2.b AS t2b, t3.c AS t3c
FROM `/Root/t1` AS t1
    INNER JOIN `/Root/t2` AS t2 ON t1.b = t2.a
    INNER JOIN `/Root/t3` AS t3 ON t1.c = t3.a AND t1.d = t3.b
ORDER BY a;
