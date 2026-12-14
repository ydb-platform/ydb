PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000) Rows(t2 # 100) Bytes(t2 # 1000) Rows(t3 # 100) Bytes(t3 # 1000) Rows(t4 # 100) Bytes(t4 # 1000) Rows(t5 # 100) Bytes(t5 # 1000)';
SELECT t1.a AS a, t5.d AS t5d
FROM `/Root/t1` AS t1
    INNER JOIN `/Root/t5` AS t5 ON t1.b = t5.a AND t1.c = t5.b
ORDER BY a, t5d;
