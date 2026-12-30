PRAGMA ydb.OptimizerHints = 'Rows(f # 300000) Bytes(f # 10000000) Rows(d # 2) Bytes(d # 20)';
SELECT f.id, f.v
FROM `/Root/t1` AS f
JOIN `/Root/t2` AS d
  ON f.id = d.id
WHERE f.c = 0
ORDER BY f.id;
