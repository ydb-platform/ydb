PRAGMA ydb.UseBlockHashJoin = 'false';
$outer = SELECT a, b FROM `/Root/t1` UNION ALL SELECT a, b FROM `/Root/t1`;
SELECT t1.a FROM $outer AS t1
WHERE EXISTS (SELECT 1 FROM `/Root/t2` AS t2
              WHERE t2.b == t1.b AND t2.a != t1.a)
ORDER BY t1.a;
