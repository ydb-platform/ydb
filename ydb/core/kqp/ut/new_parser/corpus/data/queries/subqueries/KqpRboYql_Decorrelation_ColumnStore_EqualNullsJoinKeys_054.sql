SELECT t1.a FROM `/Root/t1` AS t1
WHERE t1.a NOT IN (SELECT t2.a FROM `/Root/t2` AS t2 WHERE t2.b == t1.b AND t1.e > 1)
ORDER BY t1.a;
