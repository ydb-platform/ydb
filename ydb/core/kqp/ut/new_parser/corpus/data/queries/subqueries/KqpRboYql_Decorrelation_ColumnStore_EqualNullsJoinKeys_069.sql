SELECT t1.a FROM `/Root/t1` AS t1
WHERE t1.a IN (SELECT t2.a FROM `/Root/t2` AS t2 WHERE t2.b > t1.b)
  AND NOT EXISTS (SELECT 1 FROM `/Root/t3` AS t3 WHERE t3.b == t1.b AND t3.c > 5)
ORDER BY t1.a;
