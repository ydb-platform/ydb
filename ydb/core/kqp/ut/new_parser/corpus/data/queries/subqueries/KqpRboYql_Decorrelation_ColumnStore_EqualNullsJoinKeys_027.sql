SELECT t1.a FROM `/Root/t1` AS t1
WHERE t1.e NOT IN (SELECT t2.a FROM `/Root/t2` AS t2 WHERE t2.b == t1.b AND t2.a < 0)
ORDER BY t1.a;
