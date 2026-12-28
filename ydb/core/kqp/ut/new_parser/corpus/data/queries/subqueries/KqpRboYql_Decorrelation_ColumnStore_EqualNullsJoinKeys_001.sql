SELECT t1.a FROM `/Root/t1` AS t1
WHERE t1.a IN (SELECT t1.b FROM `/Root/t2` AS t2 WHERE t2.b == t1.b)
ORDER BY t1.a;
