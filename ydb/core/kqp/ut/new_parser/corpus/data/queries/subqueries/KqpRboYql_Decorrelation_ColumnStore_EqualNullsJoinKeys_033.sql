SELECT t1.a FROM `/Root/t1` AS t1
WHERE t1.a NOT IN (SELECT t2.e FROM `/Root/t2` AS t2 WHERE t2.b == t1.b)
ORDER BY t1.a;
