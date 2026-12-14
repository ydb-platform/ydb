SELECT t1.a FROM `/Root/t1` AS t1
WHERE t1.e IN (SELECT t2.e FROM `/Root/t2` AS t2 WHERE t2.b == t1.b AND t2.a != t1.a)
ORDER BY t1.a;
