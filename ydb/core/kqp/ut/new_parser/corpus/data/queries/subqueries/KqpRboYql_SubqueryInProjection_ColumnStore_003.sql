SELECT t1.a, NOT EXISTS (SELECT t2.a FROM `/Root/t2` as t2 WHERE t2.b == t1.b AND t2.a > t1.a) AS result
FROM `/Root/t1` as t1
ORDER BY t1.a;
