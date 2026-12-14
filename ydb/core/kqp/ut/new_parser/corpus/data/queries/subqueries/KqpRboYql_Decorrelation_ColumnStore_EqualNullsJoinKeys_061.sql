SELECT t1.a FROM `/Root/t1` as t1
WHERE NOT EXISTS (SELECT 1 FROM `/Root/t2` as t2 WHERE t2.b == COALESCE(t1.e, 0) AND t2.a <= 3)
ORDER BY t1.a;
