SELECT t1.a FROM `/Root/t1` as t1
WHERE t1.b IN (SELECT t2.b FROM `/Root/t2` as t2 WHERE t2.a < t1.a ORDER BY t2.a DESC LIMIT 2)
ORDER BY t1.a;
