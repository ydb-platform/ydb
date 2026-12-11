SELECT t1.a FROM `/Root/t1` as t1
WHERE EXISTS (SELECT t2.b FROM `/Root/t2` as t2 WHERE t2.a <= t1.a GROUP BY t2.b HAVING count(*) > 3)
ORDER BY t1.a;
