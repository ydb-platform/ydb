SELECT t1.a FROM `/Root/t1` as t1
WHERE t1.b IN (SELECT CAST(count(*) AS Int64) FROM `/Root/t2` as t2 WHERE t2.a <= t1.a GROUP BY t2.b)
ORDER BY t1.a;
