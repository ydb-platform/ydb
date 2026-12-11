SELECT t1.a,
    (t1.a IN (SELECT t2.a FROM `/Root/t2` as t2 WHERE t2.b == t1.b)) AND t1.c > 50 AS x,
    t1.b IN (SELECT t3.b FROM `/Root/t3` as t3) AS y
FROM `/Root/t1` as t1
ORDER BY t1.a;
