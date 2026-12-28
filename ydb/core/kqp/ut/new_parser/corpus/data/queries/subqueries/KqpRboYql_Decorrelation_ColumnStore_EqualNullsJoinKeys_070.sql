SELECT t1.a FROM `/Root/t1` as t1
WHERE t1.c > (
    SELECT max(t2.c) FROM `/Root/t2` as t2
    WHERE t2.a <= t1.a AND t2.b IN (SELECT t3.b FROM `/Root/t3` as t3 WHERE t3.a <= t2.a)
)
ORDER BY t1.a;
