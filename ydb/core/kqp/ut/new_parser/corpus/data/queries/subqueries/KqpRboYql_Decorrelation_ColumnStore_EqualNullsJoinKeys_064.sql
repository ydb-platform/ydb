SELECT t1.a FROM `/Root/t1` as t1
WHERE t1.b IN (
    SELECT t2.b FROM `/Root/t2` as t2
    WHERE t2.a < t1.a AND t2.c >= (SELECT t3.c FROM `/Root/t3` as t3 WHERE t3.a == t2.a)
    GROUP BY t2.b, t2.d
)
ORDER BY t1.a;
