SELECT t1.a FROM `/Root/t1` as t1
WHERE t1.a IN (
    SELECT t2.a + t1.b FROM `/Root/t2` as t2 WHERE t2.b == 0
    UNION ALL
    SELECT t3.a * 2 FROM `/Root/t3` as t3 WHERE t3.a <= t1.b
)
ORDER BY t1.a;
