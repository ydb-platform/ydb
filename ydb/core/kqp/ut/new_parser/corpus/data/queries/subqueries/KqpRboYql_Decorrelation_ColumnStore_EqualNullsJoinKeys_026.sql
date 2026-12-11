SELECT t1.a FROM `/Root/t1` as t1
WHERE EXISTS (
    SELECT t2.a FROM `/Root/t2` as t2 WHERE t2.a > t1.a * 2 GROUP BY t2.a
)
ORDER BY t1.a;
