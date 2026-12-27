SELECT t1.a,
    EXISTS (SELECT t3.a FROM `/Root/t3` as t3 WHERE t3.a > 5) AS x,
    EXISTS (SELECT t3.a FROM `/Root/t3` as t3 WHERE t3.a > 6) AS y
FROM `/Root/t1` as t1
WHERE t1.a <= 2
ORDER BY t1.a;
