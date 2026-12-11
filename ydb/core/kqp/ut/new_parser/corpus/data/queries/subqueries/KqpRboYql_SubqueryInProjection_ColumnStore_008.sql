SELECT t1.a,
    t1.e IN (SELECT t3.e FROM `/Root/t3` as t3 WHERE t3.a < 3) AS x,
    t1.e IN (SELECT t3.e FROM `/Root/t3` as t3 WHERE t3.a > 3) AS y
FROM `/Root/t1` as t1
ORDER BY t1.a;
