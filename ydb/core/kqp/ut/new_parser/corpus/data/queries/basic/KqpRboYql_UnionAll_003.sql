SELECT t1.a as a FROM `/Root/t1` as t1
UNION ALL
SELECT t2.a as a FROM `/Root/t2` as t2
UNION ALL
SELECT t3.a as a FROM `/Root/t3` as t3
ORDER BY a;
