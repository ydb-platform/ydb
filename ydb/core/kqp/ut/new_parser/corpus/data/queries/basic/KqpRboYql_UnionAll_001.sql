SELECT t1.a as a FROM `/Root/t1` as t1
UNION ALL
SELECT t2.a as a FROM `/Root/t2` as t2
ORDER BY a;
