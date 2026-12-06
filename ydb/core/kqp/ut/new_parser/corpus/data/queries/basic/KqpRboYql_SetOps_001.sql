SELECT t1.a as a FROM `/Root/t1` as t1 WHERE t1.a == 0
INTERSECT
SELECT t2.a as a FROM `/Root/t2` as t2
ORDER BY a;
