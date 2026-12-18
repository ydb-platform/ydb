SELECT t1.a as a FROM `/Root/t1` as t1
EXCEPT
SELECT t2.a as a FROM `/Root/t2` as t2 WHERE t2.a IN (0,1)
ORDER BY a;
