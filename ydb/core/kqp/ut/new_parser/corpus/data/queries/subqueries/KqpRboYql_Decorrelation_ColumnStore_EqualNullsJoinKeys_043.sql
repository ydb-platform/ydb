SELECT t1.a FROM `/Root/t1` as t1
WHERE t1.a NOT IN (SELECT t2.e FROM `/Root/t2` as t2)
ORDER BY t1.a;
