SELECT t1.a FROM `/Root/t1` as t1
WHERE t1.e NOT IN (SELECT t2.a FROM `/Root/t2` as t2 WHERE t2.a <= 2)
ORDER BY t1.a;
