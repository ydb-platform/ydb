SELECT t1.a, t1.e NOT IN (SELECT t2.e FROM `/Root/t2` as t2 WHERE t1.b = t2.b) AS result
FROM `/Root/t1` as t1
ORDER BY t1.a;
