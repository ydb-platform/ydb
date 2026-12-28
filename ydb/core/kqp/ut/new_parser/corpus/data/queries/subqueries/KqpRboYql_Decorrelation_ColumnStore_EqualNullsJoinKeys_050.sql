SELECT t1.a FROM `/Root/t1` as t1
WHERE (SELECT count(*) FROM `/Root/t2` as t2 WHERE t2.e == t1.e) == 0
ORDER BY t1.a;
