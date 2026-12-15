SELECT t1.a as a, t1.c as c FROM `/Root/t1` as t1
UNION ALL
SELECT t2.a as a, Cast(99 as Int64) as c FROM `/Root/t2` as t2
ORDER BY a, c;
