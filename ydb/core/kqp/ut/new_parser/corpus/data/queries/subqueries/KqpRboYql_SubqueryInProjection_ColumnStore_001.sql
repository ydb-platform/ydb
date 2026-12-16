SELECT q.a FROM (
    SELECT t1.a AS a, t1.e IN (SELECT t2.e FROM `/Root/t2` as t2 WHERE t1.b = t2.b) AS r
    FROM `/Root/t1` as t1
) AS q
WHERE q.r IS NULL
ORDER BY q.a;
