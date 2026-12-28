SELECT t1.a FROM `/Root/t1` as t1
WHERE EXISTS (
    SELECT t2.d FROM `/Root/t2` as t2 WHERE t2.b == t1.b GROUP BY t2.d HAVING count(*) > 0
)
ORDER BY t1.a;
