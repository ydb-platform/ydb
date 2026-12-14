PRAGMA YqlSelect = "force";

SELECT a,
    Sum(a) OVER () AS total,
    Max(a) OVER () AS max_a,
    Avg(a) OVER () AS avg_a
FROM `/Root/t1`
ORDER BY a;
