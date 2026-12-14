PRAGMA YqlSelect = "force";

SELECT a,
    Sum(e) OVER () AS total,
    Max(c) OVER () AS max_c,
    Count(*) OVER () AS cnt
FROM `/Root/t1`
ORDER BY a;
