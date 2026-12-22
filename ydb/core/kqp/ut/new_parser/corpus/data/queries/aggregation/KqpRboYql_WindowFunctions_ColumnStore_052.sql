PRAGMA YqlSelect = "force";

SELECT a, e,
    Sum(e) OVER () AS total,
    Max(e) OVER () AS maximum
FROM `/Root/t1`
ORDER BY a;
