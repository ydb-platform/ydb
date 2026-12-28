PRAGMA YqlSelect = "force";

SELECT a,
    Sum(Interval("PT1S")) OVER () AS total
FROM `/Root/t1`
ORDER BY a;
