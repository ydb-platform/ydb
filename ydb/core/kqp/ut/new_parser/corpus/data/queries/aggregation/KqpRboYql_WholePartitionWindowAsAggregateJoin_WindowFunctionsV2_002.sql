PRAGMA YqlSelect = "force";
PRAGMA ydb.WindowFunctionsV2 = "false";

SELECT a,
    Sum(c) OVER (PARTITION BY b) AS s,
    Count(a) OVER (PARTITION BY b) AS cnt,
    Max(a) OVER (PARTITION BY b) AS max_a
FROM `/Root/t1`
ORDER BY a;
