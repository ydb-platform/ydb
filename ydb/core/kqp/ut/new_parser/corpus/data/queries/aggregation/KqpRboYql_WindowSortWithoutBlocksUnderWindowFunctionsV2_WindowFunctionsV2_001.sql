PRAGMA YqlSelect = "force";
PRAGMA ydb.WindowFunctionsV2 = "true";

SELECT a, Sum(c) OVER (PARTITION BY b ORDER BY c) AS s
FROM `/Root/t1`;
