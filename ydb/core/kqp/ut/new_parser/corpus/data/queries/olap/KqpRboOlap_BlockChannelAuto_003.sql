PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = "true";

SELECT
    b, COUNT(*), SUM(a)
FROM `/Root/ColumnShard`
WHERE c = 5
GROUP BY b
ORDER BY b;
