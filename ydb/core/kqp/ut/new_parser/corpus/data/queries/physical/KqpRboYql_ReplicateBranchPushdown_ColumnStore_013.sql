PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = "false";
PRAGMA ydb.DqHashOperatorsUseBlocks = "false";
$input = SELECT COALESCE(a % 2, 0) AS k, b FROM `/Root/replicate`;

            $filtered = SELECT k, b + 1 AS b FROM $input WHERE b >= 30;
            $counts = SELECT k, COUNT(*) AS n FROM $filtered GROUP BY k;
            SELECT f.k AS k, f.b AS b, c.n AS n FROM $filtered AS f INNER JOIN $counts AS c ON f.k = c.k
            UNION ALL
            SELECT k, b, CAST(0 AS Uint64) AS n FROM $input WHERE b < 30
            ORDER BY k, b, n;
