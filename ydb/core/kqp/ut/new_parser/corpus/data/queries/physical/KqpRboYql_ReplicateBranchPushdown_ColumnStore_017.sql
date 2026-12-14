PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = "false";
PRAGMA ydb.DqHashOperatorsUseBlocks = "false";
$input = SELECT COALESCE(a % 2, 0) AS k, b FROM `/Root/replicate`;

            $grouped = SELECT k, SUM(b) AS v FROM $input WHERE b >= 30 GROUP BY k;
            $scalar = SELECT SUM(b) AS total, COUNT(*) AS n FROM $input;
            SELECT g.k, g.v, s.total, s.n FROM $grouped AS g CROSS JOIN $scalar AS s ORDER BY g.k;
