PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = "false";
PRAGMA ydb.DqHashOperatorsUseBlocks = "false";
$input = SELECT COALESCE(a % 2, 0) AS k, b FROM `/Root/replicate`;

            SELECT k, SUM(b) AS v FROM $input GROUP BY k
            UNION ALL
            SELECT k, b AS v FROM $input
            ORDER BY k, v;
