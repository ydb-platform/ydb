PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = "false";
PRAGMA ydb.DqHashOperatorsUseBlocks = "false";
$input = SELECT COALESCE(a % 2, 0) AS k, b FROM `/Root/replicate`;

            SELECT COUNT(*) AS n FROM $input WHERE b >= 30
            UNION ALL SELECT COUNT(*) AS n FROM $input ORDER BY n;
