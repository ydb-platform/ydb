PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = "false";
PRAGMA ydb.DqHashOperatorsUseBlocks = "false";
$input = SELECT COALESCE(a % 2, 0) AS k, b FROM `/Root/replicate`;

            $unique = SELECT DISTINCT k FROM $input;
            SELECT t.k, t.b FROM $input AS t INNER JOIN $unique AS u ON t.k = u.k ORDER BY t.k, t.b;
