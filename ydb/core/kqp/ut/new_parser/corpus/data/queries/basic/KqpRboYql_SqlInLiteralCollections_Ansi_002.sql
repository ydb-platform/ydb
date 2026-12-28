PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = "false";
$in = ($items, $lookup) -> { RETURN Yql::SqlIn($items, $lookup, AsTuple(AsTuple(AsAtom('ansi')))); };

                SELECT id,
                    $in((1, 2), value) AS small_tuple,
                    NOT $in((1, 2, 3, 4, 5, 6), value) AS large_tuple,
                    $in([1, 2, 3, 4, 5, 6], value) AS large_list,
                    NOT $in(AsList(), value) AS empty_list,
                    $in((1, NULL), value) AS nullable_tuple,
                    $in(AsTuple(), value) AS empty_tuple,
                    $in([NULL], value) AS null_list,
                    $in([1, 2, 3, 4, 5, 6], NULL) AS null_lookup
                FROM `/Root/sql_in` ORDER BY id;
