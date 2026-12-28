PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = "false";
DECLARE $items AS List<Uint64?>;
$in = ($items, $lookup) -> { RETURN Yql::SqlIn($items, $lookup, AsTuple(AsTuple(AsAtom('ansi')))); };

                            SELECT id,
                                $in($items, id) AS found,
                                NOT $in($items, id) AS missing,
                                $in($items, value) AS nullable_found,
                                NOT $in($items, value) AS nullable_missing,
                                $in($items, CAST(id AS Double) + 0.5) AS fractional_found,
                                NOT $in($items, CAST(id AS Double) + 0.5) AS fractional_missing
                            FROM `/Root/sql_in`
                            ORDER BY id;
