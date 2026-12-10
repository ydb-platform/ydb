PRAGMA EvaluateExprCache;

$gather = ($row) -> (GatherMembers(StaticMap($row, ($x) -> (EvaluateExpr(FormatType(TypeOf($x)))))));

SELECT
    ListMap(AsList(AsStruct(0 AS a)), $gather) AS first,
    ListMap(AsList(AsStruct(0 AS a, 1 AS b)), $gather) AS second
;
