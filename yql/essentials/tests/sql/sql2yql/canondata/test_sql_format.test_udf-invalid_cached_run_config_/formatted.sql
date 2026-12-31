/* custom error:Cached run config type mismatch for UDF Math.Pi*/
$f = Yql::Udf(
    AsAtom('Math.Pi'), 'x', Void(), AsAtom(''),
    Callable<() -> Double>, String, AsAtom(''), AsTuple(AsTuple(AsAtom('strict')))
);

SELECT
    FormatType(TypeOf($f))
;
