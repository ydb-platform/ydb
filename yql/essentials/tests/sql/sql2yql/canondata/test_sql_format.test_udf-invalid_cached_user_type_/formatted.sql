/* custom error:Cached user type mismatch for UDF Math.Pi*/
$f = Yql::Udf(
    AsAtom('Math.Pi'), Void(), String, AsAtom(''),
    Callable<() -> Double>, VoidType(), AsAtom(''), AsTuple(AsTuple(AsAtom('strict')))
);

SELECT
    FormatType(TypeOf($f))
;
