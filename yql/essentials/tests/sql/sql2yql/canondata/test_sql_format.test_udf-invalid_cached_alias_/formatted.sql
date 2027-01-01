/* custom error:Cached file alias mismatch for UDF Math.Pi*/
$f = Yql::Udf(
    AsAtom('Math.Pi'), Void(), Void(), AsAtom(''),
    Callable<() -> Double>, VoidType(), AsAtom('other'), AsTuple(AsTuple(AsAtom('strict')))
);

SELECT
    FormatType(TypeOf($f))
;
