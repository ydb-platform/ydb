/* custom error:Cached settings mismatch for UDF Math.Pi*/
$f = Yql::Udf(
    AsAtom('Math.Pi'), Void(), Void(), AsAtom(''),
    Callable<() -> Double>, VoidType(), AsAtom(''), AsTuple()
);

SELECT
    FormatType(TypeOf($f))
;
