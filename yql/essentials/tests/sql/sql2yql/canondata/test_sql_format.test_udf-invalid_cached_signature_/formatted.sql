/* custom error:Cached callable type mismatch for UDF DateTime2.Format*/
SELECT
    FormatType(TypeOf(Yql::Udf(AsAtom('DateTime2.Format'), '%Y', Void(), AsAtom(''), Callable<(Resource<'DateTime2.TM64'>) -> Uint64>, String, AsAtom(''), AsTuple())))
;
