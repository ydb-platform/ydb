YQL_UDF_MINITEST()

TIMEOUT(300)
SIZE(MEDIUM)

DEPENDS(
    yql/essentials/udfs/examples/linear
)

DATA(
    arcadia/yql/essentials/data/language/langver.json
)

END()

