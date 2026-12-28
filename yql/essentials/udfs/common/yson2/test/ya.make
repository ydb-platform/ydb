YQL_UDF_MINITEST()

DEPENDS(
    yql/essentials/udfs/common/yson2/impl
)

TIMEOUT(600)

SIZE(MEDIUM)

DATA(
    arcadia/yql/essentials/data/language/langver.json
)

END()
