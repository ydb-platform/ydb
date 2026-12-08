YQL_UDF_MINITEST()

DEPENDS(
    yql/essentials/udfs/common/string/impl
)

TIMEOUT(600)

SIZE(MEDIUM)

DATA(
    arcadia/yql/essentials/data/language/features.json
    arcadia/yql/essentials/data/language/langver.json
)

END()
