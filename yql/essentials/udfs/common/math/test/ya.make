YQL_UDF_MINITEST()

DEPENDS(
    yql/essentials/udfs/common/math/impl
)

TIMEOUT(300)

SIZE(MEDIUM)

DATA(
    arcadia/yql/essentials/data/language/langver.json
)

END()
