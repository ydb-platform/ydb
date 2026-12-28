YQL_UDF_MINITEST()

TIMEOUT(300)

SIZE(MEDIUM)

DEPENDS(
    yql/essentials/udfs/common/python/python3_small/impl
)

DATA(
    arcadia/yql/essentials/data/language/langver.json
)

END()
