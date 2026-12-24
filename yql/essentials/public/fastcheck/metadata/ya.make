LIBRARY()

SET(YQL_FASTCHECK_UDF_DATA yql/essentials/data/language_stable/udfs_basic.json)

INCLUDE(ya.make.inc)

END()

RECURSE(
    impl
)
