LIBRARY()

SET(YQL_LANGUAGE_DATA_DIR yql/essentials/data/language_stable)

INCLUDE(ya.make.inc)

END()

RECURSE(
    common
    impl
)

RECURSE_FOR_TESTS(
    ut
)
