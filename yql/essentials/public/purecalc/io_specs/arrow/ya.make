YQL_LIBRARY()

PEERDIR(
    yql/essentials/public/udf/arrow
    yql/essentials/public/purecalc/interface
)

INCLUDE(ya.make.inc)

END()

RECURSE_FOR_TESTS(
    ut
)
