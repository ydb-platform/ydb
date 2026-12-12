YQL_LIBRARY()

SRCS(
    yql_skiff_schema.cpp
)

PEERDIR(
    library/cpp/yson/node
    yql/essentials/public/udf
    yql/essentials/providers/common/codec/type_flags
    yql/essentials/providers/common/schema/parser
)

PEERDIR_FROM_POLICY(
    ALLOW
    statbox/qb3/specs/skiff/helpers
)

END()

RECURSE_FOR_TESTS(
    ut
)
