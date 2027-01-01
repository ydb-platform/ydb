LIBRARY()

SRCS(
    pg_policy.cpp
)

PEERDIR(
    yql/essentials/core
    yql/essentials/core/services
    yql/essentials/core/type_ann
    yql/essentials/parser/pg_catalog
)

YQL_LAST_ABI_VERSION()

END()
