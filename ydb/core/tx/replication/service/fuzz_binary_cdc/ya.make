FUZZ()

PEERDIR(
    ydb/core/tx/replication/service
    ydb/core/testlib/pg
    yql/essentials/public/udf/service/exception_policy
)

SRCS(
    main.cpp
)

YQL_LAST_ABI_VERSION()

END()
