UNITTEST_FOR(ydb/core/base)

SIZE(MEDIUM)

PEERDIR(
    ydb/library/actors/interconnect
    ydb/library/actors/core
    library/cpp/testing/unittest
    ydb/core/testlib/basics
    ydb/core/base
    ydb/core/testlib/basics/default
    yql/essentials/minikql/comp_nodes/llvm16
)

YQL_LAST_ABI_VERSION()

SRCS(
    board_reset_ut.cpp
    board_subscriber_ut.cpp
)

END()
