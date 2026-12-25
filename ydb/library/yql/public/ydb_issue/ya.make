LIBRARY()

SRCS(
    ydb_issue_message.cpp
    ydb_status.cpp
)

PEERDIR(
    library/cpp/containers/stack_vector
    ydb/public/api/protos
    yql/essentials/public/issue
    yql/essentials/public/issue/protos
)

END()

RECURSE_FOR_TESTS(
    ut
)

