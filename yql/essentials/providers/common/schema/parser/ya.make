LIBRARY()

SRCS(
    yql_type_parser.cpp
)

PEERDIR(
    library/cpp/yson/node
    library/cpp/yson
)

END()

RECURSE_FOR_TESTS(
    ut
)
