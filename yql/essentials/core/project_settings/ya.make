LIBRARY()

SRCS(
    yql_project_settings.cpp
)

PEERDIR(
    library/cpp/yson/node
    yql/essentials/core/user_data
    yql/essentials/public/issue
)

END()

RECURSE_FOR_TESTS(
    ut
)
