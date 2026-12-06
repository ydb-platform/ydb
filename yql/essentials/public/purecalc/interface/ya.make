YQL_LIBRARY()

SRCS(
    arrow.cpp
    arrow.h
    fwd.cpp
    fwd.h
    interface.cpp
    interface.h
    wrappers.cpp
    wrappers.h
)

PEERDIR(
    library/cpp/logger
    library/cpp/yson/node
    yql/essentials/core/user_data
    yql/essentials/public/issue
    yql/essentials/public/langver
    yql/essentials/public/mkql_alloc
    yql/essentials/public/udf
    yql/essentials/utils
)

GENERATE_ENUM_SERIALIZATION(interface.h)

END()
