YQL_LIBRARY()

SRCS(
    arrow.cpp
    arrow.h
    exception.cpp
    exception.h
    fwd.cpp
    fwd.h
    interface.cpp
    interface.h
    names.cpp
    names.h
    wrappers.cpp
    wrappers.h
)

PEERDIR(
    yql/essentials/public/purecalc/abi/interface
    yql/essentials/providers/common/codec/type_flags
    library/cpp/logger
    library/cpp/yson/node
    yql/essentials/core/user_data
    yql/essentials/public/issue
    yql/essentials/public/terminate_exception
    yql/essentials/public/langver
    yql/essentials/public/mkql_alloc
    yql/essentials/public/udf
    yql/essentials/utils
)

GENERATE_ENUM_SERIALIZATION(interface.h)

END()
