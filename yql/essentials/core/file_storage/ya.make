LIBRARY()

SRCS(
    file_storage_decorator.cpp
    file_storage.cpp
    file_storage.h
    sized_cache.cpp
    sized_cache.h
    storage.cpp
    storage.h
    url_meta.cpp
    url_meta.h
)

PEERDIR(
    library/cpp/cache
    library/cpp/digest/md5
    library/cpp/logger/global
    library/cpp/threading/future
    library/cpp/protobuf/util
    yql/essentials/core/file_storage/defs
    yql/essentials/core/file_storage/proto
    yql/essentials/core/file_storage/download
    yql/essentials/public/issue
    yql/essentials/utils
    yql/essentials/utils/log
)

END()

RECURSE(
    external_utils
    impl
)

RECURSE_FOR_TESTS(
    download
    ut
)
