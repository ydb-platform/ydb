LIBRARY()

SRCS(
    file_storage.cpp
)

PEERDIR(
    library/cpp/cache
    library/cpp/digest/md5
    library/cpp/logger/global
    library/cpp/protobuf/util
    library/cpp/resource
    library/cpp/threading/future
    library/cpp/uri
    yql/essentials/core/file_storage
    yql/essentials/core/file_storage/defs
    yql/essentials/core/file_storage/download
    yql/essentials/core/file_storage/http_download
    yql/essentials/core/file_storage/proto
    yql/essentials/public/issue
    yql/essentials/utils
    yql/essentials/utils/fetch
    yql/essentials/utils/log
)

END()
