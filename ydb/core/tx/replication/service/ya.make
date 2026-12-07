LIBRARY()

PEERDIR(
    contrib/libs/zstd
    library/cpp/json
    library/cpp/openssl/crypto
    library/cpp/string_utils/base64
    ydb/core/base
    ydb/core/change_exchange
    ydb/core/kqp/common/simple
    ydb/core/kqp/common/events
    ydb/core/io_formats/cell_maker
    ydb/core/io_formats/json
    ydb/core/protos
    ydb/core/scheme
    ydb/core/scheme_types
    ydb/core/tablet_flat
    ydb/core/tablet_flat/base
    ydb/core/tx/replication/common
    ydb/core/tx/replication/ydb_proxy
    ydb/core/tx/replication/ydb_proxy/local_proxy
    ydb/core/wrappers
    ydb/library/actors/core
    ydb/library/services
    ydb/library/table_creator
    ydb/library/table_digest
)

SRCS(
    base_table_writer.cpp
    json_change_record.cpp
    replica_local_writer.cpp
    service.cpp
    table_writer.cpp
    topic_reader.cpp
    worker.cpp
)

GENERATE_ENUM_SERIALIZATION(worker.h)

YQL_LAST_ABI_VERSION()

IF (NOT OS_WINDOWS)
    SRCS(
        s3_writer.cpp
    )
ENDIF()

END()

RECURSE_FOR_TESTS(
    ut_json_change_record
    ut_table_writer
    ut_topic_reader
    ut_worker
)

IF (NOT OS_WINDOWS)
    RECURSE_FOR_TESTS(
        ut_s3_writer
    )
ENDIF()
