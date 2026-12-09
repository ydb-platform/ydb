LIBRARY()

PEERDIR(
<<<<<<< HEAD
    contrib/libs/rapidjson
=======
    contrib/libs/zstd
>>>>>>> d206ae11ec5 (Use full precision for Json and JsonDocument numbers in CDC (#62314))
    library/cpp/json
    library/cpp/string_utils/base64
    ydb/core/base
    ydb/core/change_exchange
    ydb/core/fq/libs/row_dispatcher/events
    ydb/core/io_formats/cell_maker
    ydb/core/io_formats/json
    ydb/core/protos
    ydb/core/scheme
    ydb/core/scheme_types
    ydb/core/tablet_flat
    ydb/core/tx/replication/common
    ydb/core/tx/replication/ydb_proxy
    ydb/core/tx/replication/ydb_proxy/local_proxy
    ydb/core/wrappers
    ydb/library/actors/core
    ydb/library/services
)

SRCS(
    base_table_writer.cpp
    json_change_record.cpp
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
