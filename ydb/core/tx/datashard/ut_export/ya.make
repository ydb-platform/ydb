UNITTEST_FOR(ydb/core/tx/datashard)

PEERDIR(
    contrib/libs/apache/arrow
    library/cpp/streams/zstd
    ydb/core/testlib/default
    ydb/library/testlib/parquet_helpers
)

YQL_LAST_ABI_VERSION()

SRCS(
    backup_restore_traits_ut.cpp
    export_parquet_ut.cpp
<<<<<<< HEAD
=======
    export_common_ut.cpp
    export_scan_ut.cpp
>>>>>>> 5f2d3a16dac (Backup hang fix (#64204))
    export_s3_buffer_ut.cpp
)

GENERATE_ENUM_SERIALIZATION(ydb/core/tx/datashard/backup_restore_traits.h)
GENERATE_ENUM_SERIALIZATION(ydb/core/tx/datashard/ut_export/export_parquet_ut_enums.h)

END()
