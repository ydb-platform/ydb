UNITTEST_FOR(ydb/public/lib/ydb_cli/import)

SRCS(
    cli_arrow_helpers_ut.cpp
    csv_batch_ut.cpp
    csv_copy_ut.cpp
    parquet_progress_ut.cpp
)

PEERDIR(
    contrib/libs/apache/arrow
)

END()
