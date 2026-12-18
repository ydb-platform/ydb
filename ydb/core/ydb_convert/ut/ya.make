UNITTEST_FOR(ydb/core/ydb_convert)

YQL_LAST_ABI_VERSION()

IF (SANITIZER_TYPE)
    SIZE(MEDIUM)
ENDIF()

SRCS(
    column_table_index_entity_id_ut.cpp
    compression_ut.cpp
    dictionary_feature_flag_ut.cpp
    kesus_description_ut.cpp
    table_description_ut.cpp
    tiers_ut.cpp
    table_settings_ut.cpp
    replication_description_ut.cpp
    topic_description_ut.cpp
    ydb_convert_ut.cpp
)

PEERDIR(
    library/cpp/testing/unittest
    ydb/core/testlib/basics
    ydb/core/testlib/pg
)

END()

RECURSE(
    column_compression
    permissions
)
