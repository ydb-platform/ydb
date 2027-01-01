UNITTEST_FOR(ydb/services/workload_manager/classifiers)

FORK_SUBTESTS()

SIZE(MEDIUM)
IF (SANITIZER_TYPE)
    REQUIREMENTS(cpu:4)
ELSE()
    REQUIREMENTS(cpu:2)
ENDIF()

SRCS(
    action_reject_ut.cpp
    bulk_upsert_classifier_ut.cpp
    has_app_name_ut.cpp
    has_full_scan_matcher_ut.cpp
    has_full_scan_ut.cpp
    has_path_ddl_ut.cpp
    has_path_matcher_ut.cpp
    has_path_ut.cpp
    has_shared_reading_matcher_ut.cpp
    has_shared_reading_ut.cpp
    has_stream_matcher_ut.cpp
    has_stream_ut.cpp
    member_name_ut.cpp
    query_classifier_match_ut.cpp
    query_classifier_ut.cpp
    stream_query_classification_ut.cpp
)

PEERDIR(
    contrib/libs/fmt
    ydb/core/base
    ydb/core/kqp/common/events
    ydb/core/kqp/common/simple
    ydb/core/kqp/ut/common
    ydb/core/protos
    ydb/core/resource_pools
    ydb/core/testlib
    ydb/core/testlib/basics
    ydb/core/tx/scheme_cache
    ydb/library/yql/providers/pq/common
    ydb/library/yql/providers/pq/proto
    ydb/public/sdk/cpp/src/client/query
    ydb/public/sdk/cpp/src/client/scheme
    ydb/public/sdk/cpp/src/client/topic
    ydb/services/workload_manager
    ydb/services/workload_manager/state
    ydb/services/workload_manager/ut/common
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
