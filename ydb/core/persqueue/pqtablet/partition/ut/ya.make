GTEST()


SRCS(
    consumer_offset_tracker_ut.cpp
    key_range_autopartitioning_manager_ut.cpp
    key_range_partition_key_ut.cpp
    message_id_deduplicator_ut.cpp
)

PEERDIR(
    ydb/core/persqueue/pqtablet/partition
    ydb/core/persqueue/common
    ydb/core/protos
    yql/essentials/minikql/comp_nodes/llvm16
    yql/essentials/parser/pg_wrapper
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg
)

YQL_LAST_ABI_VERSION()

END()
