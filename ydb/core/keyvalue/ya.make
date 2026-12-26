YQL_LIBRARY()

SRCS(
    defs.h
    keyvalue_collect_operation.cpp
    keyvalue_collect_operation.h
    keyvalue_collector.cpp
    keyvalue_collector.h
    keyvalue_copy_blob.cpp
    keyvalue_copy_blob.h
    keyvalue_const.h
    keyvalue.cpp
    keyvalue_data.cpp
    keyvalue_data.h
    keyvalue_data_header.h
    keyvalue_events.h
    keyvalue_flat_impl.h
    keyvalue.h
    keyvalue_helpers.cpp
    keyvalue_helpers.h
    keyvalue_index_record.cpp
    keyvalue_index_record.h
    keyvalue_intermediate.cpp
    keyvalue_intermediate.h
    keyvalue_item_type.h
    keyvalue_key_header.h
    keyvalue_key_range.h
    keyvalue_request_stat.h
    keyvalue_request_type.h
    keyvalue_scheme_flat.h
    keyvalue_simple_db_flat.cpp
    keyvalue_simple_db_flat.h
    keyvalue_simple_db.h
    keyvalue_space_watcher.cpp
    keyvalue_state.cpp
    keyvalue_state.h
    keyvalue_state_collect.cpp
    keyvalue_state_move_data.cpp
    keyvalue_storage_read_request.cpp
    keyvalue_storage_request.cpp
    keyvalue_storage_request.h
    keyvalue_stored_state_data.cpp
    keyvalue_stored_state_data.h
    keyvalue_trash_key_arbitrary.h
    keyvalue_utils.cpp
    keyvalue_utils.h
)

# ya make -DKIKIMR_KEYVALUE_CONSISTENCY_CHECKS=yes: recheck the index and the state size before every request transaction
IF (KIKIMR_KEYVALUE_CONSISTENCY_CHECKS)
    CFLAGS(
        -DKIKIMR_KEYVALUE_CONSISTENCY_CHECKS=1
    )
ENDIF()

PEERDIR(
    ydb/library/actors/core
    ydb/library/actors/protos
    ydb/core/base
    ydb/core/blobstorage/base
    ydb/core/engine/minikql
    ydb/core/keyvalue/protos
    ydb/core/protos
    ydb/core/tablet_flat
    ydb/core/tx
    ydb/core/util
    ydb/public/lib/base
    yql/essentials/core/issue
)

END()

RECURSE_FOR_TESTS(
    ut
    ut_trace
)
