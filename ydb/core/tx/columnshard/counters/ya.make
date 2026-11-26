LIBRARY()

SRCS(
    background_controller.cpp
    counters_manager.cpp
    blobs_manager.cpp
    column_tables.cpp
    columnshard.cpp
    common_data.cpp
    engine_logs.cpp
    histogram_borders.cpp
    indexation.cpp
    req_tracer.cpp
    scan.cpp
    splitter.cpp
    portions.cpp
    writes_monitor.cpp
    duplicate_filtering.cpp
    error_collector.cpp
    startup_timeline.cpp
)

PEERDIR(
    library/cpp/monlib/dynamic_counters
<<<<<<< HEAD
    ydb/core/tx/columnshard/counters/aggregation
=======
    ydb/core/base
    ydb/core/kqp/common/events
    ydb/core/tx/columnshard/tracing
    ydb/library/actors/core
>>>>>>> db771eb88f3 (CS fast start: C8: consolidate ColumnShard portion statistics (#60772))
    ydb/library/signals
    ydb/core/base
    ydb/library/actors/core
    ydb/core/kqp/compute_actor
    ydb/core/tx/columnshard/tracing
)

GENERATE_ENUM_SERIALIZATION_WITH_HEADER(columnshard.h)
GENERATE_ENUM_SERIALIZATION(scan.h)

END()
