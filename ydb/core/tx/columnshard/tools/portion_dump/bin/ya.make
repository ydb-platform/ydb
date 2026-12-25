PROGRAM(portion_dump)

PEERDIR(
    ydb/core/kqp/counters
    ydb/core/tx/columnshard
    ydb/core/tx/columnshard/portion_dump
    ydb/services/lib/actors
    yql/essentials/parser/pg_wrapper
    yql/essentials/sql/pg
)

SRCDIR(
    ydb/core/tx/columnshard/tools/portion_dump
)

SRCS(
    main.cpp
)

YQL_LAST_ABI_VERSION()

END()
