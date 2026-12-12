LIBRARY()

SRCS(
    actor.cpp
)

PEERDIR(
    ydb/core/kqp/common/events
    ydb/core/tx/columnshard/engines/reader/abstract
    ydb/core/tx/columnshard/engines/reader/simple_reader/constructor
    ydb/core/tx/columnshard/engines/reader/trivial_reader/constructor
    yql/essentials/core/issue
)

END()
