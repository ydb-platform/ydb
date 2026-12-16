UNITTEST_FOR(ydb/core/metering)

SIZE(SMALL)

PEERDIR(
    ydb/library/actors/testlib
)

SRCS(
    metering_ut.cpp
    stream_ru_calculator_ut.cpp
    time_grid_ut.cpp
)

END()
