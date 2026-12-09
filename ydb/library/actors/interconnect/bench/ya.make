PROGRAM(ic_bench)

SRCS(
    main.cpp
)

PEERDIR(
    ydb/library/actors/core
    ydb/library/actors/interconnect
    ydb/library/actors/interconnect/ut/lib
    ydb/library/actors/interconnect/ut/lib/port_manager
    ydb/library/actors/interconnect/ut/protos
    ydb/library/actors/util
    library/cpp/getopt/small
    library/cpp/histogram/hdr
    library/cpp/monlib/dynamic_counters
)

END()
