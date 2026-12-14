LIBRARY()

SRCS(
    base_otel_log_sink.cpp
    full_otel_log_sink.cpp
    simple_otel_log_sink.cpp
)

PEERDIR(
    contrib/libs/googleapis-common-protos
    contrib/proto/opentelemetry
    library/cpp/svnversion
    util/charset
    ydb/library/actors/core
    ydb/library/actors/struct_log
)

END()
