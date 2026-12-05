UNITTEST_FOR(ydb/library/actors/wilson)

SRCS(
    fake_wilson_uploader_ut.cpp
    wilson_span_ut.cpp
    wilson_trace_ut.cpp
)

PEERDIR(
    ydb/library/actors/testlib
    ydb/library/actors/wilson/test_util
)

END()
