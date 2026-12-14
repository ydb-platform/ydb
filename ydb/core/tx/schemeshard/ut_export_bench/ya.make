G_BENCHMARK(ut_export_bench)

TAG(ya:manual)
SIZE(MEDIUM)

IF (OS_LINUX AND NOT ARCH_TYPE_32)
    # Count scalar operator new(size_t) calls of the protobuf Item size.
    LDFLAGS(-Wl,--wrap=_Znwm)
    CFLAGS(-DCOUNT_EXPORT_ITEM_ALLOCATIONS)
ENDIF()

SRCS(b_export_scheme_objects.cpp)

PEERDIR(
    library/cpp/testing/common
    ydb/core/mon_alloc
    ydb/core/testlib/default
    ydb/core/tx
    ydb/core/tx/schemeshard/ut_helpers
    ydb/core/wrappers/ut_helpers
    ydb/library/aws_init
    ydb/public/api/protos
    yql/essentials/public/udf/service/exception_policy
)

YQL_LAST_ABI_VERSION()

END()
