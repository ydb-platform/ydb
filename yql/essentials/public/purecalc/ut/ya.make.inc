SRCDIR(yql/essentials/public/purecalc/ut)

SRCS(
    test_abi.cpp
    empty_stream.h
    fake_spec.cpp
    fake_spec.h
    test_compile_settings.cpp
    test_langver.cpp
    test_linear.cpp
    test_schema.cpp
    test_sexpr.cpp
    test_sql.cpp
    test_pg.cpp
    test_udf.cpp
    test_dynamic_udf.cpp
    test_user_data.cpp
    test_eval.cpp
    test_fatal_err.cpp
    test_pool.cpp
    test_runtime_settings.cpp
    test_mixed_allocators.cpp
    empty_stream.cpp
)

PEERDIR(
    library/cpp/testing/common
    yql/essentials/public/purecalc/io_specs/protobuf
    yql/essentials/public/purecalc/ut/protos
    yql/essentials/public/purecalc/helpers/stream
)

DEPENDS(
    yql/essentials/udfs/common/math/impl
)

RESOURCE(
    yql/essentials/public/purecalc/ut/host_module.sql /home/purecalc_host.sql
    yql/essentials/public/purecalc/ut/host_file.txt /purecalc_host.txt
    yql/essentials/public/purecalc/ut/host_empty.txt /purecalc_empty
)

SIZE(MEDIUM)

FORK_SUBTESTS()

SPLIT_FACTOR(4)

YQL_LAST_ABI_VERSION()
