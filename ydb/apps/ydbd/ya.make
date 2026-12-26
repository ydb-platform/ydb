PROGRAM(ydbd)

IF (OS_LINUX AND SANITIZER_TYPE == "address")
    # A large fixed-address ydbd can overlap ASan shadow memory and abort before main().
    # PIE lets the loader place the executable outside that range.
    SET(PIE yes)
ENDIF()

IF (NOT SANITIZER_TYPE)  # for some reasons some tests with asan are failed, see comment in CPPCOM-32
    # Disabling export of dynamic symbols allows to significantly reduce size of the stripped binary,
    # however, to be able to use dynamic UDFs (the --udfs-dir flag of ydbd server),
    # required explicit export of symbols from yql/essentials/public/udf/service/exception_policy/udf_service.cpp
    IF (OS_LINUX)
        EXPORTS_SCRIPT(ydb/apps/ydbd/exports.symlist)
    ELSE()
        NO_EXPORT_DYNAMIC_SYMBOLS()
    ENDIF()
ENDIF()

IF (OS_LINUX)
    ALLOCATOR(TCMALLOC_256K)
    # Discard .debug_aranges to avoid DWARF32 relocation overflow.
    # mold cannot parse SECTIONS-based scripts; builds with USE_MOLD_LINKER rely on
    # -gdwarf-5 -fdebug-types-section keeping .debug_info under the 4 GB DWARF32 limit.
    IF (NOT USE_MOLD_LINKER)
        LINKER_SCRIPT(strip_debug.ld)
    ENDIF()
ENDIF()

IF (OS_DARWIN)
    STRIP()
    NO_SPLIT_DWARF()
ENDIF()

IF (OS_WINDOWS)
    CFLAGS(
        -DKIKIMR_DISABLE_S3_OPS
    )
ENDIF()

SRCS(
    main.cpp
)

IF (ARCH_X86_64)
    PEERDIR(
        yql/essentials/udfs/common/hyperscan
    )
ENDIF()

PEERDIR(
    ydb/apps/version
    ydb/apps/ydbd/export
    ydb/core/driver_lib/federated_query/grpc
    ydb/core/driver_lib/federated_query/init
    ydb/core/driver_lib/http_proxy/init
    ydb/core/driver_lib/kqp/init
    ydb/core/driver_lib/run
    ydb/core/driver_lib/workload_manager/init
    ydb/core/http_proxy
    ydb/core/protos
    ydb/core/security
    ydb/core/sys_view
    ydb/core/transfer
    ydb/core/tx/schemeshard
    ydb/core/tx/schemeshard/sql_backup/impl
    ydb/core/ymq/actor
    ydb/core/ymq/base
    ydb/library/breakpad
    ydb/library/folder_service/mock
    ydb/library/keys
    ydb/library/pdisk_io
    ydb/library/security
    ydb/library/superlemmer_stub
    ydb/library/yql/udfs/common/clickhouse/client
    ydb/library/yql/udfs/common/hybrid_search
    ydb/library/yql/udfs/common/knn
    ydb/library/yql/udfs/common/roaring
    ydb/library/yql/udfs/digest
    ydb/library/yql/udfs/statistics_internal
    yql/essentials/parser/pg_wrapper
    yql/essentials/sql/pg
    yql/essentials/udfs/common/compress_base
    yql/essentials/udfs/common/datetime2
    yql/essentials/udfs/common/digest
    yql/essentials/udfs/common/histogram
    yql/essentials/udfs/common/hyperloglog
    yql/essentials/udfs/common/ip_base
    yql/essentials/udfs/common/json2
    yql/essentials/udfs/common/math
    yql/essentials/udfs/common/pire
    yql/essentials/udfs/common/re2
    yql/essentials/udfs/common/set
    yql/essentials/udfs/common/stat
    yql/essentials/udfs/common/string
    ydb/core/formats/arrow/program/olap_kernels
    yql/essentials/udfs/common/top
    yql/essentials/udfs/common/topfreq
    yql/essentials/udfs/common/unicode_base
    yql/essentials/udfs/common/url_base
    yql/essentials/udfs/common/yson2
    yql/essentials/udfs/logs/dsv
)

YQL_LAST_ABI_VERSION()

END()

IF (OS_LINUX AND USE_SSE4 != "no")
    RECURSE_FOR_TESTS(ut)
ENDIF()
