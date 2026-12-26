UNITTEST_FOR(ydb/core/tx/schemeshard)

FORK_SUBTESTS()

SPLIT_FACTOR(200)

REQUIREMENTS(cpu:1)

# Discard .debug_aranges to avoid DWARF32 relocation overflow.
# mold cannot parse SECTIONS-based scripts; builds with USE_MOLD_LINKER rely on
# -gdwarf-5 -fdebug-types-section keeping .debug_info under the 4 GB DWARF32 limit.
IF (OS_LINUX AND NOT USE_MOLD_LINKER)
    LINKER_SCRIPT(${ARCADIA_ROOT}/ydb/apps/ydbd/strip_debug.ld)
ENDIF()

IF (SANITIZER_TYPE)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

PEERDIR(
    contrib/libs/apache/arrow
    contrib/libs/double-conversion
    library/cpp/streams/zstd
    library/cpp/string_utils/quote
    ydb/core/kqp/ut/common
    ydb/core/tx/schemeshard/ut_helpers
    ydb/core/util
    ydb/core/wrappers/ut_helpers
    ydb/core/ydb_convert
    ydb/library/aws_init
    ydb/library/testlib/backup_test_enums
    ydb/library/testlib/parquet_helpers
    yql/essentials/sql/pg
    yql/essentials/parser/pg_wrapper
    ydb/core/testlib/audit_helpers
)

SRCS(
    ut_restore.cpp
    ut_restore_fs.cpp
)


YQL_LAST_ABI_VERSION()

END()
