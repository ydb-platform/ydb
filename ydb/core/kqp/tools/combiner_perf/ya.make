LIBRARY()

YQL_LAST_ABI_VERSION()

IF (MKQL_RUNTIME_VERSION)
    CFLAGS(
        -DMKQL_RUNTIME_VERSION=$MKQL_RUNTIME_VERSION
    )
ENDIF()

PEERDIR(
    contrib/libs/apache/arrow
    contrib/libs/llvm16/lib/ExecutionEngine/MCJIT
    contrib/libs/llvm16/lib/IR
    contrib/libs/llvm16/lib/Linker
    contrib/libs/llvm16/lib/Passes
    contrib/libs/llvm16/lib/Target/X86
    contrib/libs/llvm16/lib/Target/X86/AsmParser
    contrib/libs/llvm16/lib/Target/X86/Disassembler
    contrib/libs/llvm16/lib/Transforms/IPO
    contrib/libs/llvm16/lib/Transforms/ObjCARC
    library/cpp/testing/unittest
    ydb/core/kqp/runtime
    ydb/core/kqp/runtime/common
    ydb/library/yql/dq/comp_nodes
    ydb/library/yql/dq/comp_nodes/ut/utils
    yql/essentials/ast
    yql/essentials/core
    yql/essentials/minikql/codegen/llvm16
    yql/essentials/minikql/comp_nodes
    yql/essentials/minikql/comp_nodes/llvm16
    yql/essentials/minikql/invoke_builtins/llvm16
    yql/essentials/providers/common/arrow_resolve
    yql/essentials/providers/common/mkql
    yql/essentials/providers/common/udf_resolve
    yql/essentials/public/udf
    yql/essentials/public/udf/arrow
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

IF (ARCH_X86_64)

CFLAGS(
    -mprfchw
)

ENDIF()

SRCS(
    converters.cpp
    dq_block.cpp
    dq_combine_vs.cpp
    factories.cpp
    fs_utils.cpp
    perf_counters.cpp
    printout.cpp
    simple.cpp
    simple_grace_join.cpp
    simple_last.cpp
    streams.cpp
    subprocess.cpp
)

END()
