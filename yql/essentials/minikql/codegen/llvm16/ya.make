LIBRARY()

PEERDIR(
    contrib/libs/llvm16/lib/IR
    contrib/libs/llvm16/lib/ExecutionEngine/MCJIT
    contrib/libs/llvm16/lib/Linker
    contrib/libs/llvm16/lib/Passes
    contrib/libs/llvm16/lib/Transforms/IPO
    contrib/libs/llvm16/lib/Transforms/ObjCARC
)

IF (OS_LINUX AND ARCH_AARCH64)
    PEERDIR(
        contrib/libs/llvm16/lib/Target/AArch64
        contrib/libs/llvm16/lib/Target/AArch64/AsmParser
        contrib/libs/llvm16/lib/Target/AArch64/Disassembler
    )
ELSE()
    PEERDIR(
        contrib/libs/llvm16/lib/Target/X86
        contrib/libs/llvm16/lib/Target/X86/AsmParser
        contrib/libs/llvm16/lib/Target/X86/Disassembler
    )
ENDIF()

IF (OS_LINUX)
    PEERDIR(
        contrib/libs/llvm16/lib/ExecutionEngine/PerfJITEvents
    )
ENDIF()

INCLUDE(../ya.make.inc)

END()

RECURSE_FOR_TESTS(
    ut
)
