RECURSE(
    llvm16
    llvm18
    no_llvm
    unwind
)

IF (OS_LINUX AND ARCH_X86_64)
    RECURSE_FOR_TESTS(
        ut/udf
    )
ENDIF()
