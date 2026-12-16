BUILD_ONLY_IF(OS_LINUX)

BUILD_ONLY_IF(ARCH_X86_64)

YQL_INTERNALIZED_LIBRARY_FAT(purecalc_no_llvm_abi)

INCLUDE(${ARCADIA_ROOT}/yql/essentials/public/purecalc/abi/fat/exports.inc)

PEERDIR(
    yql/essentials/public/purecalc/abi/impl/no_llvm
)

END()

RECURSE_FOR_TESTS(
    ut
)
