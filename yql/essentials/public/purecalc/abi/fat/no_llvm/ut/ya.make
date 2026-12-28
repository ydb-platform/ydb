BUILD_ONLY_IF(OS_LINUX)

BUILD_ONLY_IF(ARCH_X86_64)

UNITTEST()

DEPENDS(
    yql/essentials/public/purecalc/abi/fat/no_llvm
)

BUNDLE_OUTPUT(
    yql/essentials/public/purecalc/abi/fat/no_llvm
    purecalc_no_llvm_abi_internalized.a
    RENAME
    cached.a
)

SET_APPEND(LDFLAGS ${input:"cached.a"})

INCLUDE(${ARCADIA_ROOT}/yql/essentials/public/purecalc/ya.make.inc)

INCLUDE(${ARCADIA_ROOT}/yql/essentials/public/purecalc/ut/ya.make.inc)

SRCS(
    yql/essentials/public/purecalc/io_specs/arrow/ut/test_spec.cpp
)

PEERDIR(
    yql/essentials/public/purecalc/io_specs/arrow
    yql/essentials/public/purecalc/ut/lib
    library/cpp/protobuf/util
)

IF (NOT SANITIZER_TYPE)
    SRCS(
        yql/essentials/public/purecalc/io_specs/protobuf/ut/test_spec.cpp
    )
ENDIF()

END()
