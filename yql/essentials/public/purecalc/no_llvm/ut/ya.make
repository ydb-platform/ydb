UNITTEST()

INCLUDE(${ARCADIA_ROOT}/yql/essentials/public/purecalc/ut/ya.make.inc)

PEERDIR(
    yql/essentials/public/purecalc/no_llvm
    yql/essentials/public/purecalc/io_specs/arrow
    yql/essentials/public/purecalc/ut/lib
    library/cpp/protobuf/util
)

SRCS(
    yql/essentials/public/purecalc/io_specs/arrow/ut/test_spec.cpp
)

IF (NOT SANITIZER_TYPE)
    SRCS(
        yql/essentials/public/purecalc/io_specs/protobuf/ut/test_spec.cpp
    )
ENDIF()

END()
