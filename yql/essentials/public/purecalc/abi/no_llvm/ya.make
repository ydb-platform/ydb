YQL_INTERNALIZED_LIBRARY(purecalc_no_llvm_abi)

IF (NOT OPENSOURCE AND NOT BUILD_YQL_FROM_SOURCES)
    INCLUDE(${ARCADIA_ROOT}/yql/resources.inc)
ENDIF()

PEERDIR(
    yql/essentials/public/purecalc/abi/impl/no_llvm
)

END()
