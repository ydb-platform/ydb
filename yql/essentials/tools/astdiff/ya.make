YQL_PREBUILT_PROGRAM(astdiff)

IF (NOT OPENSOURCE AND NOT BUILD_YQL_FROM_SOURCES)
    INCLUDE(${ARCADIA_ROOT}/yql/resources.inc)
ENDIF()

SRCS(
    astdiff.cpp
)

PEERDIR(
    library/cpp/getopt
    library/cpp/svnversion
    yql/essentials/ast
    yql/essentials/utils/backtrace

    contrib/libs/dtl
)

END()
