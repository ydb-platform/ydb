UNITTEST()

SRCS(
    fastcheck_ut.cpp
    linter_ut.cpp
    linter_udf_ut.cpp
    public_ut.cpp
)

IF (NOT OPENSOURCE AND NOT BUILD_YQL_FROM_SOURCES)
    CFLAGS(-DYQL_FASTCHECK_PREBUILT)
ENDIF()

PEERDIR(
    yql/essentials/public/fastcheck
)

END()
