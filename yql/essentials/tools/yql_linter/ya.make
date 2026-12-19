IF (NOT EXPORT_CMAKE OR NOT OPENSOURCE OR OPENSOURCE_PROJECT != "yt")
    YQL_PREBUILT_PROGRAM(yql_linter)
    IF (NOT OPENSOURCE AND NOT BUILD_YQL_FROM_SOURCES)
        INCLUDE(${ARCADIA_ROOT}/yql/resources.inc)
    ENDIF()
    PEERDIR(
        library/cpp/getopt
        yql/essentials/public/fastcheck/impl
        library/cpp/colorizer
    )
    SRCS(
        yql_linter.cpp
    )
    END()

ENDIF()
