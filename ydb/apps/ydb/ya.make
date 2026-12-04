PROGRAM(ydb)

IF(BUILD_TYPE == RELEASE)
    STRIP()
ENDIF()

IF (OS_LINUX)
    ENABLE(LINKER_ICF)
ENDIF()

IF (OS_WINDOWS)
    CFLAGS(
        -DUNICODE
        -D_UNICODE
    )
ENDIF()

SRCS(
    main.cpp
)

PEERDIR(
    ydb/apps/ydb/commands
)

RESOURCE(
    ydb/apps/ydb/version.txt version.txt
)

IF (NOT USE_SSE4 AND NOT OPENSOURCE)
    # contrib/libs/glibasm can not be built without SSE4
    # Replace it with contrib/libs/asmlib which can be built this way.
    DISABLE(USE_ASMLIB)
    PEERDIR(
        contrib/libs/asmlib
    )
ENDIF()

END()

IF (OS_LINUX AND USE_SSE4 != "no")
    RECURSE_FOR_TESTS(
        experimental/ydb
        ut
    )
ENDIF()
