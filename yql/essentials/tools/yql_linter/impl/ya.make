IF (NOT EXPORT_CMAKE OR NOT OPENSOURCE OR OPENSOURCE_PROJECT != "yt")
    PROGRAM(yql_linter)

    PEERDIR(
        yql/essentials/public/fastcheck/impl
    )

    INCLUDE(../ya.make.inc)

    END()
ENDIF()
