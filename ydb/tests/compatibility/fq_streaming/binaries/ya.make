UNION()

# Keep a version predating #53046 even after #61080 is backported to stable-26-3.
SET(LEGACY_BUILD_CONFIG release)
IF(SANITIZER_TYPE == "address")
    SET(LEGACY_BUILD_CONFIG release-asan)
ENDIF()

RUN_PROGRAM(
    ydb/tests/library/compatibility/binaries/downloader download 26.3.1.30/${LEGACY_BUILD_CONFIG}/ydbd ydbd-26.3.1.30
    OUT_NOAUTO ydbd-26.3.1.30
)

END()
