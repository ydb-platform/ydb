RECURSE(
    build_profiles
)

IF(OPENSOURCE AND OS_LINUX)
    RECURSE_ROOT_RELATIVE(.github/scripts)
ENDIF()
