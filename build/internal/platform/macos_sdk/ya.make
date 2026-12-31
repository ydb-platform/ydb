RESOURCES_LIBRARY()

# macOS SDK from Command Line Tools for Xcode 26.4.1
DECLARE_EXTERNAL_RESOURCE(MACOS_SDK sbr:11861342345)

IF (USE_STL_SYSTEM)
    IF (IWYU == "yes")
        CFLAGS(GLOBAL -nostdinc++ GLOBAL -I$MACOS_SDK_RESOURCE_GLOBAL/usr/include/c++/v1)
    ELSE()
        CFLAGS(GLOBAL -isystem$MACOS_SDK_RESOURCE_GLOBAL/usr/include/c++/v1)
    ENDIF()
    CFLAGS(
        GLOBAL -F$MACOS_SDK_RESOURCE_GLOBAL/System/Library/Frameworks
    )
    LDFLAGS(
        -F$MACOS_SDK_RESOURCE_GLOBAL/System/Library/Frameworks
    )
ENDIF()

END()
