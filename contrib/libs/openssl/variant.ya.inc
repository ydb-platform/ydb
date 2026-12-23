# The OpenSSL 3 import has assembly only for Linux x86-64 and AArch64.
# Keep the existing OpenSSL 1.1.1 build for other platforms and CMake exports.
SET(OPENSSL_VARIANT quictls)
IF (USE_SYSTEM_OPENSSL)
    SET(OPENSSL_VARIANT system)
ELSEIF (OS_LINUX AND NOT EXPORT_CMAKE)
    IF (ARCH_X86_64 OR ARCH_AARCH64)
        SET(OPENSSL_VARIANT openssl3)
    ENDIF()
ENDIF()
