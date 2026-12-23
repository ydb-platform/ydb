#pragma once

#include <util/system/platform.h>

#if defined(__ANDROID__)
#   include "curl_config-android.h"
#elif defined(__IOS__)
#   include "curl_config-ios.h"
#elif defined(__APPLE__)
#   include "curl_config-osx.h"
#elif defined(_MSC_VER)
#   include "curl_config-win.h"
#elif defined(__FreeBSD__) && (defined(__x86_64__) || defined(_M_X64))
#   include "curl_config-freebsd-x86_64.h"
#else
#   include "curl_config-linux.h"
#endif

#if defined(_musl_)
#   include "curl_config-musl.h"
#endif

#if defined(__i686__) || defined(_M_IX86) || defined(__arm__) || defined(__ARM__)
#   include "curl_config-x32.h"
#endif

#if defined(__x86_64__) || defined(_M_X64) || defined(__aarch64__) || defined(_M_ARM64) || defined(__powerpc64__)
#   include "curl_config-x64.h"
#endif

// Bundled ngtcp2 uses quictls APIs absent from upstream OpenSSL.
#if defined(ARCADIA_CURL_DISABLE_HTTP3)
#   undef USE_NGHTTP3
#   undef USE_NGTCP2
#   undef USE_NGTCP2_CRYPTO_QUICTLS
#endif

// Do not misrepresent host on Android and iOS.
#undef OS
#define OS "arcadia"

// c-ares resolver is known to be buggy.
//
// There is no way to configure it properly without a JVM on Android,
// because Android lacks traditional resolv.conf.
//
// For standalone Android programs, it is impossible
// to contact ConnectionManager outside the JVM; this breaks c-ares DNS resolution.
// As we can not distinguish builds of Android apps from standalone Android programs.
//
// During mapkit experiments, c-ares was adding about 10ms to each query timespan.
//
//
// On Linux it caches /etc/resolv.conf contents and does not invalidate it properly

#if defined(ARCADIA_CURL_DNS_RESOLVER_ARES)
    #define USE_ARES
#elif defined(ARCADIA_CURL_DNS_RESOLVER_MULTITHREADED)
    #undef USE_ARES
    #if defined(_MSC_VER)
        #define USE_THREADS_WIN32 1
    #else
        #define USE_THREADS_POSIX 1
    #endif
#elif defined(ARCADIA_CURL_DNS_RESOLVER_SYNCHRONOUS)
    #undef USE_ARES
    #undef USE_THREADS_POSIX
    #undef USE_THREADS_WIN32
#else
    #error "No dns resolver is specified or resolver specification is wrong"
#endif
