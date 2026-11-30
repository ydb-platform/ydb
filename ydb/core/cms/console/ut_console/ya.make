UNITTEST_FOR(ydb/core/cms/console)

FORK_SUBTESTS()

# This test executable exceeds DWARF32 relocation limits.
IF (OS_LINUX)
    LDFLAGS(-Wl,--strip-debug)
ENDIF()

SIZE(MEDIUM)
IF (SANITIZER_TYPE)
    REQUIREMENTS(cpu:2)
ENDIF()

PEERDIR(
    library/cpp/getopt
    library/cpp/protobuf/util
    library/cpp/regex/pcre
    library/cpp/svnversion
    ydb/core/testlib/audit_helpers
    ydb/core/testlib/default
)

YQL_LAST_ABI_VERSION()

SRCS(
    console_ut_tenants.cpp
    console_ut_configs.cpp
    console_configs_provider_ut.cpp
    console_configs_delivery_ut.cpp
    ut_configs_subscriber.cpp
    console_handshake_ut.cpp
    feature_flags_configurator_ut.cpp
    immediate_controls_configurator_ut.cpp
    log_settings_configurator_ut.cpp
    modifications_validator_ut.cpp
    net_classifier_updater_ut.cpp
    jaeger_tracing_configurator_ut.cpp
)

END()

