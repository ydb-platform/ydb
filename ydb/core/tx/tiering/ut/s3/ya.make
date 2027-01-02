UNITTEST_FOR(ydb/core/tx/tiering)

NO_CHECK_IMPORTS()

DATA(arcadia/ydb/core/tx/tiering/ut/s3/docker-compose.yml)
ENV(COMPOSE_PROJECT_NAME=tierings3)
ENV(TZ="UTC+13")

IF (AUTOCHECK)
    # Temporarily disable these tests due to infrastructure incompatibility
    SKIP_TEST("DEVTOOLSUPPORT-44637")

    # Split tests to chunks only when they're running on different machines with distbuild,
    # otherwise this directive will slow down local test execution.
    # Look through DEVTOOLSSUPPORT-39642 for more information.
    FORK_SUBTESTS()

    # TAG and REQUIREMENTS are copied from: https://docs.yandex-team.ru/devtools/test/environment#docker-compose
    TAG(
        ya:external
        ya:force_sandbox
        ya:fat
    )

    REQUIREMENTS(
        cpu:4
        container:4467981730
        dns:dns64
    )
ENDIF()

ENV(COMPOSE_HTTP_TIMEOUT=1200)  # during parallel tests execution there could be huge disk io, which triggers timeouts in docker-compose
INCLUDE(${ARCADIA_ROOT}/library/recipes/docker_compose/recipe.inc)

IF (OPENSOURCE)
    IF (SANITIZER_TYPE)
        # Too huge for precommit check with sanitizers
        SIZE(LARGE)
    ELSE()
        # Including of docker_compose/recipe.inc automatically converts these tests into LARGE,
        # which makes it impossible to run them during precommit checks on Github CI.
        # Next several lines forces these tests to be MEDIUM. To see discussion, visit YDBOPS-8928.
        SIZE(MEDIUM)
    ENDIF()
    SET(TEST_TAGS_VALUE)
    SET(TEST_REQUIREMENTS_VALUE)

    # This requirement forces tests to be launched consequently,
    # otherwise CI system would be overloaded due to simultaneous launch of many Docker containers.
    # See DEVTOOLSSUPPORT-44103, YA-1759 for details.
    TAG(ya:not_autocheck)
    REQUIREMENTS(cpu:4)
ENDIF()

SRCS(
    olap_tiering_s3_secrets_ut.cpp
)

PEERDIR(
    library/cpp/getopt
    library/cpp/regex/pcre
    library/cpp/svnversion
    library/cpp/testing/common
    library/cpp/testing/unittest
    ydb/core/kqp/ut/common
    ydb/core/kqp/ut/olap/helpers
    ydb/core/testlib/default
    ydb/core/tx
    ydb/core/tx/columnshard
    ydb/core/tx/columnshard/hooks/testing
    ydb/core/tx/columnshard/test_helper
    ydb/library/actors/core
    ydb/library/aws_init
    ydb/public/lib/yson_value
    ydb/public/sdk/cpp/src/client/types/operation
    ydb/services/metadata
    yql/essentials/sql/pg_dummy
)

DEPENDS(
    library/recipes/docker_compose/bin
)

YQL_LAST_ABI_VERSION()

END()
