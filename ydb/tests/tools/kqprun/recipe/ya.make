PY3_PROGRAM(kqprun_recipe)

STYLE_PYTHON()

PY_SRCS(__main__.py)

RESOURCE(
    ${ARCADIA_ROOT}/ydb/tests/tools/kqprun/configuration/app_config.conf kqprun/default_app_config.conf
)

PEERDIR(
    library/python/port_manager
    library/python/resource
    library/python/testing/recipe
    library/python/testing/yatest_common
    library/recipes/common
    ydb/tests/library
)

END()
