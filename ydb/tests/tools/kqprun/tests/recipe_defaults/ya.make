PY3TEST()

STYLE_PYTHON()

TEST_SRCS(test_recipe_defaults.py)

PEERDIR(
    ydb/public/sdk/python/enable_v3_new_behavior
    ydb/tests/oss/ydb_sdk_import
)

DEPENDS(
    ydb/tests/tools/kqprun
    ydb/tests/tools/kqprun/recipe
)

USE_RECIPE(ydb/tests/tools/kqprun/recipe/kqprun_recipe)

SIZE(MEDIUM)

END()
