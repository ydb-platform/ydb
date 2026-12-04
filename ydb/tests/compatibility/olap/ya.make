PY3TEST()
INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)

FORK_TEST_FILES()
FORK_TESTS()
FORK_SUBTESTS()
SPLIT_FACTOR(10)

TEST_SRCS(
    test_bloom_index.py
    test_min_max_index.py
    test_rename_table.py
    test_compression.py
<<<<<<< HEAD
=======
    test_cut_history.py
    test_deferred_portion_loading.py
>>>>>>> 00d3f07dd4e (CS fast start: C12: enable deferred portion loading by default (#61638))
    test_encoding.py
    test_tiering.py
    test_ttl_types.py
)

SIZE(LARGE)
REQUIREMENTS(cpu:4)
INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
INCLUDE(${ARCADIA_ROOT}/ydb/tests/tools/s3_recipe/recipe.inc)

DEPENDS(
    ydb/tests/library/compatibility/binaries
)

PEERDIR(
    contrib/python/boto3
    ydb/tests/library
    ydb/tests/library/compatibility
)

END()
