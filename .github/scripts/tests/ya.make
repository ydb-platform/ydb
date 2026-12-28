PY3TEST(github-script-tests)

TEST_CWD(.)

PEERDIR(
    contrib/python/requests
)

DATA(
    arcadia/.github/scripts/cherry_pick_v2.py
    arcadia/.github/scripts/graph_compare.py
    arcadia/.github/scripts/tests/error_type_utils.py
    arcadia/.github/scripts/tests/mute/__init__.py
    arcadia/.github/scripts/tests/mute/mute_check.py
    arcadia/.github/scripts/tests/mute/mute_utils.py
    arcadia/.github/scripts/tests/transform_build_results.py
    arcadia/.github/workflows/cherry_pick_v2.yml
    arcadia/.github/workflows/collect_analytics_fast.yml
    arcadia/.github/workflows/pr_check.yml
    arcadia/.github/workflows/rebase.yml
    arcadia/.github/workflows/run_tests.yml
)

TEST_SRCS(
    conftest.py
    test_cherry_pick_v2.py
    test_directory_artifacts.py
    test_github_proxy_probe.py
    test_graph_compare.py
)

END()

RECURSE(mute/tests)
