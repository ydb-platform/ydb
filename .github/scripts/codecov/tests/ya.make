PY3TEST(github-codecov-tests)

TEST_CWD(.)

PEERDIR(
    build/platform/nodejs/24.22.1
    contrib/python/PyYAML
    library/python/testing/yatest_common
)

DATA(
    arcadia/.github/actions/run_clang_codecov/action.yaml
    arcadia/.github/codecov.yml
    arcadia/.github/scripts/codecov
    arcadia/.github/workflows/cpp_codecov.yml
    arcadia/.github/workflows/cpp_codecov_checks.yml
)

TEST_SRCS(
    conftest.py
    test_check_patch_coverage.py
    test_helpers.py
    test_javascript.py
    test_run_coverage.py
    test_upload_coverage.py
    test_workflow_scope.py
)

END()
