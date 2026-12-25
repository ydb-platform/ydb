PY3TEST(github-mute-tests)

TEST_CWD(.)

PEERDIR(
    contrib/python/requests
    ydb/public/sdk/python
)

DATA(
    arcadia/.github/config/mute_config.json
    arcadia/.github/scripts/analytics/flaky_tests_history.py
    arcadia/.github/scripts/analytics/ydb_wrapper.py
    arcadia/.github/scripts/github_issue_utils.py
    arcadia/.github/scripts/tests/get_diff_lines_of_file.py
    arcadia/.github/scripts/tests/mute
)

TEST_SRCS(
    conftest.py
    test_flaky_tests_history_resume.py
    test_stable_branch_grace.py
)

END()
