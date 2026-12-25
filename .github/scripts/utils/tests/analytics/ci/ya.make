PY3TEST(github-ci-analytics-tests)

TEST_CWD(.)

PEERDIR(
    contrib/python/PyYAML
)

DATA(
    arcadia/.github/actions/build_and_test_ya/action.yml
    arcadia/.github/config/runners_footprints.yml
    arcadia/.github/scripts/utils/analytics/collector
    arcadia/.github/scripts/utils/analytics/github_actions
)

TEST_SRCS(
    conftest.py
    test_ci_metrics.py
    test_export_github_job_metrics.py
    test_export_runner_capacity.py
    test_runner_info.py
    test_taxonomy_docs.py
    test_test_counts.py
    test_ya_evlog_phases.py
)

END()
