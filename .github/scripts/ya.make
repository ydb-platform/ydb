PY3TEST(github-script-tests)

# Keep repository-relative __file__ paths usable for scripts and workflow fixtures.
TEST_CWD(.)

FORK_SUBTESTS()
SPLIT_FACTOR(4)

PEERDIR(
    build/platform/nodejs/24.22.1
    contrib/python/PyYAML
    contrib/python/requests
    library/python/testing/yatest_common
    ydb/public/sdk/python
)

DATA(
    arcadia/.github/actions
    arcadia/.github/codecov.yml
    arcadia/.github/config/runners_footprints.yml
    arcadia/.github/scripts
    arcadia/.github/workflows
)

TEST_SRCS(
    conftest.py
    codecov/tests/test_check_patch_coverage.py
    codecov/tests/test_helpers.py
    codecov/tests/test_javascript.py
    codecov/tests/test_run_coverage.py
    codecov/tests/test_upload_coverage.py
    codecov/tests/test_workflow_scope.py
    cpp_format/tests/test_format.py
    tests/mute/tests/test_flaky_tests_history_resume.py
    tests/mute/tests/test_stable_branch_grace.py
    tests/test_cherry_pick_v2.py
    tests/test_directory_artifacts.py
    tests/test_github_proxy_probe.py
    tests/test_graph_compare.py
    utils/tests/analytics/ci/test_ci_metrics.py
    utils/tests/analytics/ci/test_export_github_job_metrics.py
    utils/tests/analytics/ci/test_export_runner_capacity.py
    utils/tests/analytics/ci/test_runner_info.py
    utils/tests/analytics/ci/test_taxonomy_docs.py
    utils/tests/analytics/ci/test_test_counts.py
    utils/tests/analytics/ci/test_ya_evlog_phases.py
    utils/tests/analytics/collector/test_client.py
    utils/tests/dashboard/test_cpu_recommendations.py
    utils/tests/dashboard/test_dashboard_js_embed.py
    utils/tests/dashboard/test_fetch_build_dashboard.py
    utils/tests/dashboard/test_headline_stats.py
    utils/tests/dashboard/test_report_evlog_join.py
    utils/tests/dashboard/test_runner_footprint.py
    utils/tests/dashboard/test_ya_make_requirements.py
    utils/tests/metrics/test_monitor_resources.py
)

END()
