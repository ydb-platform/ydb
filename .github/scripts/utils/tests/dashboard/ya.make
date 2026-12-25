PY3TEST(github-dashboard-tests)

TEST_CWD(.)

PEERDIR(
    contrib/python/PyYAML
)

DATA(
    arcadia/.github/config/runners_footprints.yml
    arcadia/.github/scripts/utils/dashboard/runner_footprint.py
    arcadia/.github/scripts/utils/dashboard/test_metrics
    arcadia/.github/scripts/utils/tests/_paths.py
)

TEST_SRCS(
    test_cpu_recommendations.py
    test_dashboard_js_embed.py
    test_fetch_build_dashboard.py
    test_headline_stats.py
    test_report_evlog_join.py
    test_runner_footprint.py
    test_ya_make_requirements.py
)

END()
