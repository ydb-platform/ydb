PY3TEST(github-metrics-tests)

TEST_CWD(.)

DATA(
    arcadia/.github/scripts/utils/metrics/monitor_resources.py
    arcadia/.github/scripts/utils/tests/_paths.py
)

TEST_SRCS(
    test_monitor_resources.py
)

END()
