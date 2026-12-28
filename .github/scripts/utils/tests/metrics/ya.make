PY3TEST(github-metrics-tests)

TEST_CWD(.)

DATA(
    arcadia/.github/scripts/utils/metrics/monitor_resources.py
)

TEST_SRCS(
    conftest.py
    test_monitor_resources.py
)

END()
