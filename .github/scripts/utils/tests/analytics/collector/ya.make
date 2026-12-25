PY3TEST(github-collector-tests)

TEST_CWD(.)

DATA(
    arcadia/.github/scripts/utils/analytics/collector
)

TEST_SRCS(
    test_client.py
)

END()
