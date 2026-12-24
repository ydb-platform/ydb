PY3TEST(github-cpp-format-tests)

TEST_CWD(.)

DATA(
    arcadia/.github/scripts/cpp_format/format.py
)

TEST_SRCS(
    test_format.py
)

END()
