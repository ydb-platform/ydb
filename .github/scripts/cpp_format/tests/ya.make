PY3TEST(github-cpp-format-tests)

TEST_CWD(.)

PEERDIR(build/platform/clang/clang-format)

ENV(YDB_CLANG_FORMAT=$CLANG_FORMAT_RESOURCE_GLOBAL/clang-format)

DATA(
    arcadia/.github/scripts/cpp_format/format.py
)

TEST_SRCS(
    test_format.py
)

END()
