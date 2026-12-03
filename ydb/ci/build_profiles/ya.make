PY3TEST()

PY_SRCS(
    TOP_LEVEL
    build_profile.py
)

TEST_SRCS(test_build_profile.py)

PEERDIR(
    contrib/python/PyYAML
)

DATA(arcadia/ydb/ci/build_profiles/profiles.yaml)

END()
