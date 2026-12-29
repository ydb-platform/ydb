PY3TEST()

SIZE(MEDIUM)

IF (SANITIZER_TYPE)
    FORK_SUBTESTS()
    SPLIT_FACTOR(16)
ENDIF()

TEST_SRCS(
    test_simulator.py
)

DEPENDS(
    ydb/core/kqp/runtime/scheduler/ut/simulator
    ydb/core/kqp/runtime/scheduler/ut/simulator/api
)

END()
