PY3TEST()

SIZE(SMALL)

TEST_SRCS(
    test_bridge_rejoin.py
    test_fault_engine.py
    test_local_process.py
    test_orchestrator_api.py
    test_tablet_targets.py
)

PEERDIR(
    ydb/tests/stability/nemesis
    contrib/python/pytest
    contrib/python/Flask
)

END()
