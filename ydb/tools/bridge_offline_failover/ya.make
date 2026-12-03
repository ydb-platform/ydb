PY3_PROGRAM(bridge_offline_failover)

PY_MAIN(bridge_offline_failover:main)

PY_SRCS(
    TOP_LEVEL
    bridge_offline_failover.py
)

END()

RECURSE_FOR_TESTS(
    ut
)
