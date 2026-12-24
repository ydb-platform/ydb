PY3_LIBRARY()

STYLE_PYTHON()

PY_SRCS(
    __init__.py
    checkpoints.py
    exactly_once.py
    partition_growth.py
    read_from.py
    streamlookup.py
)

PEERDIR(
    library/python/monlib
    ydb/public/sdk/python
    ydb/public/sdk/python/enable_v3_new_behavior
    ydb/tests/stress/common
)

END()
