PY3_LIBRARY()

STYLE_PYTHON()

PY_SRCS(
    kikimr_metrics.py
)

PEERDIR(
    contrib/python/requests
    contrib/python/six
    library/python/retry
)

END()
