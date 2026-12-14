PY3_LIBRARY()

STYLE_PYTHON()

PY_SRCS(
    kikimr_metrics.py
)

PEERDIR(
    contrib/python/requests
)

END()
