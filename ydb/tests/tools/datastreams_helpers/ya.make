PY23_LIBRARY()

STYLE_PYTHON()

PY_SRCS(
    control_plane.py
    data_plane.py
    test_yds_base.py
)

PEERDIR(
    ydb/public/sdk/python
    ydb/public/api/grpc/draft
    ydb/public/api/protos
    ydb/tests/library
)

END()
