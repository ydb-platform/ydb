PROGRAM(bridge_skipper)

SRCS(main.cpp)

PEERDIR(ydb/apps/bridge_skipper/service)

END()

RECURSE(
    acceptance
    config
    domain
    http
    runtime
    ydbd_mock
)
