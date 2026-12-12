PROGRAM(ydb-core-control-generated-codegen)

SRCS(
    main.cpp
)

PEERDIR(
    contrib/libs/jinja2cpp
    ydb/core/protos/immediate_controls
    ydb/core/protos/tablet
)

END()
