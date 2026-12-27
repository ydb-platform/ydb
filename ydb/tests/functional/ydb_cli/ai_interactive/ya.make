PROGRAM(ydb)

SRCS(
    main.cpp
)

PEERDIR(
    ydb/public/lib/ydb_cli/commands
    ydb/public/lib/ydb_cli/commands/interactive/common
)

INCLUDE(${ARCADIA_ROOT}/ydb/public/lib/ydb_cli/commands/interactive/ai/tools/docs_generate/ya.make.inc)

END()
