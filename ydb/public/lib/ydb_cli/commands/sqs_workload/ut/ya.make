UNITTEST_FOR(ydb/public/lib/ydb_cli/commands/sqs_workload)

SRCS(
    sqs_workload_scenario_ut.cpp
)

PEERDIR(
    ydb/public/lib/ydb_cli/commands
    ydb/public/lib/ydb_cli/commands/sqs_workload
)

ENV(AWS_EC2_METADATA_DISABLED="true")

END()
