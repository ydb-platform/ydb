#include "sqs_workload_write_scenario.h"
#include "http_client.h"
#include "sqs_workload_writer.h"

namespace NYdb::NConsoleClient {

    int TSqsWorkloadWriteScenario::Run(const TClientCommand::TConfig& config) {
        InitStatsCollector(WorkersCount, 0);
        InitAwsSdk();
        auto result = RunScenario(config);
        DestroyAwsSdk();
        return result;
    }

    int TSqsWorkloadWriteScenario::RunScenario(const TClientCommand::TConfig& config) {
        InitMeasuringHttpClient(StatsCollector);
        InitSqsClient(config);

        auto queueUrl = GetQueueUrl(Topic, Consumer, QueueName);
        if (queueUrl.empty()) {
            DestroySqsClient();
            return EXIT_FAILURE;
        }

        TSqsWorkloadWriterParams params{
            .TotalSec = TotalSec,
            .QueueUrl = queueUrl,
            .AwsAccessKeyId = AwsAccessKeyId,
            .AwsSessionToken = AwsSessionToken,
            .AwsSecretKey = AwsSecretKey,
            .Log = Log,
            .Mutex = Mutex,
            .FinishedCond = FinishedCond,
            .StartedCount = StartedCount,
            .ErrorFlag = ErrorFlag,
            .SqsClient = SqsClient,
            .StatsCollector = StatsCollector,
            .MaxUniqueMessages = MaxUniqueMessages,
            .BatchSize = BatchSize,
            .WorkersCount = WorkersCount,
            .GroupsAmount = GroupsAmount,
            .MessageSize = MessageSize,
        };

        RunSqsWorkload(params, TSqsWorkloadWriter::RunLoop);

        DestroySqsClient();

        if (AnyErrors() || params.StatsCollector->GetTotalWriteMessages() == 0) {
            return EXIT_FAILURE;
        }

        return EXIT_SUCCESS;
    }

} // namespace NYdb::NConsoleClient
