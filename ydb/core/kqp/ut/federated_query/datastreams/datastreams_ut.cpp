#include "common.h"

#include <ydb/core/base/counters.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/kqp/common/events/script_executions.h>
#include <ydb/core/kqp/runtime/kqp_read_actor.h>
#include <ydb/core/kqp/script_executions/run_script_actor/kqp_run_script_actor.h>
#include <ydb/core/kqp/script_executions/table_queries/kqp_script_executions.h>
#include <ydb/core/kqp/ut/federated_query/common/common.h>
#include <ydb/core/tx/datashard/datashard.h>

#include <ydb/library/testlib/s3_recipe_helper/s3_recipe_helper.h>
#include <ydb/library/testlib/solomon_helpers/solomon_emulator_helpers.h>
#include <ydb/library/yql/providers/s3/actors/yql_s3_actors_factory_impl.h>

#include <fmt/format.h>

#include <atomic>

namespace NKikimr::NKqp {

using namespace fmt::literals;
using namespace NTestUtils;
using namespace NYdb;
using namespace NYdb::NQuery;
using namespace NFederatedQueryTest;

Y_UNIT_TEST_SUITE(KqpFederatedQueryDatastreams) {
    Y_UNIT_TEST_TWIN_F(ConsumerRewindStatisticsSurviveRestart, LocalClient, TStreamingTestFixture) {
        constexpr char topicName[] = "consumerRewindStatistics";
        constexpr char topicPath[] = "/Root/consumerRewindStatistics";
        constexpr char consumer[] = "test_consumer";
        // Both clients use this cluster so the test can restart the partition tablet.
        CreateTopic(topicName, std::nullopt, /* local */ true);
        const auto tabletClient = GetLocalFlatMsgBusPQClient();
        const auto description = tabletClient->Ls(topicPath);
        const auto& partitions = description->Record.GetPathDescription().GetPersQueueGroup().GetPartitions();
        UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 1);
        const ui64 tabletId = partitions[0].GetTabletId();

        WriteTopicMessages(topicName, { "first", "second", "third" }, 0, /* local */ true);

        NYdb::NTopic::TTopicClientSettings settings;
        settings.Database(TEST_DATABASE);
        if constexpr (LocalClient) {
            settings.CredentialsProviderFactory(NYql::CreateStructuredTokenCredentialsFactory()->Create(
                NYql::ComposeStructuredTokenJsonForTransientTokenAuth(NACLib::TUserToken(BUILTIN_ACL_ROOT, {}).SerializeAsString())));
        } else {
            settings.DiscoveryEndpoint(GetKikimrRunner()->GetEndpoint());
            settings.AuthToken(BUILTIN_ACL_ROOT);
        }
        const auto gateway = SetupRealPqGateway();
        const auto client = gateway->GetTopicClient(topicName, *PqGatewayDriver, settings);
        const auto describeConsumer = [&]() {
            return client->DescribeConsumer(consumer, { .IncludeStats = true, .IncludeGeneration = true }).GetValue(TEST_OPERATION_TIMEOUT);
        };

        const auto initial = describeConsumer();
        UNIT_ASSERT_C(initial.IsSuccess(), initial.Issues.ToOneLineString());
        const auto& initialPartitions = initial.Value.Partitions;
        UNIT_ASSERT_VALUES_EQUAL(initialPartitions.size(), 1);
        UNIT_ASSERT(initialPartitions[0].LastWriteTime);
        const auto writeTimestamp = *initialPartitions[0].LastWriteTime;
        UNIT_ASSERT_GT(writeTimestamp, TInstant::Zero());

        const auto checkStatistics = [&](ui64 committedOffset, i64 previousGeneration = 0) {
            i64 generation = 0;
            WaitFor(TDuration::Seconds(30), "Wait for consumer statistics after partition restart", [&](TString& error) {
                const auto result = describeConsumer();
                if (!result.IsSuccess()) {
                    error = result.Issues.ToOneLineString();
                    return false;
                }
                const auto& partitions = result.Value.Partitions;
                UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 1);
                const auto& partition = partitions[0];
                UNIT_ASSERT_VALUES_EQUAL(partition.PartitionId.Value, 0);
                UNIT_ASSERT(partition.Generation);
                generation = *partition.Generation;
                if (generation <= previousGeneration) {
                    error = TStringBuilder() << "Partition generation: " << generation << ", previous: " << previousGeneration;
                    return false;
                }
                UNIT_ASSERT(partition.StartOffset);
                UNIT_ASSERT(partition.EndOffset);
                UNIT_ASSERT(partition.LastWriteTime);
                UNIT_ASSERT(partition.CommittedOffset);
                UNIT_ASSERT_VALUES_EQUAL(*partition.StartOffset, 0);
                UNIT_ASSERT_VALUES_EQUAL(*partition.EndOffset, 3);
                UNIT_ASSERT_VALUES_EQUAL(*partition.LastWriteTime, writeTimestamp);
                UNIT_ASSERT_VALUES_EQUAL(*partition.CommittedOffset, committedOffset);
                return true;
            });
            return generation;
        };

        for (const ui64 committedOffset : { 3, 1 }) {
            // The initial commit and subsequent out-of-session rewind must both persist.
            const auto committed =
                client->CommitPosition(NFq::TMessageStreamPartitionId{ 0 }, consumer, committedOffset).GetValue(TEST_OPERATION_TIMEOUT);
            UNIT_ASSERT_C(committed.IsSuccess(), committed.Issues.ToOneLineString());
            const auto generation = checkStatistics(committedOffset);
            tabletClient->KillTablet(GetKikimrRunner()->GetTestServer(), tabletId);
            // No writes or reads may repopulate the statistics after either restart.
            checkStatistics(committedOffset, generation);
        }
    }

    Y_UNIT_TEST_F(CreateExternalDataSource, TStreamingTestFixture) {
        CreatePqSource("sourceName");

        // DataStreams is not allowed.
        ExecSchemeQuery(fmt::format(
                            R"sql(
                CREATE EXTERNAL DATA SOURCE `sourceName2` WITH (
                    SOURCE_TYPE="DataStreams",
                    LOCATION="{location}",
                    DATABASE_NAME="{database_name}",
                    AUTH_METHOD="NONE"
                );
            )sql", "location"_a = YDB_ENDPOINT, "database_name"_a = YDB_DATABASE), EStatus::SCHEME_ERROR);

        // "YdbTopics" is NOT a valid EDS source type for user creation.
        // It was an internal type that is now removed. Users should use "Ydb" instead.
        ExecSchemeQuery(fmt::format(
                            R"sql(
                CREATE EXTERNAL DATA SOURCE `sourceName2` WITH (
                    SOURCE_TYPE="{source_type}",
                    LOCATION="{location}",
                    DATABASE_NAME="{database_name}",
                    AUTH_METHOD="NONE"
                );
            )sql", "source_type"_a = "YdbTopics", "location"_a = YDB_ENDPOINT, "database_name"_a = YDB_DATABASE), EStatus::BAD_REQUEST);
    }

    Y_UNIT_TEST_F(CreateExternalDataSourceBasic, TStreamingTestFixture) {
        CreatePqSourceBasicAuth("sourceName");
    }

    Y_UNIT_TEST_F(FailedWithoutAvailableExternalDataSourcesYdb, TStreamingTestFixture) {
        SetupAppConfig().MutableQueryServiceConfig()->SetAllExternalDataSourcesAreAvailable(false);

        ExecSchemeQuery(fmt::format(
                            R"sql(
                CREATE EXTERNAL DATA SOURCE `sourceName` WITH (
                    SOURCE_TYPE="Ydb",
                    LOCATION="{location}",
                    DATABASE_NAME="{database_name}",
                    AUTH_METHOD="NONE"
                );
            )sql", "location"_a = YDB_ENDPOINT, "database_name"_a = YDB_DATABASE), EStatus::SCHEME_ERROR);
    }

    Y_UNIT_TEST_F(LegacyYdbTopicsInAvailableExternalDataSources, TStreamingTestFixture) {
        // Test backward compatibility: "YdbTopics" in available_external_data_sources config
        // should enable "Ydb" type (legacy config alias, not for EDS creation)
        auto& cfg = *SetupAppConfig().MutableQueryServiceConfig();
        cfg.AddAvailableExternalDataSources("YdbTopics");   // Legacy config value (ONLY YdbTopics, no "Ydb")
        cfg.SetAllExternalDataSourcesAreAvailable(false);

        const std::string sourceName = "sourceName";
        const auto topicName = MakeExternalName("topicName");
        CreateScopedTopic(topicName);

        // 1. Schema validation: Should succeed - "YdbTopics" in config enables "Ydb" type
        ExecSchemeQuery(fmt::format(
                            R"sql(
                CREATE EXTERNAL DATA SOURCE `{source}` WITH (
                    SOURCE_TYPE="Ydb",
                    LOCATION="{location}",
                    DATABASE_NAME="{database_name}",
                    AUTH_METHOD="NONE"
                );
            )sql", "source"_a = sourceName, "location"_a = YDB_ENDPOINT, "database_name"_a = YDB_DATABASE), EStatus::SUCCESS);

        // 2. Schema validation: Users CANNOT create EDS with SOURCE_TYPE="YdbTopics"
        ExecSchemeQuery(fmt::format(
                            R"sql(
                CREATE EXTERNAL DATA SOURCE `sourceName2` WITH (
                    SOURCE_TYPE="YdbTopics",
                    LOCATION="{location}",
                    DATABASE_NAME="{database_name}",
                    AUTH_METHOD="NONE"
                );
            )sql", "location"_a = YDB_ENDPOINT, "database_name"_a = YDB_DATABASE), EStatus::BAD_REQUEST);

        // 3. E2E smoke test: Full streaming workflow should work
        const auto scriptExecutionOperation = ExecScript(fmt::format(R"(
            SELECT * FROM `{source}`.`{topic}` WITH (
                STREAMING = "TRUE",
                FORMAT = "json_each_row",
                SCHEMA = (
                    key String NOT NULL,
                    value String NOT NULL
                )
            )
            LIMIT 2;
            )", "source"_a = sourceName, "topic"_a = topicName));

        WriteTopicMessages(topicName, {
                                          R"({"key": "key1", "value": "value1"})", R"({"key": "key1", "value": "value1"})",
                                      });
        CheckScriptResult(scriptExecutionOperation, 2, 2, [](TResultSetParser& result) {
            UNIT_ASSERT_VALUES_EQUAL(result.ColumnParser(0).GetString(), "key1");
            UNIT_ASSERT_VALUES_EQUAL(result.ColumnParser(1).GetString(), "value1");
        });
    }

    Y_UNIT_TEST_F(CheckAvailableExternalDataSourcesYdb, TStreamingTestFixture) {
        auto& cfg = *SetupAppConfig().MutableQueryServiceConfig();
        cfg.AddAvailableExternalDataSources("Ydb");
        cfg.SetAllExternalDataSourcesAreAvailable(false);

        CreatePqSource("sourceName");
    }

    Y_UNIT_TEST_F(ReadTopicEndpointValidation, TStreamingTestFixture) {
        constexpr char sourceName[] = "sourceName";
        CreatePqSource(sourceName);

        // Execute script without existing topic
        const auto scriptExecutionOperation = ExecAndWaitScript(fmt::format(R"(
            SELECT * FROM `{source}`.`topicName` WITH (STREAMING = "TRUE")
            )", "source"_a = sourceName), EExecStatus::Failed);

        const auto& status = scriptExecutionOperation.Status();
        UNIT_ASSERT_VALUES_EQUAL_C(scriptExecutionOperation.Status().GetStatus(), EStatus::GENERIC_ERROR, status.GetIssues().ToOneLineString());
        const auto& issues = status.GetIssues().ToString();
        UNIT_ASSERT_STRING_CONTAINS(issues, "Couldn't determine external YDB entity type");
        UNIT_ASSERT_STRING_CONTAINS(issues, "Describe path '/local/topicName' in external YDB database '/local'");
    }

    Y_UNIT_TEST_F(ReadTableOutsideConnectorDatabaseNames, TStreamingTestFixture) {
        auto& cfg = *SetupAppConfig().MutableQueryServiceConfig();
        cfg.AddAvailableExternalDataSources("Ydb");
        cfg.AddAvailableExternalDataSources("YdbTopics");
        cfg.SetAllExternalDataSourcesAreAvailable(false);
        auto& connector = *cfg.MutableGeneric()->MutableConnector();
        connector.AddDatabaseNames("test_db");
        connector.MutableEndpoint()->set_host("localhost");
        connector.MutableEndpoint()->set_port(1234);

        ExecExternalQuery(R"(
            CREATE TABLE regularTable (
                id String,
                PRIMARY KEY (id)
            );
        )");
        Y_DEFER {
            ExecExternalQuery(R"(DROP TABLE regularTable;)");
        };
        CreatePqSource("sourceName");

        const auto operation = ExecAndWaitScript("SELECT * FROM `sourceName`.`regularTable`;", EExecStatus::Failed);
        const auto& status = operation.Status();
        UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::GENERIC_ERROR, status.GetIssues().ToOneLineString());
        UNIT_ASSERT_STRING_CONTAINS(status.GetIssues().ToString(), "database is not configured for connector table access");
    }

    Y_UNIT_TEST_F(ReadTopic, TStreamingTestFixture) {
        auto& cfg = *SetupAppConfig().MutableQueryServiceConfig();
        cfg.AddAvailableExternalDataSources("Ydb");
        cfg.SetAllExternalDataSourcesAreAvailable(false);

        const std::string sourceName = "sourceName";
        const auto topicName = MakeExternalName("topicName");
        ui32 partitionCount = 10;

        CreateScopedTopicExt(topicName, NTopic::TCreateTopicSettings().PartitioningSettings(partitionCount, partitionCount));

        CreatePqSource(sourceName);

        const auto scriptExecutionOperation = ExecScript(fmt::format(R"(
            SELECT * FROM `{source}`.`{topic}` WITH (
                STREAMING = "TRUE",
                FORMAT = "json_each_row",
                SCHEMA = (
                    key String NOT NULL,
                    value String NOT NULL
                )
            )
            LIMIT {partition_count};
            )", "source"_a = sourceName, "topic"_a = topicName, "partition_count"_a = partitionCount));

        for (ui32 i = 0; i < partitionCount; ++i) {
            WriteTopicMessage(topicName, R"({"key": "key1", "value": "value1"})", i);
        }

        CheckScriptResult(scriptExecutionOperation, 2, partitionCount, [](TResultSetParser& result) {
            UNIT_ASSERT_VALUES_EQUAL(result.ColumnParser(0).GetString(), "key1");
            UNIT_ASSERT_VALUES_EQUAL(result.ColumnParser(1).GetString(), "value1");
        });

        // Test batch query (table mode) for topics
        const auto batchResults = ExecQuery(fmt::format(R"(
            SELECT * FROM `{source}`.`{topic}` WITH (
                FORMAT = "json_each_row",
                SCHEMA = (
                    key String NOT NULL,
                    value String NOT NULL
                )
            );
        )", "source"_a = sourceName, "topic"_a = topicName));
        CheckScriptResult(batchResults[0], 2, partitionCount, [](TResultSetParser& result) {
            UNIT_ASSERT_VALUES_EQUAL(result.ColumnParser(0).GetString(), "key1");
            UNIT_ASSERT_VALUES_EQUAL(result.ColumnParser(1).GetString(), "value1");
        });
    }

    Y_UNIT_TEST_F(CreateYdbExternalDataSourceFailedWithoutYdbInConfig, TStreamingTestFixture) {
        auto& cfg = *SetupAppConfig().MutableQueryServiceConfig();
        cfg.AddAvailableExternalDataSources("ObjectStorage");
        cfg.SetAllExternalDataSourcesAreAvailable(false);

        ExecSchemeQuery(fmt::format(
                            R"sql(
                CREATE EXTERNAL DATA SOURCE `sourceName` WITH (
                    SOURCE_TYPE="Ydb",
                    LOCATION="{location}",
                    DATABASE_NAME="{database_name}",
                    AUTH_METHOD="NONE"
                );
            )sql", "location"_a = YDB_ENDPOINT, "database_name"_a = YDB_DATABASE), EStatus::SCHEME_ERROR);
    }

    Y_UNIT_TEST_F(ReadTopicBasicNewSecrets, TStreamingWithSchemaSecretsTestFixture) {
        TestReadTopicBasic("-with-new-secret");
    }

    Y_UNIT_TEST_F(ReadTopicBasicOldSecrets, TStreamingTestFixture) {
        TestReadTopicBasic("-with-old-secret");
    }

    Y_UNIT_TEST_F(ReadTopicExplainBasic, TStreamingTestFixture) {
        const std::string sourceName = "sourceName";
        const auto topicName = MakeExternalName("topicName");
        CreateScopedTopic(topicName);

        CreatePqSourceBasicAuth(sourceName);

        const auto result =
            GetQueryClient()
                ->ExecuteQuery(fmt::format(R"(SELECT * FROM `{source}`.`{topic}` WITH (STREAMING = "TRUE"))", "source"_a = sourceName,
                                   "topic"_a = topicName), TTxControl::NoTx(), TExecuteQuerySettings().ExecMode(EExecMode::Explain))
                .ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

        const auto& stats = result.GetStats();
        UNIT_ASSERT(stats);

        const auto& plan = stats->GetPlan();
        UNIT_ASSERT(plan);
        UNIT_ASSERT_STRING_CONTAINS(*plan, sourceName);

        const auto& ast = stats->GetAst();
        UNIT_ASSERT(ast);
        UNIT_ASSERT_STRING_CONTAINS(*ast, sourceName);
    }

    Y_UNIT_TEST_F(InsertTopicBasic, TStreamingTestFixture) {
        SetupAppConfig().MutableQueryServiceConfig()->SetProgressStatsPeriodMs(1000);

        const std::string sourceName = "sourceName";
        const auto inputTopicName = MakeExternalName("inputTopicName");
        const auto outputTopicName = MakeExternalName("outputTopicName");
        const std::string tableName = "tableName";

        CreateScopedTopic(outputTopicName);
        CreateScopedTopic(inputTopicName);

        CreatePqSourceBasicAuth(sourceName);

        const auto scriptExecutionOperation = ExecScript(fmt::format(R"(
            $input = SELECT key, value FROM `{source}`.`{input_topic}` WITH (
                STREAMING = "TRUE",
                FORMAT = "json_each_row",
                SCHEMA = (
                    key String NOT NULL,
                    value String NOT NULL
                )
            );
            INSERT INTO `{source}`.`{output_topic}`
                SELECT key || value FROM $input;
            )", "source"_a = sourceName, "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName));

        WriteTopicMessage(inputTopicName, R"({"key": "key1", "value": "value1"})");
        ReadTopicMessage(outputTopicName, "key1value1");

        WaitFor(TDuration::Seconds(5), "operation AST", [&](TString& error) {
            const auto& operation = GetScriptExecutionOperation(scriptExecutionOperation);
            const auto& metadata = operation.Metadata();
            if (const auto& ast = metadata.ExecStats.GetAst()) {
                UNIT_ASSERT_STRING_CONTAINS(*ast, sourceName);
                return true;
            }

            error = TStringBuilder() << "AST is not available, status: " << metadata.ExecStatus;
            return false;
        });

        CancelScriptExecution(scriptExecutionOperation);
    }

    Y_UNIT_TEST_F(ReadTopicWithColumnOrder, TStreamingTestFixture) {
        constexpr char topicName[] = "readTopicWithColumnOrder";
        CreateScopedTopic(topicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        const auto op = ExecScript(fmt::format(R"(
            PRAGMA OrderedColumns;
            SELECT * FROM `{source}`.`{topic}` WITH (
                STREAMING = "TRUE",
                FORMAT = "json_each_row",
                SCHEMA (
                    key String NOT NULL,
                    value String NOT NULL
                )
            ) LIMIT 1;

            SELECT * FROM `{source}`.`{topic}` WITH (
                STREAMING = "TRUE",
                FORMAT = "json_each_row",
                SCHEMA (
                    value String NOT NULL,
                    key String NOT NULL
                )
            ) LIMIT 1;
            )", "source"_a = pqSourceName, "topic"_a = topicName));

        WriteTopicMessage(topicName, R"({"key":"key1", "value": "value1"})");

        CheckScriptResult(op, 2, 1, [](TResultSetParser& result) {
            UNIT_ASSERT_VALUES_EQUAL(result.ColumnParser(0).GetString(), "key1");
            UNIT_ASSERT_VALUES_EQUAL(result.ColumnParser(1).GetString(), "value1");
        }, 0);

        CheckScriptResult(op, 2, 1, [](TResultSetParser& result) {
            UNIT_ASSERT_VALUES_EQUAL(result.ColumnParser(0).GetString(), "value1");
            UNIT_ASSERT_VALUES_EQUAL(result.ColumnParser(1).GetString(), "key1");
        }, 1);
    }

    Y_UNIT_TEST_F(ReadTopicWithDefaultSchema, TStreamingTestFixture) {
        constexpr char topicName[] = "readTopicWithDefaultSchema";
        CreateScopedTopic(topicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        const auto op = ExecScript(fmt::format(R"(
            PRAGMA OrderedColumns;
            SELECT * FROM `{source}`.`{topic}` WITH (STREAMING = "TRUE") LIMIT 1;
            )", "source"_a = pqSourceName, "topic"_a = topicName));

        WriteTopicMessage(topicName, R"({"key":"key1", "value": "value1"})");

        CheckScriptResult(op, 1, 1, [](TResultSetParser& result) {
            UNIT_ASSERT_VALUES_EQUAL(result.ColumnParser(0).GetString(), R"({"key":"key1", "value": "value1"})");
        });
    }

    Y_UNIT_TEST_TWIN_F(RestoreScriptPhysicalGraphBasic, ModernChannels, TStreamingTestFixture) {
        SetupAppConfig().MutableFeatureFlags()->SetDisablePgCompatibility(true);
        DqChannelsVersion = ModernChannels ? 2 : 1;
        const auto writeBucket = TStringBuilder() << Name_ << "test_bucket";
        CreateBucket(writeBucket);

        const auto topicName = TStringBuilder() << Name_ << "Topic";
        CreateScopedTopic(topicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char s3SinkName[] = "s3Sink";
        CreateS3Source(writeBucket, s3SinkName);

        const auto executeQuery = [&](TScriptQuerySettings settings) {
            const auto& [executionId, operationId] = ExecScriptNative(fmt::format(R"(
                PRAGMA ydb.OptValidateStreamingCheckpoints = "FALSE";
                INSERT INTO `{s3_sink}`.`folder/` WITH (FORMAT = "json_each_row")
                SELECT * FROM `{source}`.`{topic}` WITH (
                    STREAMING = "TRUE",
                    FORMAT = "json_each_row",
                    SCHEMA = (
                        key String NOT NULL,
                        value String NOT NULL
                    )
                ) LIMIT 1;)", "s3_sink"_a = s3SinkName, "source"_a = pqSourceName, "topic"_a = topicName), settings);

            WriteTopicMessage(topicName, R"({"key": "key1", "value": "value1"})");
            WaitScriptExecution(operationId);

            return executionId;
        };

        const auto executionId = executeQuery({ .SaveState = true });
        const std::string sampleResult = "{\"key\":\"key1\",\"value\":\"value1\"}\n";
        UNIT_ASSERT_VALUES_EQUAL(GetAllObjects(writeBucket), sampleResult);

        ExecQuery(fmt::format(R"(
            DROP EXTERNAL DATA SOURCE `{s3_sink}`;
            DROP EXTERNAL DATA SOURCE `{pq_source}`;)", "s3_sink"_a = s3SinkName, "pq_source"_a = pqSourceName));

        auto graph = LoadPhysicalGraph(executionId);
        UNIT_ASSERT(graph.GetCompiledWithPgCompatibilityDisabled());
        executeQuery({ .SaveState = true, .PhysicalGraph = std::move(graph) });
        UNIT_ASSERT_VALUES_EQUAL(GetAllObjects(writeBucket), TStringBuilder() << sampleResult << sampleResult);
    }

    Y_UNIT_TEST_TWIN_F(RestoreScriptPhysicalGraphGroupByHop, ModernChannels, TStreamingTestFixture) {
        DqChannelsVersion = ModernChannels ? 2 : 1;
        const auto sourceTopicName = TStringBuilder() << Name_ << "TopicSource";
        const auto sinkTopicName = TStringBuilder() << Name_ << "TopicSink";
        CreateScopedTopic(sourceTopicName);
        CreateScopedTopic(sinkTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        std::vector<std::string> expectedMessages;
        const auto executeQuery = [&](TScriptQuerySettings settings) {
            const auto& [executionId, operationId] = ExecScriptNative(fmt::format(R"(
                PRAGMA ydb.OptValidateStreamingCheckpoints = "FALSE";
                $input = SELECT * FROM `{source}`.`{source_topic}` WITH (
                    STREAMING = "TRUE",
                    FORMAT = "json_each_row",
                    SCHEMA (
                        time String,
                        event String NOT NULL
                    )
                );

                INSERT INTO `{source}`.`{sink_topic}`
                SELECT
                    event
                FROM $input
                GROUP BY
                    HOP (CAST(time AS Timestamp), "PT1H", "PT1H", "PT0H"),
                    event
                LIMIT 1;)", "source_topic"_a = sourceTopicName, "sink_topic"_a = sinkTopicName, "source"_a = pqSourceName), settings);

            WriteTopicMessages(sourceTopicName,
                { R"({"time": "2025-08-24T00:00:00.000000Z", "event": "A"})", R"({"time": "2025-08-25T00:00:00.000000Z", "event": "B"})" });

            expectedMessages.emplace_back("A");
            ReadTopicMessages(sinkTopicName, expectedMessages);

            WaitScriptExecution(operationId);

            return executionId;
        };

        const auto executionId = executeQuery({ .SaveState = true });

        ExecQuery(fmt::format(R"(
            DROP EXTERNAL DATA SOURCE `{source}`;)", "source"_a = pqSourceName));

        executeQuery({ .SaveState = true, .PhysicalGraph = LoadPhysicalGraph(executionId) });
    }

    Y_UNIT_TEST_TWIN_F(RestoreScriptPhysicalGraphOnRetry, ModernChannels, TStreamingTestFixture) {
        DqChannelsVersion = ModernChannels ? 2 : 1;
        const auto pqGateway = SetupMockPqGateway();

        const auto writeBucket = TStringBuilder() << Name_ << "test_bucket";
        CreateBucket(writeBucket);

        const auto topicName = TStringBuilder() << Name_ << "Topic";
        CreateScopedTopic(topicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char s3SinkName[] = "s3Sink";
        CreateS3Source(writeBucket, s3SinkName);

        const auto& [executionId, operationId] = ExecScriptNative(fmt::format(R"(
            PRAGMA ydb.OptValidateStreamingCheckpoints = "FALSE";
            PRAGMA s3.AtomicUploadCommit = "true";

            INSERT INTO `{s3_sink}`.`folder/` WITH (FORMAT = "json_each_row")
            SELECT * FROM `{source}`.`{topic}` WITH (
                STREAMING = "TRUE",
                FORMAT = "json_each_row",
                SCHEMA = (
                    key String NOT NULL,
                    value String NOT NULL
                )
            ) LIMIT 1;)", "s3_sink"_a = s3SinkName, "source"_a = pqSourceName, "topic"_a = topicName),
            { .SaveState = true, .RetryMapping = CreateRetryMapping({ Ydb::StatusIds::BAD_REQUEST }) });

        const auto readSession = pqGateway->WaitReadSession(topicName);

        // The session can open before the script records the zero checkpoint needed for retry.
        auto& runtime = GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        WaitFor(TEST_OPERATION_TIMEOUT, TStringBuilder() << "zero checkpoint for script " << executionId, [&](TString& error) {
            runtime.Register(CreateGetScriptExecutionPhysicalGraphActor(edge, TEST_DATABASE, TString{ executionId }));
            const auto reply = runtime.template GrabEdgeEvent<TEvGetScriptPhysicalGraphResponse>(edge, TEST_OPERATION_TIMEOUT);
            UNIT_ASSERT_C(reply, "Empty graph response for script " << executionId);
            const auto& result = *reply->Get();
            UNIT_ASSERT_VALUES_EQUAL_C(result.Status, Ydb::StatusIds::SUCCESS, result.Issues.ToOneLineString());
            UNIT_ASSERT_C(result.ExecutionEntryExists, "Script execution disappeared: " << executionId);
            if (result.PhysicalGraph && result.PhysicalGraph->GetZeroCheckpointSaved()) {
                return true;
            }
            error = result.PhysicalGraph ? "Zero checkpoint is not saved" : "Physical graph is not saved";
            return false;
        });

        readSession->AddCloseSessionEvent(EStatus::UNAVAILABLE, { NIssue::TIssue("Test pq session failure") });
        WaitScriptExecution(operationId, EExecStatus::Failed, true);

        ExecQuery(fmt::format(R"(
            DROP EXTERNAL DATA SOURCE `{s3_sink}`;
            DROP EXTERNAL DATA SOURCE `{pq_source}`;)", "s3_sink"_a = s3SinkName, "pq_source"_a = pqSourceName));

        pqGateway->WaitReadSession(topicName)->AddDataReceivedEvent(1, R"({"key": "key1", "value": "value1"})");
        WaitScriptExecution(operationId);

        UNIT_ASSERT_VALUES_EQUAL(GetAllObjects(writeBucket), "{\"key\":\"key1\",\"value\":\"value1\"}\n");
        UNIT_ASSERT_VALUES_EQUAL(GetUncommittedUploadsCount(writeBucket), 0);
    }

    Y_UNIT_TEST(SavedGraphWithPgKeyBound) {
        NKikimrKqp::TQueryPhysicalGraph graph;
        auto* stage = graph.MutablePreparedQuery()->MutablePhysicalQuery()->AddTransactions()->AddStages();
        auto* tableRange = stage->AddTableOps()->MutableReadRange()->MutableKeyRange();
        auto* sourceRange = stage->AddSources()->MutableReadRangesSource()->MutableKeyRange();
        auto* sysViewRange = stage->AddSources()->MutableSysViewSource()->MutableKeyRange();

        for (auto* range : { tableRange, sourceRange, sysViewRange }) {
            auto* lower = range->MutableFrom()->AddValues()->MutableLiteralValue();
            auto* upper = range->MutableTo()->AddValues()->MutableLiteralValue();
            lower->mutable_type()->set_type_id(Ydb::Type::INT32);
            upper->mutable_type()->set_type_id(Ydb::Type::INT32);
            UNIT_ASSERT(CanRunSavedGraphWithoutPg(graph));

            lower->mutable_type()->mutable_pg_type()->set_oid(23);
            UNIT_ASSERT(!CanRunSavedGraphWithoutPg(graph));

            lower->mutable_type()->set_type_id(Ydb::Type::INT32);
            upper->mutable_type()->mutable_pg_type()->set_oid(23);
            UNIT_ASSERT(!CanRunSavedGraphWithoutPg(graph));

            upper->mutable_type()->set_type_id(Ydb::Type::INT32);
        }
    }

    Y_UNIT_TEST_TWIN_F(RestoreScriptPhysicalGraphOnRetryWithCheckpoints, UsesPg, TStreamingTestFixture) {
        SetupAppConfig().MutableFeatureFlags()->SetDisablePgCompatibility(false);
        const auto pqGateway = SetupMockPqGateway();

        const auto inputTopicName = MakeExternalName("inputTopicName");
        CreateScopedTopic(inputTopicName);
        const auto outputTopicName = MakeExternalName("outputTopicName");
        CreateScopedTopic(outputTopicName);

        constexpr char sourceName[] = "sourceName";
        CreatePqSource(sourceName);

        auto& runtime = GetRuntime();
        const TString checkpointId = CreateGuidAsString();
        const auto& [executionId, operationId] = ExecScriptNative(
            fmt::format(R"(
                $input = SELECT key, value FROM `{source}`.`{input_topic}` WITH (
                    STREAMING = "TRUE",
                    FORMAT = "json_each_row",
                    SCHEMA = (
                        key String NOT NULL,
                        value String NOT NULL
                    )
                );
                INSERT INTO `{source}`.`{output_topic}`
                    SELECT key || value FROM $input WHERE {predicate};)", "source"_a = sourceName, "input_topic"_a = inputTopicName,
                "output_topic"_a = outputTopicName,
                "predicate"_a = UsesPg ? "(FromPg(Pg::abs(ToPg(CAST(Length(value) AS Int32)))) ?? 0) > 0" : "Length(value) > 0"),
            { .SaveState = true, .RetryMapping = CreateRetryMapping({ Ydb::StatusIds::BAD_REQUEST, Ydb::StatusIds::UNSUPPORTED }),
                .CheckpointId = checkpointId });

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");
        ExecQuery("GRANT ALL ON `/Root/.metadata` TO `" BUILTIN_ACL_ROOT "`");
        ExecQuery("GRANT ALL ON `/Root/.metadata/streaming` TO `" BUILTIN_ACL_ROOT "`");
        WaitCheckpointUpdate(checkpointId);

        auto readSession = pqGateway->WaitReadSession(inputTopicName);
        auto writeSession = pqGateway->WaitWriteSession(outputTopicName);
        readSession->AddDataReceivedEvent(1, R"({"key": "key1", "value": "value1"})");
        readSession->AddDataReceivedEvent(2, R"({"key": "key2", "value": "value2"})");
        readSession->AddDataReceivedEvent(3, R"({"key": "key3", "value": "value3"})");
        WaitCheckpointUpdate(checkpointId);

        auto graph = LoadPhysicalGraph(executionId);
        UNIT_ASSERT(graph.GetZeroCheckpointSaved());
        graph.ClearCompiledWithPgCompatibilityDisabled();
        const auto edge = runtime.AllocateEdgeActor();
        runtime.Register(CreateSaveScriptExecutionPhysicalGraphActor(
            edge, TEST_DATABASE, TString{ executionId }, std::move(graph), 1, runtime.GetAppData().QueryServiceConfig));
        const auto saved = runtime.template GrabEdgeEvent<TEvSaveScriptPhysicalGraphResponse>(edge, TEST_OPERATION_TIMEOUT);
        UNIT_ASSERT(saved);
        UNIT_ASSERT_VALUES_EQUAL_C(saved->Get()->Status, Ydb::StatusIds::SUCCESS, saved->Get()->Issues.ToString());
        UNIT_ASSERT(!LoadPhysicalGraph(executionId).HasCompiledWithPgCompatibilityDisabled());

        const auto restored = GetCounters()->GetSubgroup("subsystem", "checkpoint_coordinator")->GetCounter("RestoredFromSavedCheckpoint", true);
        const auto initialRestores = restored->Val();
        NKikimrConfig::TFeatureFlags flags = runtime.GetAppData().FeatureFlags;
        flags.SetDisablePgCompatibility(true);
        runtime.GetAppData().UpdateRuntimeFlags(flags);
        readSession->AddCloseSessionEvent(EStatus::UNAVAILABLE, { NIssue::TIssue("Test pq session failure") });

        if constexpr (UsesPg) {
            WaitFor(TEST_OPERATION_TIMEOUT, "PG graph rejected during retry", [&](TString& error) {
                const auto operation = GetScriptExecutionOperation(operationId);
                UNIT_ASSERT(!operation.Ready());
                error = operation.Status().GetIssues().ToOneLineString();
                return error.Contains("failed with code UNSUPPORTED") &&
                       error.Contains("PostgreSQL compatibility is disabled for the saved plan");
            });
            UNIT_ASSERT_VALUES_EQUAL(restored->Val(), initialRestores);
            flags.SetDisablePgCompatibility(false);
            runtime.GetAppData().UpdateRuntimeFlags(flags);
        } else {
            WaitScriptExecution(operationId, EExecStatus::Failed, true);
        }

        WaitCheckpointUpdate(checkpointId);

        pqGateway->WaitReadSession(inputTopicName)->AddDataReceivedEvent(4, R"({"key": "key4", "value": "value4"})");
        writeSession = pqGateway->WaitWriteSession(outputTopicName);
        writeSession->ExpectMessage("key4value4");
        UNIT_ASSERT_GT(restored->Val(), initialRestores);

        CancelScriptExecution(operationId);
    }

    Y_UNIT_TEST_F(StreamingQueryHopCounters, TStreamingTestFixture) {
        auto& config = SetupAppConfig();
        config.MutableFeatureFlags()->SetEnableStreamingQueriesCounters(true);
        config.MutableFeatureFlags()->SetEnableHoppingWindowStartCheck(true);
        config.MutableTableServiceConfig()->SetEnableWatermarks(false);
        config.MutableTableServiceConfig()->SetEnableWatermarksAdvanced(false);

        const auto pqGateway = SetupMockPqGateway();
        const auto inputTopicName = MakeExternalName("hopCountersInput");
        const auto outputTopicName = MakeExternalName("hopCountersOutput");
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);
        CreatePqSource("hopCountersSource");

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY hopCountersQuery AS DO BEGIN
                PRAGMA ydb.MaxTasksPerStage = "2";
                PRAGMA ydb.OverridePlanner = @@ [
                    {{ "tx": 0, "stage": 0, "tasks": 1 }},
                    {{ "tx": 0, "stage": 1, "tasks": 2 }}
                ] @@;

                $grouped = SELECT key, COUNT(*) AS count
                    FROM hopCountersSource.`{input_topic}` WITH (
                        FORMAT = "json_each_row",
                        SCHEMA (time String, key Int32 NOT NULL)
                    )
                    GROUP BY HOP(CAST(time AS Timestamp), "PT1S", "PT1S", "PT0S"), key;

                INSERT INTO hopCountersSource.`{output_topic}`
                    SELECT Unwrap(CAST(key AS String) || ":" || CAST(count AS String)) FROM $grouped;
            END DO;
        )", "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName));

        // Checkpoint counters add a sibling host subgroup; use the raw service root.
        const auto kqpCounters = NKikimr::GetServiceCounters(GetRuntime().GetAppData().Counters, "kqp", /* skipAddedLabels */ false);
        const auto queryCounters =
            kqpCounters->GetSubgroup("subsystem", "streaming_queries")->GetSubgroup("host", "")->GetSubgroup("path", "/Root/hopCountersQuery");
        const auto waitCounters = [&](i64 expectedInput, i64 expectedLate) {
            WaitFor(TDuration::Seconds(30), "streaming query Hop counters", [&](TString& error) {
                const auto inputEvents = queryCounters->FindCounter("streaming.query.hop.input_events.rate");
                const auto lateEvents = queryCounters->FindCounter("streaming.query.hop.late_events.rate");
                if (!inputEvents || !lateEvents) {
                    error = "Hop counters have not been created";
                    return false;
                }
                const auto input = inputEvents->Val();
                const auto late = lateEvents->Val();
                error = TStringBuilder() << "Input " << input << ", expected " << expectedInput << "; late " << late << ", expected "
                                         << expectedLate;
                return input == expectedInput && late == expectedLate;
            });
        };

        const auto readSession = pqGateway->WaitReadSession(inputTopicName);
        ui64 offset = 0;
        const auto addEvents = [&](const char* time) {
            for (ui32 key = 0; key < 4; ++key) {
                readSession->AddDataReceivedEvent(offset++, fmt::format(R"({{"time":"{}","key":{}}})", time, key));
            }
        };

        addEvents("2025-08-24T00:00:00Z");
        addEvents("2025-08-24T00:00:20Z");   // Close the first windows in both Hop tasks.
        waitCounters(8, 0);   // Both sensors must exist even when no events are late.
        addEvents("2025-08-24T00:00:00Z");   // Four late events must still count as input.
        readSession->AddDataReceivedEvent(offset++, R"({"time":null,"key":0})");
        waitCounters(13, 4);
        const auto inputEvents = queryCounters->FindCounter("streaming.query.hop.input_events.rate");
        const auto lateEvents = queryCounters->FindCounter("streaming.query.hop.late_events.rate");

        addEvents("2025-08-24T00:00:40Z");
        addEvents("2025-08-24T00:00:00Z");
        readSession->AddDataReceivedEvent(offset++, R"({"time":null,"key":0})");
        waitCounters(22, 8);

        // Further reports must not add the same accumulated values again.
        const auto uptime = queryCounters->FindCounter("streaming.query.uptime.seconds");
        const auto initialUptime = uptime->Val();
        WaitFor(TEST_OPERATION_TIMEOUT, "another streaming query counters update", [&]() {
            return uptime->Val() >= initialUptime + 3;
        });
        UNIT_ASSERT_VALUES_EQUAL(inputEvents->Val(), 22);
        UNIT_ASSERT_VALUES_EQUAL(lateEvents->Val(), 8);

        ExecQuery("ALTER STREAMING QUERY hopCountersQuery SET (RUN = FALSE)");
        CheckScriptExecutionsCount(1, 0);
    }

    Y_UNIT_TEST_F(CheckpointsPropagationWithGroupByHop, TStreamingTestFixture) {
        LogSettings.Freeze = true;
        CheckpointPeriod = TDuration::Seconds(5);

        const auto inputTopicName = MakeExternalName("inputTopicName");
        const auto outputTopicName = MakeExternalName("outputTopicName");
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char sourceName[] = "sourceName";
        CreatePqSource(sourceName);

        const TString checkpointId = CreateGuidAsString();
        const auto& [executionId, operationId] = ExecScriptNative(fmt::format(R"(
            INSERT INTO `{source}`.`{output_topic}`
            SELECT event FROM `{source}`.`{input_topic}` WITH (
                STREAMING = "TRUE",
                FORMAT = "json_each_row",
                SCHEMA (
                    time String,
                    event String NOT NULL
                )
            )
            GROUP BY HOP (CAST(time AS Timestamp), "PT1H", "PT1H", "PT0H"), event;)", "source"_a = sourceName, "input_topic"_a = inputTopicName,
                                                                      "output_topic"_a = outputTopicName),
            { .SaveState = true, .CheckpointId = checkpointId });

        WriteTopicMessages(inputTopicName,
            { R"({"time": "2025-08-24T00:00:00.000000Z", "event": "A"})", R"({"time": "2025-08-25T00:00:00.000000Z", "event": "B"})" });
        ReadTopicMessage(outputTopicName, "A");
        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");
        ExecQuery("GRANT ALL ON `/Root/.metadata` TO `" BUILTIN_ACL_ROOT "`");
        ExecQuery("GRANT ALL ON `/Root/.metadata/streaming` TO `" BUILTIN_ACL_ROOT "`");
        WaitCheckpointUpdate(checkpointId);

        const auto& result = ExecQuery(fmt::format(R"(
            SELECT COUNT(*) AS states_count FROM (
                SELECT DISTINCT task_id FROM `.metadata/streaming/checkpoints/states`
                WHERE graph_id = "{checkpoint_id}"
            )
        )", "checkpoint_id"_a = checkpointId));
        UNIT_ASSERT_VALUES_EQUAL(result.size(), 1);

        CheckScriptResult(result[0], 1, 1, [](TResultSetParser& resultSet) {
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser(0).GetUint64(), 2);
        });

        WaitFor(TDuration::Seconds(10), "operation stats", [&](TString& error) {
            const auto metadata = GetScriptExecutionOperation(operationId).Metadata();
            const auto& plan = metadata.ExecStats.GetPlan();
            if (plan && plan->contains("MultiHop_NewHopsCount")) {
                return true;
            }

            error = TStringBuilder() << "plan is not available, status: " << metadata.ExecStatus << ", plan: " << plan.value_or("");
            return false;
        });
    }

    Y_UNIT_TEST_F(CheckpointsOnNotDrainedChannels, TStreamingTestFixture) {
        LogSettings.Freeze = true;

        CheckpointPeriod = TDuration::Seconds(3);
        const auto pqGateway = SetupMockPqGateway();

        const auto inputTopicName = MakeExternalName("inputTopicName");
        const auto outputTopicName = MakeExternalName("outputTopicName");
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char sourceName[] = "sourceName";
        CreatePqSource(sourceName);

        const TString checkpointId = CreateGuidAsString();
        const auto& [executionId, operationId] = ExecScriptNative(fmt::format(R"(
            INSERT INTO `{source}`.`{output_topic}`
            SELECT event FROM `{source}`.`{input_topic}` WITH (
                STREAMING = "TRUE",
                FORMAT = "json_each_row",
                SCHEMA (
                    time String,
                    event String NOT NULL
                )
            )
            GROUP BY HOP (CAST(time AS Timestamp), "PT1H", "PT1H", "PT0H"), event;)", "source"_a = sourceName, "input_topic"_a = inputTopicName,
                                                                      "output_topic"_a = outputTopicName),
            { .SaveState = true, .CheckpointId = checkpointId });
        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");
        ExecQuery("GRANT ALL ON `/Root/.metadata` TO `" BUILTIN_ACL_ROOT "`");
        ExecQuery("GRANT ALL ON `/Root/.metadata/streaming` TO `" BUILTIN_ACL_ROOT "`");

        auto writeSession = pqGateway->WaitWriteSession(outputTopicName);
        WaitCheckpointUpdate(checkpointId);
        writeSession->Lock();

        auto readSession = pqGateway->WaitReadSession(inputTopicName);
        const TString value(1_KB, 'x');
        TInstant time = TInstant::Now();
        for (ui64 i = 0; i < 100000; ++i, time += TDuration::Hours(2)) {
            readSession->AddDataReceivedEvent(
                i, fmt::format(R"({{"time": "{time}", "event": "{event}"}})", "time"_a = time.ToString(), "event"_a = value));
        }

        Sleep(TDuration::Seconds(6));
        writeSession->Unlock();

        for (ui64 i = 0; i < 3; ++i) {
            WaitCheckpointUpdate(checkpointId);
        }
    }

    Y_UNIT_TEST(DisablePgCompatibilityForMixedExternalTableAtRuntime) {
        const TString bucket = "pg_compatibility_mixed_schema";
        CreateBucketWithObject(bucket, "data.json", R"({"id":42,"payload":"value"})");

        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetDisablePgCompatibility(false);
        auto kikimr = NFederatedQueryTest::MakeKikimrRunner(true, nullptr, nullptr, config, NYql::NDq::CreateS3ActorsFactory());
        auto& runtime = *kikimr->GetTestServer().GetRuntime();
        auto db = kikimr->GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        auto create = session
                          .ExecuteQuery(fmt::format(R"(
            CREATE EXTERNAL DATA SOURCE `/Root/source` WITH (
                SOURCE_TYPE="ObjectStorage", LOCATION="{location}", AUTH_METHOD="NONE"
            );
            CREATE EXTERNAL TABLE `/Root/mixed` (id Int32 NOT NULL, payload PgText) WITH (
                DATA_SOURCE="/Root/source", LOCATION="data.json", FORMAT="json_each_row"
            );)", "location"_a = GetBucketLocation(bucket)), TTxControl::NoTx())
                          .GetValueSync();
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());

        auto setFlag = [&](bool disabled) {
            for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
                auto& appData = runtime.GetAppData(node);
                NKikimrConfig::TFeatureFlags flags = appData.FeatureFlags;
                flags.SetDisablePgCompatibility(disabled);
                appData.UpdateRuntimeFlags(flags);
            }
        };
        auto checkRejected = [](const auto& result) {
            const auto issues = result.GetIssues().ToString();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNSUPPORTED, issues);
            UNIT_ASSERT_STRING_CONTAINS(issues,
                "PostgreSQL compatibility is disabled for external table '/Root/mixed' because its schema contains PostgreSQL column 'payload'");
        };
        auto check = [&](bool disabled) {
            for (const auto* query :
                { "SELECT COUNT(*) FROM `/Root/mixed`;", "SELECT id FROM `/Root/mixed`;", "SELECT payload FROM `/Root/mixed`;" }) {
                auto result = session.ExecuteQuery(query, TTxControl::BeginTx().CommitTx()).GetValueSync();
                if (disabled) {
                    checkRejected(result);
                } else {
                    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                    UNIT_ASSERT_VALUES_EQUAL(TResultSetParser(result.GetResultSet(0)).RowsCount(), 1);
                }
            }
        };
        check(false);
        setFlag(true);
        check(true);
        checkRejected(session
                          .ExecuteQuery(R"(
            INSERT INTO `/Root/mixed`
            SELECT 42 AS id;
        )", TTxControl::BeginTx().CommitTx())
                          .GetValueSync());

        const auto replace = session
                                 .ExecuteQuery(R"(
            CREATE OR REPLACE EXTERNAL TABLE `/Root/mixed` (id Int32 NOT NULL, payload PgText) WITH (
                DATA_SOURCE="/Root/source", LOCATION="replacement.json", FORMAT="json_each_row"
            );)", TTxControl::NoTx())
                                 .GetValueSync();
        UNIT_ASSERT_C(!replace.IsSuccess(), replace.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(replace.GetIssues().ToString(), "PostgreSQL compatibility is disabled");
        setFlag(false);
        check(false);
    }

    Y_UNIT_TEST_F(S3RuntimeListingDisabledForStreamingQueries, TStreamingTestFixture) {
        constexpr char sourceBucket[] = "test_bucket_disable_runtime_listing";
        constexpr char objectPath[] = "test_bucket_object.json";
        constexpr char objectContent[] = R"({"data": "x"})";
        CreateBucketWithObject(sourceBucket, objectPath, objectContent);

        constexpr char s3SourceName[] = "s3Source";
        CreateS3Source(sourceBucket, s3SourceName);

        const auto& [_, operationId] = ExecScriptNative(fmt::format(R"(
            PRAGMA s3.UseRuntimeListing = "true";
            INSERT INTO `{s3_source}`.`path/` WITH (
                FORMAT = "json_each_row"
            ) SELECT * FROM `{s3_source}`.`{object_path}` WITH (
                FORMAT = "json_each_row",
                SCHEMA (
                    data String NOT NULL
                )
            )
        )", "s3_source"_a = s3SourceName, "object_path"_a = objectPath),
            { .SaveState = true }, /* waitRunning */ false);

        const auto& readyOp = WaitScriptExecution(operationId);
        UNIT_ASSERT_STRING_CONTAINS(
            readyOp.Status().GetIssues().ToString(), "Runtime listing is not supported for streaming queries, pragma value was ignored");
        UNIT_ASSERT_VALUES_EQUAL(GetAllObjects(sourceBucket), "{\"data\":\"x\"}\n{\"data\": \"x\"}");
    }

    Y_UNIT_TEST_F(S3AtomicUploadCommitDisabledForStreamingQueries, TStreamingTestFixture) {
        constexpr char sourceBucket[] = "test_bucket_disable_atomic_upload_commit";
        constexpr char objectPath[] = "test_bucket_object.json";
        constexpr char objectContent[] = R"({"data": "x"})";
        CreateBucketWithObject(sourceBucket, objectPath, objectContent);

        constexpr char s3SourceName[] = "s3Source";
        CreateS3Source(sourceBucket, s3SourceName);

        const auto& [_, operationId] = ExecScriptNative(fmt::format(R"(
            PRAGMA s3.AtomicUploadCommit = "true";
            INSERT INTO `{s3_source}`.`path/` WITH (
                FORMAT = "json_each_row"
            ) SELECT * FROM `{s3_source}`.`{object_path}` WITH (
                FORMAT = "json_each_row",
                SCHEMA (
                    data String NOT NULL
                )
            )
        )", "s3_source"_a = s3SourceName, "object_path"_a = objectPath),
            { .SaveState = true }, /* waitRunning */ false);

        const auto& readyOp = WaitScriptExecution(operationId);
        UNIT_ASSERT_STRING_CONTAINS(
            readyOp.Status().GetIssues().ToString(), "Atomic upload commit is not supported for streaming queries, pragma value was ignored");
        UNIT_ASSERT_VALUES_EQUAL(GetAllObjects(sourceBucket), "{\"data\":\"x\"}\n{\"data\": \"x\"}");
    }

    Y_UNIT_TEST_F(S3PartitioningKeysFlushTimeout, TStreamingTestFixture) {
        const auto pqGateway = SetupMockPqGateway();
        constexpr char sourceBucket[] = "test_bucket_partitioning_keys_flush";
        constexpr char s3SourceName[] = "s3Source";
        CreateBucket(sourceBucket);
        CreateS3Source(sourceBucket, s3SourceName);

        const auto inputTopicName = MakeExternalName("inputTopicName");
        constexpr char pqSourceName[] = "pqSourceName";
        CreateScopedTopic(inputTopicName);
        CreatePqSource(pqSourceName);

        const auto& [_, operationId] = ExecScriptNative(fmt::format(R"(
            PRAGMA s3.OutputKeyFlushTimeout = "1s";
            PRAGMA ydb.DisableCheckpoints = "TRUE";
            PRAGMA ydb.MaxTasksPerStage = "1";

            INSERT INTO `{s3_source}`.`path/` WITH (
                FORMAT = json_each_row,
                PARTITIONED_BY = key
            ) SELECT * FROM `{pq_source}`.`{input_topic}` WITH (
                STREAMING = "TRUE",
                FORMAT = json_each_row,
                SCHEMA (
                    data String NOT NULL,
                    key Uint64 NOT NULL
                )
            )
        )", "s3_source"_a = s3SourceName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName),
            { .SaveState = true });

        auto readSession = pqGateway->WaitReadSession(inputTopicName);
        readSession->AddDataReceivedEvent(0, R"({"data": "x", "key": 0})");

        Sleep(TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(GetAllObjects(sourceBucket), "");

        readSession->AddDataReceivedEvent(1, R"({"data": "y", "key": 1})");

        Sleep(TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(GetAllObjects(sourceBucket), "{\"data\":\"x\"}\n");
    }

    Y_UNIT_TEST_F(CrossJoinWithNotExistingDataSource, TStreamingTestFixture) {
        const auto connectorClient = SetupMockConnectorClient();

        constexpr char ydbSourceName[] = "ydbSourceName";
        CreateYdbSource(ydbSourceName);

        constexpr char ydbTable[] = "unknownSourceLookup";
        ExecExternalQuery(fmt::format(R"(
            CREATE TABLE `{table}` (
                fqdn String,
                payload String,
                PRIMARY KEY (fqdn)
            ))", "table"_a = ydbTable));
        Y_DEFER {
            ExecExternalQuery(fmt::format(R"(
                DROP TABLE `{table}`;)", "table"_a = ydbTable));
        };

        {   // Prepare connector mock
            const std::vector<TColumn> columns = { { "fqdn", Ydb::Type::STRING }, { "payload", Ydb::Type::STRING } };
            SetupMockConnectorTableDescription(
                connectorClient, { .TableName = ydbTable, .Columns = columns, .DescribeCount = 1, .ListSplitsCount = 0 });
        }

        ExecQuery(fmt::format(R"(
                SELECT
                    *
                FROM `unknown-datasource`.`unknown-topic` WITH (
                    FORMAT = raw,
                    SCHEMA (Data String NOT NULL)
                ) AS p
                CROSS JOIN (
                    SELECT * FROM `{ydb_source}`.`{table}`
                ) AS l
            )", "ydb_source"_a = ydbSourceName, "table"_a = ydbTable), EStatus::SCHEME_ERROR,
            "Cannot find table '/Root/unknown-datasource.[unknown-topic]' because it does not exist or you do not have access permissions");
    }

    Y_UNIT_TEST_TWIN_F(ReplicatedFederativeWriting, UseColumnTable, TStreamingTestFixture) {
        const auto firstOutputTopic = MakeExternalName("replicatedWritingOutputTopicName1");
        const auto secondOutputTopic = MakeExternalName("replicatedWritingOutputTopicName2");
        constexpr char pqSource[] = "pqSourceName";
        CreateScopedTopic(firstOutputTopic);
        CreateScopedTopic(secondOutputTopic);
        CreatePqSource(pqSource);

        constexpr char solomonSink[] = "solomonSinkName";
        CreateSolomonSource(solomonSink);

        constexpr char sourceTable[] = "source";
        constexpr char rowSinkTable[] = "rowSink";
        constexpr char columnSinkTable[] = "columnSink";
        ExecQuery(fmt::format(R"(
            CREATE TABLE `{source_table}` (
                Data String NOT NULL,
                PRIMARY KEY (Data)
            ) {source_settings};
            CREATE TABLE `{row_table}` (
                B Utf8 NOT NULL,
                PRIMARY KEY (B)
            );
            CREATE TABLE `{column_table}` (
                C String NOT NULL,
                PRIMARY KEY (C)
            ) WITH (
                STORE = COLUMN
            );)", "source_table"_a = sourceTable, "source_settings"_a = UseColumnTable ? "WITH (STORE = COLUMN)" : "",
            "row_table"_a = rowSinkTable, "column_table"_a = columnSinkTable));

        ExecQuery(fmt::format(R"(
            UPSERT INTO `{table}`
                (Data)
            VALUES
                ("{{\"Val\": \"ABC\"}}");)", "table"_a = sourceTable));

        TInstant disposition = TInstant::Now();

        // Double PQ insert
        {
            ExecQuery(fmt::format(R"(
                $rows = SELECT Data FROM `{source_table}`;
                INSERT INTO `{pq_source}`.`{output_topic1}` SELECT Unwrap(CAST("[" || Data || "]" AS Json)) AS A FROM $rows;
                INSERT INTO `{pq_source}`.`{output_topic2}` SELECT Unwrap(CAST(Data || "-B" AS String)) AS B FROM $rows;)",
                          "source_table"_a = sourceTable, "pq_source"_a = pqSource, "output_topic1"_a = firstOutputTopic,
                          "output_topic2"_a = secondOutputTopic), EStatus::SUCCESS, "", AstChecker(1, 1));

            ReadTopicMessage(firstOutputTopic, R"([{"Val": "ABC"}])", disposition);
            ReadTopicMessage(secondOutputTopic, R"({"Val": "ABC"}-B)", disposition);
            disposition = TInstant::Now();
        }

        // Double solomon insert
        {
            const TSolomonLocation firstSoLocation = {
                .ProjectId = MakeExternalName("cloudId1"),
                .FolderId = "folderId1",
                .Service = "custom1",
                .IsCloud = false,
            };
            const TSolomonLocation secondSoLocation = {
                .ProjectId = MakeExternalName("cloudId2"),
                .FolderId = "folderId2",
                .Service = "custom2",
                .IsCloud = false,
            };

            CleanupSolomon(firstSoLocation);
            CleanupSolomon(secondSoLocation);

            ExecQuery(fmt::format(R"(
                $rows = SELECT Data FROM `{source_table}`;

                INSERT INTO `{solomon_sink}`.`{first_solomon_project}/{first_solomon_folder}/{first_solomon_service}`
                SELECT Unwrap(CAST("[" || Data || "]" AS Json)) AS sensor, 1 AS value, Timestamp("2025-03-12T14:40:39Z") AS ts FROM $rows;

                INSERT INTO `{solomon_sink}`.`{second_solomon_project}/{second_solomon_folder}/{second_solomon_service}`
                SELECT Unwrap(CAST(Data || "-B" AS String)) AS sensor, 2 AS value, Timestamp("2025-03-12T14:40:39Z") AS ts FROM $rows;)",
                          "source_table"_a = sourceTable, "solomon_sink"_a = solomonSink, "first_solomon_project"_a = firstSoLocation.ProjectId,
                          "first_solomon_folder"_a = firstSoLocation.FolderId, "first_solomon_service"_a = firstSoLocation.Service,
                          "second_solomon_project"_a = secondSoLocation.ProjectId, "second_solomon_folder"_a = secondSoLocation.FolderId,
                          "second_solomon_service"_a = secondSoLocation.Service), EStatus::SUCCESS, "", AstChecker(1, 1));

            std::string expectedMetrics = R"([
  {
    "labels": [
      [
        "name",
        "value"
      ],
      [
        "sensor",
        "[{\"Val\": \"ABC\"}]"
      ]
    ],
    "ts": 1741790439,
    "value": 1
  }
])";
            UNIT_ASSERT_STRINGS_EQUAL(GetSolomonMetrics(firstSoLocation), expectedMetrics);

            expectedMetrics = R"([
  {
    "labels": [
      [
        "name",
        "value"
      ],
      [
        "sensor",
        "{\"Val\": \"ABC\"}-B"
      ]
    ],
    "ts": 1741790439,
    "value": 2
  }
])";
            UNIT_ASSERT_STRINGS_EQUAL(GetSolomonMetrics(secondSoLocation), expectedMetrics);
        }

        // Mixed external and kqp writing
        {
            ExecQuery(fmt::format(R"(
                $rows = SELECT Data FROM `{source_table}`;
                UPSERT INTO `{column_table}` SELECT Unwrap(CAST(Data || "-C" AS String)) AS C FROM $rows;
                INSERT INTO `{pq_source}`.`{output_topic}` SELECT Unwrap(CAST("[" || Data || "]" AS Json)) AS A FROM $rows;
                UPSERT INTO `{row_table}` SELECT Unwrap(CAST(Data || "-B" AS Utf8)) AS B FROM $rows;)", "source_table"_a = sourceTable,
                          "pq_source"_a = pqSource, "output_topic"_a = firstOutputTopic, "row_table"_a = rowSinkTable,
                          "column_table"_a = columnSinkTable), EStatus::SUCCESS, "", AstChecker(2, 4));

            ReadTopicMessage(firstOutputTopic, R"([{"Val": "ABC"}])", disposition);
            disposition = TInstant::Now();

            const auto& results = ExecQuery(fmt::format(R"(
                SELECT * FROM `{row_table}`;
                SELECT * FROM `{column_table}`;)", "row_table"_a = rowSinkTable, "column_table"_a = columnSinkTable));
            UNIT_ASSERT_VALUES_EQUAL(results.size(), 2);

            CheckScriptResult(results[0], 1, 1, [&](TResultSetParser& resultSet) {
                UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser("B").GetUtf8(), R"({"Val": "ABC"}-B)");
            });

            CheckScriptResult(results[1], 1, 1, [&](TResultSetParser& resultSet) {
                UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser("C").GetString(), R"({"Val": "ABC"}-C)");
            });
        }
    }

    Y_UNIT_TEST_F(ReadFromLocalTopicsWithAuth, TStreamingTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;

        auto& config = SetupAppConfig();
        config.MutableFeatureFlags()->SetEnableTopicsSqlIoOperations(true);
        config.MutablePQConfig()->SetRequireCredentialsInNewProtocol(true);

        constexpr char inputTopic[] = "inputTopicName";
        constexpr char outputTopic[] = "outputTopicName";
        CreateTopic(inputTopic, std::nullopt, /* local */ true);
        CreateTopic(outputTopic, std::nullopt, /* local */ true);

        auto asyncResult = GetQueryClient()->ExecuteQuery(fmt::format(R"(
                PRAGMA pq.Consumer = "test_consumer";
                INSERT INTO `{output_topic}`
                SELECT * FROM `{input_topic}` WITH (
                    STREAMING = "TRUE"
                ) LIMIT 2
            )", "input_topic"_a = inputTopic, "output_topic"_a = outputTopic), TTxControl::NoTx());

        // The default read timestamp is set during query startup, so an earlier write can be skipped.
        WaitFor(TDuration::Seconds(30), "test_consumer read session on the local input topic", [&]() {
            if (asyncResult.IsReady()) {
                const auto& result = asyncResult.GetValue();
                UNIT_FAIL("Query ended before first write with status " << result.GetStatus() << " " << result.GetIssues().ToOneLineString());
            }

            const auto result = GetTopicClient(/* local */ true)
                                    ->DescribeConsumer(inputTopic, "test_consumer", NYdb::NTopic::TDescribeConsumerSettings().IncludeStats(true))
                                    .GetValue(TEST_OPERATION_TIMEOUT);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            const auto& partitions = result.GetConsumerDescription().GetPartitions();
            UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 1);
            const auto& stats = partitions.front().GetPartitionConsumerStats();
            return stats && !stats->GetReadSessionId().empty();
        });
        WriteTopicMessage(inputTopic, "data", 0, /* local */ true);
        ReadTopicMessage(outputTopic, "data", TInstant::Now() - TDuration::Seconds(100), /* local */ true);

        // Force session reconnect
        KillTopicPqrbTablet(inputTopic);

        const auto disposition = TInstant::Now();
        Sleep(TDuration::Seconds(1));
        WriteTopicMessage(inputTopic, "data2", 0, /* local */ true);
        ReadTopicMessage(outputTopic, "data2", disposition, /* local */ true);

        const auto result = asyncResult.ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
    }

    Y_UNIT_TEST_F(MultipleWriteIntoTopicsDisabled, TStreamingTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;

        auto& config = SetupAppConfig();
        config.MutableFeatureFlags()->SetEnableTopicsSqlIoOperations(true);

        constexpr char inputTopic[] = "multipleWriteIntoTopicsDisabledInputTopicName";
        constexpr char outputTopic[] = "multipleWriteIntoTopicsDisabledOutputTopicName";
        CreateTopic(inputTopic, std::nullopt, /* local */ true);
        CreateTopic(outputTopic, std::nullopt, /* local */ true);
        CreateScopedTopic(inputTopic);
        CreateScopedTopic(outputTopic);

        constexpr char pqSource[] = "pqSourceName";
        CreatePqSource(pqSource);

        ExecQuery(fmt::format(R"(
                INSERT INTO `{output_topic}` SELECT * FROM `{input_topic}` WITH (STREAMING = "TRUE");
                INSERT INTO `{output_topic}` SELECT * FROM `{input_topic}` WITH (STREAMING = "TRUE");
            )", "input_topic"_a = inputTopic, "output_topic"_a = outputTopic), EStatus::GENERIC_ERROR,
            TStringBuilder()
                << "Multiple writes into same topic or external object is not supported. Found multiple write operations for object: db.[/Root/"
                << outputTopic);

        ExecQuery(fmt::format(R"(
                INSERT INTO `{pq_source}`.`{output_topic}` SELECT * FROM `{pq_source}`.`{input_topic}` WITH (STREAMING = "TRUE");
                INSERT INTO `{pq_source}`.`{output_topic}` SELECT * FROM `{pq_source}`.`{input_topic}` WITH (STREAMING = "TRUE");
            )", "pq_source"_a = pqSource, "input_topic"_a = inputTopic, "output_topic"_a = outputTopic), EStatus::GENERIC_ERROR,
            TStringBuilder()
                << "Multiple writes into same topic or external object is not supported. Found multiple write operations for object: /Root/"
                << pqSource << ".[" << outputTopic);
    }

    Y_UNIT_TEST_F(ScalarFederativeWriting, TStreamingTestFixture) {
        const auto firstOutputTopic = MakeExternalName("replicatedWritingOutputTopicName1");
        const auto secondOutputTopic = MakeExternalName("replicatedWritingOutputTopicName2");
        constexpr char pqSource1[] = "pqSourceName1";
        constexpr char pqSource2[] = "pqSourceName2";
        CreateScopedTopic(firstOutputTopic);
        CreateScopedTopic(secondOutputTopic);
        CreatePqSource(pqSource1);
        CreatePqSource(pqSource2);

        constexpr char solomonSink1[] = "solomonSinkName1";
        constexpr char solomonSink2[] = "solomonSinkName2";
        CreateSolomonSource(solomonSink1);
        CreateSolomonSource(solomonSink2);

        const TSolomonLocation soLocation = {
            .ProjectId = MakeExternalName("cloudId1"),
            .FolderId = "folderId1",
            .Service = "custom1",
            .IsCloud = false,
        };
        CleanupSolomon(soLocation);
        ExecQuery(fmt::format(R"(
            INSERT INTO `{pq_source1}`.`{output_topic1}` SELECT "TestData1";
            INSERT INTO `{pq_source1}`.`{output_topic2}` SELECT "TestData2" AS Data;
            INSERT INTO `{pq_source2}`.`{output_topic2}`(Data) VALUES ("TestData2");

            INSERT INTO `{solomon_sink1}`.`{solomon_project}/{solomon_folder}/{solomon_service}`
            SELECT
                13333 AS value,
                "test-insert" AS sensor,
                Timestamp("2025-03-12T14:40:39Z") AS ts;

            INSERT INTO `{solomon_sink2}`.`{solomon_project}/{solomon_folder}/{solomon_service}`
                (value, sensor, ts)
            VALUES
                (23333, "test-insert-2", Timestamp("2025-03-12T14:40:39Z"));)", "pq_source1"_a = pqSource1, "pq_source2"_a = pqSource2,
                      "output_topic1"_a = firstOutputTopic, "output_topic2"_a = secondOutputTopic, "solomon_sink1"_a = solomonSink1,
                      "solomon_sink2"_a = solomonSink2, "solomon_project"_a = soLocation.ProjectId, "solomon_folder"_a = soLocation.FolderId,
                      "solomon_service"_a = soLocation.Service), EStatus::SUCCESS, "", AstChecker(1, 5));

        ReadTopicMessage(firstOutputTopic, "TestData1");
        ReadTopicMessages(secondOutputTopic, { "TestData2", "TestData2" });

        std::string expectedMetrics = R"([
  {
    "labels": [
      [
        "name",
        "value"
      ],
      [
        "sensor",
        "test-insert"
      ]
    ],
    "ts": 1741790439,
    "value": 13333
  },
  {
    "labels": [
      [
        "name",
        "value"
      ],
      [
        "sensor",
        "test-insert-2"
      ]
    ],
    "ts": 1741790439,
    "value": 23333
  }
])";

        // TODO canonize order and avoid duplication
        std::string expectedMetrics2 = R"([
  {
    "labels": [
      [
        "name",
        "value"
      ],
      [
        "sensor",
        "test-insert-2"
      ]
    ],
    "ts": 1741790439,
    "value": 23333
  },
  {
    "labels": [
      [
        "name",
        "value"
      ],
      [
        "sensor",
        "test-insert"
      ]
    ],
    "ts": 1741790439,
    "value": 13333
  }
])";
        auto results = GetSolomonMetrics(soLocation);
        if (results != expectedMetrics2) {
            UNIT_ASSERT_VALUES_EQUAL(results, expectedMetrics);
        }
    }

    Y_UNIT_TEST_F(ReadSystemMetadataFields, TStreamingTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        auto& config = SetupAppConfig();
        config.MutableFeatureFlags()->SetEnableTopicsSqlIoOperations(true);
        constexpr char topicName[] = "inReadSystemMetadataFields";
        CreateTopic(topicName, std::nullopt, /*local=*/true);

        WriteTopicMessage(topicName, R"({"key": 1, "value": "value1"})", 0, /* local */ true);

        auto results = ExecQuery(fmt::format(R"(
            $input = SELECT
                    CAST(__ydb_partition_id as String) as part_id,
                    CAST(__ydb_offset as String) as offset,
                    __ydb_cluster as cluster,
                    value as value
                FROM {topic} WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        key Uint64 NOT NULL,
                        value String NOT NULL
                    )
            );
            SELECT part_id || "-" || offset || "-" || cluster || "-" || value FROM $input;)", "topic"_a = topicName));
        CheckScriptResult(results[0], 1, 1, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser(0).GetString(), "0-0--value1");
        });
    }

    Y_UNIT_TEST_F(ReadSystemColumnsWithoutRename, TStreamingTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        auto& config = SetupAppConfig();
        config.MutableFeatureFlags()->SetEnableTopicsSqlIoOperations(true);
        constexpr char topicName[] = "inReadSystemColumnsWithoutRename";
        CreateTopic(topicName, std::nullopt, /*local=*/true);

        WriteTopicMessage(topicName, R"({"key": 1, "value": "value1"})", 0, /* local */ true);

        auto results = ExecQuery(fmt::format(R"(
            SELECT __ydb_partition_id, __ydb_offset, value
                FROM {topic} WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        key Uint64 NOT NULL,
                        value String NOT NULL
                    )
            );)", "topic"_a = topicName));

        auto resultSet = results[0];
        auto columns = resultSet.GetColumnsMeta();
        UNIT_ASSERT_VALUES_EQUAL(columns.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(columns[0].Name, "__ydb_partition_id");
        UNIT_ASSERT_VALUES_EQUAL(columns[1].Name, "__ydb_offset");
        UNIT_ASSERT_VALUES_EQUAL(columns[2].Name, "value");

        TResultSetParser parser(resultSet);
        UNIT_ASSERT_VALUES_EQUAL(parser.RowsCount(), 1);
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("__ydb_partition_id").GetUint64(), 0);
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("__ydb_offset").GetUint64(), 0);
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("value").GetString(), "value1");
    }

    // TODO: Implement SELECT * filtering for table mode topics to exclude __ydb_ system columns.
    // The PQ provider (streaming mode) already filters them in GetReadTopicSchema,
    // but the KQP table mode path adds __ydb_ columns through a different mechanism
    // that doesn't yet support filtering them from SELECT *.

    Y_UNIT_TEST_F(WriteToSystemColumnsIsProhibited, TStreamingTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        auto& config = SetupAppConfig();
        config.MutableFeatureFlags()->SetEnableTopicsSqlIoOperations(true);
        constexpr char topicName[] = "inWriteToSystemColumnsIsProhibited";
        CreateTopic(topicName, std::nullopt, /*local=*/true);

        // Attempt to insert into a topic referencing a system column should fail
        ExecQuery(fmt::format(R"(
            INSERT INTO {topic}
                SELECT __ydb_offset FROM {topic} WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        key Uint64 NOT NULL,
                        value String NOT NULL
                    )
                );)", "topic"_a = topicName), EStatus::GENERIC_ERROR);
    }

    Y_UNIT_TEST_F(TableModeWithDisabledPredicatePushdown, TStreamingTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        auto& config = SetupAppConfig();
        config.MutableFeatureFlags()->SetEnableTopicsSqlIoOperations(true);
        config.MutableFeatureFlags()->SetEnableTopicsPredicatePushdown(false);
        config.MutablePQConfig()->SetRequireCredentialsInNewProtocol(true);
        constexpr char topic[] = "tableMode";

        ui32 partitionCount = 2;
        CreateTopic(topic, NTopic::TCreateTopicSettings().PartitioningSettings(partitionCount, partitionCount), /* local */ true);

        WriteTopicMessage(topic, "{\"key\": \"data0\"}", 0, /* local */ true);
        WriteTopicMessage(topic, "data", 1, /* local */ true);   // wrong schema

        Sleep(TDuration::Seconds(1));

        ExecQuery(fmt::format(R"(
            SELECT 
                __ydb_partition_id as partition_id,
                __ydb_offset as offset,
                key as data
            FROM `{topic}`
            WITH (FORMAT = "json_each_row", SCHEMA = (key String NOT NULL))
            WHERE __ydb_partition_id = 1)", "topic"_a = topic), EStatus::PRECONDITION_FAILED, "Cannot parse input");
    }

    Y_UNIT_TEST_F(TableModeWithPartitionPredicate, TStreamingTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        auto& config = SetupAppConfig();
        config.MutableFeatureFlags()->SetEnableTopicsSqlIoOperations(true);
        config.MutableFeatureFlags()->SetEnableTopicsPredicatePushdown(true);
        config.MutablePQConfig()->SetRequireCredentialsInNewProtocol(true);
        constexpr char topic[] = "tableMode";

        ui32 partitionCount = 4;
        CreateTopic(topic, NTopic::TCreateTopicSettings().PartitioningSettings(partitionCount, partitionCount), /* local */ true);

        WriteTopicMessage(topic, "{\"key\": \"data0\"}", 0, /* local */ true);
        WriteTopicMessage(topic, "data", 1, /* local */ true);   // wrong schema
        WriteTopicMessage(topic, "{\"key\": \"data2\"}", 2, /* local */ true);
        WriteTopicMessage(topic, "{\"key\": \"data3\"}", 3, /* local */ true);

        Sleep(TDuration::Seconds(1));

        auto test = [&](const TString& filter, ui64 rowCount, std::function<void(TResultSetParser&)> validator) {
            TString text = fmt::format(R"(
                SELECT 
                    __ydb_partition_id as partition_id,
                    __ydb_offset as offset,
                    key as data
                FROM `{topic}`
                WITH (FORMAT = "json_each_row", SCHEMA = (key String NOT NULL))
                WHERE {filter})", "topic"_a = topic, "filter"_a = filter);
            auto result = ExecQuery(text);
            CheckScriptResult(result[0], 3, rowCount, validator);
        };

        test("__ydb_partition_id > 42", 0, [&](TResultSetParser&) {
        });
        test("__ydb_partition_id IS NOT DISTINCT FROM 2", 1, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT(resultSet.ColumnParser(2).GetString() == "data2");
        });

        test(
            "__ydb_partition_id = 0 \
           OR __ydb_partition_id >= 2", 3, [&](TResultSetParser& resultSet) {
                UNIT_ASSERT(resultSet.ColumnParser(2).GetString() == "data0" || resultSet.ColumnParser(2).GetString() == "data2" ||
                            resultSet.ColumnParser(2).GetString() == "data3");
            });

        test(
            "(__ydb_partition_id = 0 AND __ydb_offset >=0) \
           OR (__ydb_partition_id = 2 AND __ydb_offset >=1)", 1, [&](TResultSetParser& resultSet) {
                UNIT_ASSERT(resultSet.ColumnParser(2).GetString() == "data0");
            });

        test("__ydb_partition_id = 0 and key = 'data0'", 1, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser(0).GetUint64(), 0);
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser(2).GetString(), "data0");
        });
    }

    Y_UNIT_TEST_F(TableModeWithOffsetPredicate, TStreamingTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        auto& config = SetupAppConfig();
        config.MutableFeatureFlags()->SetEnableTopicsSqlIoOperations(true);
        config.MutableFeatureFlags()->SetEnableTopicsPredicatePushdown(true);
        config.MutablePQConfig()->SetRequireCredentialsInNewProtocol(true);
        constexpr char topic[] = "tableMode";

        ui32 partitionCount = 1;
        CreateTopic(topic, NTopic::TCreateTopicSettings().PartitioningSettings(partitionCount, partitionCount), /* local */ true);

        WriteTopicMessage(topic, "data", 0, /* local */ true);   // wrong schema
        WriteTopicMessage(topic, "{\"key\": \"data1\"}", 0, /* local */ true);
        WriteTopicMessage(topic, "{\"key\": \"data2\"}", 0, /* local */ true);
        WriteTopicMessage(topic, "data", 0, /* local */ true);   // wrong schema

        Sleep(TDuration::Seconds(1));

        auto test = [&](const TString& filter, ui64 rowCount, std::function<void(TResultSetParser&)> validator) {
            TString text = fmt::format(R"(
                SELECT 
                    __ydb_partition_id as partition_id,
                    __ydb_offset as offset,
                    key as data
                FROM `{topic}`
                WITH (FORMAT = "json_each_row", SCHEMA = (key String NOT NULL))
                WHERE {filter})", "topic"_a = topic, "filter"_a = filter);
            auto result = ExecQuery(text);
            CheckScriptResult(result[0], 3, rowCount, validator);
        };

        test("__ydb_offset < -42", 0, [&](TResultSetParser& /*resultSet*/) {
        });
        test("__ydb_offset < -42 AND __ydb_offset > 42", 0, [&](TResultSetParser& /*resultSet*/) {
        });
        test("__ydb_offset <   0", 0, [&](TResultSetParser& /*resultSet*/) {
        });
        test("__ydb_offset >  42", 0, [&](TResultSetParser& /*resultSet*/) {
        });
        test("__ydb_offset = 1", 1, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT(resultSet.ColumnParser(2).GetString() == "data1");
        });
        test("__ydb_offset IS NOT DISTINCT FROM 1", 1, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT(resultSet.ColumnParser(2).GetString() == "data1");
        });
        test("__ydb_offset >= 1 AND __ydb_offset < 3", 2, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT(resultSet.ColumnParser(2).GetString() == "data1" || resultSet.ColumnParser(2).GetString() == "data2");
        });
        // bug
        // test("NOT (__ydb_offset < 1 AND NOT __ydb_offset < 3)", 2,  [&](TResultSetParser& resultSet) {
        //         UNIT_ASSERT(resultSet.ColumnParser(2).GetString() == "data1" || resultSet.ColumnParser(2).GetString() == "data2");
        //     });
        test("1 <= __ydb_offset AND 3 > __ydb_offset", 2, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT(resultSet.ColumnParser(2).GetString() == "data1" || resultSet.ColumnParser(2).GetString() == "data2");
        });
        test("__ydb_offset IN (1, 2)", 2, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT(resultSet.ColumnParser(2).GetString() == "data1" || resultSet.ColumnParser(2).GetString() == "data2");
        });
        test("__ydb_offset BETWEEN 1 AND 2", 2, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT(resultSet.ColumnParser(2).GetString() == "data1" || resultSet.ColumnParser(2).GetString() == "data2");
        });
        test("__ydb_offset == CAST(SUBSTRING('1234567891', 9, 1) AS Uint64)", 1, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT(resultSet.ColumnParser(2).GetString() == "data1");
        });
    }

    Y_UNIT_TEST_F(TableModeWithMixedPredicate, TStreamingTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        auto& config = SetupAppConfig();
        config.MutableFeatureFlags()->SetEnableTopicsSqlIoOperations(true);
        config.MutableFeatureFlags()->SetEnableTopicsPredicatePushdown(true);
        config.MutablePQConfig()->SetRequireCredentialsInNewProtocol(true);
        constexpr char topic[] = "tableMode";

        ui32 partitionCount = 3;
        CreateTopic(topic, NTopic::TCreateTopicSettings().PartitioningSettings(partitionCount, partitionCount), /* local */ true);

        WriteTopicMessage(topic, "wrong schema", 0, /* local */ true);
        WriteTopicMessage(topic, "{\"key\": \"data0\"}", 0, /* local */ true);
        WriteTopicMessage(topic, "wrong schema", 0, /* local */ true);

        WriteTopicMessage(topic, "wrong schema", 1, /* local */ true);
        WriteTopicMessage(topic, "wrong schema", 1, /* local */ true);
        WriteTopicMessage(topic, "{\"key\": \"data1\"}", 1, /* local */ true);

        WriteTopicMessage(topic, "{\"key\": \"data2\"}", 2, /* local */ true);
        WriteTopicMessage(topic, "wrong schema", 2, /* local */ true);
        WriteTopicMessage(topic, "wrong schema", 2, /* local */ true);

        Sleep(TDuration::Seconds(1));

        auto test = [&](const TString& filter, ui64 rowCount, std::function<void(TResultSetParser&)> validator) {
            TString text = fmt::format(R"(
                SELECT 
                    __ydb_partition_id as partition_id,
                    __ydb_offset as offset,
                    key as data
                FROM `{topic}`
                WITH (FORMAT = "json_each_row", SCHEMA = (key String NOT NULL))
                WHERE {filter})", "topic"_a = topic, "filter"_a = filter);
            auto result = ExecQuery(text);
            CheckScriptResult(result[0], 3, rowCount, validator);
        };

        test("__ydb_partition_id = 0 AND __ydb_offset = 1", 1, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT(resultSet.ColumnParser(2).GetString() == "data0");
        });
        test("__ydb_partition_id = 1 AND __ydb_offset >= 2", 1, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT(resultSet.ColumnParser(2).GetString() == "data1");
        });
        test("__ydb_partition_id = 2 AND __ydb_offset < 1", 1, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT(resultSet.ColumnParser(2).GetString() == "data2");
        });
    }

    Y_UNIT_TEST_F(CreateExternalDataSourceAuthMethodIam, TStreamingWithSchemaSecretsTestFixture) {
        ++DynamicNodeCount;
        auto storagePoolType = StoragePoolTypes.emplace_back("hdd");
        auto& appConfig = SetupAppConfig();
        // FIXME: Re-enable NewRBO once fallback stops retrying IAM provider errors.
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(false);
        appConfig.MutableFeatureFlags()->SetEnableExternalDataSourceAuthMethodIam(true);
        constexpr char cloudId[] = "testcloud4";
        constexpr char cloudIdAlt[] = "testcloud5";

        constexpr char sourceName[] = "sourceName";
        constexpr char topicName[] = "createExternalDataSourceAuthMethodIam";
        constexpr char serviceAccountId[] = "foobar";   // not verified

        // Prepare "mock cloud" database
        auto databasePath = GetKikimrRunner()->CreateDatabase("Cloud", storagePoolType, { { "cloud_id", cloudId } });
        auto location = GetKikimrRunner()->GetEndpoint();
        NYdb::TDriver driver(
            NYdb::TDriverConfig().SetDiscoveryMode(NYdb::EDiscoveryMode::Async).SetEndpoint(location).SetDatabase(databasePath));
        NYdb::NTopic::TTopicClient topicClient(driver);
        {
            WaitFor(TEST_OPERATION_TIMEOUT, "CreateTopic", [&](TString& error) {
                auto result = topicClient.CreateTopic(topicName).GetValueSync();
                if (result.IsSuccess()) {
                    return true;
                }
                error = result.GetIssues().ToString();
                UNIT_ASSERT_STRING_CONTAINS(error, "Database nodes resolve failed with no certain result");
                return false;
            });
        }

        constexpr char missingSecretPath[] = "eds_missing_iam_token";

        // Check missing INITIAL_TOKEN secret
        constexpr auto createExternalDataSourceTemplate = R"(
            CREATE EXTERNAL DATA SOURCE `{pq_source}` WITH (
                SOURCE_TYPE = "Ydb",
                LOCATION = "{pq_location}",
                DATABASE_NAME = "{pq_database_name}",
                AUTH_METHOD = "IAM",
                INITIAL_TOKEN_SECRET_PATH = "{secret}",
                SERVICE_ACCOUNT_ID = "{service_account_id}"
            );)";
        ExecQuery(fmt::format(createExternalDataSourceTemplate, "pq_source"_a = sourceName, "pq_location"_a = location,
                      "pq_database_name"_a = databasePath, "secret"_a = missingSecretPath, "service_account_id"_a = serviceAccountId),
            EStatus::BAD_REQUEST, fmt::format(R"(Error: secret `/Root/{secret}` not found)", "secret"_a = missingSecretPath));

        // Check bad INITIAL_TOKEN
        constexpr char badSecretPath[] = "eds_bad_iam_token";
        ExecQuery(fmt::format(R"(
                CREATE SECRET `{secret}` WITH (value = "{token}");
            )", "secret"_a = badSecretPath, "token"_a = "xyz@builtin"));

        ExecQuery(fmt::format(createExternalDataSourceTemplate, "pq_source"_a = sourceName, "pq_location"_a = location,
                      "pq_database_name"_a = databasePath, "secret"_a = badSecretPath, "service_account_id"_a = serviceAccountId),
            EStatus::UNAUTHORIZED, "Error: Access denied");

        constexpr char secretPath[] = "eds_iam_token";
        ExecQuery(fmt::format(R"(
                CREATE SECRET `{secret}` WITH (value = "{token}");
            )", "secret"_a = secretPath, "token"_a = BUILTIN_ACL_ROOT));

        // Check successful EDS creation
        ExecQuery(fmt::format(createExternalDataSourceTemplate, "pq_source"_a = sourceName, "pq_location"_a = location,
            "pq_database_name"_a = databasePath, "secret"_a = secretPath, "service_account_id"_a = serviceAccountId));

        // Verify EDS description
        {
            const auto externalDataSourceDesc = Navigate(GetRuntime(), GetRuntime().AllocateEdgeActor(),
                TStringBuilder() << "/Root/" << sourceName, NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
            const auto& externalDataSource = externalDataSourceDesc->ResultSet.at(0);
            UNIT_ASSERT_EQUAL(externalDataSource.Kind, NSchemeCache::TSchemeCacheNavigate::EKind::KindExternalDataSource);
            UNIT_ASSERT(externalDataSource.ExternalDataSourceInfo);
            auto& info = *externalDataSource.ExternalDataSourceInfo;
            auto& description = info.Description;
            UNIT_ASSERT_VALUES_EQUAL(description.GetSourceType(), "Ydb");
            auto& auth = description.GetAuth();
            UNIT_ASSERT(auth.HasIam());
            auto& iam = auth.GetIam();
            UNIT_ASSERT(iam.HasServiceAccountId());
            UNIT_ASSERT_VALUES_EQUAL(iam.GetServiceAccountId(), serviceAccountId);
            UNIT_ASSERT(iam.HasResourceId());
            UNIT_ASSERT_VALUES_EQUAL(iam.GetResourceId(), cloudId);
        }

        // Confirm write to topic via eds works
        auto now = TInstant::Now();
        constexpr char testData[] = "barfoo";

        ExecQuery(fmt::format(R"(
                INSERT INTO `{pq_source}`.`{topic_name}` (Data) VALUES ("{test_data}");
                )", "pq_source"_a = sourceName, "topic_name"_a = topicName, "test_data"_a = testData));

        ReadTopicMessages(topicName, TVector<std::string>{ testData }, topicClient, now, true);

        driver.Stop(true);

        ExecQuery(fmt::format("DROP EXTERNAL DATA SOURCE {pq_source}", "pq_source"_a = sourceName));

        // Check successful EDS creation with overridden RESOURCE_ID
        ExecQuery(fmt::format(
            R"(
                CREATE EXTERNAL DATA SOURCE `{pq_source}` WITH (
                    SOURCE_TYPE = "Ydb",
                    LOCATION = "{pq_location}",
                    DATABASE_NAME = "{pq_database_name}",
                    AUTH_METHOD = "IAM",
                    INITIAL_TOKEN_SECRET_PATH = "{secret}",
                    RESOURCE_ID = "{cloud_id}",
                    SERVICE_ACCOUNT_ID = "{service_account_id}"
                );)", "pq_source"_a = sourceName, "pq_location"_a = location, "pq_database_name"_a = databasePath, "secret"_a = badSecretPath,
            "cloud_id"_a = cloudIdAlt, "service_account_id"_a = serviceAccountId));

        // Verify EDS description
        {
            const auto externalDataSourceDesc = Navigate(GetRuntime(), GetRuntime().AllocateEdgeActor(),
                TStringBuilder() << "/Root/" << sourceName, NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
            const auto& externalDataSource = externalDataSourceDesc->ResultSet.at(0);
            UNIT_ASSERT_EQUAL(externalDataSource.Kind, NSchemeCache::TSchemeCacheNavigate::EKind::KindExternalDataSource);
            UNIT_ASSERT(externalDataSource.ExternalDataSourceInfo);
            auto& info = *externalDataSource.ExternalDataSourceInfo;
            auto& description = info.Description;
            UNIT_ASSERT_VALUES_EQUAL(description.GetSourceType(), "Ydb");
            auto& auth = description.GetAuth();
            UNIT_ASSERT(auth.HasIam());
            auto& iam = auth.GetIam();
            UNIT_ASSERT(iam.HasServiceAccountId());
            UNIT_ASSERT_VALUES_EQUAL(iam.GetServiceAccountId(), serviceAccountId);
            UNIT_ASSERT(iam.HasResourceId());
            UNIT_ASSERT_VALUES_EQUAL(iam.GetResourceId(), cloudIdAlt);
        }

        ExecQuery(fmt::format("DROP EXTERNAL DATA SOURCE {pq_source}", "pq_source"_a = sourceName));

        // Check successful EDS creation with sa returning invalid tokens
        ExecQuery(fmt::format(createExternalDataSourceTemplate, "pq_source"_a = sourceName, "pq_location"_a = location,
            "pq_database_name"_a = databasePath, "secret"_a = secretPath, "service_account_id"_a = "bad-token"));

        // Confirm write to topic via eds fails
        ExecQuery(fmt::format(R"(
                INSERT INTO `{pq_source}`.`{topic_name}` (Data) VALUES ("data for bad token");
                )", "pq_source"_a = sourceName, "topic_name"_a = topicName), EStatus::GENERIC_ERROR, "Error: Access denied");

        ExecQuery(fmt::format("DROP EXTERNAL DATA SOURCE {pq_source}", "pq_source"_a = sourceName));

        constexpr char serviceAccountUnavailableToken[] = "unavailable-token";
        // Check with "unavailable-token" SA
        ExecQuery(fmt::format(createExternalDataSourceTemplate, "pq_source"_a = sourceName, "pq_location"_a = location,
            "pq_database_name"_a = databasePath, "secret"_a = secretPath, "service_account_id"_a = serviceAccountUnavailableToken));

        ExecQuery(fmt::format(R"(
                INSERT INTO `{pq_source}`.`{topic_name}` (Data) VALUES ("data for unavailable-token");
                )", "pq_source"_a = sourceName, "topic_name"_a = topicName), EStatus::GENERIC_ERROR,
            TStringBuilder() << "Too busy to respond forever");

        // Check solomon cloud auth
        constexpr char solomonSourceName[] = "solokeitsu";

        const TSolomonLocation soLocation = {
            .ProjectId = "cloudId1",
            .FolderId = "folderId1",
            .Service = "custom",
            .IsCloud = true,
        };

        ExecQuery(fmt::format(
            R"sql(
                CREATE EXTERNAL DATA SOURCE `{solomon_source}` WITH (
                    SOURCE_TYPE = "Monium.Metrics",
                    LOCATION = "localhost:{solomon_port}",
                    AUTH_METHOD = "IAM",
                    INITIAL_TOKEN_SECRET_PATH = "{secret}",
                    RESOURCE_ID = "{cloud_id}",
                    SERVICE_ACCOUNT_ID = "{service_account_id}",
                    PROJECT = "{project}",
                    CLUSTER = "{cluster}",
                    USE_TLS = "false"
                );
            )sql", "secret"_a = secretPath, "cloud_id"_a = cloudId, "project"_a = soLocation.ProjectId, "cluster"_a = soLocation.FolderId,
            "service_account_id"_a = serviceAccountId, "solomon_source"_a = solomonSourceName, "solomon_port"_a = getenv("SOLOMON_HTTP_PORT")));

        CleanupSolomon(soLocation);
        ExecQuery(fmt::format(R"(
            INSERT INTO `{solomon_sink}`.`{solomon_service}`
            SELECT
                13333 AS value,
                "test-insert" AS sensor,
                Timestamp("2025-03-12T14:40:39Z") AS ts;
            )", "solomon_sink"_a = solomonSourceName, "solomon_service"_a = soLocation.Service));

        std::string expectedMetrics = R"([
  {
    "labels": [
      [
        "name",
        "value"
      ],
      [
        "sensor",
        "test-insert"
      ]
    ],
    "ts": "2025-03-12T14:40:39.000000Z",
    "value": 13333
  }
])";
        auto results = GetSolomonMetrics(soLocation);
        UNIT_ASSERT_VALUES_EQUAL(results, expectedMetrics);

        constexpr char pqBadSourceName[] = "sourceNameCloudBad";
        constexpr char serviceAccountBadId[] = "bad-sa";
        // Check with "bad-sa" SA
        ExecQuery(fmt::format(createExternalDataSourceTemplate, "pq_source"_a = pqBadSourceName, "pq_location"_a = location,
                      "pq_database_name"_a = databasePath, "secret"_a = secretPath, "service_account_id"_a = serviceAccountBadId),
            EStatus::UNAUTHORIZED, TStringBuilder() << "Error: gRpcStatusCode: " << (int)grpc::StatusCode::PERMISSION_DENIED << ", ");

        constexpr char serviceAccountUnavailable[] = "unavailable";
        // Check with "unavailable" SA
        ExecQuery(fmt::format(createExternalDataSourceTemplate, "pq_source"_a = pqBadSourceName, "pq_location"_a = location,
                      "pq_database_name"_a = databasePath, "secret"_a = secretPath, "service_account_id"_a = serviceAccountUnavailable),
            EStatus::UNAVAILABLE, TStringBuilder() << "Error: gRpcStatusCode: " << (int)grpc::StatusCode::UNAVAILABLE << ", ");

        // Check with disabled feature-flag
        {
            auto& runtime = GetRuntime();
            runtime.GetAppData().FeatureFlags.SetEnableExternalDataSourceAuthMethodIam(false);
            appConfig.MutableFeatureFlags()->SetEnableExternalDataSourceAuthMethodIam(false);

            UpdateConfig(appConfig);
            Sleep(TDuration::Seconds(1));
        }

        // a) A new query must fail during scheme entry lookup when IAM credentials are disabled.
        ExecQuery(fmt::format(R"(
                INSERT INTO `{pq_source}`.`{topic_name}` (Data) VALUES ("foobar");
                )", "pq_source"_a = sourceName, "topic_name"_a = topicName), EStatus::GENERIC_ERROR,
            "Failed to get scheme entry type: AUTH_METHOD=IAM is disabled");

        // b) Attempt to create new EDS fails
        ExecQuery(fmt::format(createExternalDataSourceTemplate, "pq_source"_a = pqBadSourceName, "pq_location"_a = location,
                      "pq_database_name"_a = databasePath, "secret"_a = secretPath, "service_account_id"_a = serviceAccountId),
            EStatus::UNSUPPORTED, "Error: AUTH_METHOD=IAM is disabled");
    }

    Y_UNIT_TEST_F(StreamingConstraintsValidation, TStreamingTestFixture) {
        {
            auto& appConfig = SetupAppConfig();
            auto& featureFlags = *appConfig.MutableFeatureFlags();
            featureFlags.SetEnableKqpConstraintsTransformer(true);
            featureFlags.SetEnableStreamingAggregation(true);
            appConfig.MutableTableServiceConfig()->SetEnableDataShardCreateTableAs(true);
        }

        constexpr char input1[] = "streamingConstraintsValidationFirstInputTopic";
        constexpr char input2[] = "streamingConstraintsValidationSecondInputTopic";
        CreateScopedTopic(input1);
        CreateScopedTopic(input2);

        constexpr char source[] = "sourceName";
        CreatePqSource(source);

        constexpr char table[] = "tableName";
        ExecQuery(fmt::format(R"sql(
            CREATE TABLE `{t}` (
                PRIMARY KEY (id)
            ) AS
                SELECT 1 AS id, "name" AS Name;
        )sql", "t"_a = table));

        //// Reading ////

        // Streaming limit precompute
        ExecQuery(fmt::format(R"sql(
                $p = SELECT LENGTH(Data) AS l FROM `{source}`.`{i1}` WITH (STREAMING = "TRUE");
                SELECT * FROM `{source}`.`{i2}` WITH (STREAMING = "TRUE") LIMIT (SELECT l FROM $p);
            )sql", "source"_a = source, "i1"_a = input1, "i2"_a = input2), EStatus::GENERIC_ERROR,
            "Unsupported callable for streaming processing: 'Condense'");

        // Streaming filter precompute
        ExecQuery(fmt::format(R"sql(
                $p = SELECT Data FROM `{source}`.`{i1}` WITH (STREAMING = "TRUE");
                SELECT * FROM `{source}`.`{i2}` WITH (STREAMING = "TRUE") WHERE Data = (SELECT Data FROM $p);
            )sql", "source"_a = source, "i1"_a = input1, "i2"_a = input2), EStatus::GENERIC_ERROR,
            "Unsupported callable for streaming processing: 'Condense'");

        //// Sorting ////

        // Simple sort
        ExecQuery(fmt::format(R"sql(
                SELECT * FROM `{source}`.`{i}` WITH (STREAMING = "TRUE") ORDER BY Data;
            )sql", "source"_a = source, "i"_a = input1), EStatus::GENERIC_ERROR, "Sorting of streaming input is not supported");

        // Sort with limit
        ExecQuery(fmt::format(R"sql(
                SELECT * FROM `{source}`.`{i}` WITH (STREAMING = "TRUE") ORDER BY LENGTH(Data) LIMIT 10;
            )sql", "source"_a = source, "i"_a = input1), EStatus::GENERIC_ERROR, "Sorting of streaming input is not supported");

        //// Aggregations ////

        // Simple agg
        ExecQuery(fmt::format(R"sql(
                SELECT Data, COUNT(*) FROM `{source}`.`{i}` WITH (STREAMING = "TRUE") GROUP BY Data;
            )sql", "source"_a = source, "i"_a = input1), EStatus::GENERIC_ERROR, "Streaming aggregation output must be written to a table");

        // Distinct agg
        ExecQuery(fmt::format(R"sql(
                SELECT DISTINCT Data FROM `{source}`.`{i}` WITH (STREAMING = "TRUE");
            )sql", "source"_a = source, "i"_a = input1), EStatus::GENERIC_ERROR, "Streaming aggregation output must be written to a table");

        // Agg by sessions
        ExecQuery(fmt::format(R"sql(
                SELECT Data, COUNT(*) FROM `{source}`.`{i}` WITH (STREAMING = "TRUE")
                GROUP BY Data, SessionWindow(CAST(Data AS Timestamp), Interval("PT1S"));
            )sql", "source"_a = source, "i"_a = input1), EStatus::GENERIC_ERROR, "Session windows are not supported for streaming aggregation");

        //// Window functions ////

        // Simple window function
        ExecQuery(fmt::format(R"sql(
                SELECT COUNT(*) OVER w AS DataCnt, Data FROM `{source}`.`{i}` WITH (STREAMING = "TRUE")
                WINDOW w AS (PARTITION BY Data ORDER BY LENGTH(Data));
            )sql", "source"_a = source, "i"_a = input1), EStatus::GENERIC_ERROR, "Window function over streaming input is not supported");

        //// Process ////

        // Process via non-transperent stream udf is not allowed by default
        ExecQuery(fmt::format(R"sql(
                $serialize_json = ($input)->{{
                    $serialize = YQL::Udf(AsAtom("ClickHouseClient.SerializeFormat"), Void(), TupleType(TupleType(TypeOf($input))), AsAtom("json_each_row"));
                    return Yql::Map($serialize($input), ($out)->(<|Data: $out|>));
                }};
                PROCESS `{source}`.`{i}` WITH (STREAMING = "TRUE")
                USING $serialize_json(TableRows());
            )sql", "source"_a = source, "i"_a = input1), EStatus::GENERIC_ERROR, "Unsupported callable for streaming processing: 'Apply'");

        //// Reduce ////

        // Simple reduce
        ExecQuery(fmt::format(R"sql(
                $r = ($stream) -> (YQL::Map($stream, ($row) -> (<|Data: $row.Data || "X"|>)));
                REDUCE `{source}`.`{i}` WITH (STREAMING = "TRUE") ON Data
                USING ALL $r(TableRows());
            )sql", "source"_a = source, "i"_a = input1), EStatus::GENERIC_ERROR, "Reducing by keys of streaming input is not supported");

        // Reduce with order
        ExecQuery(fmt::format(R"sql(
                $r = ($stream) -> (YQL::Map($stream, ($row) -> (<|Data: $row.Data || "X"|>)));
                REDUCE `{source}`.`{i}` WITH (STREAMING = "TRUE")
                PRESORT LENGTH(Data) ON Data
                USING ALL $r(TableRows());
            )sql", "source"_a = source, "i"_a = input1), EStatus::GENERIC_ERROR, "Reducing by keys of streaming input is not supported");
    }

    Y_UNIT_TEST_F(StreamingJoinConstraintsValidation, TStreamingTestFixture) {
        SetupAppConfig().MutableFeatureFlags()->SetEnableKqpConstraintsTransformer(true);

        constexpr char input1[] = "streamingJoinConstraintsValidationFirstInputTopic";
        constexpr char input2[] = "streamingJoinConstraintsValidationSecondInputTopic";
        CreateScopedTopic(input1);
        CreateScopedTopic(input2);

        constexpr char source[] = "sourceName";
        CreatePqSource(source);

        constexpr char rowTable[] = "rowTableName";
        ExecQuery(fmt::format(R"sql(
            CREATE TABLE `{t}` (
                PRIMARY KEY (id)
            ) AS
                SELECT 1 AS id, "name" AS Name;
        )sql", "t"_a = rowTable));

        constexpr char columnTable[] = "columnTableName";
        ExecQuery(fmt::format(R"sql(
            CREATE TABLE `{t}` (
                PRIMARY KEY (id)
            ) WITH (
                STORE = COLUMN 
            ) AS
                SELECT 1 AS id, "name" AS Name;
        )sql", "t"_a = columnTable));

        // Only supported stream JOINs:
        // finite [any] {Right, RightOnly, RightSemi, Inner} stream
        // stream {Left, LeftOnly, LeftSemi, Inner} [any] finite
        // stream Cross finite
        // finite Cross stream

        // Algo, lStream, rStream, Error
        const std::vector<std::tuple<TString, std::optional<bool>, std::optional<bool>, TString>> joinTestCases = {
            { "FULL OUTER", std::nullopt, std::nullopt, "Streaming inputs are not supported for FULL OUTER join" },
            { "EXCLUSION", std::nullopt, std::nullopt, "Streaming inputs are not supported for EXCLUSION join" },
            { "LEFT", std::nullopt, true, "Streaming right input is not supported for LEFT join" },
            { "LEFT ONLY", std::nullopt, true, "Streaming right input is not supported for LEFT ONLY join" },
            { "LEFT SEMI", std::nullopt, true, "Streaming right input is not supported for LEFT SEMI join" },
            { "RIGHT", true, std::nullopt, "Streaming left input is not supported for RIGHT join" },
            { "RIGHT ONLY", true, std::nullopt, "Streaming left input is not supported for RIGHT ONLY join" },
            { "RIGHT SEMI", true, std::nullopt, "Streaming left input is not supported for RIGHT SEMI join" },
            { "INNER", true, true, "Join of two streaming inputs is not supported" },
            { "CROSS", true, true, "Join of two streaming inputs is not supported" },
        };
        const auto anyJoinError = "Using ANY JOIN is not supported for streaming inputs";

        // Test that "map" and "grace" `PRAGMA ydb.HashJoinMode` options => same as without `PRAGMA ydb.HashJoinMode`
        const std::vector<TString> hashModes = { "", "map", "grace" };

        enum ENUM_TEST_OPTIONS {
            TEST_OPT_LEFT_STREAM = 1,
            TEST_OPT_LEFT_ANY = 1 << 1,
            TEST_OPT_RIGHT_STREAM = 1 << 2,
            TEST_OPT_RIGHT_ANY = 1 << 3,
            TEST_OPT_SELF_JOIN = 1 << 4,
            TEST_OPT_FINITE_TABLE_TYPE = 1 << 5,
            TEST_OPT_MAX = 1 << 6,
        };

        for (auto [algo, lStreamCases, rStreamCases, error] : joinTestCases) {
            // All hash modes, stream cases, ANY cases
            for (size_t i = 0; i < hashModes.size() * TEST_OPT_MAX; ++i) {
                const bool lStream = i & TEST_OPT_LEFT_STREAM;
                const bool lAny = i & TEST_OPT_LEFT_ANY;
                if (lStreamCases && *lStreamCases != lStream) {
                    if (!lStream || !lAny) {
                        // Supported join case
                        continue;
                    }
                    error = anyJoinError;
                }

                const bool rStream = i & TEST_OPT_RIGHT_STREAM;
                const bool rAny = i & TEST_OPT_RIGHT_ANY;
                if (rStreamCases && *rStreamCases != rStream) {
                    if (!rStream || !lAny) {
                        // Supported join case
                        continue;
                    }
                    error = anyJoinError;
                }

                if (!lStream && !rStream) {
                    continue;
                }

                const bool isSelf = i & TEST_OPT_SELF_JOIN;
                if (isSelf && lStream != rStream) {
                    continue;
                }

                if (algo == "CROSS" && (lAny || rAny)) {
                    // ANY with CROSS JOIN is not allowed
                    continue;
                }

                const auto lStreamSql = fmt::format(
                    R"sql(
                        {left_any} `{source}`.`{i1}` WITH (
                            STREAMING = "{left_settings}",
                            FORMAT = "raw",
                            SCHEMA = (
                                DataLeft String NOT NULL
                            )
                        )
                    )sql", "source"_a = source, "i1"_a = input1, "left_settings"_a = lStream ? "TRUE" : "FALSE",
                    "left_any"_a = lAny ? "ANY" : "");
                const auto rStreamSql = fmt::format(
                    R"sql(
                        {right_any} `{source}`.`{i2}` WITH (
                            STREAMING = "{right_settings}",
                            FORMAT = "raw",
                            SCHEMA = (
                                DataRight String NOT NULL
                            )
                        )
                    )sql", "source"_a = source, "i2"_a = isSelf ? input1 : input2, "right_settings"_a = rStream ? "TRUE" : "FALSE",
                    "right_any"_a = rAny ? "ANY" : "");

                if (isSelf) {
                    // TODO: remove it when topic self join is fixed in YQ-5353
                    continue;
                }

                // Execute topic X topic join
                const auto& hashMode = hashModes[i / TEST_OPT_MAX];
                ExecQuery(fmt::format(
                              R"sql(
                        {hash_mode};
                        SELECT * FROM {left_stream} AS tp
                        {algo} JOIN {right_stream} AS tb
                        {correlation};
                    )sql", "left_stream"_a = lStreamSql, "right_stream"_a = rStreamSql,
                              "hash_mode"_a = hashMode ? TStringBuilder() << "PRAGMA ydb.HashJoinMode = \"" << hashMode << "\""
                                                       : TStringBuilder(), "algo"_a = algo,
                              "correlation"_a = algo != "CROSS" ? "ON tp.DataLeft = tb.DataRight" : ""), EStatus::GENERIC_ERROR, error);

                const auto finiteTableName = (i & TEST_OPT_FINITE_TABLE_TYPE) ? rowTable : columnTable;

                // Execute topic X table join
                if (!rStream) {
                    ExecQuery(
                        fmt::format(
                            R"sql(
                            {hash_mode};
                            SELECT * FROM {left_stream} AS tp
                            {algo} JOIN {right_any} {right_table} AS tb
                            {correlation};
                        )sql", "left_stream"_a = lStreamSql, "right_table"_a = finiteTableName, "right_any"_a = rAny ? "ANY" : "",
                            "hash_mode"_a = hashMode ? TStringBuilder() << "PRAGMA ydb.HashJoinMode = \"" << hashMode << "\"" : TStringBuilder(),
                            "algo"_a = algo, "correlation"_a = algo != "CROSS" ? "ON CAST(tp.DataLeft AS Int32) = tb.id" : ""),
                        EStatus::GENERIC_ERROR, error);
                }

                // Execute table X topic join
                if (!lStream) {
                    ExecQuery(
                        fmt::format(
                            R"sql(
                            {hash_mode};
                            SELECT * FROM {left_any} {left_table} AS tp
                            {algo} JOIN {right_stream} AS tb
                            {correlation};
                        )sql", "left_table"_a = finiteTableName, "right_stream"_a = rStreamSql, "left_any"_a = lAny ? "ANY" : "",
                            "hash_mode"_a = hashMode ? TStringBuilder() << "PRAGMA ydb.HashJoinMode = \"" << hashMode << "\"" : TStringBuilder(),
                            "algo"_a = algo, "correlation"_a = algo != "CROSS" ? "ON tp.id = CAST(tb.DataRight AS Int32)" : ""),
                        EStatus::GENERIC_ERROR, error);
                }
            }
        }
    }

    Y_UNIT_TEST_F(StreamingQueryJoinTypes, TStreamingTestFixture) {
        LogSettings.Freeze = true;
        SetupAppConfig().MutableFeatureFlags()->SetEnableKqpConstraintsTransformer(true);
        auto pqGateway = SetupMockPqGateway();

        const std::vector<TString> tableData = { "X", "TT", "X" };
        const std::vector<TString> lStreamData = { "X", "YY", "X" };
        const std::vector<TString> rStreamData = { "X", "ZZ", "X" };

        constexpr char input1[] = "streamingQueryJoinTypesFirstInputTopic";
        constexpr char input2[] = "streamingQueryJoinTypesSecondInputTopic";
        constexpr char outputTopic[] = "streamingQueryJoinTypesOutputTopic";
        CreateScopedTopic(outputTopic);
        CreateScopedTopic(input1);
        CreateScopedTopic(input2);

        constexpr char source[] = "sourceName";
        CreatePqSource(source);

        constexpr char rowTable[] = "rowTableName";
        ExecQuery(fmt::format(R"sql(
            CREATE TABLE `{t}` (
                PRIMARY KEY (id, val)
            ) AS
                SELECT * FROM AS_TABLE([
                    <|id: "X", val: 1|>,
                    <|id: "TT", val: 2|>,
                    <|id: "X", val: 3|>
                ]);
        )sql", "t"_a = rowTable));

        constexpr char columnTable[] = "columnTableName";
        ExecQuery(fmt::format(R"sql(
            CREATE TABLE `{t}` (
                PRIMARY KEY (id, val)
            ) WITH (
                STORE = COLUMN 
            ) AS
                SELECT * FROM AS_TABLE([
                    <|id: "X", val: 1|>,
                    <|id: "TT", val: 2|>,
                    <|id: "X", val: 3|>
                ]);
        )sql", "t"_a = columnTable));

        const auto testJoinQuery = [&](const TString& text, const TString& hashMode, const TString& algo, bool lAny, bool rAny, bool lStream,
                                       bool rStream, bool self) {
            const auto fullText = fmt::format(R"sql(
                    {opt_pragma};
                    PRAGMA ydb.UseGraceJoinCoreForMap = "true";

                    $data = {query_text};

                    INSERT INTO `{pq_source}`.`{output_topic}`
                    SELECT ToBytes(Unwrap(Yson2::SerializeJson(Yson::From(AsStruct(
                        TryMember(TableRow(), "DataLeft", TryMember(TableRow(), "id", NULL)) ?? "null" AS Left,
                        TryMember(TableRow(), "DataRight", TryMember(TableRow(), "id", NULL)) ?? "null" AS Right
                    ))))) FROM $data;
                )sql", "opt_pragma"_a = hashMode ? TStringBuilder() << "PRAGMA ydb.HashJoinMode = \"" << hashMode << "\"" : TStringBuilder(),
                "query_text"_a = text, "pq_source"_a = source, "output_topic"_a = outputTopic);
            Cerr << "Running query:\n" << fullText << Endl;

            auto resultFuture = GetQueryClient()->ExecuteQuery(fullText, TTxControl::NoTx());
            Sleep(TDuration::MilliSeconds(10));

            if (resultFuture.HasValue() || resultFuture.HasException()) {
                const auto result = resultFuture.ExtractValueSync();
                UNIT_FAIL("Query unexpectedly finished with status: " << result.GetStatus() << ", and issues:\n"
                                                                      << result.GetIssues().ToOneLineString() << "\nQuery text:\n"
                                                                      << text);
            }

            const auto writeData = [&](IMockPqReadSession::TPtr session, const std::vector<TString>& data) {
                session->AddStartSessionEvent(data.size());
                for (ui64 i = 0; i < data.size(); ++i) {
                    session->AddDataReceivedEvent(i, data[i], TInstant::Now() + TDuration::Seconds(1));
                }
            };
            if (lStream) {
                writeData(pqGateway->WaitReadSession(input1), lStreamData);
            }
            if (!self && rStream) {
                writeData(pqGateway->WaitReadSession(input2), rStreamData);
            }

            resultFuture.Wait(TDuration::Seconds(10));
            const auto result = resultFuture.ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString() << "\nQuery text:\n" << text);

            const auto prepareData = [](std::vector<TString> data, bool any) {
                data.push_back("null");
                std::sort(data.begin(), data.end());
                if (any) {
                    data.erase(std::unique(data.begin(), data.end()), data.end());
                }
                return data;
            };
            const auto lData = prepareData(lStream ? lStreamData : tableData, lAny);
            const auto rData = prepareData(rStream ? (self ? lStreamData : rStreamData) : tableData, rAny);

            std::vector<TString> messages;
            for (const auto& l : lData) {
                for (const auto& r : rData) {
                    std::optional<std::pair<TString, TString>> res;
                    if (algo == "LEFT" && l != "null" && (l == r || (r == "null" && !std::binary_search(rData.begin(), rData.end(), l)))) {
                        res = { l, l == r ? r : "null" };
                    } else if (algo == "LEFT ONLY" && r == "null" && !std::binary_search(rData.begin(), rData.end(), l)) {
                        res = { l, "null" };
                    } else if (algo == "LEFT SEMI" && r == "null" && l != "null" && std::binary_search(rData.begin(), rData.end(), l)) {
                        res = { l, "null" };
                    } else if (algo == "RIGHT" && r != "null" &&
                               (l == r || (l == "null" && !std::binary_search(lData.begin(), lData.end(), r)))) {
                        res = { l == r ? l : "null", r };
                    } else if (algo == "RIGHT ONLY" && l == "null" && !std::binary_search(lData.begin(), lData.end(), r)) {
                        res = { "null", r };
                    } else if (algo == "RIGHT SEMI" && l == "null" && r != "null" && std::binary_search(lData.begin(), lData.end(), r)) {
                        res = { "null", r };
                    } else if (algo == "INNER" && l != "null" && l == r) {
                        res = { l, r };
                    } else if (algo == "CROSS" && l != "null" && r != "null") {
                        res = { l, r };
                    }

                    if (res) {
                        messages.emplace_back(fmt::format(R"({{"Left":"{l}","Right":"{r}"}})", "l"_a = res->first, "r"_a = res->second));
                    }
                }
            }

            pqGateway->WaitWriteSession(outputTopic)->ExpectMessages(messages, /* sort */ true);
        };

        // Only tested stream JOINs:
        // finite [any] {Right, RightOnly, RightSemi, Inner} stream
        // stream {Left, LeftOnly, LeftSemi, Inner} [any] finite
        // stream Cross finite
        // finite Cross stream

        const std::vector<TString> joinAlgos = { "LEFT", "LEFT ONLY", "LEFT SEMI", "RIGHT", "RIGHT ONLY", "RIGHT SEMI", "INNER", "CROSS" };
        const std::vector<TString> hashModes = { "", "map", "grace" };

        enum ENUM_TEST_OPTIONS {
            TEST_OPT_STREAM_SIDE = 1,
            TEST_OPT_FINITE_ANY = 1 << 1,
            TEST_OPT_SELF_JOIN = 1 << 2,
            TEST_OPT_FINITE_TABLE_TYPE = 1 << 3,
            TEST_OPT_MAX = 1 << 4,
        };

        for (const auto& algo : joinAlgos) {
            for (size_t i = 0; i < hashModes.size() * TEST_OPT_MAX; ++i) {
                const bool any = i & TEST_OPT_FINITE_ANY;
                if (algo == "CROSS" && any) {
                    // ANY with CROSS JOIN is not allowed
                    continue;
                }

                const bool lStream = i & TEST_OPT_STREAM_SIDE;
                if ((algo.StartsWith("LEFT") && !lStream) || (algo.StartsWith("RIGHT") && lStream)) {
                    // Unsupported join type
                    continue;
                }

                const bool isSelf = i & TEST_OPT_SELF_JOIN;
                const auto lStreamSql = fmt::format(
                    R"sql(
                        (SELECT * FROM `{source}`.`{i1}` WITH (
                            STREAMING = "{left_settings}",
                            FORMAT = "raw",
                            SCHEMA = (
                                DataLeft String NOT NULL
                            )
                        ) LIMIT {limit})
                    )sql", "source"_a = source, "i1"_a = input1, "left_settings"_a = lStream ? "TRUE" : "FALSE", "limit"_a = lStreamData.size());
                const auto rStreamSql = fmt::format(
                    R"sql(
                        (SELECT * FROM `{source}`.`{i2}` WITH (
                            STREAMING = "{right_settings}",
                            FORMAT = "raw",
                            SCHEMA = (
                                DataRight String NOT NULL
                            )
                        ) LIMIT {limit})
                    )sql", "source"_a = source, "i2"_a = isSelf ? input1 : input2, "right_settings"_a = !lStream ? "TRUE" : "FALSE",
                    "limit"_a = isSelf ? lStreamData.size() : rStreamData.size());

                if (isSelf) {
                    // TODO: remove it when topic self join is fixed in YQ-5353
                    continue;
                }

                // Execute topic X topic join
                const auto& hashMode = hashModes[i / TEST_OPT_MAX];
                testJoinQuery(fmt::format(
                                  R"sql(
                        SELECT * FROM {left_any} {left_stream} AS tp
                        {algo} JOIN {right_any} {right_stream} AS tb
                        {correlation};
                    )sql", "left_stream"_a = lStreamSql, "right_stream"_a = rStreamSql, "left_any"_a = (!lStream && any) ? "ANY" : "",
                                  "right_any"_a = (lStream && any) ? "ANY" : "", "algo"_a = algo,
                                  "correlation"_a = algo != "CROSS" ? "ON tp.DataLeft = tb.DataRight" : ""), hashMode, algo, (!lStream && any),
                    (lStream && any), /* lStream */ true, /* rStream */ true, isSelf);

                const auto finiteTableSql =
                    fmt::format(R"sql((SELECT id FROM {table}))sql", "table"_a = (i & TEST_OPT_FINITE_TABLE_TYPE) ? rowTable : columnTable);

                // Execute topic X table join
                if (lStream) {
                    testJoinQuery(fmt::format(
                                      R"sql(
                            SELECT * FROM {left_stream} AS tp
                            {algo} JOIN {right_any} {right_table} AS tb
                            {correlation};
                        )sql", "left_stream"_a = lStreamSql, "right_table"_a = finiteTableSql, "right_any"_a = any ? "ANY" : "", "algo"_a = algo,
                                      "correlation"_a = algo != "CROSS" ? "ON tp.DataLeft = tb.id" : ""), hashMode, algo, /* lAny*/ false, any,
                        /* lStream */ true, /* rStream */ false, isSelf);
                }

                // Execute table X topic join
                if (!lStream) {
                    testJoinQuery(fmt::format(
                                      R"sql(
                            SELECT * FROM {left_any} {left_table} AS tp
                            {algo} JOIN {right_stream} AS tb
                            {correlation};
                        )sql", "left_table"_a = finiteTableSql, "right_stream"_a = rStreamSql, "left_any"_a = any ? "ANY" : "", "algo"_a = algo,
                                      "correlation"_a = algo != "CROSS" ? "ON tp.id = tb.DataRight" : ""), hashMode, algo, any, /* rAny*/ false,
                        /* lStream */ false, /* rStream */ true, isSelf);
                }
            }
        }
    }

    Y_UNIT_TEST_F(ForbidYqlSysColumnsRejectsSystemMetadataInStreamingMode, TStreamingTestFixture) {
        auto& config = SetupAppConfig();
        config.MutableQueryServiceConfig()->MutableStreamingQueries()->SetForbidYqlSysColumnsAndSystemMetadata(true);

        constexpr char sourceName[] = "forbidSysSourceStreaming";
        constexpr char topicName[] = "forbidSysTopicStreaming";
        CreateScopedTopic(topicName);
        CreatePqSource(sourceName);

        // SystemMetadata callable should be rejected
        ExecQuery(fmt::format(R"(
            SELECT SystemMetadata('write_time') as wt FROM `{source}`.`{topic}` WITH (
                STREAMING = "TRUE",
                FORMAT = "json_each_row",
                SCHEMA = (
                    key String NOT NULL
                )
            )
            LIMIT 1;
        )", "source"_a = sourceName, "topic"_a = topicName), EStatus::GENERIC_ERROR,
            "SystemMetadata is not allowed, use __ydb_-prefixed columns instead");
    }

    Y_UNIT_TEST_F(ForbidYqlSysColumnsRejectsSystemMetadataInTableMode, TStreamingTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        auto& config = SetupAppConfig();
        config.MutableFeatureFlags()->SetEnableTopicsSqlIoOperations(true);
        config.MutableQueryServiceConfig()->MutableStreamingQueries()->SetForbidYqlSysColumnsAndSystemMetadata(true);

        constexpr char topicName[] = "forbidSysTableModeTopic";
        CreateTopic(topicName, /*settings=*/std::nullopt, /*local=*/true);

        // SystemMetadata callable should be rejected in table mode too
        ExecQuery(fmt::format(R"(
            SELECT SystemMetadata('write_time') as wt FROM {topic} WITH (
                FORMAT = "json_each_row",
                SCHEMA = (
                    key String NOT NULL
                )
            );
        )", "topic"_a = topicName), EStatus::GENERIC_ERROR, "SystemMetadata is not allowed, use __ydb_-prefixed columns instead");
    }

    Y_UNIT_TEST_F(ForbidYqlSysColumnsAllowsYdbColumnsInTableMode, TStreamingTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        auto& config = SetupAppConfig();
        config.MutableFeatureFlags()->SetEnableTopicsSqlIoOperations(true);
        config.MutableQueryServiceConfig()->MutableStreamingQueries()->SetForbidYqlSysColumnsAndSystemMetadata(true);

        constexpr char topicName[] = "forbidSysAllowYdbTopic";
        CreateTopic(topicName, /*settings=*/std::nullopt, /*local=*/true);

        WriteTopicMessage(topicName, R"({"key": 1, "value": "value1"})", 0, /* local */ true);

        // __ydb_-prefixed columns should still work
        auto results = ExecQuery(fmt::format(R"(
            SELECT __ydb_partition_id, __ydb_offset, value FROM {topic} WITH (
                FORMAT = "json_each_row",
                SCHEMA (
                    key Uint64 NOT NULL,
                    value String NOT NULL
                )
            );)", "topic"_a = topicName));

        CheckScriptResult(results[0], 3, 1, [](TResultSetParser& resultSet) {
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser("__ydb_partition_id").GetUint64(), 0);
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser("__ydb_offset").GetUint64(), 0);
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser("value").GetString(), "value1");
        });
    }

    // In streaming mode through KQP, _yql_sys_* columns are not supported —
    // only __ydb_* columns work. The ForbidYqlSysColumns flag is irrelevant here.
    Y_UNIT_TEST_F(YqlSysColumnsAccessInStreamingMode, TStreamingTestFixture) {
        constexpr char sourceName[] = "yqlSysColsStreamSource";
        constexpr char topicName[] = "yqlSysColsStreamTopic";
        CreateScopedTopic(topicName);
        CreatePqSource(sourceName);

        for (const char* column : { "_yql_sys_offset", "_yql_sys_partition_id", "_yql_sys_write_time" }) {
            auto query = fmt::format(R"(
                SELECT `{column}` FROM `{source}`.`{topic}` WITH (
                    STREAMING = "TRUE",
                    FORMAT = "json_each_row",
                    SCHEMA = (key String NOT NULL)
                ) LIMIT 1;
            )", "column"_a = column, "source"_a = sourceName, "topic"_a = topicName);

            ExecQuery(query, EStatus::GENERIC_ERROR);
        }
    }

    // In table mode (local topics via KQP), _yql_sys_* columns are never supported —
    // only __ydb_* columns work. The ForbidYqlSysColumns flag is irrelevant here.
    Y_UNIT_TEST_F(YqlSysColumnsAccessInTableMode, TStreamingTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        auto& config = SetupAppConfig();
        config.MutableFeatureFlags()->SetEnableTopicsSqlIoOperations(true);

        constexpr char topicName[] = "yqlSysColsTableTopic";
        CreateTopic(topicName, std::nullopt, true);

        for (const char* column : { "_yql_sys_offset", "_yql_sys_partition_id", "_yql_sys_write_time" }) {
            auto query = fmt::format(R"(
                SELECT `{column}` FROM {topic} WITH (
                    FORMAT = "json_each_row",
                    SCHEMA = (key String NOT NULL)
                );
            )", "column"_a = column, "topic"_a = topicName);

            ExecQuery(query, EStatus::GENERIC_ERROR);
        }
    }

    // In table mode, _yql_sys_* columns in predicates are never supported —
    // only __ydb_* columns work for filtering.
    Y_UNIT_TEST_F(YqlSysColumnsAccessInFilter, TStreamingTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        auto& config = SetupAppConfig();
        config.MutableFeatureFlags()->SetEnableTopicsSqlIoOperations(true);
        config.MutableFeatureFlags()->SetEnableTopicsPredicatePushdown(true);

        constexpr char topicName[] = "yqlSysColsFilterTopic";
        CreateTopic(topicName, std::nullopt, true);

        for (const auto& [column, predicate] : std::vector<std::pair<const char*, const char*>>{
                 { "_yql_sys_partition_id", "_yql_sys_partition_id = 0" }, { "_yql_sys_offset", "_yql_sys_offset >= 0" } }) {
            auto query = fmt::format(R"(
                SELECT key FROM {topic} WITH (
                    FORMAT = "json_each_row",
                    SCHEMA = (key String NOT NULL)
                )
                WHERE {predicate};
            )", "topic"_a = topicName, "predicate"_a = predicate);

            ExecQuery(query, EStatus::GENERIC_ERROR);
        }
    }

    Y_UNIT_TEST_F(WriteLargeMessageIntoTopic, TStreamingTestFixture) {
        const auto outputTopic = TStringBuilder() << Name_ << "OutputTopicName";
        constexpr char pqSourceName[] = "pqSourceName";
        CreateScopedTopic(outputTopic);
        CreatePqSource(pqSourceName);

        ExecQuery(fmt::format(R"(
            INSERT INTO `{pq_source}`.`{output_topic}`
            SELECT String::JoinFromList(ListReplicate("X", 6000000), "-");)", "pq_source"_a = pqSourceName, "output_topic"_a = outputTopic));

        std::string expectedMessage(6000000 * 2 - 1, '-');
        for (size_t i = 0; i < expectedMessage.size(); i += 2) {
            expectedMessage[i] = 'X';
        }
        ReadTopicMessage(outputTopic, expectedMessage);
    }

    // The datastreams fixture uses real actor threads, where the test runtime
    // observers are not invoked; observe the read actor's shard requests through
    // its pipe cache instead (see kqp_split_ut.cpp for the same pattern).
    //
    // Reads are recognized by their table id: internal service queries (e.g.
    // checkpoint metadata reads) also fly through the read actor and legitimately
    // take locks, so only the lookup table reads are asserted.
    class TLockObservingPipeCacheStub final: public TActor<TLockObservingPipeCacheStub> {
    public:
        TLockObservingPipeCacheStub(
            ui64 tableOwnerId, ui64 tablePathId, std::atomic<ui64>& evTableReads, std::atomic<ui64>& evTableReadsWithLocks)
            : TActor<TLockObservingPipeCacheStub>(&TLockObservingPipeCacheStub::State)
            , TableOwnerId(tableOwnerId)
            , TablePathId(tablePathId)
            , EvTableReads(evTableReads)
            , EvTableReadsWithLocks(evTableReadsWithLocks)
        {
        }

        void State(TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvPipeCache::TEvForward::EventType) {
                auto* forw = reinterpret_cast<TEvPipeCache::TEvForward::TPtr*>(&ev);
                auto* inner = forw->Get()->Get()->Ev.Get();
                if (inner->Type() == TEvDataShard::TEvRead::EventType) {
                    auto* read = static_cast<TEvDataShard::TEvRead*>(inner);
                    const auto& tableId = read->Record.GetTableId();
                    if (tableId.GetOwnerId() == TableOwnerId && tableId.GetTableId() == TablePathId) {
                        ++EvTableReads;
                        if (read->Record.HasLockTxId()) {
                            ++EvTableReadsWithLocks;
                        }
                    }
                }
            }
            // Transparent proxy: keep Sender/Cookie/TraceId, forward to the real
            // pipe cache; read results still go directly to the read actor.
            Forward(ev, MakePipePerNodeCacheID(false));
        }

    private:
        const ui64 TableOwnerId;
        const ui64 TablePathId;
        std::atomic<ui64>& EvTableReads;
        std::atomic<ui64>& EvTableReadsWithLocks;
    };

    // Streaming queries are long-running: their table reads must not take locks,
    // because any concurrent write would break the locks and abort the query.
    Y_UNIT_TEST_F(StreamingQueryDoesNotTakeLocks, TStreamingTestFixture) {
        SetupAppConfig().MutableFeatureFlags()->SetEnableStreamingQueriesCounters(true);
        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto inputTopic = MakeExternalName("LocksInput");
        const auto outputTopic = MakeExternalName("LocksOutput");
        constexpr char pqSourceName[] = "pqSourceName";
        CreateScopedTopic(inputTopic);
        CreateScopedTopic(outputTopic);
        CreatePqSource(pqSourceName);

        // The enrichment lookup data is read via the read actor: make it multi-shard.
        ExecQuery(R"(
            CREATE TABLE LocksKV (
                Key Uint32 NOT NULL,
                Value String,
                PRIMARY KEY (Key)
            ) WITH (
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4
            );
        )");
        ExecQuery(R"(
            UPSERT INTO LocksKV (Key, Value) VALUES (1u, "one"), (2u, "two"), (3u, "three"), (4u, "four");
        )");

        // Resolve the lookup table id to recognize the streaming query's reads.
        const auto& tableDesc = GetLocalFlatMsgBusPQClient()->Ls("/Root/LocksKV");
        const auto& tableSelf = tableDesc->Record.GetPathDescription().GetSelf();

        std::atomic<ui64> evTableReads{ 0 };
        std::atomic<ui64> evTableReadsWithLocks{ 0 };
        auto* shim = new TLockObservingPipeCacheStub(tableSelf.GetSchemeshardId(), tableSelf.GetPathId(), evTableReads, evTableReadsWithLocks);
        InterceptReadActorPipeCache(GetRuntime().Register(shim));
        Y_DEFER {
            InterceptReadActorPipeCache(MakePipePerNodeCacheID(false));
        };

        ExecQuery(fmt::format(R"sql(
            CREATE STREAMING QUERY LocksQuery AS DO BEGIN
                $topic_data = SELECT * FROM `{pq_source}`.`{input}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (ServiceId Uint32 NOT NULL)
                );
                $joined_data = SELECT s.Value AS LookupValue, t.* FROM $topic_data AS t
                    LEFT JOIN LocksKV AS s ON t.ServiceId = s.Key;
                INSERT INTO `{pq_source}`.`{output}`
                SELECT ToBytes(Unwrap(Yson::SerializeJson(Yson::From(TableRow())))) AS Data
                FROM $joined_data;
            END DO;
        )sql", "pq_source"_a = pqSourceName, "input"_a = inputTopic, "output"_a = outputTopic));

        // The .sys/streaming_queries view registration may lag behind the cluster
        // bootstrap, so poll tolerantly.
        WaitFor(TEST_OPERATION_TIMEOUT, "streaming query running", [&]() {
            auto result = GetQueryClient()
                              ->ExecuteQuery(R"(
                SELECT Status FROM `.sys/streaming_queries` WHERE Path = "/Root/LocksQuery";
            )", TTxControl::NoTx())
                              .GetValueSync();
            if (result.GetStatus() != EStatus::SUCCESS) {
                return false;
            }
            NYdb::TResultSetParser parser(result.GetResultSet(0));
            if (!parser.TryNextRow()) {
                return false;
            }
            return parser.ColumnParser("Status").GetOptionalUtf8().value_or("") == "RUNNING";
        });

        WriteTopicMessage(inputTopic, R"({"ServiceId": 1})");
        WriteTopicMessage(inputTopic, R"({"ServiceId": 2})");

        ReadTopicMessages(outputTopic,
            {
                R"({"LookupValue":"one","ServiceId":1})", R"({"LookupValue":"two","ServiceId":2})",
            }, TInstant::Zero(), /* sort */ true);

        // The streaming query reads the lookup table and must not take locks.
        // Internal service queries (e.g. checkpoint metadata reads) fly through
        // the same read actor and are filtered out by table id.
        UNIT_ASSERT_GT(evTableReads.load(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(evTableReadsWithLocks.load(), 0u);

        // Wait for counter initialization before checking the absence of Hop sensors.
        const auto kqpCounters = NKikimr::GetServiceCounters(GetRuntime().GetAppData().Counters, "kqp", /* skipAddedLabels */ false);
        const auto queryCounters =
            kqpCounters->GetSubgroup("subsystem", "streaming_queries")->GetSubgroup("host", "")->GetSubgroup("path", "/Root/LocksQuery");
        WaitFor(TDuration::Seconds(30), "streaming query counters without Hop", [&]() {
            const auto uptime = queryCounters->FindCounter("streaming.query.uptime.seconds");
            return uptime && uptime->Val() > 0;
        });
        UNIT_ASSERT(!queryCounters->FindCounter("streaming.query.hop.input_events.rate"));
        UNIT_ASSERT(!queryCounters->FindCounter("streaming.query.hop.late_events.rate"));
    }

    Y_UNIT_TEST_TWIN_F(ReadLargeTopicMessage, Compressed, TStreamingTestFixture) {
        constexpr ui64 maxMessageSize = 136314880;
        constexpr ui64 partitionWriteSpeed = 50 * 1024 * 1024;
        constexpr size_t inputMessageSize = Compressed ? 200000000 : 130000000;
        constexpr size_t outputMessageSize = Compressed ? 70000000 : inputMessageSize;

        auto& config = SetupAppConfig();
        config.MutableGRpcConfig()->SetMaxMessageSize(maxMessageSize);
        config.MutablePQConfig()->SetMaxMessageSizeBytes(maxMessageSize);

        constexpr char inputTopicName[] = "largeMessageInputTopic";
        constexpr char outputTopicName[] = "largeMessageOutputTopic";
        constexpr char sourceName[] = "largeMessageSource";
        const auto inputTopicSettings = NTopic::TCreateTopicSettings()
                                            .PartitioningSettings(1, 1)
                                            .PartitionWriteSpeedBytesPerSecond(partitionWriteSpeed)
                                            .PartitionWriteBurstBytes(partitionWriteSpeed);
        CreateTopic(inputTopicName, inputTopicSettings, /* local */ true);
        const auto outputTopicSettings = NTopic::TCreateTopicSettings()
                                             .PartitioningSettings(1, 1)
                                             .PartitionWriteSpeedBytesPerSecond(partitionWriteSpeed)
                                             .PartitionWriteBurstBytes(partitionWriteSpeed);
        CreateTopic(outputTopicName, outputTopicSettings, /* local */ true);
        Y_DEFER {
            DropTopic(inputTopicName, /* local */ true);
            DropTopic(outputTopicName, /* local */ true);
        };

        ExecQuery(fmt::format(R"sql(
            CREATE EXTERNAL DATA SOURCE `{source}` WITH (
                SOURCE_TYPE = "Ydb",
                LOCATION = "{location}",
                DATABASE_NAME = "{database}",
                AUTH_METHOD = "NONE"
            );
        )sql", "source"_a = sourceName, "location"_a = GetKikimrRunner()->GetEndpoint(), "database"_a = TEST_DATABASE));

        const auto outputExpression = Compressed ? fmt::format("SUBSTRING(Data, 0, {})", outputMessageSize) : "Data";
        const auto operation = ExecScript(fmt::format(R"sql(
            INSERT INTO `{source}`.`{output_topic}`
            SELECT {output_expression} AS Data
            FROM `{source}`.`{input_topic}` WITH (
                STREAMING = "TRUE",
                FORMAT = "raw",
                SCHEMA = (Data String NOT NULL)
            )
            LIMIT 1;
        )sql", "source"_a = sourceName, "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName,
            "output_expression"_a = outputExpression));

        NYdb::TDriver topicDriver(
            NYdb::TDriverConfig().SetEndpoint(GetKikimrRunner()->GetEndpoint()).SetDatabase(TEST_DATABASE).SetMaxMessageSize(maxMessageSize));
        NYdb::NTopic::TTopicClient topicClient(topicDriver);

        const std::string inputMessage(inputMessageSize, 'x');
        const auto counters = MakeIntrusive<NYdb::NTopic::TWriterCounters>(MakeIntrusive<::NMonitoring::TDynamicCounters>());
        auto writeSession =
            topicClient.CreateSimpleBlockingWriteSession(NYdb::NTopic::TWriteSessionSettings()
                                                             .Path(inputTopicName)
                                                             .PartitionId(0)
                                                             .Counters(counters)
                                                             .Codec(Compressed ? NYdb::NTopic::ECodec::GZIP : NYdb::NTopic::ECodec::RAW));
        UNIT_ASSERT(writeSession->Write(NYdb::NTopic::TWriteMessage(inputMessage), nullptr, TDuration::Seconds(30)));
        UNIT_ASSERT(writeSession->Close(TDuration::Seconds(30)));
        EnsureTopicEndOffset(inputTopicName, 1, topicClient);

        if constexpr (Compressed) {
            UNIT_ASSERT_VALUES_EQUAL(counters->BytesWritten->Val(), inputMessageSize);
            UNIT_ASSERT_GT(counters->BytesWrittenCompressed->Val(), 0);
            UNIT_ASSERT_LT(counters->BytesWrittenCompressed->Val(), static_cast<i64>(maxMessageSize));
        }

        // Avoid logging the full expected payload while polling; compare the data after reading.
        const auto messages =
            ReadTopicMessages(outputTopicName, { "" }, topicClient, TInstant::Zero(), /* sort */ false, /* checkResult */ false);
        UNIT_ASSERT_VALUES_EQUAL(messages.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(messages.front().first.size(), outputMessageSize);
        UNIT_ASSERT_C(inputMessage.compare(0, outputMessageSize, messages.front().first) == 0, "Large topic message contents differ");
        WaitScriptExecution(operation);
        topicDriver.Stop(true);
    }
}

}   // namespace NKikimr::NKqp
