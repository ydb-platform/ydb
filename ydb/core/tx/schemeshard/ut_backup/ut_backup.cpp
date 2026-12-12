#include "ut_helpers/ut_backup_restore_common.h"

#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/wrappers/s3_wrapper.h>
#include <ydb/core/wrappers/ut_helpers/s3_mock.h>
#include <ydb/library/aws_init/aws.h>

#include <library/cpp/testing/hook/hook.h>

#include <util/generic/hash_set.h>
#include <util/string/cast.h>
#include <util/string/printf.h>

#include <atomic>
#include <optional>

using namespace NSchemeShardUT_Private;
using namespace NKikimr::NWrappers::NTestHelpers;

namespace {

Y_TEST_HOOK_BEFORE_RUN(InitAwsAPI) {
    NKikimr::InitAwsAPI();
}

Y_TEST_HOOK_AFTER_RUN(ShutdownAwsAPI) {
    NKikimr::ShutdownAwsAPI();
}

}

Y_UNIT_TEST_SUITE(TBackupTests) {
    using TFillFn = std::function<void(TTestBasicRuntime&)>;

    struct TBackupOptions {
        TDuration ResponseDelay;
        std::optional<ui64> ScheduledLimit;
        THashMap<TString, TString>* ResultData = nullptr;
    };

    auto Backup(TTestBasicRuntime& runtime, const TString& compressionCodec,
            const TString& creationScheme, TFillFn fill, ui32 rowsBatchSize = 128, ui32 minWriteBatchSize = 0,
            const TBackupOptions& options = {})
    {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        std::atomic<ui32> delayedRequests = 0;
        TS3Mock::TSettings settings(port);
        if (options.ResponseDelay) {
            settings.ErrorResponse = [&](TStringBuf, TStringBuf) -> TString {
                // Regression stimulus: HTTP must be slower than simulated timers.
                Sleep(options.ResponseDelay);
                ++delayedRequests;
                return {};
            };
        }
        TS3Mock s3Mock({}, settings);
        UNIT_ASSERT(s3Mock.Start());

        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);

        TestCreateTable(runtime, ++txId, "/MyRoot", creationScheme);
        env.TestWaitNotification(runtime, txId);

        fill(runtime);

        const auto tableDesc = DescribePath(runtime, "/MyRoot/Table", true, true);
        TString tableSchema;
        UNIT_ASSERT(google::protobuf::TextFormat::PrintToString(tableDesc.GetPathDescription(), &tableSchema));

        ui32 partsUploaded = 0;
        ui32 objectsPut = 0;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            partsUploaded += ui32(ev->GetTypeRewrite() == NWrappers::NExternalStorage::EvUploadPartResponse);
            objectsPut += ui32(ev->GetTypeRewrite() == NWrappers::NExternalStorage::EvPutObjectResponse);
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        if (options.ScheduledLimit) {
            runtime.ResetScheduledCount();
            runtime.SetScheduledLimit(*options.ScheduledLimit);
        }
        TestBackup(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableName: "Table"
            Table {
                %s
            }
            S3Settings {
                Endpoint: "localhost:%d"
                Scheme: HTTP
                Limits {
                    MinWriteBatchSize: %d
                }
            }
            ScanSettings {
                RowsBatchSize: %d
            }
            Compression {
                Codec: "%s"
            }
        )", tableSchema.c_str(), port, minWriteBatchSize, rowsBatchSize, compressionCodec.c_str()));
        env.TestWaitNotification(runtime, txId);

        if (options.ResponseDelay) {
            UNIT_ASSERT_GT(delayedRequests.load(), 0);
        }
        if (options.ResultData) {
            *options.ResultData = s3Mock.GetData();
        }

        return std::make_pair(partsUploaded, objectsPut);
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldSucceedOnStandaloneColumnTableWithLocalBloomIndexes, EnableLocalIndexAsSchemeObject) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        runtime.GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
        runtime.GetAppData().FeatureFlags.SetEnableLocalBloomFilterIndex(true);
        runtime.GetAppData().FeatureFlags.SetEnableLocalBloomNgramFilterIndex(true);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(EnableLocalIndexAsSchemeObject);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        runtime.SetLogPriority(NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);

        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapBloomTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "resource_id" Type: "Utf8" }
                Columns { Name: "uid" Type: "Utf8" NotNull: true }
                KeyColumnNames: "timestamp"
                KeyColumnNames: "uid"
                Indexes {
                    Id: 1
                    Name: "idx_bloom"
                    ClassName: "BLOOM_FILTER"
                    BloomFilter {
                        FalsePositiveProbability: 0.01
                        ColumnIds: 2
                    }
                }
                Indexes {
                    Id: 2
                    Name: "idx_ngram"
                    ClassName: "BLOOM_NGRAMM_FILTER"
                    BloomNGrammFilter {
                        NGrammSize: 3
                        FalsePositiveProbability: 0.01
                        CaseSensitive: true
                        ColumnId: 2
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const auto tableDesc = DescribePrivatePath(runtime, "/MyRoot/OlapBloomTable", true, true);
        TString pathSchema;
        UNIT_ASSERT(google::protobuf::TextFormat::PrintToString(tableDesc.GetPathDescription(), &pathSchema));

        TestBackup(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableName: "OlapBloomTable"
            Table {
                %s
            }
            S3Settings {
                Endpoint: "localhost:%d"
                Scheme: HTTP
                Limits {
                    MinWriteBatchSize: 0
                }
            }
            ScanSettings {
                RowsBatchSize: 128
            }
            Compression {
                Codec: "%s"
            }
        )", pathSchema.c_str(), port, ToString(Codec).c_str()));
        env.TestWaitNotification(runtime, txId);

        const auto d = DescribePrivatePath(runtime, "/MyRoot/OlapBloomTable", true, true);
        UNIT_ASSERT_C(d.GetPathDescription().HasColumnTableDescription(),
            "expected column table after backup");
        const auto& schema = d.GetPathDescription().GetColumnTableDescription().GetSchema();
        THashSet<TString> found;
        for (const auto& ix : schema.GetIndexes()) {
            found.insert(ix.GetName());
        }

        const THashSet<TString> expected{"idx_bloom", "idx_ngram"};
        UNIT_ASSERT_VALUES_EQUAL(found, expected);
    }

    Y_UNIT_TEST_WITH_COMPRESSION(ShouldSucceedOnStandaloneColumnTableWithLocalMinMaxIndexes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        runtime.GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
        runtime.GetAppData().FeatureFlags.SetEnableLocalMinMaxIndex(true);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        runtime.SetLogPriority(NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);

        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapMinMaxTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "resource_id" Type: "Utf8" }
                Columns { Name: "uid" Type: "Utf8" NotNull: true }
                KeyColumnNames: "timestamp"
                KeyColumnNames: "uid"
                Indexes {
                    Id: 1
                    Name: "idx_minmax"
                    ClassName: "MIN_MAX"
                    MinMaxIndex {
                        ColumnId: 2
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const auto tableDesc = DescribePrivatePath(runtime, "/MyRoot/OlapMinMaxTable", true, true);
        TString pathSchema;
        UNIT_ASSERT(google::protobuf::TextFormat::PrintToString(tableDesc.GetPathDescription(), &pathSchema));

        TestBackup(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableName: "OlapMinMaxTable"
            Table {
                %s
            }
            S3Settings {
                Endpoint: "localhost:%d"
                Scheme: HTTP
                Limits {
                    MinWriteBatchSize: 0
                }
            }
            ScanSettings {
                RowsBatchSize: 128
            }
            Compression {
                Codec: "%s"
            }
        )", pathSchema.c_str(), port, ToString(Codec).c_str()));
        env.TestWaitNotification(runtime, txId);

        const auto d = DescribePrivatePath(runtime, "/MyRoot/OlapMinMaxTable", true, true);
        UNIT_ASSERT_C(d.GetPathDescription().HasColumnTableDescription(),
            "expected column table after backup");
        const auto& schema = d.GetPathDescription().GetColumnTableDescription().GetSchema();
        THashSet<TString> found;
        for (const auto& ix : schema.GetIndexes()) {
            found.insert(ix.GetName());
        }

        const THashSet<TString> expected{"idx_minmax"};
        UNIT_ASSERT_VALUES_EQUAL(found, expected);
    }

    Y_UNIT_TEST_WITH_COMPRESSION(ShouldSucceedOnSingleShardTable) {
        TTestBasicRuntime runtime;

        Backup(runtime, ToString(Codec), R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )", [](TTestBasicRuntime& runtime) {
            UpdateRow(runtime, "Table", 1, "valueA");
        });
    }

    Y_UNIT_TEST(ShouldSucceedWithSlowS3Responses) {
        TTestBasicRuntime runtime;
        THashMap<TString, TString> data;
        TBackupOptions options;
        options.ResponseDelay = TDuration::MilliSeconds(100);
        // Setup is excluded from this budget. A small backup needs few timers
        // with real-I/O dispatch; fast timer churn exhausts it while HTTP waits.
        options.ScheduledLimit = 1000;
        options.ResultData = &data;

        Backup(runtime, "none", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )", [](TTestBasicRuntime& runtime) {
            UpdateRow(runtime, "Table", 1, "valueA");
        }, 128, 0, options);

        UNIT_ASSERT_VALUES_EQUAL(data.at("/data_00.csv"), "1,\"valueA\"\n");
    }

    Y_UNIT_TEST_WITH_COMPRESSION(ShouldSucceedOnMultiShardTable) {
        TTestBasicRuntime runtime;

        Backup(runtime, ToString(Codec), R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            SplitBoundary {
              KeyPrefix {
                Tuple { Optional { Uint32: 2 } }
              }
            }
        )", [](TTestBasicRuntime& runtime) {
            UpdateRow(runtime, "Table", 1, "valueA", TTestTxConfig::FakeHiveTablets + 0);
            UpdateRow(runtime, "Table", 2, "valueb", TTestTxConfig::FakeHiveTablets + 1);
        });
    }

    Y_UNIT_TEST_WITH_COMPRESSION(BackupUuidColumn) {
        TTestBasicRuntime runtime;

        Backup(runtime, ToString(Codec), R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Uuid" }
            KeyColumnNames: ["key"]
        )", [](TTestBasicRuntime& runtime) {
            NKikimrMiniKQL::TResult result;
            TString error;
            NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, TTestTxConfig::FakeHiveTablets, Sprintf(R"(
                (
                    (let key '( '('key (Uint32 '%d) ) ) )
                    (let row '( '('value (Uuid '"%s") ) ) )
                    (return (AsList (UpdateRow '__user__%s key row) ))
                )
            )", 1, "0000111122223333", "Table"), result, error);

            UNIT_ASSERT_VALUES_EQUAL_C(status, NKikimrProto::EReplyStatus::OK, error);
            UNIT_ASSERT_VALUES_EQUAL(error, "");
        });
    }

    template<ECompressionCodec Codec>
    void ShouldSucceedOnLargeData(ui32 minWriteBatchSize, const std::pair<ui32, ui32>& expectedResult) {
        TTestBasicRuntime runtime;
        const ui32 batchSize = 10;

        const auto actualResult = Backup(runtime, ToString(Codec), R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )", [](TTestBasicRuntime& runtime) {
            for (ui32 i = 0; i < 100 * batchSize; ++i) {
                UpdateRow(runtime, "Table", i, "valueA");
            }
        }, batchSize, minWriteBatchSize);

        UNIT_ASSERT_VALUES_EQUAL(actualResult, expectedResult);
    }

    Y_UNIT_TEST_WITH_COMPRESSION(ShouldSucceedOnLargeData) {
        ShouldSucceedOnLargeData<Codec>(0, std::make_pair(101, 2));
    }

    Y_UNIT_TEST(ShouldSucceedOnLargeData_MinWriteBatch) {
        ShouldSucceedOnLargeData<ECompressionCodec::Zstd>(1 << 20, std::make_pair(0, 3));
    }

    Y_UNIT_TEST_WITH_COMPRESSION(BackupTableWithMultiColumnStatistics) {
        TTestBasicRuntime runtime;

        Backup(runtime, ToString(Codec), R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            MultiColumnStatistics { Name: "s1" ColumnNames: "value" Types: COUNT_MIN_SKETCH }
        )", [](TTestBasicRuntime& runtime) {
            UpdateRow(runtime, "Table", 1, "valueA");
        });
    }

    Y_UNIT_TEST_WITH_COMPRESSION(BackupColumnTableWithMultiColumnStatistics) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        runtime.GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        runtime.SetLogPriority(NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);

        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
            MultiColumnStatistics { Name: "s1" ColumnNames: "data" Types: COUNT_MIN_SKETCH }
        )");
        env.TestWaitNotification(runtime, txId);

        const auto tableDesc = DescribePrivatePath(runtime, "/MyRoot/OlapTable", true, true);
        TString pathSchema;
        UNIT_ASSERT(google::protobuf::TextFormat::PrintToString(tableDesc.GetPathDescription(), &pathSchema));

        TestBackup(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableName: "OlapTable"
            Table {
                %s
            }
            S3Settings {
                Endpoint: "localhost:%d"
                Scheme: HTTP
                Limits {
                    MinWriteBatchSize: 0
                }
            }
            ScanSettings {
                RowsBatchSize: 128
            }
            Compression {
                Codec: "%s"
            }
        )", pathSchema.c_str(), port, ToString(Codec).c_str()));
        env.TestWaitNotification(runtime, txId);
    }

    void TestRejectedYtBackup(TTestActorRuntime& runtime, ui64 txId, const TString& issue) {
        const auto schemeShard = TTestTxConfig::SchemeShard;
        auto request = MakeHolder<TEvTx>(txId, schemeShard);
        auto& tx = *request->Record.AddTransaction();
        tx.SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpBackup);
        tx.SetWorkingDir("/MyRoot");
        auto& backup = *tx.MutableBackup();
        backup.SetTableName("Table");
        auto& settings = *backup.MutableYTSettings();
        settings.SetHost("localhost");
        settings.SetPort(1);
        settings.SetTablePattern("<append=true>//tmp/table");

        AsyncSend(runtime, schemeShard, request.Release());
        TestModificationResults(runtime, txId, {{NKikimrScheme::StatusPreconditionFailed, issue}});
    }

    Y_UNIT_TEST(ShouldRejectBackupToYtOfTableWithGeneratedColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        runtime.GetAppData().FeatureFlags.SetEnableGeneratedStored(true);
        runtime.GetAppData().FeatureFlags.SetEnableGeneratedVirtual(true);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a"   Type: "Int32"  }
            Columns { Name: "b"   Type: "Int32"  }
            Columns {
                Name: "sum"
                Type: "Int32"
                DefaultFromExpression {
                    ExprText: "a + b"
                    Stored: true
                    DependencyColumnNames: ["a", "b"]
                }
            }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestRejectedYtBackup(runtime, ++txId, "Cannot backup table with generated column 'sum'");
    }

    Y_UNIT_TEST(ShouldRejectBackupToYtOfTableWithDefaultExpression) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        runtime.GetAppData().FeatureFlags.SetEnableDefaultFromExpression(true);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"pb(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns {
                Name: "ts"
                Type: "Timestamp"
                DefaultFromExpression {
                    ExprText: "CurrentUtcTimestamp()"
                    Stored: true Writable: true
                }
            }
            KeyColumnNames: ["key"]
        )pb");
        env.TestWaitNotification(runtime, txId);

        TestRejectedYtBackup(runtime, ++txId, "Cannot backup table with DEFAULT expression column 'ts'");
    }

} // TBackupTests
