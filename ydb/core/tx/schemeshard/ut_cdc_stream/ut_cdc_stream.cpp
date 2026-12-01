#include <ydb/core/base/hive.h>
#include <ydb/core/metering/metering.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/persqueue/writer/source_id_encoding.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/schemeshard/schemeshard__operation_create_cdc_stream.h>
#include <ydb/core/tx/schemeshard/schemeshard_billing_helpers.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/schemeshard_private.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/public/lib/value/value.h>

#include <google/protobuf/text_format.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>

#include <util/string/cast.h>
#include <util/string/escape.h>
#include <util/string/hex.h>
#include <util/string/join.h>
#include <util/string/printf.h>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

struct TCdcIndexTestCase {
    TString ImplTable;
    TString Schema;
};

TCdcIndexTestCase MakeCdcIndexTestCase(NKikimrSchemeOp::EIndexType type) {
    const bool vector = type == NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree;
    const TString description = vector ? R"(
        VectorIndexKmeansTreeDescription {
            Settings {
                settings { metric: DISTANCE_COSINE vector_type: VECTOR_TYPE_FLOAT vector_dimension: 2 }
                clusters: 2
                levels: 1
            }
        }
    )" : "";

    return {
        vector ? "indexImplPostingTable" : "indexImplTable",
        Sprintf(R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "indexed" Type: "String" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "SyncIndex"
                KeyColumnNames: ["indexed"]
                Type: %s
                %s
            }
            IndexDescription {
                Name: "AsyncIndex"
                KeyColumnNames: ["indexed"]
                Type: EIndexTypeGlobalAsync
            }
        )", NKikimrSchemeOp::EIndexType_Name(type).c_str(), description.c_str()),
    };
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(TCdcStreamTests) {
    Y_UNIT_TEST(Basic) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::PathExist,
            NLs::StreamMode(NKikimrSchemeOp::ECdcStreamModeKeysOnly),
            NLs::StreamFormat(NKikimrSchemeOp::ECdcStreamFormatProto),
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateReady),
            NLs::StreamVirtualTimestamps(false),
            NLs::StreamUserSIDs(false),
        });
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl"), {NLs::PathExist});

        TestAlterCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Stream"
            Disable {}
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::PathExist,
            NLs::StreamMode(NKikimrSchemeOp::ECdcStreamModeKeysOnly),
            NLs::StreamFormat(NKikimrSchemeOp::ECdcStreamFormatProto),
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateDisabled),
        });

        TestDropCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Stream"
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {NLs::PathNotExist});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(DropMultipleStreams) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream1"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream2"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Verify both streams exist
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream1"), {
            NLs::PathExist,
            NLs::StreamMode(NKikimrSchemeOp::ECdcStreamModeKeysOnly),
            NLs::StreamFormat(NKikimrSchemeOp::ECdcStreamFormatProto),
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateReady),
        });
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream2"), {
            NLs::PathExist,
            NLs::StreamMode(NKikimrSchemeOp::ECdcStreamModeKeysOnly),
            NLs::StreamFormat(NKikimrSchemeOp::ECdcStreamFormatProto),
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateReady),
        });

        // Drop both streams in one go
        TestDropCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Stream1"
            StreamName: "Stream2"
        )");
        env.TestWaitNotification(runtime, txId);

        // Verify both streams are deleted
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream1"), {NLs::PathNotExist});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream2"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(VirtualTimestamps) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableChangefeedDynamoDBStreamsFormat(true)
            .EnableChangefeedDebeziumJsonFormat(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        for (const char* format : TVector<const char*>{"Proto", "Json"}) {
            TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
                TableName: "Table"
                StreamDescription {
                  Name: "Stream%s"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormat%s
                  VirtualTimestamps: true
                }
            )", format, format));
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePrivatePath(runtime, Sprintf("/MyRoot/Table/Stream%s", format)), {
                NLs::StreamVirtualTimestamps(true),
            });
        }

        for (const char* format : TVector<const char*>{"DynamoDBStreamsJson", "DebeziumJson"}) {
            TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
                TableName: "Table"
                StreamDescription {
                  Name: "Stream%s"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormat%s
                  VirtualTimestamps: true
                }
            )", format, format), {NKikimrScheme::StatusInvalidParameter});
        }
    }

    Y_UNIT_TEST(UserSIDs) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableChangefeedDynamoDBStreamsFormat(true)
            .EnableChangefeedDebeziumJsonFormat(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        for (const char* format : TVector<const char*>{"Proto", "Json", "DebeziumJson"}) {
            TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
                TableName: "Table"
                StreamDescription {
                  Name: "Stream%s"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormat%s
                  UserSIDs: true
                }
            )", format, format));
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePrivatePath(runtime, Sprintf("/MyRoot/Table/Stream%s", format)), {
                NLs::StreamUserSIDs(true),
            });
        }
    }

    Y_UNIT_TEST(TraceIds) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableChangefeedDynamoDBStreamsFormat(true)
            .EnableChangefeedDebeziumJsonFormat(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        for (const char* format : TVector<const char*>{"Proto", "Json", "DebeziumJson"}) {
            TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
                TableName: "Table"
                StreamDescription {
                  Name: "Stream%s"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormat%s
                  TraceIds: true
                }
            )", format, format));
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePrivatePath(runtime, Sprintf("/MyRoot/Table/Stream%s", format)), {
                NLs::StreamTraceIds(true),
            });
        }
    }

    Y_UNIT_TEST(ResolvedTimestamps) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableChangefeedDynamoDBStreamsFormat(true)
            .EnableChangefeedDebeziumJsonFormat(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        for (const char* format : TVector<const char*>{"Proto", "Json"}) {
            TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
                TableName: "Table"
                StreamDescription {
                  Name: "Stream%s"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormat%s
                  ResolvedTimestampsIntervalMs: 1000
                }
            )", format, format));
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePrivatePath(runtime, Sprintf("/MyRoot/Table/Stream%s", format)), {
                NLs::StreamResolvedTimestamps(TDuration::MilliSeconds(1000)),
            });
        }

        for (const char* format : TVector<const char*>{"DynamoDBStreamsJson", "DebeziumJson"}) {
            TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
                TableName: "Table"
                StreamDescription {
                  Name: "Stream%s"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormat%s
                  ResolvedTimestampsIntervalMs: 1000
                }
            )", format, format), {NKikimrScheme::StatusInvalidParameter});
        }
    }

    Y_UNIT_TEST(SchemaChanges) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        for (const char* format : TVector<const char*>{"Json"}) {
            TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
                TableName: "Table"
                StreamDescription {
                  Name: "Stream%s"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormat%s
                  SchemaChanges: true
                }
            )", format, format));
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePrivatePath(runtime, Sprintf("/MyRoot/Table/Stream%s", format)), {
                NLs::StreamSchemaChanges(true),
            });
        }

        for (const char* format : TVector<const char*>{"Proto", "DynamoDBStreamsJson", "DebeziumJson"}) {
            TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
                TableName: "Table"
                StreamDescription {
                  Name: "Stream%s"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormat%s
                  SchemaChanges: true
                }
            )", format, format), {NKikimrScheme::StatusInvalidParameter});
        }
    }

    Y_UNIT_TEST(SchemaChangesRejectUnnamedFamilies) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
            PartitionConfig {
              ColumnFamilies { Id: 0 StorageConfig { SysLog {} Log {} } }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "value" Family: 1 }
            PartitionConfig {
              ColumnFamilies { Id: 1 ColumnCodec: ColumnCodecLZ4 }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatJson
              SchemaChanges: true
            }
        )", {NKikimrScheme::StatusInvalidParameter});

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "LegacyStream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatJson
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            PartitionConfig {
              ColumnFamilies { Id: 1 ColumnCodec: ColumnCodecPlain }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "OtherTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
            PartitionConfig {
              ColumnFamilies { Id: 0 StorageConfig { SysLog {} Log {} } }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "OtherTable"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatJson
              SchemaChanges: true
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "OtherTable"
            Columns { Name: "value" Family: 1 }
            PartitionConfig {
              ColumnFamilies { Id: 1 ColumnCodec: ColumnCodecLZ4 }
            }
        )", {NKikimrScheme::StatusPreconditionFailed});
    }

    Y_UNIT_TEST(RetentionPeriod) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        for (const auto& rp : {
            TDuration::Hours(12),
            TDuration::Days(7),
            TDuration::Seconds(TSchemeShard::MaxPQLifetimeSeconds),
            TDuration::Days(60),
        }) {
            const auto status = rp.Seconds() <= TSchemeShard::MaxPQLifetimeSeconds
                ? NKikimrScheme::StatusAccepted
                : NKikimrScheme::StatusInvalidParameter;

            TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
                TableName: "Table"
                StreamDescription {
                  Name: "Stream%lu"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormatProto
                }
                RetentionPeriodSeconds: %lu
            )", rp.Seconds(), rp.Seconds()), {status});

            if (status != NKikimrScheme::StatusAccepted) {
                continue;
            }

            env.TestWaitNotification(runtime, txId);
            TestDescribeResult(DescribePrivatePath(runtime, Sprintf("/MyRoot/Table/Stream%lu/streamImpl", rp.Seconds())), {
                NLs::PathExist,
                NLs::RetentionPeriod(rp),
            });
        }

        // The CDC request uses uint64, while the generated topic config uses int32.
        // The overflow value would become a valid one-day retention if narrowed first.
        constexpr ui64 overflowingRetention = (ui64(1) << 32) + 86400;
        for (const ui64 retention : {
            ui64(0),
            ui64(TSchemeShard::MaxPQLifetimeSeconds) + 1,
            overflowingRetention,
        }) {
            const TString streamName = TStringBuilder() << "InvalidRetention" << retention;
            TestCreateCdcStream(runtime, ++txId, "/MyRoot", TStringBuilder() << R"(
                TableName: "Table"
                StreamDescription {
                  Name: ")" << streamName << R"("
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormatProto
                }
                RetentionPeriodSeconds: )" << retention,
                {{NKikimrScheme::StatusInvalidParameter, TStringBuilder() << "Invalid retention period: specified: " << retention << "s"}});
            const TString streamPath = TStringBuilder() << "/MyRoot/Table/" << streamName;
            TestDescribeResult(DescribePrivatePath(runtime, streamPath), {NLs::PathNotExist});
        }
    }

    Y_UNIT_TEST(TopicPartitions) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        for (const auto& keyType : TVector<TString>{"Uint64", "Uint32", "Utf8"}) {
            const auto status = keyType != "Utf8"
                ? NKikimrScheme::StatusAccepted
                : NKikimrScheme::StatusInvalidParameter;

            TestCreateTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
                Name: "Table%s"
                Columns { Name: "key" Type: "%s" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )", keyType.c_str(), keyType.c_str()));
            env.TestWaitNotification(runtime, txId);

            TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
                TableName: "Table%s"
                StreamDescription {
                  Name: "Stream"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormatProto
                }
                TopicPartitions: 10
            )", keyType.c_str()), {status});

            if (status != NKikimrScheme::StatusAccepted) {
                continue;
            }

            env.TestWaitNotification(runtime, txId);
            TestDescribeResult(DescribePrivatePath(runtime, Sprintf("/MyRoot/Table%s/Stream/streamImpl", keyType.c_str())), {
                NLs::PathExist,
                NLs::CheckPartCount("streamImpl", 10, 2, 5, 10),
            });
        }

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
            TopicPartitions: 0
        )", {NKikimrScheme::StatusInvalidParameter});
    }

    Y_UNIT_TEST(TopicAutoPartitioningMinGreaterThanMax) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
            TopicPartitions: 64
            TopicAutoPartitioning: true
            MaxPartitionCount: 10
        )", {{NKikimrScheme::StatusInvalidParameter, "Invalid min and max partition count"}});

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {NLs::PathNotExist});

        // The PQ sub-operation rejected the request after the CDC parts proposed.
        // Rollback must release both the stream name and table state for this retry.
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
            TopicPartitions: 10
            TopicAutoPartitioning: true
            MaxPartitionCount: 10
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl"), {
            NLs::PathExist,
            NLs::CheckPartCount("streamImpl", 10, 2, 5, 10),
            NLs::RetentionPeriod(TDuration::Days(1)),
        });
    }

    Y_UNIT_TEST(Attributes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
              UserAttributes { Key: "key" Value: "value" }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            [=](const NKikimrScheme::TEvDescribeSchemeResult& record) {
                const auto& table = record.GetPathDescription().GetTable();
                UNIT_ASSERT_VALUES_EQUAL(table.CdcStreamsSize(), 1);

                const auto& stream = table.GetCdcStreams(0);
                UNIT_ASSERT_VALUES_EQUAL(stream.UserAttributesSize(), 1);

                const auto& attr = stream.GetUserAttributes(0);
                UNIT_ASSERT_VALUES_EQUAL(attr.GetKey(), "key");
                UNIT_ASSERT_VALUES_EQUAL(attr.GetValue(), "value");
            }
        });

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::UserAttrsHas({
                {"key", "value"},
            })
        });
    }

    Y_UNIT_TEST(ReplicationAttribute) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
              UserAttributes { Key: "__async_replication" Value: "value" }
            }
        )", {NKikimrScheme::StatusInvalidParameter});

        NJson::TJsonValue json;
        json["id"] = "some-id";
        json["path"] = "/some/path";
        const auto jsonString = NJson::WriteJson(json, false);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
              UserAttributes { Key: "__async_replication" Value: "%s" }
            }
        )", EscapeC(jsonString).c_str()));
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::UserAttrsHas({
                {"__async_replication", jsonString},
            })
        });

        // now it is forbidden to change the scheme
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "extra" Type: "Uint64" }
        )", {NKikimrScheme::StatusPreconditionFailed});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            DropColumns { Name: "value" }
        )", {NKikimrScheme::StatusPreconditionFailed});

        // A schema-aware stream does not make a mixed table safe: the legacy
        // stream still cannot consume a column-change record.
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableName: "Table"
            StreamDescription {
              Name: "SchemaStream"
              Mode: ECdcStreamModeUpdate
              Format: ECdcStreamFormatJson
              SchemaChanges: true
              UserAttributes { Key: "__async_replication" Value: "%s" }
            }
        )", EscapeC(jsonString).c_str()));
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "mixed_extra" Type: "Uint64" }
        )", {NKikimrScheme::StatusPreconditionFailed});

        // After removing the legacy stream, ordinary ADD/DROP is allowed.
        TestDropCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Stream"
        )");
        env.TestWaitNotification(runtime, txId);

        // now it is allowed to change the scheme
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "extra" Type: "Uint64" }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "extra" EmptyDefault: NULL_VALUE }
        )", {NKikimrScheme::StatusPreconditionFailed});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            DropColumns { Name: "value" }
        )");
        env.TestWaitNotification(runtime, txId);
    }

    NKikimrSchemeOp::TCreateCdcStream ReplicationStream(bool supportsTopicAutopartitioning) {
        NJson::TJsonValue attrs;
        attrs["id"] = "1";
        attrs["path"] = "/Root/replica";
        attrs["supports_topic_autopartitioning"] = supportsTopicAutopartitioning;

        NKikimrSchemeOp::TCreateCdcStream op;
        auto& descr = *op.MutableStreamDescription();
        descr.SetName("Stream");
        descr.SetMode(NKikimrSchemeOp::ECdcStreamModeUpdate);
        descr.SetFormat(NKikimrSchemeOp::ECdcStreamFormatJson);
        auto* attr = descr.AddUserAttributes();
        attr->SetKey("__async_replication");
        attr->SetValue(NJson::WriteJson(attrs, false));
        return op;
    }

    NKikimrSchemeOp::TCreateCdcStream GlobalReplicationStream(bool supportsTopicAutopartitioning, bool supportsKeyRangeAutopartitioning) {
        NJson::TJsonValue attrs;
        attrs["id"] = "1";
        attrs["path"] = "/Root/replica";
        attrs["supports_topic_autopartitioning"] = supportsTopicAutopartitioning;
        attrs["supports_key_range_autopartitioning"] = supportsKeyRangeAutopartitioning;

        NKikimrSchemeOp::TCreateCdcStream op;
        op.SetTableName("Table");
        auto& descr = *op.MutableStreamDescription();
        descr.SetName("Stream");
        descr.SetMode(NKikimrSchemeOp::ECdcStreamModeUpdate);
        descr.SetFormat(NKikimrSchemeOp::ECdcStreamFormatJson);
        descr.SetVirtualTimestamps(true);
        descr.SetResolvedTimestampsIntervalMs(1000);
        auto* attr = descr.AddUserAttributes();
        attr->SetKey("__async_replication");
        attr->SetValue(NJson::WriteJson(attrs, false));
        return op;
    }

    // No tablets: the changefeed topic shape is decided before hive creates anything.
    Y_UNIT_TEST(ReplicationTopicFor50000Shards) {
        const ui64 maxShardsInPath = TSchemeLimits{}.MaxShardsInPath;
        const auto params = NCdc::MakeCdcPqPartParams(ReplicationStream(true), 50'000, maxShardsInPath, TFeatureFlags());
        UNIT_ASSERT(params.ReplicationAutoPartitioning);
        UNIT_ASSERT_VALUES_EQUAL(params.MinPartitionCount, 50'000 / 16);
        UNIT_ASSERT_VALUES_EQUAL(params.MaxPartitionCount, maxShardsInPath);
        UNIT_ASSERT_VALUES_EQUAL(params.TotalGroupCount, maxShardsInPath);
        UNIT_ASSERT_VALUES_EQUAL(params.PartitionPerTablet, 2);
    }

    Y_UNIT_TEST(ReplicationTopicMinIsQuarterOfMax) {
        // 200000 / 16 = 12500, above MaxShardsInPath / 4.
        const ui64 maxShardsInPath = TSchemeLimits{}.MaxShardsInPath;
        const auto params = NCdc::MakeCdcPqPartParams(ReplicationStream(true), 200'000, maxShardsInPath, TFeatureFlags());
        UNIT_ASSERT(params.ReplicationAutoPartitioning);
        UNIT_ASSERT_VALUES_EQUAL(params.MinPartitionCount, maxShardsInPath / 4);
        UNIT_ASSERT_VALUES_EQUAL(params.MaxPartitionCount, maxShardsInPath);
        UNIT_ASSERT_VALUES_EQUAL(params.TotalGroupCount, maxShardsInPath);
        UNIT_ASSERT_VALUES_EQUAL(params.PartitionPerTablet, 2);
    }

    Y_UNIT_TEST(ReplicationTopicForSmallTable) {
        const auto params = NCdc::MakeCdcPqPartParams(ReplicationStream(true), 8, TSchemeLimits{}.MaxShardsInPath, TFeatureFlags());
        UNIT_ASSERT(params.ReplicationAutoPartitioning);
        UNIT_ASSERT_VALUES_EQUAL(params.MinPartitionCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(params.MaxPartitionCount, 128);
        UNIT_ASSERT_VALUES_EQUAL(params.TotalGroupCount, 8);
        UNIT_ASSERT_VALUES_EQUAL(params.PartitionPerTablet, 2);
    }

    Y_UNIT_TEST(ReplicationTopicMaxPartitionCountFollowsPathLimit) {
        const auto params = NCdc::MakeCdcPqPartParams(ReplicationStream(true), 50'000, 1'000, TFeatureFlags());
        UNIT_ASSERT(params.ReplicationAutoPartitioning);
        UNIT_ASSERT_VALUES_EQUAL(params.MinPartitionCount, 1'000 / 4);
        UNIT_ASSERT_VALUES_EQUAL(params.MaxPartitionCount, 1'000);
        UNIT_ASSERT_VALUES_EQUAL(params.TotalGroupCount, 1'000);
    }

    Y_UNIT_TEST(ReplicationTopicExplicitPartitionsStayRequested) {
        const ui64 maxShardsInPath = TSchemeLimits{}.MaxShardsInPath;
        auto small = ReplicationStream(true);
        small.SetTopicPartitions(5);
        const auto smallParams = NCdc::MakeCdcPqPartParams(small, 50'000, maxShardsInPath, TFeatureFlags());
        UNIT_ASSERT(smallParams.ReplicationAutoPartitioning);
        UNIT_ASSERT_VALUES_EQUAL(smallParams.TotalGroupCount, 5);
        UNIT_ASSERT_VALUES_EQUAL(smallParams.MinPartitionCount, 5);
        UNIT_ASSERT_VALUES_EQUAL(smallParams.MaxPartitionCount, maxShardsInPath);

        // Above the formula minimum, the request itself is the strategy minimum.
        auto requested = ReplicationStream(true);
        requested.SetTopicPartitions(10'000);
        const auto requestedParams = NCdc::MakeCdcPqPartParams(requested, 50'000, maxShardsInPath, TFeatureFlags());
        UNIT_ASSERT_VALUES_EQUAL(requestedParams.TotalGroupCount, 10'000);
        UNIT_ASSERT_VALUES_EQUAL(requestedParams.MinPartitionCount, 10'000);
        UNIT_ASSERT_VALUES_EQUAL(requestedParams.MaxPartitionCount, maxShardsInPath);

        auto aboveLimit = ReplicationStream(true);
        aboveLimit.SetTopicPartitions(100'000);
        const auto capped = NCdc::MakeCdcPqPartParams(aboveLimit, 50'000, maxShardsInPath, TFeatureFlags());
        UNIT_ASSERT_VALUES_EQUAL(capped.TotalGroupCount, maxShardsInPath);
        UNIT_ASSERT_VALUES_EQUAL(capped.MinPartitionCount, maxShardsInPath);
        UNIT_ASSERT_VALUES_EQUAL(capped.MaxPartitionCount, maxShardsInPath);
    }

    Y_UNIT_TEST(ReplicationTopicWithoutAutopartitioning) {
        const ui64 maxShardsInPath = TSchemeLimits{}.MaxShardsInPath;
        const auto params = NCdc::MakeCdcPqPartParams(ReplicationStream(false), 50'000, maxShardsInPath, TFeatureFlags());
        UNIT_ASSERT(!params.ReplicationAutoPartitioning);
        UNIT_ASSERT_VALUES_EQUAL(params.TotalGroupCount, 50'000);
        UNIT_ASSERT_VALUES_EQUAL(params.PartitionPerTablet, 2);
    }

    Y_UNIT_TEST(ShouldPartitionTopicByKeyWhenKeyRangeHeartbeats) {
        // given
        const ui64 maxShardsInPath = TSchemeLimits{}.MaxShardsInPath;
        const auto stream = GlobalReplicationStream(true, true);
        TFeatureFlags featureFlags;
        featureFlags.SetEnableCdcKeyRangeHeartbeats(true);

        // when
        const auto params = NCdc::MakeCdcPqPartParams(stream, 50'000, maxShardsInPath, featureFlags);

        // then
        UNIT_ASSERT(!params.ReplicationAutoPartitioning);
        UNIT_ASSERT(params.KeyRangeAutoPartitioning);
        UNIT_ASSERT_VALUES_EQUAL(params.TotalGroupCount, 50'000);
        UNIT_ASSERT_VALUES_EQUAL(params.MinPartitionCount, 50'000);
        UNIT_ASSERT_VALUES_EQUAL(params.MaxPartitionCount, Max<ui64>(50'000, maxShardsInPath));
    }

    Y_UNIT_TEST(ShouldPartitionTopicByHashWhenKeyRangeFlagDisabledAndStreamSendsResolvedHeartbeats) {
        // given
        const ui64 maxShardsInPath = TSchemeLimits{}.MaxShardsInPath;
        const auto stream = GlobalReplicationStream(true, true);

        // when
        const auto params = NCdc::MakeCdcPqPartParams(stream, 50'000, maxShardsInPath, TFeatureFlags());

        // then
        UNIT_ASSERT(params.ReplicationAutoPartitioning);
        UNIT_ASSERT_VALUES_EQUAL(params.MinPartitionCount, 50'000 / 16);
        UNIT_ASSERT_VALUES_EQUAL(params.MaxPartitionCount, maxShardsInPath);
        UNIT_ASSERT_VALUES_EQUAL(params.TotalGroupCount, maxShardsInPath);
        UNIT_ASSERT_VALUES_EQUAL(params.PartitionPerTablet, 2);
    }

    Y_UNIT_TEST(CdcStreamTopicUnsetMaxDefaults) {
        // An unset max defaults to max(min, 50) in DoCreatePqPart: a min above 50
        // is always covered (min=64 -> max=64), a small one keeps the historical
        // ceiling of 50 (min=10 -> max=50). Without the default, min > max used
        // to hit "Invalid min and max partition count specified: 64 > 50", which
        // was silently accepted and left the stream without a topic.
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions());
        ui64 txId = 100;

        for (const TString name : {"Table64", "Table10"}) {
            TestCreateTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
                Name: "%s"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "value" Type: "Uint64" }
                KeyColumnNames: ["key"]
            )", name.data()));
            env.TestWaitNotification(runtime, txId);

            TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
                TableName: "%s"
                StreamDescription {
                  Name: "Stream"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormatProto
                }
                TopicPartitions: %u
                TopicAutoPartitioning: true
            )", name.data(), name == "Table64" ? 64 : 10));
            env.TestWaitNotification(runtime, txId);
        }

        {
            const auto topicDescribe = DescribePrivatePath(runtime, "/MyRoot/Table64/Stream/streamImpl");
            TestDescribeResult(topicDescribe, {NLs::PathExist});
            const auto& strategy = topicDescribe.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig().GetPartitionStrategy();
            UNIT_ASSERT_VALUES_EQUAL(strategy.GetMinPartitionCount(), 64);
            UNIT_ASSERT_VALUES_EQUAL(strategy.GetMaxPartitionCount(), 64);
        }
        {
            const auto topicDescribe = DescribePrivatePath(runtime, "/MyRoot/Table10/Stream/streamImpl");
            TestDescribeResult(topicDescribe, {NLs::PathExist});
            const auto& strategy = topicDescribe.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig().GetPartitionStrategy();
            UNIT_ASSERT_VALUES_EQUAL(strategy.GetMinPartitionCount(), 10);
            UNIT_ASSERT_VALUES_EQUAL(strategy.GetMaxPartitionCount(), 50);
        }
    }

    Y_UNIT_TEST(DocApi) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableChangefeedDynamoDBStreamsFormat(true)
            .EnableChangefeedDebeziumJsonFormat(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "RowTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "DocumentTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )", {NKikimrScheme::StatusAccepted}, AlterUserAttrs({{"__document_api_version", "1"}}));
        env.TestWaitNotification(runtime, txId);

        // non-document table
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "RowTable"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeNewAndOldImages
              Format: ECdcStreamFormatDynamoDBStreamsJson
            }
        )", {NKikimrScheme::StatusInvalidParameter});

        // invalid mode
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "DocumentTable"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeUpdate
              Format: ECdcStreamFormatDynamoDBStreamsJson
            }
        )", {NKikimrScheme::StatusInvalidParameter});

        // invalid format
        for (const char* format : TVector<const char*>{"Proto", "Json", "DebeziumJson"}) {
            TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
                TableName: "DocumentTable"
                StreamDescription {
                  Name: "Stream"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormat%s
                  AwsRegion: "foo"
                }
            )", format), {NKikimrScheme::StatusInvalidParameter});
        }

        // ok
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "DocumentTable"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeNewAndOldImages
              Format: ECdcStreamFormatDynamoDBStreamsJson
              AwsRegion: "ru-central1"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/DocumentTable/Stream"), {
            NLs::PathExist,
            NLs::StreamMode(NKikimrSchemeOp::ECdcStreamModeNewAndOldImages),
            NLs::StreamFormat(NKikimrSchemeOp::ECdcStreamFormatDynamoDBStreamsJson),
            NLs::StreamAwsRegion("ru-central1"),
        });
    }

    Y_UNIT_TEST(DocApiNegative) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableChangefeedDynamoDBStreamsFormat(false));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "DocumentTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )", {NKikimrScheme::StatusAccepted}, AlterUserAttrs({{"__document_api_version", "1"}}));
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "DocumentTable"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeNewAndOldImages
              Format: ECdcStreamFormatDynamoDBStreamsJson
              AwsRegion: "ru-central1"
            }
        )", {NKikimrScheme::StatusPreconditionFailed});
    }

    Y_UNIT_TEST(Negative) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestMkDir(runtime, ++txId, "/MyRoot/Table/Stream", "Dir", {NKikimrScheme::StatusNameConflict});

        TestCreateTable(runtime, ++txId, "/MyRoot/Table/Stream", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )", {NKikimrScheme::StatusNameConflict});

        TestCreatePQGroup(runtime, ++txId, "/MyRoot/Table/Stream", R"(
            Name: "streamImpl2"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig: { PartitionConfig { LifetimeSeconds: 3600 } }
        )", {NKikimrScheme::StatusNameConflict});
    }

    Y_UNIT_TEST(DisableProtoSourceIdInfo) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(false));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )", {NKikimrScheme::StatusPreconditionFailed});
    }

    Y_UNIT_TEST(CreateStream) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestCreateCdcStream(runtime, ++txId, "/", R"(
            TableName: "MyRoot"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )", {NKikimrScheme::StatusNameConflict});

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "UnknownTable"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )", {NKikimrScheme::StatusPathDoesNotExist});

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "indexed" Type: "Uint64" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Index"
              KeyColumnNames: ["indexed"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Index"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )", {NKikimrScheme::StatusNameConflict});

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
            }
        )", {NKikimrScheme::StatusInvalidParameter});

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )", {NKikimrScheme::StatusPathDoesNotExist});
    }

    Y_UNIT_TEST(AlterStream) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestAlterCdcStream(runtime, ++txId, "/", R"(
            TableName: "MyRoot"
            StreamName: "Stream"
            Disable {}
        )", {NKikimrScheme::StatusNameConflict});

        TestAlterCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "UnknownTable"
            StreamName: "Stream"
            Disable {}
        )", {NKikimrScheme::StatusPathDoesNotExist});

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "indexed" Type: "Uint64" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Index"
              KeyColumnNames: ["indexed"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Index"
            Disable {}
        )", {NKikimrScheme::StatusNameConflict});

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Stream"
        )", {NKikimrScheme::StatusInvalidParameter});
    }

    Y_UNIT_TEST(DropStream) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestDropCdcStream(runtime, ++txId, "/", R"(
            TableName: "MyRoot"
            StreamName: "Stream"
        )", {NKikimrScheme::StatusNameConflict});
        TestDropCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "UnknownTable"
            StreamName: "Stream"
        )", {NKikimrScheme::StatusPathDoesNotExist});

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "indexed" Type: "Uint64" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Index"
              KeyColumnNames: ["indexed"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDropCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Index"
        )", {NKikimrScheme::StatusNameConflict});
        TestDropCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "UnknownStream"
        )", {NKikimrScheme::StatusPathDoesNotExist});

        TestDropCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Stream"
        )");
        env.TestWaitNotification(runtime, txId);

        TestDropCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Stream"
        )", {NKikimrScheme::StatusPathDoesNotExist});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {NLs::PathNotExist});

        // drop table + index + stream
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::PathNotExist});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {NLs::PathNotExist});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl"), {NLs::PathNotExist});

        // drop table + stream
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::PathNotExist});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {NLs::PathNotExist});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(AlterStreamImplShouldFail) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterPQGroup(runtime, ++txId, "/MyRoot/Table/Stream", R"(
            Name: "streamImpl"
            PQTabletConfig: { PartitionConfig { LifetimeSeconds: 3600 } }
        )", {NKikimrScheme::StatusNameConflict});
    }

    Y_UNIT_TEST(DropStreamImplShouldFail) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDropPQGroup(runtime, ++txId, "/MyRoot/Table/Stream", "streamImpl", {NKikimrScheme::StatusNameConflict});
    }

    Y_UNIT_TEST(CopyTableShouldNotCopyStream) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {NLs::PathExist});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl"), {NLs::PathExist});

        TestCopyTable(runtime, ++txId, "/MyRoot", "TableCopy", "/MyRoot/Table");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/TableCopy/Stream"), {NLs::PathNotExist});

        TestConsistentCopyTables(runtime, ++txId, "/", R"(
            CopyTableDescriptions {
              SrcPath: "/MyRoot/Table"
              DstPath: "/MyRoot/TableConsistentCopy"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/TableCopy/Stream"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(MoveTableShouldFail) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestMoveTable(runtime, ++txId, "/MyRoot/Table", "/MyRoot/TableMoved", {NKikimrScheme::StatusPreconditionFailed});
    }

    Y_UNIT_TEST(CheckSchemeLimits) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        // index should not affect stream limits
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "indexed" Type: "Uint64" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Index"
              KeyColumnNames: ["indexed"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TSchemeLimits limits;
        limits.MaxTableCdcStreams = 2;
        SetSchemeshardSchemaLimits(runtime, limits);

        ui32 nStreams = 0;

        for (ui32 i = 0; i <= limits.MaxTableCdcStreams; ++i) {
            const auto status = i < limits.MaxTableCdcStreams
                ? NKikimrScheme::StatusAccepted
                : NKikimrScheme::StatusResourceExhausted;

            TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
                TableName: "Table"
                StreamDescription {
                  Name: "Stream%u"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormatProto
                }
            )", i), {status});
            env.TestWaitNotification(runtime, txId);

            if (status == NKikimrScheme::StatusAccepted) {
                nStreams++;
            }
        }

        limits.MaxChildrenInDir = limits.MaxTableCdcStreams + 1 + 1 /* for index */;
        limits.MaxTableCdcStreams = limits.MaxChildrenInDir + 1;
        SetSchemeshardSchemaLimits(runtime, limits);

        for (ui32 i = limits.MaxTableCdcStreams; i <= limits.MaxChildrenInDir; ++i) {
            const auto status = i < limits.MaxChildrenInDir
                ? NKikimrScheme::StatusAccepted
                : NKikimrScheme::StatusResourceExhausted;

            TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
                TableName: "Table"
                StreamDescription {
                  Name: "Stream%u"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormatProto
                }
            )", i), {status});
            env.TestWaitNotification(runtime, txId);

            if (status == NKikimrScheme::StatusAccepted) {
                nStreams++;
            }
        }

        limits = TSchemeLimits();
        limits.MaxPQPartitions = 3;
        SetSchemeshardSchemaLimits(runtime, limits);

        for (ui32 i = nStreams; i <= limits.MaxPQPartitions; ++i) {
            const auto status = i < limits.MaxPQPartitions
                ? NKikimrScheme::StatusAccepted
                : NKikimrScheme::StatusResourceExhausted;

            TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
                TableName: "Table"
                StreamDescription {
                  Name: "Stream%u"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormatProto
                }
            )", i), {status});
            env.TestWaitNotification(runtime, txId);
        }
    }

    Y_UNIT_TEST(RebootSchemeShard) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 2
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        TestDropCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Stream"
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(HeartbeatModeCannotBeSetInRequest) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        for (const char* setting : TVector<const char*>{
            "HeartbeatMode: ECdcStreamHeartbeatModeAggregated",
            "HeartbeatMode: ECdcStreamHeartbeatModeDirect",
            "AggregatorTabletId: 72075186224037888",
        }) {
            TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
                TableName: "Table"
                StreamDescription {
                  Name: "Stream"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormatProto
                  ResolvedTimestampsIntervalMs: 1000
                  %s
                }
            )", setting), {{NKikimrScheme::StatusPreconditionFailed, "HeartbeatMode and AggregatorTabletId"}});
        }

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST_FLAG(DropRestoredCdcAggregator, dropTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        const ui64 schemeShard = TTestTxConfig::SchemeShard;
        const auto emptyDomain = DescribePath(runtime, "/MyRoot").GetPathDescription().GetDomainDescription();
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto tableDomain = DescribePath(runtime, "/MyRoot").GetPathDescription().GetDomainDescription();

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
              ResolvedTimestampsIntervalMs: 1000
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::StreamHeartbeatMode(NKikimrSchemeOp::ECdcStreamHeartbeatModeDirect),
            NLs::StreamHasAggregatorTabletId(false),
        });

        RebootTablet(runtime, schemeShard, runtime.AllocateEdgeActor());

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::StreamHeartbeatMode(NKikimrSchemeOp::ECdcStreamHeartbeatModeDirect),
            NLs::StreamHasAggregatorTabletId(false),
        });

        const auto streamSelf = DescribePrivatePath(runtime, "/MyRoot/Table/Stream").GetPathDescription().GetSelf();
        const auto nextShard = LocalMiniKQL(runtime, schemeShard, Sprintf(R"(
            (
                (let key '('('Id (Uint64 '%lu))))
                (return (AsList (SetResult 'NextShard (SelectRow 'SysParams key '('Value)))))
            )
        )", Schema::SysParam_NextShardIdx));
        const TString nextShardValue = NClient::TValue::Create(nextShard)["NextShard"]["Value"];
        const ui64 aggregatorShardIdx = FromString<ui64>(nextShardValue);

        const auto hiveState = env.GetHiveState();
        const ui64 dataShard = GetTableShards(runtime, schemeShard, "/MyRoot/Table").front();
        const auto& channels = hiveState->Tablets.at(hiveState->TabletIdToOwner.at(dataShard)).BoundChannels;
        UNIT_ASSERT(!channels.empty());
        auto request = MakeHolder<TEvHive::TEvCreateTablet>(
            schemeShard, aggregatorShardIdx, TTabletTypes::CdcAggregator, channels);
        request->Record.SetTabletBootMode(NKikimrHive::TABLET_BOOT_MODE_EXTERNAL);
        request->Record.MutableObjectDomain()->SetSchemeShard(tableDomain.GetDomainKey().GetSchemeShard());
        request->Record.MutableObjectDomain()->SetPathId(tableDomain.GetDomainKey().GetPathId());
        const auto sender = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, TTestTxConfig::Hive, sender, request.Release());
        TAutoPtr<IEventHandle> handle;
        auto reply = runtime.GrabEdgeEvent<TEvHive::TEvCreateTabletReply>(handle);
        UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrProto::OK);
        const ui64 aggregatorTabletId = reply->Record.GetTabletID();
        const auto aggregatorOwner = std::make_pair(schemeShard, aggregatorShardIdx);
        UNIT_ASSERT(hiveState->TabletIdToOwner.at(aggregatorTabletId) == aggregatorOwner);
        UNIT_ASSERT_VALUES_EQUAL(hiveState->Tablets.at(aggregatorOwner).Type, TTabletTypes::CdcAggregator);
        UNIT_ASSERT(!hiveState->Tablets.at(aggregatorOwner).BootstrapperActorId);

        TString channelWrites;
        for (ui32 channelId = 0; channelId < channels.size(); ++channelId) {
            const auto& channel = channels[channelId];
            channelWrites += Sprintf(R"(
                (UpdateRow 'ChannelsBinding
                    '('('ShardId (Uint64 '%lu)) '('ChannelId (Uint32 '%u)))
                    '('('PoolName (Utf8 '"%s")) '('Binding (String 'x"%s"))))
            )", aggregatorShardIdx, channelId, EscapeC(channel.GetStoragePoolName()).c_str(),
                HexEncode(channel.SerializeAsString()).c_str());
        }
        LocalMiniKQL(runtime, schemeShard, Sprintf(R"(
            (
                (let streamKey '('('OwnerPathId (Uint64 '%lu)) '('LocalPathId (Uint64 '%lu))))
                (let streamValue '('('HeartbeatMode (Uint32 '%u))))
                (let shardKey '('('ShardIdx (Uint64 '%lu))))
                (let shardValue '(
                    '('TabletId (Uint64 '%lu)) '('OwnerPathId (Uint64 '%lu))
                    '('PathId (Uint64 '%lu)) '('LastTxId (Uint64 '%lu))
                    '('TabletType (Uint32 '%u))))
                (let nextKey '('('Id (Uint64 '%lu))))
                (let nextValue '('('Value (Utf8 '"%lu"))))
                (return (AsList
                    (UpdateRow 'CdcStream streamKey streamValue)
                    (UpdateRow 'Shards shardKey shardValue)
                    (UpdateRow 'SysParams nextKey nextValue)
                    %s
                ))
            )
        )", streamSelf.GetSchemeshardId(), streamSelf.GetPathId(),
            static_cast<ui32>(NKikimrSchemeOp::ECdcStreamHeartbeatModeAggregated),
            aggregatorShardIdx, aggregatorTabletId, streamSelf.GetSchemeshardId(), streamSelf.GetPathId(), txId,
            static_cast<ui32>(TTabletTypes::CdcAggregator), Schema::SysParam_NextShardIdx,
            aggregatorShardIdx + 1, channelWrites.c_str()));

        for (ui32 channelId = 0; channelId < channels.size(); ++channelId) {
            const auto persistedChannel = LocalMiniKQL(runtime, schemeShard, Sprintf(R"(
                (
                    (let key '('('ShardId (Uint64 '%lu)) '('ChannelId (Uint32 '%u))))
                    (return (AsList (SetResult 'Channel
                        (SelectRow 'ChannelsBinding key '('Binding)))))
                )
            )", aggregatorShardIdx, channelId));
            const TString persistedBinding = NClient::TValue::Create(persistedChannel)["Channel"]["Binding"];
            UNIT_ASSERT_VALUES_EQUAL(persistedBinding, channels[channelId].SerializeAsString());
        }

        RebootTablet(runtime, schemeShard, runtime.AllocateEdgeActor());

        const auto recovered = DescribePrivatePath(runtime, "/MyRoot/Table/Stream");
        TestDescribeResult(recovered, {
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateReady),
            NLs::StreamHeartbeatMode(NKikimrSchemeOp::ECdcStreamHeartbeatModeAggregated),
            NLs::StreamHasAggregatorTabletId(true),
        });
        UNIT_ASSERT_VALUES_EQUAL(recovered.GetPathDescription().GetCdcStreamDescription().GetAggregatorTabletId(), aggregatorTabletId);
        UNIT_ASSERT(CheckLocalRowExists(runtime, schemeShard, "Shards", "ShardIdx", aggregatorShardIdx));

        TSet<ui64> tabletIds;
        TSet<ui64> shardIds;
        for (const auto& [owner, tablet] : hiveState->Tablets) {
            if (dropTable || tablet.Type != TTabletTypes::DataShard) {
                UNIT_ASSERT_VALUES_EQUAL(owner.first, schemeShard);
                tabletIds.insert(tablet.TabletId);
                shardIds.insert(owner.second);
            }
        }
        UNIT_ASSERT(tabletIds.contains(aggregatorTabletId));
        if (dropTable) {
            TestDropTable(runtime, ++txId, "/MyRoot", "Table");
        } else {
            TestDropCdcStream(runtime, ++txId, "/MyRoot", R"(
                TableName: "Table"
                StreamName: "Stream"
            )");
        }
        env.TestWaitNotification(runtime, txId);
        env.TestWaitTabletDeletion(runtime, tabletIds);
        env.TestWaitShardDeletion(runtime, shardIds);

        const auto& expectedDomain = dropTable ? emptyDomain : tableDomain;
        const auto checkCleanup = [&] {
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {dropTable ? NLs::PathNotExist : NLs::PathExist});
            TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {NLs::PathNotExist});
            TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl"), {NLs::PathNotExist});
            TestDescribeResult(DescribePath(runtime, "/MyRoot"), {
                NLs::PathsInsideDomain(expectedDomain.GetPathsInside()),
                NLs::ShardsInsideDomain(expectedDomain.GetShardsInside()),
                NLs::PQGroupsInsideDomain(expectedDomain.GetPQGroupsInside()),
                NLs::PQPartitionsInsideDomain(expectedDomain.GetPQPartitionsInside()),
            });
            for (ui64 shardIdx : shardIds) {
                UNIT_ASSERT(!hiveState->Tablets.contains({schemeShard, shardIdx}));
                UNIT_ASSERT(!CheckLocalRowExists(runtime, schemeShard, "Shards", "ShardIdx", shardIdx));
                UNIT_ASSERT(!CheckLocalRowExists(runtime, schemeShard, "ShardsToDelete", "ShardIdx", shardIdx));
            }
            for (ui64 tabletId : tabletIds) {
                UNIT_ASSERT(!hiveState->TabletIdToOwner.contains(tabletId));
            }
        };
        checkCleanup();
        RebootTablet(runtime, schemeShard, runtime.AllocateEdgeActor());
        checkCleanup();
    }

    Y_UNIT_TEST(AggregatorCreatedWithResolvedTimestamps) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcAggregator(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "StreamWithoutResolvedTimestamps"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/StreamWithoutResolvedTimestamps"), {
            NLs::StreamHeartbeatMode(NKikimrSchemeOp::ECdcStreamHeartbeatModeDirect),
            NLs::StreamHasAggregatorTabletId(false),
        });

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
              ResolvedTimestampsIntervalMs: 1000
            }
        )");
        env.TestWaitNotification(runtime, txId);

        auto describeResult = DescribePrivatePath(runtime, "/MyRoot/Table/Stream");
        TestDescribeResult(describeResult, {
            NLs::StreamHeartbeatMode(NKikimrSchemeOp::ECdcStreamHeartbeatModeAggregated),
            NLs::StreamHasAggregatorTabletId(true),
        });
        const ui64 aggregatorTabletId = describeResult.GetPathDescription().GetCdcStreamDescription().GetAggregatorTabletId();

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        describeResult = DescribePrivatePath(runtime, "/MyRoot/Table/Stream");
        TestDescribeResult(describeResult, {
            NLs::StreamHeartbeatMode(NKikimrSchemeOp::ECdcStreamHeartbeatModeAggregated),
        });
        UNIT_ASSERT_VALUES_EQUAL(describeResult.GetPathDescription().GetCdcStreamDescription().GetAggregatorTabletId(), aggregatorTabletId);
    }

    Y_UNIT_TEST(AggregatorRejectsTopicAutoPartitioning) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcAggregator(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
              ResolvedTimestampsIntervalMs: 1000
            }
            TopicAutoPartitioning: true
            MaxPartitionCount: 10
        )", {{NKikimrScheme::StatusInvalidParameter, "topic autopartitioning"}});

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(AggregatorCreatedOnRotation) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcAggregator(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
              ResolvedTimestampsIntervalMs: 1000
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const ui64 oldAggregatorTabletId = DescribePrivatePath(runtime, "/MyRoot/Table/Stream")
            .GetPathDescription().GetCdcStreamDescription().GetAggregatorTabletId();
        UNIT_ASSERT(oldAggregatorTabletId);

        auto request = std::make_unique<TEvSchemeShard::TEvModifySchemeTransaction>(++txId, TTestTxConfig::SchemeShard);
        auto& transaction = *request->Record.AddTransaction();
        transaction.SetWorkingDir("/MyRoot");
        transaction.SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpRotateCdcStream);
        UNIT_ASSERT(::google::protobuf::TextFormat::ParseFromString(R"(
            TableName: "Table"
            OldStreamName: "Stream"
            NewStream {
              TableName: "Table"
              StreamDescription {
                Name: "RotatedStream"
                Mode: ECdcStreamModeKeysOnly
                Format: ECdcStreamFormatProto
                ResolvedTimestampsIntervalMs: 1000
              }
            }
        )", transaction.MutableRotateCdcStream()));

        // Rotation creates the stream; its caller creates the topic in the same transaction.
        auto& topicTransaction = *request->Record.AddTransaction();
        topicTransaction.SetWorkingDir("/MyRoot/Table/RotatedStream");
        topicTransaction.SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpCreatePersQueueGroup);
        auto& topicDescription = *topicTransaction.MutableCreatePersQueueGroup();
        topicDescription.SetName("streamImpl");
        topicDescription.SetTotalGroupCount(1);
        topicDescription.SetPartitionPerTablet(2);
        topicDescription.MutablePQTabletConfig()->MutablePartitionConfig()->SetLifetimeSeconds(86400);

        AsyncSend(runtime, TTestTxConfig::SchemeShard, request.release(), 0);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateDisabled),
        });
        UNIT_ASSERT_VALUES_EQUAL(DescribePrivatePath(runtime, "/MyRoot/Table/Stream")
            .GetPathDescription().GetCdcStreamDescription().GetAggregatorTabletId(), oldAggregatorTabletId);

        const auto rotatedDescribeResult = DescribePrivatePath(runtime, "/MyRoot/Table/RotatedStream");
        TestDescribeResult(rotatedDescribeResult, {
            NLs::StreamHeartbeatMode(NKikimrSchemeOp::ECdcStreamHeartbeatModeAggregated),
            NLs::StreamHasAggregatorTabletId(true),
        });
        UNIT_ASSERT_VALUES_UNEQUAL(rotatedDescribeResult.GetPathDescription().GetCdcStreamDescription().GetAggregatorTabletId(), oldAggregatorTabletId);
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/RotatedStream/streamImpl"), {NLs::PathExist});
    }

    Y_UNIT_TEST(AggregatorDroppedWithStream) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcAggregator(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
              ResolvedTimestampsIntervalMs: 1000
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const ui64 aggregatorTabletId = DescribePrivatePath(runtime, "/MyRoot/Table/Stream")
            .GetPathDescription().GetCdcStreamDescription().GetAggregatorTabletId();
        UNIT_ASSERT(aggregatorTabletId);

        TestDropCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Stream"
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {NLs::PathNotExist});
        env.TestWaitTabletDeletion(runtime, aggregatorTabletId);
    }

    void CreateSourceTable(TTestBasicRuntime& runtime, TTestEnv& env, ui64& txId) {
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
    }

    void RotateCdcStream(TTestBasicRuntime& runtime, TTestEnv& env, ui64& txId, const NKikimrSchemeOp::TCreateCdcStream& newStream,
            bool keyRangeTopic = false, const TVector<TExpectedResult>& expectedResults = {NKikimrScheme::StatusAccepted})
    {
        auto request = std::make_unique<TEvSchemeShard::TEvModifySchemeTransaction>(++txId, TTestTxConfig::SchemeShard);
        auto& transaction = *request->Record.AddTransaction();
        transaction.SetWorkingDir("/MyRoot");
        transaction.SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpRotateCdcStream);
        auto& rotate = *transaction.MutableRotateCdcStream();
        rotate.SetTableName("Table");
        rotate.SetOldStreamName("Stream");
        *rotate.MutableNewStream() = newStream;

        auto& topicTransaction = *request->Record.AddTransaction();
        topicTransaction.SetWorkingDir("/MyRoot/Table/" + newStream.GetStreamDescription().GetName());
        topicTransaction.SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpCreatePersQueueGroup);
        auto& topicDescription = *topicTransaction.MutableCreatePersQueueGroup();
        topicDescription.SetName("streamImpl");
        topicDescription.SetTotalGroupCount(1);
        topicDescription.SetPartitionPerTablet(2);
        topicDescription.MutablePQTabletConfig()->MutablePartitionConfig()->SetLifetimeSeconds(86400);
        if (keyRangeTopic) {
            auto& config = *topicDescription.MutablePQTabletConfig();
            auto& keyComponent = *config.AddPartitionKeySchema();
            keyComponent.SetName("key");
            keyComponent.SetTypeId(NScheme::NTypeIds::Uint64);
            auto& strategy = *config.MutablePartitionStrategy();
            strategy.SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::CAN_SPLIT);
            strategy.SetMinPartitionCount(1);
            strategy.SetMaxPartitionCount(10);
            config.SetSplitByPartitionKey(true);
        }

        AsyncSend(runtime, TTestTxConfig::SchemeShard, request.release(), 0);
        TestModificationResults(runtime, txId, expectedResults);
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(ShouldUseKeyRangeHeartbeatsWhenReplicationSupportsKeyRange) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateSourceTable(runtime, env, txId);

        // when
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", GlobalReplicationStream(false, true).DebugString());
        env.TestWaitNotification(runtime, txId);

        // then
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::StreamHeartbeatMode(NKikimrSchemeOp::ECdcStreamHeartbeatModeKeyRange),
            NLs::StreamHasAggregatorTabletId(false),
        });
    }

    Y_UNIT_TEST(ShouldPartitionTopicByKeyWhenReplicationAlsoSupportsTopicAutopartitioning) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateSourceTable(runtime, env, txId);

        // when
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", GlobalReplicationStream(true, true).DebugString());
        env.TestWaitNotification(runtime, txId);

        // then
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::StreamHeartbeatMode(NKikimrSchemeOp::ECdcStreamHeartbeatModeKeyRange),
        });
        const auto topic = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl");
        const auto& config = topic.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT_VALUES_EQUAL(config.PartitionKeySchemaSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(config.GetPartitionStrategy().GetPartitionStrategyType()),
            static_cast<int>(NKikimrPQ::TPQTabletConfig::CAN_SPLIT));
        UNIT_ASSERT(config.GetSplitByPartitionKey());
    }

    Y_UNIT_TEST(ShouldPassDataShardKeyRangesInBootstrapWhenKeyRangeHeartbeats) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Uint32" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 3
        )");
        env.TestWaitNotification(runtime, txId);

        THashMap<TString, NKikimrPQ::TPartitionKeyRange> sourceIdToKeyRange;
        auto observer = runtime.AddObserver<TEvPersQueue::TEvProposeTransaction>([&](auto& ev) {
            for (const auto& group : ev->Get()->GetRecord().GetConfig().GetBootstrapConfig().GetExplicitMessageGroups()) {
                sourceIdToKeyRange[group.GetId()] = group.GetKeyRange();
            }
        });

        // when
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", GlobalReplicationStream(false, true).DebugString());
        env.TestWaitNotification(runtime, txId);

        // then
        const auto table = DescribePath(runtime, "/MyRoot/Table", true, true);
        const auto& shards = table.GetPathDescription().GetTablePartitions();
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sourceIdToKeyRange.size(), 3);
        for (int i = 0; i < shards.size(); ++i) {
            const auto sourceId = NPQ::NSourceIdEncoding::EncodeSimple(ToString(shards.Get(i).GetDatashardId()));
            UNIT_ASSERT_C(sourceIdToKeyRange.contains(sourceId), sourceId);
            const auto& keyRange = sourceIdToKeyRange.at(sourceId);
            UNIT_ASSERT_VALUES_EQUAL(keyRange.HasFromBound(), i > 0);
            if (i > 0) {
                UNIT_ASSERT_VALUES_EQUAL(keyRange.GetFromBound(), shards.Get(i - 1).GetEndOfRangeKeyPrefix());
            }
            UNIT_ASSERT_VALUES_EQUAL(keyRange.HasToBound(), i + 1 < shards.size());
            if (i + 1 < shards.size()) {
                UNIT_ASSERT_VALUES_EQUAL(keyRange.GetToBound(), shards.Get(i).GetEndOfRangeKeyPrefix());
            }
        }
    }

    Y_UNIT_TEST(ShouldPassEachPqTabletOnlyDataShardsOfItsPartitionsWhenKeyRangeHeartbeats) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Uint32" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 3
        )");
        env.TestWaitNotification(runtime, txId);

        TMap<TVector<ui32>, TSet<TString>> partitionIdsToSourceIds;
        auto observer = runtime.AddObserver<TEvPersQueue::TEvProposeTransaction>([&](auto& ev) {
            const auto& config = ev->Get()->GetRecord().GetConfig();
            const auto& partitionIds = config.GetTabletConfig().GetPartitionIds();
            auto& sourceIds = partitionIdsToSourceIds[TVector<ui32>(partitionIds.begin(), partitionIds.end())];
            for (const auto& group : config.GetBootstrapConfig().GetExplicitMessageGroups()) {
                sourceIds.insert(group.GetId());
            }
        });

        // when
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", GlobalReplicationStream(false, true).DebugString());
        env.TestWaitNotification(runtime, txId);

        // then
        const auto table = DescribePath(runtime, "/MyRoot/Table", true, true);
        const auto& shards = table.GetPathDescription().GetTablePartitions();
        UNIT_ASSERT_VALUES_EQUAL(partitionIdsToSourceIds.size(), 2);
        for (const auto& [partitionIds, sourceIds] : partitionIdsToSourceIds) {
            TSet<TString> expectedSourceIds;
            for (const auto partitionId : partitionIds) {
                expectedSourceIds.insert(NPQ::NSourceIdEncoding::EncodeSimple(ToString(shards.Get(partitionId).GetDatashardId())));
            }
            UNIT_ASSERT_VALUES_EQUAL(JoinSeq(",", sourceIds), JoinSeq(",", expectedSourceIds));
        }
    }

    Y_UNIT_TEST(ShouldPassFullKeyBoundsInBootstrapWhenTableKeyWasExtended) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Uint32" }
            KeyColumnNames: ["key"]
            SplitBoundary {
              KeyPrefix {
                Tuple { Optional { Uint32 : 100 } }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "name" Type: "Utf8" }
            KeyColumnNames: ["key", "name"]
        )");
        env.TestWaitNotification(runtime, txId);

        TVector<NKikimrPQ::TPartitionKeyRange> keyRanges;
        auto observer = runtime.AddObserver<TEvPersQueue::TEvProposeTransaction>([&](auto& ev) {
            for (const auto& group : ev->Get()->GetRecord().GetConfig().GetBootstrapConfig().GetExplicitMessageGroups()) {
                keyRanges.push_back(group.GetKeyRange());
            }
        });

        // when
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", GlobalReplicationStream(false, true).DebugString());
        env.TestWaitNotification(runtime, txId);

        // then
        const TVector<TCell> boundary = {TCell::Make<ui32>(100), TCell()};
        const auto fullKeyBound = TSerializedCellVec::Serialize(boundary);
        UNIT_ASSERT_VALUES_UNEQUAL(keyRanges.size(), 0);
        for (const auto& keyRange : keyRanges) {
            UNIT_ASSERT(keyRange.HasFromBound() != keyRange.HasToBound());
            const auto& bound = keyRange.HasFromBound() ? keyRange.GetFromBound() : keyRange.GetToBound();
            UNIT_ASSERT_VALUES_EQUAL(bound, fullKeyBound);
        }
    }

    Y_UNIT_TEST(ShouldPassDataShardsWithoutKeyRangesInBootstrapWhenKeyRangeFlagDisabled) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Uint32" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 2
        )");
        env.TestWaitNotification(runtime, txId);

        ui32 groupCount = 0;
        ui32 groupsWithKeyRange = 0;
        auto observer = runtime.AddObserver<TEvPersQueue::TEvProposeTransaction>([&](auto& ev) {
            for (const auto& group : ev->Get()->GetRecord().GetConfig().GetBootstrapConfig().GetExplicitMessageGroups()) {
                ++groupCount;
                groupsWithKeyRange += group.HasKeyRange();
            }
        });

        // when
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", GlobalReplicationStream(false, true).DebugString());
        env.TestWaitNotification(runtime, txId);

        // then
        UNIT_ASSERT_VALUES_UNEQUAL(groupCount, 0);
        UNIT_ASSERT_VALUES_EQUAL(groupsWithKeyRange, 0);
    }

    void AlterStreamTopic(TTestBasicRuntime& runtime, ui64& txId,
            const std::function<void(NKikimrSchemeOp::TPersQueueGroupDescription&)>& fill,
            const TVector<TExpectedResult>& expectedResults)
    {
        auto request = std::make_unique<TEvSchemeShard::TEvModifySchemeTransaction>(++txId, TTestTxConfig::SchemeShard);
        auto& transaction = *request->Record.AddTransaction();
        transaction.SetWorkingDir("/MyRoot/Table/Stream");
        transaction.SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpAlterPersQueueGroup);
        transaction.SetInternal(true);
        auto& alter = *transaction.MutableAlterPersQueueGroup();
        alter.SetName("streamImpl");
        fill(alter);

        AsyncSend(runtime, TTestTxConfig::SchemeShard, request.release(), 0);
        TestModificationResults(runtime, txId, expectedResults);
    }

    void SplitStreamTopicPartition(TTestBasicRuntime& runtime, ui64& txId, ui32 partition, const TString& boundary,
            const TVector<TExpectedResult>& expectedResults)
    {
        AlterStreamTopic(runtime, txId, [&](auto& alter) {
            auto* split = alter.AddSplit();
            split->SetPartition(partition);
            split->SetSplitBoundary(boundary);
        }, expectedResults);
    }

    TString SerializeUint64Key(ui64 value) {
        const TVector<TCell> cells = {TCell::Make<ui64>(value)};
        return TSerializedCellVec::Serialize(cells);
    }

    void CreateReplicationStream(TTestBasicRuntime& runtime, TTestEnv& env, ui64& txId, ui32 tablePartitions,
            const NKikimrSchemeOp::TCreateCdcStream& stream)
    {
        TestCreateTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: %u
        )", tablePartitions));
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", stream.DebugString());
        env.TestWaitNotification(runtime, txId);
    }

    void CreateKeyRangeStream(TTestBasicRuntime& runtime, TTestEnv& env, ui64& txId, ui32 tablePartitions) {
        CreateReplicationStream(runtime, env, txId, tablePartitions, GlobalReplicationStream(false, true));
    }

    Y_UNIT_TEST(ShouldSplitKeyRangeTopicPartitionWhenBoundaryIsTypedKey) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateKeyRangeStream(runtime, env, txId, 1);

        // when
        SplitStreamTopicPartition(runtime, txId, 0, SerializeUint64Key(1000), {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);

        // then
        const auto topic = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl");
        const auto& partitions = topic.GetPathDescription().GetPersQueueGroup().GetPartitions();
        UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(CountIf(partitions, [](const auto& partition) {
            return partition.GetStatus() == NKikimrPQ::ETopicPartitionStatus::Active;
        }), 2);

        const auto navigate = Navigate(runtime, "/MyRoot/Table/Stream/streamImpl", NSchemeCache::TSchemeCacheNavigate::EOp::OpTopic);
        const auto& entry = navigate->ResultSet.at(0);
        UNIT_ASSERT(entry.PQGroupInfo);
        const auto& partitioning = entry.PQGroupInfo->Partitioning;
        UNIT_ASSERT_VALUES_EQUAL(partitioning.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(partitioning.at(0).ShardId, 1);
        UNIT_ASSERT_VALUES_EQUAL(partitioning.at(1).ShardId, 2);
        UNIT_ASSERT(partitioning.at(0).Range);
        UNIT_ASSERT_VALUES_EQUAL(partitioning.at(0).Range->EndKeyPrefix.GetBuffer(), SerializeUint64Key(1000));
        UNIT_ASSERT(partitioning.at(1).Range);
        UNIT_ASSERT(!partitioning.at(1).Range->EndKeyPrefix);
    }

    Y_UNIT_TEST(ShouldRejectSplitBoundaryWhenItIsNotTypedKey) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateKeyRangeStream(runtime, env, txId, 1);

        // when
        SplitStreamTopicPartition(runtime, txId, 0, "\x7f",
            {{NKikimrScheme::StatusInvalidParameter, "Split boundary must be a table key strictly inside the partition"}});

        // then
        const auto topic = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl");
        UNIT_ASSERT_VALUES_EQUAL(topic.GetPathDescription().GetPersQueueGroup().PartitionsSize(), 1);
    }

    Y_UNIT_TEST(ShouldRejectSplitBoundaryWhenItIsOutsidePartitionRange) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateKeyRangeStream(runtime, env, txId, 2);

        // when
        SplitStreamTopicPartition(runtime, txId, 0, SerializeUint64Key(Max<ui64>() - 5),
            {{NKikimrScheme::StatusInvalidParameter, "Split boundary must be a table key strictly inside the partition"}});

        // then
        const auto topic = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl");
        UNIT_ASSERT_VALUES_EQUAL(topic.GetPathDescription().GetPersQueueGroup().PartitionsSize(), 2);
    }

    TString GetStreamTopicPartitionToBound(TTestBasicRuntime& runtime, ui32 partitionId) {
        const auto topic = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl");
        for (const auto& partition : topic.GetPathDescription().GetPersQueueGroup().GetPartitions()) {
            if (partition.GetPartitionId() == partitionId) {
                return partition.GetKeyRange().GetToBound();
            }
        }
        UNIT_FAIL("Unknown partition: " << partitionId);
        return {};
    }

    Y_UNIT_TEST(ShouldRejectSplitBoundaryWhenItIsPartitionEnd) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateKeyRangeStream(runtime, env, txId, 2);
        const auto boundary = GetStreamTopicPartitionToBound(runtime, 0);

        // when
        SplitStreamTopicPartition(runtime, txId, 0, boundary,
            {{NKikimrScheme::StatusInvalidParameter, "Split boundary must be a table key strictly inside the partition"}});

        // then
        const auto topic = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl");
        UNIT_ASSERT_VALUES_EQUAL(topic.GetPathDescription().GetPersQueueGroup().PartitionsSize(), 2);
    }

    Y_UNIT_TEST(ShouldRejectSplitBoundaryWhenItIsPartitionStart) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateKeyRangeStream(runtime, env, txId, 2);
        const auto boundary = GetStreamTopicPartitionToBound(runtime, 0);

        // when
        SplitStreamTopicPartition(runtime, txId, 1, boundary,
            {{NKikimrScheme::StatusInvalidParameter, "Split boundary must be a table key strictly inside the partition"}});

        // then
        const auto topic = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl");
        UNIT_ASSERT_VALUES_EQUAL(topic.GetPathDescription().GetPersQueueGroup().PartitionsSize(), 2);
    }

    Y_UNIT_TEST(ShouldRejectSplitBoundaryWhenItIsMinimalKey) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateKeyRangeStream(runtime, env, txId, 1);
        const auto minimalKey = TSerializedCellVec::Serialize(TVector<TCell>(1));

        // when
        SplitStreamTopicPartition(runtime, txId, 0, minimalKey,
            {{NKikimrScheme::StatusInvalidParameter, "Split boundary must be a table key strictly inside the partition"}});

        // then
        const auto topic = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl");
        UNIT_ASSERT_VALUES_EQUAL(topic.GetPathDescription().GetPersQueueGroup().PartitionsSize(), 1);
    }

    Y_UNIT_TEST(ShouldMergeKeyRangeTopicPartitionsWhenTheyAreAdjacent) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateKeyRangeStream(runtime, env, txId, 3);
        const auto rightBoundary = GetStreamTopicPartitionToBound(runtime, 1);

        // when
        AlterStreamTopic(runtime, txId, [](auto& alter) {
            auto* merge = alter.AddMerge();
            merge->SetPartition(0);
            merge->SetAdjacentPartition(1);
        }, {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);

        // then
        const auto navigate = Navigate(runtime, "/MyRoot/Table/Stream/streamImpl", NSchemeCache::TSchemeCacheNavigate::EOp::OpTopic);
        const auto& entry = navigate->ResultSet.at(0);
        UNIT_ASSERT(entry.PQGroupInfo);
        const auto& partitioning = entry.PQGroupInfo->Partitioning;
        UNIT_ASSERT_VALUES_EQUAL(partitioning.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(partitioning.at(0).ShardId, 3);
        UNIT_ASSERT(partitioning.at(0).Range);
        UNIT_ASSERT_VALUES_EQUAL(partitioning.at(0).Range->EndKeyPrefix.GetBuffer(), rightBoundary);
        UNIT_ASSERT_VALUES_EQUAL(partitioning.at(1).ShardId, 2);
        UNIT_ASSERT(partitioning.at(1).Range);
        UNIT_ASSERT(!partitioning.at(1).Range->EndKeyPrefix);
    }

    Y_UNIT_TEST(ShouldRejectKeyColumnsWhenTableHasKeyRangeStream) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateReplicationStream(runtime, env, txId, 1, GlobalReplicationStream(false, true));

        // when
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "suffix" Type: "Uint64" }
            KeyColumnNames: ["key", "suffix"]
        )", {{NKikimrScheme::StatusPreconditionFailed, "Key columns cannot be added to a table with a key range CDC stream"}});

        // then
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            NLs::CheckColumns("Table", {"key", "value"}, {}, {"key"}),
        });
    }

    Y_UNIT_TEST(ShouldKeepMinPartitionCountWhenKeyRangePartitionsWereMerged) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateKeyRangeStream(runtime, env, txId, 3);
        AlterStreamTopic(runtime, txId, [](auto& alter) {
            auto* merge = alter.AddMerge();
            merge->SetPartition(0);
            merge->SetAdjacentPartition(1);
        }, {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);
        const auto strategy = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl")
            .GetPathDescription().GetPersQueueGroup().GetPQTabletConfig().GetPartitionStrategy();

        // when
        AlterStreamTopic(runtime, txId, [&](auto& alter) {
            auto& config = *alter.MutablePQTabletConfig();
            config.MutablePartitionConfig();
            *config.MutablePartitionStrategy() = strategy;
        }, {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);

        // then
        const auto topic = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl");
        const auto& group = topic.GetPathDescription().GetPersQueueGroup();
        UNIT_ASSERT_VALUES_EQUAL(group.GetPQTabletConfig().GetPartitionStrategy().GetMinPartitionCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(CountIf(group.GetPartitions(), [](const auto& partition) {
            return partition.GetStatus() == NKikimrPQ::ETopicPartitionStatus::Active;
        }), 2);
    }

    Y_UNIT_TEST(ShouldRejectRootPartitionBoundsWhenTopicSplitsByPartitionKey) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateKeyRangeStream(runtime, env, txId, 1);

        // when
        AlterStreamTopic(runtime, txId, [](auto& alter) {
            alter.AddRootPartitionBoundaries()->SetPartition(0);
        }, {{NKikimrScheme::StatusInvalidParameter, "Root partition bounds and the strategy of a topic split by partition key cannot change"}});

        // then
        const auto topic = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl");
        UNIT_ASSERT_VALUES_EQUAL(topic.GetPathDescription().GetPersQueueGroup().PartitionsSize(), 1);
    }

    Y_UNIT_TEST(ShouldRejectMinPartitionCountIncreaseWhenTopicSplitsByPartitionKey) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateKeyRangeStream(runtime, env, txId, 1);
        const auto before = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl")
            .GetPathDescription().GetPersQueueGroup().GetPQTabletConfig().GetPartitionStrategy();

        // when
        AlterStreamTopic(runtime, txId, [&](auto& alter) {
            auto& config = *alter.MutablePQTabletConfig();
            config.MutablePartitionConfig();
            auto& strategy = *config.MutablePartitionStrategy();
            strategy = before;
            strategy.SetMinPartitionCount(2);
        }, {{NKikimrScheme::StatusInvalidParameter, "Increasing the minimum partition count is not supported"}});

        // then
        const auto topic = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl");
        UNIT_ASSERT_VALUES_EQUAL(topic.GetPathDescription().GetPersQueueGroup().PartitionsSize(), 1);
    }

    Y_UNIT_TEST(ShouldRejectRootLevelSiblingWhenTopicSplitsByPartitionKey) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateKeyRangeStream(runtime, env, txId, 1);

        // when
        AlterStreamTopic(runtime, txId, [](auto& alter) {
            auto* split = alter.AddSplit();
            split->SetPartition(0);
            split->SetSplitBoundary(SerializeUint64Key(1000));
            split->SetCreateRootLevelSibling(true);
        }, {{NKikimrScheme::StatusInvalidParameter, "Root level siblings are not supported"}});

        // then
        const auto topic = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl");
        UNIT_ASSERT_VALUES_EQUAL(topic.GetPathDescription().GetPersQueueGroup().PartitionsSize(), 1);
    }

    Y_UNIT_TEST(ShouldRejectStrategyChangeWhenTopicSplitsByPartitionKey) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateKeyRangeStream(runtime, env, txId, 1);
        const auto before = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl")
            .GetPathDescription().GetPersQueueGroup().GetPQTabletConfig().GetPartitionStrategy();

        // when
        AlterStreamTopic(runtime, txId, [&](auto& alter) {
            auto& config = *alter.MutablePQTabletConfig();
            config.MutablePartitionConfig();
            auto& strategy = *config.MutablePartitionStrategy();
            strategy = before;
            strategy.SetPartitionStrategyType(
                before.GetPartitionStrategyType() == ::NKikimrPQ::TPQTabletConfig_TPartitionStrategyType::TPQTabletConfig_TPartitionStrategyType_CAN_SPLIT
                    ? ::NKikimrPQ::TPQTabletConfig_TPartitionStrategyType::TPQTabletConfig_TPartitionStrategyType_PAUSED
                    : ::NKikimrPQ::TPQTabletConfig_TPartitionStrategyType::TPQTabletConfig_TPartitionStrategyType_CAN_SPLIT);
        }, {{NKikimrScheme::StatusInvalidParameter, "Root partition bounds and the strategy of a topic split by partition key cannot change"}});

        // then
        const auto after = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl")
            .GetPathDescription().GetPersQueueGroup().GetPQTabletConfig().GetPartitionStrategy();
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(after.GetPartitionStrategyType()),
            static_cast<int>(before.GetPartitionStrategyType()));
    }

    Y_UNIT_TEST(ShouldRejectSplitByPartitionKeyWhenTopicHasNoKeySchema) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        // when
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                SplitByPartitionKey: true
            }
        )", {{NKikimrScheme::StatusInvalidParameter, "Missing key schema with SplitByPartitionKey"}});

        // then
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Topic"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(ShouldRejectSplitByPartitionKeyWhenBoundariesAreNotIncreasing) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        // when
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic"
            TotalGroupCount: 3
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                PartitionKeySchema { Name: "key" TypeId: 2 }
                SplitByPartitionKey: true
            }
            PartitionBoundaries {
                Tuple { Optional { Uint32: 10 } }
            }
            PartitionBoundaries {
                Tuple { Optional { Uint32: 10 } }
            }
        )", {{NKikimrScheme::StatusInvalidParameter, "Partition boundaries must be strictly increasing"}});

        // then
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Topic"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(ShouldRejectSplitByPartitionKeyWhenFirstBoundaryIsAllNull) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        // when
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic"
            TotalGroupCount: 2
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                PartitionKeySchema { Name: "key1" TypeId: 2 }
                PartitionKeySchema { Name: "key2" TypeId: 2 }
                SplitByPartitionKey: true
            }
            PartitionBoundaries {
                Tuple { }
            }
        )", {{NKikimrScheme::StatusInvalidParameter, "Partition boundaries must be strictly increasing"}});

        // then
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Topic"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(ShouldCreateSplitByPartitionKeyTopicWhenFirstBoundaryHasNullPrefix) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        // when
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic"
            TotalGroupCount: 2
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                PartitionKeySchema { Name: "key1" TypeId: 2 }
                PartitionKeySchema { Name: "key2" TypeId: 2 }
                SplitByPartitionKey: true
            }
            PartitionBoundaries {
                Tuple { }
                Tuple { Optional { Uint32: 5 } }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // then
        const auto described = DescribePath(runtime, "/MyRoot/Topic");
        UNIT_ASSERT_VALUES_EQUAL(described.GetPathDescription().GetPersQueueGroup().PartitionsSize(), 2);
    }

    Y_UNIT_TEST(ShouldKeepKeyRangeHeartbeatsWhenSchemeShardReboots) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateSourceTable(runtime, env, txId);
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", GlobalReplicationStream(false, true).DebugString());
        env.TestWaitNotification(runtime, txId);

        // when
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        // then
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::StreamHeartbeatMode(NKikimrSchemeOp::ECdcStreamHeartbeatModeKeyRange),
        });
    }

    Y_UNIT_TEST(ShouldUseDirectHeartbeatsWhenKeyRangeFlagDisabled) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;
        CreateSourceTable(runtime, env, txId);

        // when
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", GlobalReplicationStream(false, true).DebugString());
        env.TestWaitNotification(runtime, txId);

        // then
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::StreamHeartbeatMode(NKikimrSchemeOp::ECdcStreamHeartbeatModeDirect),
        });
        const auto topic = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl");
        UNIT_ASSERT(!topic.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig().HasSplitByPartitionKey());
    }

    Y_UNIT_TEST(ShouldUseDirectHeartbeatsWhenReplicationDoesNotSupportKeyRange) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateSourceTable(runtime, env, txId);

        // when
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", GlobalReplicationStream(false, false).DebugString());
        env.TestWaitNotification(runtime, txId);

        // then
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::StreamHeartbeatMode(NKikimrSchemeOp::ECdcStreamHeartbeatModeDirect),
        });
    }

    Y_UNIT_TEST(ShouldUseDirectHeartbeatsWhenResolvedTimestampsDisabled) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateSourceTable(runtime, env, txId);
        auto stream = GlobalReplicationStream(false, true);
        stream.MutableStreamDescription()->ClearResolvedTimestampsIntervalMs();

        // when
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", stream.DebugString());
        env.TestWaitNotification(runtime, txId);

        // then
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::StreamHeartbeatMode(NKikimrSchemeOp::ECdcStreamHeartbeatModeDirect),
        });
    }

    Y_UNIT_TEST(ShouldPreferKeyRangeHeartbeatsWhenAggregatorEnabled) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcAggregator(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateSourceTable(runtime, env, txId);

        // when
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", GlobalReplicationStream(false, true).DebugString());
        env.TestWaitNotification(runtime, txId);

        // then
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::StreamHeartbeatMode(NKikimrSchemeOp::ECdcStreamHeartbeatModeKeyRange),
            NLs::StreamHasAggregatorTabletId(false),
        });
    }

    Y_UNIT_TEST(ShouldAggregateHeartbeatsWhenReplicationSupportsKeyRangeAndFlagDisabled) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcAggregator(true));
        ui64 txId = 100;
        CreateSourceTable(runtime, env, txId);

        // when
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", GlobalReplicationStream(false, true).DebugString());
        env.TestWaitNotification(runtime, txId);

        // then
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::StreamHeartbeatMode(NKikimrSchemeOp::ECdcStreamHeartbeatModeAggregated),
            NLs::StreamHasAggregatorTabletId(true),
        });
    }

    Y_UNIT_TEST(ShouldUseDirectHeartbeatsWhenReplicationStreamHasSchemaChanges) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateSourceTable(runtime, env, txId);
        auto stream = GlobalReplicationStream(false, true);
        stream.MutableStreamDescription()->SetSchemaChanges(true);

        // when
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", stream.DebugString());
        env.TestWaitNotification(runtime, txId);

        // then
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::StreamHeartbeatMode(NKikimrSchemeOp::ECdcStreamHeartbeatModeDirect),
        });
        const auto topic = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl");
        UNIT_ASSERT(!topic.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig().GetSplitByPartitionKey());
    }

    Y_UNIT_TEST_FLAG(ShouldRejectTopicPartitioningWhenKeyRangeHeartbeats, topicAutoPartitioning) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateSourceTable(runtime, env, txId);
        auto stream = GlobalReplicationStream(false, true);
        if (topicAutoPartitioning) {
            stream.SetTopicAutoPartitioning(true);
            stream.SetMaxPartitionCount(10);
        } else {
            stream.SetTopicPartitions(4);
        }

        // when
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", stream.DebugString(),
            {{NKikimrScheme::StatusInvalidParameter, "key range heartbeats"}});

        // then
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(ShouldUseKeyRangeHeartbeatsWhenRotatedStreamSupportsKeyRange) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateSourceTable(runtime, env, txId);
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", GlobalReplicationStream(false, false).DebugString());
        env.TestWaitNotification(runtime, txId);
        auto rotatedStream = GlobalReplicationStream(false, true);
        rotatedStream.MutableStreamDescription()->SetName("RotatedStream");

        // when
        RotateCdcStream(runtime, env, txId, rotatedStream, true);

        // then
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::StreamHeartbeatMode(NKikimrSchemeOp::ECdcStreamHeartbeatModeDirect),
        });
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/RotatedStream"), {
            NLs::StreamHeartbeatMode(NKikimrSchemeOp::ECdcStreamHeartbeatModeKeyRange),
        });
        const auto topic = DescribePrivatePath(runtime, "/MyRoot/Table/RotatedStream/streamImpl");
        UNIT_ASSERT(topic.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig().GetSplitByPartitionKey());
    }

    Y_UNIT_TEST(ShouldRejectRotationWhenTopicIsNotSplitByPartitionKey) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateSourceTable(runtime, env, txId);
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", GlobalReplicationStream(false, false).DebugString());
        env.TestWaitNotification(runtime, txId);
        auto rotatedStream = GlobalReplicationStream(false, true);
        rotatedStream.MutableStreamDescription()->SetName("RotatedStream");

        // when
        RotateCdcStream(runtime, env, txId, rotatedStream, false,
            {{NKikimrScheme::StatusInvalidParameter, "SplitByPartitionKey must match the key range heartbeat mode"}});

        // then
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/RotatedStream"), {NLs::PathNotExist});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateReady),
        });
    }

    Y_UNIT_TEST(ShouldRejectRotationWhenTopicKeySchemaDiffersFromTable) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", GlobalReplicationStream(false, false).DebugString());
        env.TestWaitNotification(runtime, txId);
        auto rotatedStream = GlobalReplicationStream(false, true);
        rotatedStream.MutableStreamDescription()->SetName("RotatedStream");

        // when
        RotateCdcStream(runtime, env, txId, rotatedStream, true,
            {{NKikimrScheme::StatusInvalidParameter, "PartitionKeySchema must match the key columns"}});

        // then
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/RotatedStream"), {NLs::PathNotExist});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateReady),
        });
    }

    Y_UNIT_TEST(ShouldRejectTopicPartitioningWhenRotatedStreamUsesKeyRangeHeartbeats) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableCdcKeyRangeHeartbeats(true));
        ui64 txId = 100;
        CreateSourceTable(runtime, env, txId);
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", GlobalReplicationStream(false, false).DebugString());
        env.TestWaitNotification(runtime, txId);
        auto rotatedStream = GlobalReplicationStream(false, true);
        rotatedStream.MutableStreamDescription()->SetName("RotatedStream");
        rotatedStream.SetTopicPartitions(4);

        // when
        RotateCdcStream(runtime, env, txId, rotatedStream, true, {{NKikimrScheme::StatusInvalidParameter, "key range heartbeats"}});

        // then
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/RotatedStream"), {NLs::PathNotExist});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateReady),
        });
    }

    void Metering(bool serverless) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableChangefeedInitialScan(true)
            .EnablePqBilling(serverless));
        ui64 txId = 100;

        // create shared db
        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot", R"(
            Name: "Shared"
        )");
        env.TestWaitNotification(runtime, txId);

        const auto describeResult = DescribePath(runtime, "/MyRoot/Shared");
        const auto subDomainPathId = describeResult.GetPathId();

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot", R"(
            Name: "Shared"
            StoragePools {
              Name: "pool-1"
              Kind: "pool-kind-1"
            }
            StoragePools {
              Name: "pool-2"
              Kind: "pool-kind-2"
            }
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
            ExternalSchemeShard: true
            ExternalHive: false
        )");
        env.TestWaitNotification(runtime, txId);

        // create serverless db
        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot", Sprintf(R"(
            Name: "Serverless"
            ResourcesDomainKey {
                SchemeShard: %lu
                PathId: %lu
            }
        )", TTestTxConfig::SchemeShard, subDomainPathId));
        env.TestWaitNotification(runtime, txId);

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot", R"(
            Name: "Serverless"
            StoragePools {
              Name: "pool-1"
              Kind: "pool-kind-1"
            }
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
            ExternalSchemeShard: true
            ExternalHive: false
        )");
        env.TestWaitNotification(runtime, txId);

        TString dbName;
        if (serverless) {
            dbName = "/MyRoot/Serverless";
        } else {
            dbName = "/MyRoot/Shared";
        }

        ui64 schemeShard = 0;
        TestDescribeResult(DescribePath(runtime, dbName), {
            NLs::PathExist,
            NLs::ExtractTenantSchemeshard(&schemeShard)
        });

        UNIT_ASSERT(schemeShard != 0 && schemeShard != TTestTxConfig::SchemeShard);

        TestCreateTable(runtime, schemeShard, ++txId, dbName, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 2
        )");
        env.TestWaitNotification(runtime, txId, schemeShard);

        runtime.SetLogPriority(NKikimrServices::PERSQUEUE, NLog::PRI_NOTICE);
        {
            // should write at least 16MiB to exceed the non-metered limit of topic's partition
            const TString value = TString(500_KB, 'x');
            for (size_t i = 0; i < 100; ++i) {
                WriteRow(runtime, schemeShard, ++txId, dbName + "/Table", 0, i, value);
            }
        }

        TVector<TString> meteringRecords;
        runtime.SetObserverFunc([&meteringRecords](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != NMetering::TEvMetering::EvWriteMeteringJson) {
                return TTestActorRuntime::EEventAction::PROCESS;
            }
            Cerr << "GOT METERING RECORD: " << ev->Get<NMetering::TEvMetering::TEvWriteMeteringJson>()->MeteringJson << Endl;
            meteringRecords.push_back(ev->Get<NMetering::TEvMetering::TEvWriteMeteringJson>()->MeteringJson);
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TestCreateCdcStream(runtime, schemeShard, ++txId, dbName, R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeNewImage
              Format: ECdcStreamFormatProto
              State: ECdcStreamStateScan
            }
        )");
        env.TestWaitNotification(runtime, txId, schemeShard);

        for (int i = 0; i < 10; ++i) {
            env.SimulateSleep(runtime, TDuration::Seconds(10));
        }

        UNIT_ASSERT_VALUES_EQUAL(meteringRecords.size(), (serverless ? 3 : 0));

        if (!meteringRecords) {
            return;
        }

        NJson::TJsonValue json;
        NJson::ReadJsonTree(meteringRecords.back(), &json, true);
        auto& map = json.GetMap();
        UNIT_ASSERT(map.contains("schema"));
        UNIT_ASSERT(map.contains("resource_id"));
        UNIT_ASSERT(map.contains("tags"));
        UNIT_ASSERT(map.find("tags")->second.GetMap().contains("ydb_size"));
        UNIT_ASSERT_VALUES_EQUAL(map.find("schema")->second.GetString(), "ydb.serverless.v1");
        UNIT_ASSERT_VALUES_EQUAL(map.find("resource_id")->second.GetString(), Sprintf("%s/Table/Stream/streamImpl", dbName.c_str()));
        UNIT_ASSERT_GT(map.find("tags")->second.GetMap().find("ydb_size")->second.GetInteger(), 0);
    }

    Y_UNIT_TEST(MeteringServerless) {
        Metering(true);
    }

    Y_UNIT_TEST(MeteringDedicated) {
        Metering(false);
    }

    Y_UNIT_TEST(ChangeOwner) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        for (const auto* path : {"Table", "Table/Stream", "Table/Stream/streamImpl"}) {
            TestDescribeResult(DescribePrivatePath(runtime, Sprintf("/MyRoot/%s", path)), {
                NLs::HasOwner("root@builtin"),
            });
        }

        TestModifyACL(runtime, ++txId, "/MyRoot", "Table", "", "user@builtin");
        env.TestWaitNotification(runtime, txId);

        for (const auto* path : {"Table", "Table/Stream", "Table/Stream/streamImpl"}) {
            TestDescribeResult(DescribePrivatePath(runtime, Sprintf("/MyRoot/%s", path)), {
                NLs::HasOwner("user@builtin"),
            });
        }
    }

    void StreamOnIndexTableNegative(NKikimrSchemeOp::EIndexType type) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableChangefeedsOnIndexTables(false));
        ui64 txId = 100;

        const auto testCase = MakeCdcIndexTestCase(type);
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", testCase.Schema);
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot/Table/SyncIndex", Sprintf(R"(
            TableName: "%s"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )", testCase.ImplTable.c_str()), {NKikimrScheme::StatusPreconditionFailed});
    }

    Y_UNIT_TEST(StreamOnIndexTableNegative) {
        StreamOnIndexTableNegative(NKikimrSchemeOp::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(StreamOnUniqueIndexTableNegative) {
        StreamOnIndexTableNegative(NKikimrSchemeOp::EIndexTypeGlobalUnique);
    }

    Y_UNIT_TEST(StreamOnVectorIndexTableNegative) {
        StreamOnIndexTableNegative(NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree);
    }

    void StreamOnIndexTable(NKikimrSchemeOp::EIndexType type) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableChangefeedsOnIndexTables(true));
        ui64 txId = 100;

        const auto testCase = MakeCdcIndexTestCase(type);
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", testCase.Schema);
        env.TestWaitNotification(runtime, txId);

        const TString implPath = "/MyRoot/Table/SyncIndex/" + testCase.ImplTable;
        const TString streamPath = implPath + "/Stream";
        const TString streamSchema = Sprintf(R"(
            TableName: "%s"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )", testCase.ImplTable.c_str());
        const TString streamTarget = Sprintf(R"(
            TableName: "%s"
            StreamName: "Stream"
        )", testCase.ImplTable.c_str());

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/SyncIndex"), {NLs::PathVersionEqual(2)});
        TestDescribeResult(DescribePrivatePath(runtime, implPath), {NLs::PathVersionEqual(3)});

        TestCreateCdcStream(runtime, ++txId, "/MyRoot/Table/UnknownIndex", streamSchema,
            {NKikimrScheme::StatusPathDoesNotExist});

        TestCreateCdcStream(runtime, ++txId, "/MyRoot/Table/AsyncIndex", R"(
            TableName: "indexImplTable"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )", {NKikimrScheme::StatusPreconditionFailed});

        TestCreateCdcStream(runtime, ++txId, "/MyRoot/Table/SyncIndex", streamSchema);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/SyncIndex"), {NLs::PathVersionEqual(5)});
        TestDescribeResult(DescribePrivatePath(runtime, implPath), {NLs::PathVersionEqual(4)});
        TestDescribeResult(DescribePrivatePath(runtime, streamPath), {
            NLs::PathExist,
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateReady),
        });
        TestDescribeResult(DescribePrivatePath(runtime, streamPath + "/streamImpl"), {NLs::PathExist});

        const TString disableStream = streamTarget + "Disable {}";
        TestAlterCdcStream(runtime, ++txId, "/MyRoot/Table/UnknownIndex", disableStream,
            {NKikimrScheme::StatusPathDoesNotExist});

        TestAlterCdcStream(runtime, ++txId, "/MyRoot/Table/SyncIndex", disableStream);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/SyncIndex"), {NLs::PathVersionEqual(7)});
        TestDescribeResult(DescribePrivatePath(runtime, implPath), {NLs::PathVersionEqual(5)});
        TestDescribeResult(DescribePrivatePath(runtime, streamPath), {
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateDisabled),
        });

        TestDropCdcStream(runtime, ++txId, "/MyRoot/Table/UnknownIndex", streamTarget,
            {NKikimrScheme::StatusPathDoesNotExist});

        TestDropCdcStream(runtime, ++txId, "/MyRoot/Table/SyncIndex", streamTarget);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/SyncIndex"), {NLs::PathVersionEqual(10)});
        TestDescribeResult(DescribePrivatePath(runtime, implPath), {NLs::PathVersionEqual(6)});
        TestDescribeResult(DescribePrivatePath(runtime, streamPath), {NLs::PathNotExist});
        TestDescribeResult(DescribePrivatePath(runtime, streamPath + "/streamImpl"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(StreamOnIndexTable) {
        StreamOnIndexTable(NKikimrSchemeOp::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(StreamOnUniqueIndexTable) {
        StreamOnIndexTable(NKikimrSchemeOp::EIndexTypeGlobalUnique);
    }

    Y_UNIT_TEST(StreamOnVectorIndexTable) {
        StreamOnIndexTable(NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree);
    }

    Y_UNIT_TEST(StreamOnBuildingIndexTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableChangefeedsOnIndexTables(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "indexed" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        THolder<IEventHandle> blockedBuildIndexRequest;
        auto blockBuildIndexRequest = runtime.AddObserver<TEvDataShard::TEvBuildIndexCreateRequest>([&](auto& ev) {
            blockedBuildIndexRequest.Reset(ev.Release());
        });

        AsyncBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", "Index", {"indexed"});
        const auto buildIndexId = txId;
        {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&blockedBuildIndexRequest](IEventHandle&) {
                return bool(blockedBuildIndexRequest);
            });
            runtime.DispatchEvents(opts);
        }
        blockBuildIndexRequest.Remove();

        TestCreateCdcStream(runtime, ++txId, "/MyRoot/Table/Index", R"(
            TableName: "indexImplTable"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )", {NKikimrScheme::StatusMultipleModifications});

        runtime.Send(blockedBuildIndexRequest.Release(), 0, true);
        env.TestWaitNotification(runtime, buildIndexId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot/Table/Index", R"(
            TableName: "indexImplTable"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(DropIndexWithStream) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableChangefeedsOnIndexTables(true));
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "indexed" Type: "Uint64" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Index"
              KeyColumnNames: ["indexed"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot/Table/Index", R"(
            TableName: "indexImplTable"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            IndexName: "Index"
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Index/indexImplTable/Stream"), {
            NLs::PathNotExist,
        });
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Index/indexImplTable/Stream/streamImpl"), {
            NLs::PathNotExist,
        });
    }

    Y_UNIT_TEST(DropTableWithIndexWithStream) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableChangefeedsOnIndexTables(true));
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "indexed" Type: "Uint64" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Index"
              KeyColumnNames: ["indexed"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot/Table/Index", R"(
            TableName: "indexImplTable"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Index/indexImplTable/Stream"), {
            NLs::PathNotExist,
        });
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Index/indexImplTable/Stream/streamImpl"), {
            NLs::PathNotExist,
        });
    }

    Y_UNIT_TEST(CreateCdcStreamOnIndexedMigratedTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "Tenant"
        )");
        TestAlterSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "Tenant"
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/Tenant", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "value" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Index"
              KeyColumnNames: ["value"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestUpgradeSubDomain(runtime, ++txId, "/MyRoot", "Tenant");
        env.TestWaitNotification(runtime, txId);

        TestUpgradeSubDomainDecision(runtime, ++txId,  "/MyRoot", "Tenant", NKikimrSchemeOp::TUpgradeSubDomain::Commit);
        env.TestWaitNotification(runtime, txId);

        ui64 tenantSchemeShard = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Tenant"), {
            NLs::PathExist,
            NLs::IsExternalSubDomain("Tenant"),
            NLs::ExtractTenantSchemeshard(&tenantSchemeShard),
        });

        TestCreateCdcStream(runtime, tenantSchemeShard, ++txId, "/MyRoot/Tenant", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        // remember index schema-versions after the change and before reboot
        auto getTableIndexSchemaVersion = [&](const auto& path) {
            auto describe = DescribePath(runtime, tenantSchemeShard, path);
            auto table = describe.GetPathDescription().GetTable();
            UNIT_ASSERT_VALUES_EQUAL_C(table.TableIndexesSize(), 1, table.DebugString());
            return table.GetTableIndexes(0).GetSchemaVersion();
        };
        auto getIndexSchemaVersion = [&](const auto& path) {
            auto describe = DescribePath(runtime, tenantSchemeShard, path);
            return describe.GetPathDescription().GetTableIndex().GetSchemaVersion();
        };
        const ui64 tableIndexSchemaVersion = getTableIndexSchemaVersion("/MyRoot/Tenant/Table");
        const ui64 indexSchemaVersion = getIndexSchemaVersion("/MyRoot/Tenant/Table/Index");
        UNIT_ASSERT_VALUES_EQUAL(tableIndexSchemaVersion, indexSchemaVersion);

        RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/Tenant/Table"), {
            NLs::PathExist,
        });

        // check that index schema-versions after reboot are the same as before
        UNIT_ASSERT_VALUES_EQUAL(getTableIndexSchemaVersion("/MyRoot/Tenant/Table"), tableIndexSchemaVersion);
        UNIT_ASSERT_VALUES_EQUAL(getIndexSchemaVersion("/MyRoot/Tenant/Table/Index"), indexSchemaVersion);
    }

    Y_UNIT_TEST(CreateCdcStreamForbiddenWhenTopicsAreNotFirstClassCitizen) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        runtime.GetAppData().PQConfig.SetTopicsAreFirstClassCitizen(false);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )", {NKikimrScheme::StatusPreconditionFailed});
    }

    Y_UNIT_TEST_FLAG(ClientModificationsAsyncReplicationFeed, schemaRestrictions) {
        // A fenced database still has to let the replication engine build and remove its own
        // changefeeds: the controller does that over the public API with the replication's own
        // credentials, which are least-privilege, not administrator. A refusal is not retryable,
        // so it would not wait for the fence to lift -- it would leave the replication in Error.
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableClientModifications(schemaRestrictions);
        runtime.GetAppData().FeatureFlags.SetEnableClientSchemaRestrictions(schemaRestrictions);
        runtime.GetAppData().AdministrationAllowedSIDs = {"admin@builtin"};
        const auto replication = NACLib::TUserToken("replication@builtin", {}).SerializeAsString();

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // An ordinary changefeed of a non-administrator stays refused.
        auto* request = CreateCdcStreamRequest(++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Plain"
              Mode: ECdcStreamModeUpdate
              Format: ECdcStreamFormatJson
            }
        )");
        request->Record.SetUserToken(replication);
        AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
        TestModificationResults(runtime, txId, {{NKikimrScheme::StatusPreconditionFailed,
            "Client schema modifications are disabled for non-administrators"}});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Plain"), {NLs::PathNotExist});

        // The replication's own feed, marked as such, is the engine's work and goes through.
        request = CreateCdcStreamRequest(++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeUpdate
              Format: ECdcStreamFormatJson
              UserAttributes { Key: "__async_replication" Value: "{}" }
            }
        )");
        request->Record.SetUserToken(replication);
        AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
        TestModificationResult(runtime, txId);
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {NLs::PathExist});

        // A service operation must not authorize unrelated work in the same request.
        request = CreateCdcStreamRequest(++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Mixed"
              Mode: ECdcStreamModeUpdate
              Format: ECdcStreamFormatJson
              UserAttributes { Key: "__async_replication" Value: "{}" }
            }
        )");
        request->Record.SetUserToken(replication);
        THolder<TEvSchemeShard::TEvModifySchemeTransaction> unrelated(MkDirRequest(txId, "/MyRoot", "Forbidden"));
        *request->Record.AddTransaction() = unrelated->Record.GetTransaction(0);
        AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
        TestModificationResults(runtime, txId, {{NKikimrScheme::StatusPreconditionFailed}});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Mixed"), {NLs::PathNotExist});
        TestLs(runtime, "/MyRoot/Forbidden", false, NLs::PathNotExist);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Ordinary"
              Mode: ECdcStreamModeUpdate
              Format: ECdcStreamFormatJson
            }
        )");
        env.TestWaitNotification(runtime, txId);
        auto* mixedDrop = DropCdcStreamRequest(++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Stream"
            StreamName: "Ordinary"
        )");
        mixedDrop->Record.SetUserToken(replication);
        AsyncSend(runtime, TTestTxConfig::SchemeShard, mixedDrop);
        TestModificationResults(runtime, txId, {{NKikimrScheme::StatusPreconditionFailed}});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {NLs::PathExist});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Ordinary"), {NLs::PathExist});

        // The persisted marker must still authorize maintenance after SchemeShard restarts.
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        auto* disable = AlterCdcStreamRequest(++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Stream"
            Disable {}
        )");
        disable->Record.SetUserToken(replication);
        AsyncSend(runtime, TTestTxConfig::SchemeShard, disable);
        TestModificationResult(runtime, txId);
        env.TestWaitNotification(runtime, txId);

        // Addressing an alter by PathId must not borrow the exemption from the working dir:
        // TAlterPQ::Propose lets the PathId decide the target, so an ordinary topic would be
        // altered under a marked feed's name.
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig: { PartitionConfig { LifetimeSeconds: 10 } }
        )");
        env.TestWaitNotification(runtime, txId);
        const ui64 foreignTopic = DescribePath(runtime, "/MyRoot/Topic").GetPathId();

        auto* borrowed = AlterPQGroupRequest(++txId, "/MyRoot/Table/Stream", Sprintf(R"(
            PathId: %lu
            PQTabletConfig: { PartitionConfig { LifetimeSeconds: 20 } }
        )", foreignTopic));
        borrowed->Record.SetUserToken(replication);
        AsyncSend(runtime, TTestTxConfig::SchemeShard, borrowed);
        TestModificationResults(runtime, txId, {{NKikimrScheme::StatusPreconditionFailed,
            "Client schema modifications are disabled for non-administrators"}});

        // And so does removing it, which the controller does when the replication is dropped.
        auto* drop = DropCdcStreamRequest(++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Stream"
        )");
        drop->Record.SetUserToken(replication);
        AsyncSend(runtime, TTestTxConfig::SchemeShard, drop);
        TestModificationResult(runtime, txId);
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(ClientSchemaRestrictionsRejectTopicBatchesAndSplits) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableClientSchemaRestrictions(true);
        runtime.GetAppData().AdministrationAllowedSIDs = {"admin@builtin"};
        const auto token = NACLib::TUserToken("replication@builtin", {}).SerializeAsString();
        ui64 txId = 100;
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                PartitionStrategy { PartitionStrategyType: CAN_SPLIT MinPartitionCount: 1 MaxPartitionCount: 10 }
                Consumers { Name: "replication" Type: CONSUMER_TYPE_REPLICATION }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        auto alter = DescribePath(runtime, "/MyRoot/Topic").GetPathDescription().GetPersQueueGroup();
        alter.MutablePQTabletConfig()->MutableConsumers(0)->SetReadFromTimestampsMs(1000);
        auto* request = AlterPQGroupRequest(++txId, "/MyRoot", alter.ShortDebugString());
        request->Record.SetUserToken(token);
        AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
        TestModificationResult(runtime, txId);
        env.TestWaitNotification(runtime, txId);
        const auto before = DescribePath(runtime, "/MyRoot/Topic").GetPathDescription().GetPersQueueGroup();

        alter.MutablePQTabletConfig()->MutableConsumers(0)->SetReadFromTimestampsMs(2000);
        request = AlterPQGroupRequest(++txId, "/MyRoot", alter.ShortDebugString());
        request->Record.SetUserToken(token);
        const auto first = request->Record.GetTransaction(0);
        *request->Record.AddTransaction() = first;
        AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
        TestModificationResults(runtime, txId, {{NKikimrScheme::StatusPreconditionFailed}});
        const auto after = DescribePath(runtime, "/MyRoot/Topic").GetPathDescription().GetPersQueueGroup();
        UNIT_ASSERT_VALUES_EQUAL(after.SerializeAsString(), before.SerializeAsString());

        // A raw split carries no changed tablet config, but must not be mistaken for
        // replication-consumer maintenance just because the topic has such a consumer.
        request = AlterPQGroupRequest(++txId, "/MyRoot", R"(
            Name: "Topic"
            Split { Partition: 0 SplitBoundary: "boundary" }
        )");
        request->Record.SetUserToken(token);
        AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
        TestModificationResults(runtime, txId, {{NKikimrScheme::StatusPreconditionFailed}});
    }

} // TCdcStreamTests

Y_UNIT_TEST_SUITE(TCdcStreamWithInitialScanTests) {
    void InitialScanOnIndex(NKikimrSchemeOp::EIndexType type, bool enable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableChangefeedsOnIndexTables(true)
            .EnableChangefeedInitialScan(enable));
        ui64 txId = 100;

        const auto testCase = MakeCdcIndexTestCase(type);
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", testCase.Schema);
        env.TestWaitNotification(runtime, txId);

        THolder<IEventHandle> scanRequest;
        auto blockScanRequest = runtime.AddObserver<TEvDataShard::TEvCdcStreamScanRequest>([&](auto& ev) {
            scanRequest.Reset(ev.Release());
        });

        const auto expectedStatus = enable
            ? NKikimrScheme::StatusAccepted
            : NKikimrScheme::StatusPreconditionFailed;
        TestCreateCdcStream(runtime, ++txId, "/MyRoot/Table/SyncIndex", Sprintf(R"(
            TableName: "%s"
            StreamDescription {
                Name: "Stream"
                Mode: ECdcStreamModeKeysOnly
                Format: ECdcStreamFormatProto
                State: ECdcStreamStateScan
            }
        )", testCase.ImplTable.c_str()), {expectedStatus});

        const TString streamPath = "/MyRoot/Table/SyncIndex/" + testCase.ImplTable + "/Stream";
        if (!enable) {
            TestDescribeResult(DescribePrivatePath(runtime, streamPath), {NLs::PathNotExist});
            return;
        }

        env.TestWaitNotification(runtime, txId);
        runtime.WaitFor("index scan request", [&] { return bool(scanRequest); });
        TestDescribeResult(DescribePrivatePath(runtime, streamPath), {
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateScan),
            NLs::StreamInitialScanProgress(1, 0),
        });

        ui64 readyTxId = 0;
        auto observeReady = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                if (tx.HasAlterCdcStream() && tx.GetAlterCdcStream().HasGetReady()) {
                    readyTxId = ev->Get()->Record.GetTxId();
                }
            }
        });

        blockScanRequest.Remove();
        runtime.Send(scanRequest.Release(), 0, true);
        runtime.WaitFor("automatic index scan completion", [&] { return readyTxId != 0; });
        env.TestWaitNotification(runtime, readyTxId);
        TestDescribeResult(DescribePrivatePath(runtime, streamPath), {
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateReady),
        });

        TestDropCdcStream(runtime, ++txId, "/MyRoot/Table/SyncIndex", Sprintf(R"(
            TableName: "%s"
            StreamName: "Stream"
        )", testCase.ImplTable.c_str()));
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePrivatePath(runtime, streamPath), {NLs::PathNotExist});
    }

    Y_UNIT_TEST_FLAG(InitialScanOnGlobalIndex, Enabled) {
        InitialScanOnIndex(NKikimrSchemeOp::EIndexTypeGlobal, Enabled);
    }

    Y_UNIT_TEST_FLAG(InitialScanOnUniqueIndex, Enabled) {
        InitialScanOnIndex(NKikimrSchemeOp::EIndexTypeGlobalUnique, Enabled);
    }

    Y_UNIT_TEST_FLAG(InitialScanOnVectorIndex, Enabled) {
        InitialScanOnIndex(NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, Enabled);
    }

    Y_UNIT_TEST(VectorIndexStreamDuringBaseScan) {
        const auto options = TTestEnvOptions()
            .EnableChangefeedInitialScan(true)
            .EnableChangefeedsOnIndexTables(true);

        TTestBasicRuntime runtime;
        TTestEnv env(runtime, options);
        runtime.GetAppData().DisableCdcAutoSwitchingToReadyStateForTests = true;
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "embedding" Type: "String" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "Index"
                KeyColumnNames: ["embedding"]
                Type: EIndexTypeGlobalVectorKmeansTree
                VectorIndexKmeansTreeDescription {
                    Settings {
                        settings { metric: DISTANCE_COSINE vector_type: VECTOR_TYPE_FLOAT vector_dimension: 2 }
                        clusters: 2
                        levels: 1
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
                Name: "BaseStream"
                Mode: ECdcStreamModeKeysOnly
                Format: ECdcStreamFormatProto
                State: ECdcStreamStateScan
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot/Table/Index", R"(
            TableName: "indexImplPostingTable"
            StreamDescription {
                Name: "Stream"
                Mode: ECdcStreamModeKeysOnly
                Format: ECdcStreamFormatProto
                State: ECdcStreamStateScan
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const auto scanning = NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateScan);
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/BaseStream"), {scanning});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Index/indexImplPostingTable/Stream"), {scanning});

        TestDropCdcStream(runtime, ++txId, "/MyRoot/Table/Index", R"(
            TableName: "indexImplPostingTable"
            StreamName: "Stream"
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Index/indexImplPostingTable/Stream"), {NLs::PathNotExist});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/BaseStream"), {scanning});
    }

    Y_UNIT_TEST(IndexStreamsRejectUnrelatedBaseLock) {
        const auto options = TTestEnvOptions()
            .EnableChangefeedInitialScan(true)
            .EnableChangefeedsOnIndexTables(true);

        TTestBasicRuntime runtime;
        TTestEnv env(runtime, options);
        runtime.GetAppData().DisableCdcAutoSwitchingToReadyStateForTests = true;
        ui64 txId = 100;

        const TString readyIndex = "/MyRoot/Table/Ready";
        const TString scanningIndex = "/MyRoot/Table/Scanning";
        const TString newIndex = "/MyRoot/Table/New";
        const TString streamPath = scanningIndex + "/indexImplTable/Stream";
        const TString streamTarget = R"(
            TableName: "indexImplTable"
            StreamName: "Stream"
        )";
        const TString disableStream = streamTarget + "Disable {}";
        const TString streamSchema = R"(
            TableName: "indexImplTable"
            StreamDescription {
                Name: "Stream"
                Mode: ECdcStreamModeKeysOnly
                Format: ECdcStreamFormatProto
                %s
            }
        )";
        const TString readyStream = Sprintf(streamSchema.c_str(), "");
        const TString scanningStream = Sprintf(streamSchema.c_str(), "State: ECdcStreamStateScan");
        const TString table = R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "value" Type: "Uint64" }
                KeyColumnNames: ["key"]
            }
            IndexDescription { Name: "Ready" KeyColumnNames: ["value"] }
            IndexDescription { Name: "Scanning" KeyColumnNames: ["value"] }
            IndexDescription { Name: "New" KeyColumnNames: ["value"] }
        )";

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", table);
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, readyIndex, readyStream);
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, scanningIndex, scanningStream);
        env.TestWaitNotification(runtime, txId);
        const ui64 indexLock = txId;

        TestLock(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);
        const ui64 baseLock = txId;

        const auto getReady = [&](NKikimrScheme::EStatus expectedStatus) {
            auto request = AlterCdcStreamRequest(++txId, scanningIndex, streamTarget);
            auto& transaction = *request->Record.MutableTransaction(0);
            transaction.MutableAlterCdcStream()->MutableGetReady()->SetLockTxId(indexLock);
            transaction.MutableLockGuard()->SetOwnerTxId(indexLock);

            const auto sender = runtime.AllocateEdgeActor();
            ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request);
            TestModificationResult(runtime, txId, expectedStatus);
        };

        const auto lockedStatus = NKikimrScheme::StatusMultipleModifications;
        const TVector<TExpectedResult> locked = {lockedStatus};

        TestCreateCdcStream(runtime, ++txId, newIndex, scanningStream, locked);
        TestAlterCdcStream(runtime, ++txId, readyIndex, disableStream, locked);
        TestDropCdcStream(runtime, ++txId, readyIndex, streamTarget, locked);
        TestDropCdcStream(runtime, ++txId, scanningIndex, streamTarget, locked);
        getReady(lockedStatus);

        const auto description = DescribePrivatePath(runtime, streamPath);
        const auto scanningState = NKikimrSchemeOp::ECdcStreamStateScan;
        const auto expectedState = NLs::StreamState(scanningState);

        TestDescribeResult(description, {expectedState});

        // Failed CDC operations must neither replace nor release either lock.
        TestUnlock(runtime, ++txId, baseLock, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        getReady(NKikimrScheme::StatusAccepted);
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, newIndex, scanningStream);
        env.TestWaitNotification(runtime, txId);

        TestDropCdcStream(runtime, ++txId, newIndex, streamTarget);
        env.TestWaitNotification(runtime, txId);
    }

    void InitialScan(bool enable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableChangefeedInitialScan(enable));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        const auto expectedStatus = enable
            ? NKikimrScheme::StatusAccepted
            : NKikimrScheme::StatusPreconditionFailed;

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
              State: ECdcStreamStateScan
            }
        )", {expectedStatus});

        if (!enable) {
            return;
        }

        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::PathExist,
            NLs::StreamMode(NKikimrSchemeOp::ECdcStreamModeKeysOnly),
            NLs::StreamFormat(NKikimrSchemeOp::ECdcStreamFormatProto),
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateScan),
        });
    }

    Y_UNIT_TEST(InitialScanEnabled) {
        InitialScan(true);
    }

    Y_UNIT_TEST(InitialScanDisabled) {
        InitialScan(false);
    }

    Y_UNIT_TEST(InitialScanProgress) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableChangefeedInitialScan(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        THolder<IEventHandle> blockedScanRequest;
        auto blockScanRequest = runtime.AddObserver<TEvDataShard::TEvCdcStreamScanRequest>(
            [&](TEvDataShard::TEvCdcStreamScanRequest::TPtr& ev) {
                blockedScanRequest.Reset(ev.Release());
            }
        );

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
              State: ECdcStreamStateScan
            }
        )");
        env.TestWaitNotification(runtime, txId);

        {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&blockedScanRequest](IEventHandle&) {
                return bool(blockedScanRequest);
            });
            runtime.DispatchEvents(opts);
        }

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::StreamInitialScanProgress(1, 0),
        });
        blockScanRequest.Remove();

        THolder<IEventHandle> blockedAlterStream;
        auto blockAlterStream = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>(
            [&](TEvSchemeShard::TEvModifySchemeTransaction::TPtr& ev) {
                if (ev->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterCdcStream) {
                    blockedAlterStream.Reset(ev.Release());
                }
            }
        );

        runtime.Send(blockedScanRequest.Release(), 0, true);
        {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&blockedAlterStream](IEventHandle&) {
                return bool(blockedAlterStream);
            });
            runtime.DispatchEvents(opts);
        }

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::StreamInitialScanProgress(1, 1),
        });
        blockAlterStream.Remove();

        runtime.Send(blockedAlterStream.Release(), 0, true);
    }

    void PqTransactions() {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableChangefeedInitialScan(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
              State: ECdcStreamStateScan
            }
        )");
        env.TestWaitNotification(runtime, txId);

        NKikimrSchemeOp::ECdcStreamState state;
        do {
            runtime.SimulateSleep(TDuration::Seconds(1));
            state = DescribePrivatePath(runtime, "/MyRoot/Table/Stream")
                .GetPathDescription().GetCdcStreamDescription().GetState();
        } while (state != NKikimrSchemeOp::ECdcStreamStateReady);
    }

    Y_UNIT_TEST(WithPqTransactions) {
        PqTransactions();
    }

    Y_UNIT_TEST(AlterStream) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableChangefeedInitialScan(true));
        runtime.GetAppData().DisableCdcAutoSwitchingToReadyStateForTests = true;
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
              State: ECdcStreamStateScan
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const auto lockTxId = txId;
        auto testAlterCdcStream = [&runtime](ui64 txId, const TString& parentPath, const TString& schema,
                const TMaybe<ui64>& lockTxId, TEvSchemeShard::EStatus expectedStatus = NKikimrScheme::StatusAccepted)
        {
            auto request = AlterCdcStreamRequest(txId, parentPath, schema);
            if (lockTxId) {
                request->Record.MutableTransaction(0)->MutableLockGuard()->SetOwnerTxId(*lockTxId);
            }

            ForwardToTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor(), request);
            TestModificationResult(runtime, txId, expectedStatus);
        };

        // try to disable
        testAlterCdcStream(++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Stream"
            Disable {}
        )", lockTxId, NKikimrScheme::StatusPreconditionFailed);

        // without guard & lockTxId
        testAlterCdcStream(++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Stream"
            GetReady {
              LockTxId: 0
            }
        )", {}, NKikimrScheme::StatusMultipleModifications);

        // with guard, without lockTxId
        testAlterCdcStream(++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Stream"
            GetReady {
              LockTxId: 0
            }
        )", lockTxId, NKikimrScheme::StatusMultipleModifications);

        // without guard, with lockTxId
        testAlterCdcStream(++txId, "/MyRoot", Sprintf(R"(
            TableName: "Table"
            StreamName: "Stream"
            GetReady {
              LockTxId: %lu
            }
        )", lockTxId), {}, NKikimrScheme::StatusMultipleModifications);

        // with guard & lockTxId
        testAlterCdcStream(++txId, "/MyRoot", Sprintf(R"(
            TableName: "Table"
            StreamName: "Stream"
            GetReady {
              LockTxId: %lu
            }
        )", lockTxId), lockTxId);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::PathExist,
            NLs::StreamMode(NKikimrSchemeOp::ECdcStreamModeKeysOnly),
            NLs::StreamFormat(NKikimrSchemeOp::ECdcStreamFormatProto),
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateReady),
        });

        // another try should fail
        testAlterCdcStream(++txId, "/MyRoot", Sprintf(R"(
            TableName: "Table"
            StreamName: "Stream"
            GetReady {
              LockTxId: %lu
            }
        )", lockTxId), {}, NKikimrScheme::StatusPreconditionFailed);
    }

    Y_UNIT_TEST(DropStream) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableChangefeedInitialScan(true));
        runtime.GetAppData().DisableCdcAutoSwitchingToReadyStateForTests = true;
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream1"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
              State: ECdcStreamStateScan
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // the table is locked now
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "extra" Type: "Uint64" }
        )", {NKikimrScheme::StatusMultipleModifications});

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream2"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )", {NKikimrScheme::StatusMultipleModifications});

        // drop the stream that locks the table
        TestDropCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Stream1"
        )");
        env.TestWaitNotification(runtime, txId);

        // the table is no longer locked
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "extra" Type: "Uint64" }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream2"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(RacyAlterStreamAndRestart) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableChangefeedInitialScan(true));
        ui64 txId = 100;

        TActorId schemeShardActorId;
        auto findActorId = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransactionResult>([&](auto& ev) {
            if (!schemeShardActorId) {
                schemeShardActorId = ev->Sender;
            }
        });

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> blockedAlterStream(runtime, [&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterCdcStream) {
                txId = record.GetTxId();
                return true;
            }
            return false;
        });

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
              State: ECdcStreamStateScan
            }
        )");
        env.TestWaitNotification(runtime, txId);

        runtime.WaitFor("AlterCdcStream", [&]{ return blockedAlterStream.size(); });
        blockedAlterStream.Stop();

        UNIT_ASSERT(schemeShardActorId);

        TBlockEvents<TEvPrivate::TEvProgressOperation> blockedProgress(runtime, [&](auto& ev) {
            return schemeShardActorId == ev->Sender;
        });

        blockedAlterStream.Unblock();
        runtime.WaitFor("Progress", [&]{ return blockedProgress.size(); });
        blockedProgress.Stop();

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::PathExist,
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateReady),
        });

        TestDropCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Stream"
        )");
        env.TestWaitNotification(runtime, txId);

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::PathNotExist,
        });
    }

    Y_UNIT_TEST(RacyAlterStreamAndBackup) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableChangefeedInitialScan(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> blockedAlterStream(runtime, [&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterCdcStream) {
                txId = record.GetTxId();
                return true;
            }
            return false;
        });

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
              State: ECdcStreamStateScan
            }
        )");
        env.TestWaitNotification(runtime, txId);

        runtime.WaitFor("AlterCdcStream", [&]{ return blockedAlterStream.size(); });
        TBlockEvents<TEvDataShard::TEvProposeTransaction> blockedPropose(runtime);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "CopyTable"
            CopyFromTable: "/MyRoot/Table"
            IsBackup: true
        )");

        runtime.WaitFor("ProposeTransaction", [&]{ return blockedPropose.size(); });
        blockedAlterStream.Stop().Unblock();
        blockedPropose.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);

        NKikimrSchemeOp::ECdcStreamState state;
        do {
            runtime.SimulateSleep(TDuration::Seconds(1));
            state = DescribePrivatePath(runtime, "/MyRoot/Table/Stream")
                .GetPathDescription().GetCdcStreamDescription().GetState();
        } while (state != NKikimrSchemeOp::ECdcStreamStateReady);
    }

    void Metering(bool serverless) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableChangefeedInitialScan(true));
        ui64 txId = 100;

        // create shared db
        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot", R"(
            Name: "Shared"
        )");
        env.TestWaitNotification(runtime, txId);

        const auto describeResult = DescribePath(runtime, "/MyRoot/Shared");
        const auto subDomainPathId = describeResult.GetPathId();

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot", R"(
            Name: "Shared"
            StoragePools {
              Name: "pool-1"
              Kind: "pool-kind-1"
            }
            StoragePools {
              Name: "pool-2"
              Kind: "pool-kind-2"
            }
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
            ExternalSchemeShard: true
            ExternalHive: false
        )");
        env.TestWaitNotification(runtime, txId);

        const auto attrs = AlterUserAttrs({
            {"cloud_id", "CLOUD_ID_VAL"},
            {"folder_id", "FOLDER_ID_VAL"},
            {"database_id", "DATABASE_ID_VAL"}
        });

        // create serverless db
        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot", Sprintf(R"(
            Name: "Serverless"
            ResourcesDomainKey {
                SchemeShard: %lu
                PathId: %lu
            }
        )", TTestTxConfig::SchemeShard, subDomainPathId), attrs);
        env.TestWaitNotification(runtime, txId);

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot", R"(
            Name: "Serverless"
            StoragePools {
              Name: "pool-1"
              Kind: "pool-kind-1"
            }
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
            ExternalSchemeShard: true
            ExternalHive: false
        )");
        env.TestWaitNotification(runtime, txId);

        TString dbName;
        if (serverless) {
            dbName = "/MyRoot/Serverless";
        } else {
            dbName = "/MyRoot/Shared";
        }

        ui64 schemeShard = 0;
        TestDescribeResult(DescribePath(runtime, dbName), {
            NLs::PathExist,
            NLs::ExtractTenantSchemeshard(&schemeShard)
        });

        UNIT_ASSERT(schemeShard != 0 && schemeShard != TTestTxConfig::SchemeShard);

        TestCreateTable(runtime, schemeShard, ++txId, dbName, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, schemeShard);

        bool catchMeteringRecord = false;
        TString meteringRecord;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
            case TEvDataShard::EvCdcStreamScanResponse:
                if (const auto* msg = ev->Get<TEvDataShard::TEvCdcStreamScanResponse>()) {
                    if (msg->Record.GetStatus() == NKikimrTxDataShard::TEvCdcStreamScanResponse::DONE) {
                        catchMeteringRecord = true;
                    }
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            case NMetering::TEvMetering::EvWriteMeteringJson:
                if (catchMeteringRecord) {
                    meteringRecord = ev->Get<NMetering::TEvMetering::TEvWriteMeteringJson>()->MeteringJson;
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            default:
                return TTestActorRuntime::EEventAction::PROCESS;
            }
        });

        TestCreateCdcStream(runtime, schemeShard, ++txId, dbName, R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
              State: ECdcStreamStateScan
            }
        )");
        env.TestWaitNotification(runtime, txId, schemeShard);

        if (serverless) {
            if (meteringRecord.empty()) {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&meteringRecord](IEventHandle&) {
                    return !meteringRecord.empty();
                });
                runtime.DispatchEvents(opts);
            }

            auto expectedBill = TBillRecord()
                .Id("cdc_stream_scan-72075186233409549-3-72075186233409549-4")
                .CloudId("CLOUD_ID_VAL")
                .FolderId("FOLDER_ID_VAL")
                .ResourceId("DATABASE_ID_VAL")
                .SourceWt(TInstant::FromValue(0))
                .Usage(TBillRecord::RequestUnits(1, TInstant::FromValue(0)));
            MeteringDataEqual(meteringRecord, expectedBill.ToString());
        } else {
            for (int i = 0; i < 10; ++i) {
                env.SimulateSleep(runtime, TDuration::Seconds(1));
            }

            UNIT_ASSERT(meteringRecord.empty());
        }
    }

    Y_UNIT_TEST(MeteringServerless) {
        Metering(true);
    }

    Y_UNIT_TEST(MeteringDedicated) {
        Metering(false);
    }

} // TCdcStreamWithInitialScanTests
