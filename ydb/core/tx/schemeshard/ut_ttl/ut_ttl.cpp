#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/base/fulltext.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/sequenceproxy/public/events.h>
#include <ydb/core/tx/schemeshard/schemeshard_private.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/schemeshard__conditional_erase.h>
#include <ydb/core/tx/tx_processing.h>
#include <ydb/core/testlib/tablet_helpers.h>

#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/lib/value/value.h>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

template <typename TTtlSettings>
void CheckTtlSettings(const TTtlSettings& ttl, const char* ttlColumnName, bool legacyTiering = false) {
    UNIT_ASSERT(ttl.HasEnabled());
    UNIT_ASSERT_VALUES_EQUAL(ttl.GetEnabled().GetColumnName(), ttlColumnName);
    UNIT_ASSERT_VALUES_EQUAL(ttl.GetEnabled().GetExpireAfterSeconds(), 3600);
    if (legacyTiering) {
        UNIT_ASSERT_VALUES_EQUAL(ttl.GetEnabled().TiersSize(), 0);
    } else {
        UNIT_ASSERT_VALUES_EQUAL(ttl.GetEnabled().TiersSize(), 1);
        UNIT_ASSERT(ttl.GetEnabled().GetTiers(0).HasDelete());
        UNIT_ASSERT_VALUES_EQUAL(ttl.GetEnabled().GetTiers(0).GetApplyAfterSeconds(), 3600);
    }
}

void LegacyOltpTtlChecker(const NKikimrScheme::TEvDescribeSchemeResult& record) {
    CheckTtlSettings(record.GetPathDescription().GetTable().GetTTLSettings(), "modified_at", true);
}

void OltpTtlChecker(const NKikimrScheme::TEvDescribeSchemeResult& record) {
    CheckTtlSettings(record.GetPathDescription().GetTable().GetTTLSettings(), "modified_at");
}

NLs::TCheckFunc OlapTtlChecker(const char* ttlColumnName = "modified_at") {
    return [=](const NKikimrScheme::TEvDescribeSchemeResult& record) {
        CheckTtlSettings(record.GetPathDescription().GetColumnTableDescription().GetTtlSettings(), ttlColumnName);
    };
}

void CheckTtlSettings(TTestActorRuntime& runtime, NLs::TCheckFunc func, const char* tableName = "TTLEnabledTable") {
    TestDescribeResult(
        DescribePath(runtime, Sprintf("/MyRoot/%s", tableName)), {
            NLs::PathExist,
            NLs::Finished,
            func,
        }
    );
}

void WriteTTLRow(TTestActorRuntime& runtime, ui64 tabletId, ui64 key, TInstant ts, const TString& table) {
    NKikimrMiniKQL::TResult result;
    TString error;
    NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, tabletId, Sprintf(R"(
        (
            (let key   '( '('key (Uint64 '%lu ) ) ) )
            (let row   '( '('ts (Timestamp '%lu) ) ) )
            (return (AsList (UpdateRow '__user__%s key row) ))
        )
    )", key, ts.GetValue(), table.c_str()), result, error);
    UNIT_ASSERT_VALUES_EQUAL_C(status, NKikimrProto::EReplyStatus::OK, error);
}

}  // anonymous namespace

Y_UNIT_TEST_SUITE(TSchemeShardTTLTests) {
    void CreateTableShouldSucceed(const char* name, const char* ttlColumnType, bool enableTablePgTypes, const char* unit = "UNIT_AUTO") {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableTablePgTypes(enableTablePgTypes));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            Name: "%s"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "modified_at" Type: "%s" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "modified_at"
                ExpireAfterSeconds: 3600
                ColumnUnit: %s
                Tiers: {
                  ApplyAfterSeconds: 3600
                  Delete: {}
                }
              }
            }
        )", name, ttlColumnType, unit));
        env.TestWaitNotification(runtime, txId);
        CheckTtlSettings(runtime, OltpTtlChecker, name);
    }

    Y_UNIT_TEST_FLAG(CreateTableShouldSucceed, EnableTablePgTypes) {
        const auto& datetimeTypes = EnableTablePgTypes
            ? TVector<const char*>{"Date", "Datetime", "Timestamp", "Date32", "Datetime64", "Timestamp64", "pgdate", "pgtimestamp"}
            : TVector<const char*>{"Date", "Datetime", "Timestamp", "Date32", "Datetime64", "Timestamp64"};
        for (const auto& ct : datetimeTypes) {
            CreateTableShouldSucceed(Sprintf("TTLTableWith%sColumn", ct).data(), ct, EnableTablePgTypes);
        }

        const auto& intTypes = EnableTablePgTypes
            ? TVector<const char*>{"Uint32", "Uint64", "DyNumber", "pgint4", "pgint8"}
            : TVector<const char*>{"Uint32", "Uint64", "DyNumber"};
        for (const auto& ct : intTypes) {
            for (auto unit : {"UNIT_SECONDS", "UNIT_MILLISECONDS", "UNIT_MICROSECONDS", "UNIT_NANOSECONDS"}) {
                CreateTableShouldSucceed(Sprintf("TTLTableWith%sColumn_%s", ct, unit).data(), ct, EnableTablePgTypes, unit);
            }
        }
    }

    Y_UNIT_TEST(CreateTableShouldFailOnUnknownColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "modified_at" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "created_at"
              }
            }
        )", {{NKikimrScheme::StatusSchemeError, "Cannot enable TTL on unknown column: 'created_at'"}});
    }

    Y_UNIT_TEST(CreateTableShouldFailOnWrongColumnType) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "modified_at" Type: "String" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "modified_at"
              }
            }
        )", {{NKikimrScheme::StatusSchemeError, "Unsupported column type"}});
    }

    void CreateTableShouldFailOnWrongUnit(const char* ttlColumnType, bool enableTablePgTypes, const char* unit) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableTablePgTypes(enableTablePgTypes));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot",
            Sprintf(R"(
            Name: "TTLEnabledTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "modified_at" Type: "%s" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "modified_at"
                ColumnUnit: %s
              }
            }
        )",
        ttlColumnType, unit), {
            { NKikimrScheme::StatusSchemeError, "To enable TTL on date PG type column 'DateTypeColumnModeSettings' should be specified" },
            { NKikimrScheme::StatusSchemeError, "To enable TTL on date type column 'DateTypeColumnModeSettings' should be specified" },
            { NKikimrScheme::StatusSchemeError, "To enable TTL on integral type column 'ValueSinceUnixEpochModeSettings' should be specified" },
            { NKikimrScheme::StatusSchemeError, "To enable TTL on integral PG type column 'ValueSinceUnixEpochModeSettings' should be specified" }
        });
    }

    Y_UNIT_TEST_FLAG(CreateTableShouldFailOnWrongUnit, EnableTablePgTypes) {
        const auto& datetimeTypes = EnableTablePgTypes
            ? TVector<const char*>{"Date", "Datetime", "Timestamp", "Date32", "Datetime64", "Timestamp64", "pgdate", "pgtimestamp"}
            : TVector<const char*>{"Date", "Datetime", "Timestamp", "Date32", "Datetime64", "Timestamp64"};
        for (auto ct : datetimeTypes) {
            for (auto unit : {"UNIT_SECONDS", "UNIT_MILLISECONDS", "UNIT_MICROSECONDS", "UNIT_NANOSECONDS"}) {
                CreateTableShouldFailOnWrongUnit(ct, EnableTablePgTypes, unit);
            }
        }

        const auto& intTypes = EnableTablePgTypes
            ? TVector<const char*>{"Uint32", "Uint64", "DyNumber", "pgint4", "pgint8"}
            : TVector<const char*>{"Uint32", "Uint64", "DyNumber"};
        for (auto ct : intTypes) {
            CreateTableShouldFailOnWrongUnit(ct, EnableTablePgTypes, "UNIT_AUTO");
        }
    }

    Y_UNIT_TEST(CreateTableShouldFailOnUnspecifiedTTL) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "modified_at" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings {
            }
        )", {{NKikimrScheme::StatusSchemeError, "TTL status must be specified"}});
    }

    Y_UNIT_TEST(CreateTableShouldFailOnBeforeEpochTTL) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        // An attempt to create 100-year TTL.
        // The TTL behaviour is undefined before 1970,
        // so it's forbidden.

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "modified_at" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "modified_at"
                ExpireAfterSeconds: 3153600000
                Tiers: {
                  ApplyAfterSeconds: 3153600000
                  Delete: {}
                }
              }
            }
        )", {{NKikimrScheme::StatusSchemeError, "TTL should be less than"}});
    }

    void CreateTableOnIndexedTable(NKikimrSchemeOp::EIndexType indexType) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableDescription {
              Name: "TTLEnabledTable"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "modified_at" Type: "Timestamp" }
              KeyColumnNames: ["key"]
              TTLSettings {
                Enabled {
                  ColumnName: "modified_at"
                  ExpireAfterSeconds: 3600
                  Tiers: {
                    ApplyAfterSeconds: 3600
                    Delete: {}
                  }
                }
              }
            }
            IndexDescription {
              Name: "UserDefinedIndexByExpireAt"
              KeyColumnNames: ["modified_at"]
              Type: %s
            }
        )", NKikimrSchemeOp::EIndexType_Name(indexType).c_str()));

        env.TestWaitNotification(runtime, txId);
        CheckTtlSettings(runtime, OltpTtlChecker);
    }

    Y_UNIT_TEST(CreateTableShouldSucceedOnIndexedTable) {
        CreateTableOnIndexedTable(NKikimrSchemeOp::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(CreateTableShouldSucceedAsyncOnIndexedTable) {
        CreateTableOnIndexedTable(NKikimrSchemeOp::EIndexTypeGlobalAsync);
    }

    Y_UNIT_TEST(CreateTableShouldSucceedUniqueOnIndexedTable) {
        CreateTableOnIndexedTable(NKikimrSchemeOp::EIndexTypeGlobalUnique);
    }

    Y_UNIT_TEST(AlterTableShouldSuccess) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "modified_at" Type: "Timestamp" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            TTLSettings {
              Enabled {
                ColumnName: "modified_at"
                ExpireAfterSeconds: 3600
                Tiers: {
                  ApplyAfterSeconds: 3600
                  Delete: {}
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        CheckTtlSettings(runtime, OltpTtlChecker);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            DropColumns { Name: "modified_at" }
        )", {{NKikimrScheme::StatusInvalidParameter, "Can't drop TTL column: 'modified_at', disable TTL first"}});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            TTLSettings {
              Disabled {
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(
            DescribePath(runtime, "/MyRoot/TTLEnabledTable"), {
                NLs::PathExist,
                NLs::Finished, [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    const auto& table = record.GetPathDescription().GetTable();
                    UNIT_ASSERT(table.HasTTLSettings());
                    UNIT_ASSERT(table.GetTTLSettings().HasDisabled());
                }
            }
        );
    }

    Y_UNIT_TEST(AlterTableShouldSuccessOnSimultaneousAddColumnAndEnableTTL) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            Columns { Name: "key" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            Columns { Name: "modified_at" Type: "Timestamp" }
            TTLSettings {
              Enabled {
                ColumnName: "modified_at"
                ExpireAfterSeconds: 3600
                Tiers: {
                  ApplyAfterSeconds: 3600
                  Delete: {}
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        CheckTtlSettings(runtime, OltpTtlChecker);
    }

    Y_UNIT_TEST(AlterTableShouldFailOnSimultaneousDropColumnAndEnableTTL) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "modified_at" Type: "Timestamp" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            DropColumns { Name: "modified_at" }
            TTLSettings {
              Enabled {
                ColumnName: "modified_at"
              }
            }
        )", {{NKikimrScheme::StatusInvalidParameter, "Cannot enable TTL on dropped column: 'modified_at'"}});
    }

    void AlterTableOnIndexedTable(NKikimrSchemeOp::EIndexType indexType) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableDescription {
              Name: "TTLEnabledTable"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "modified_at" Type: "Timestamp" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByExpireAt"
              KeyColumnNames: ["modified_at"]
              Type: %s
            }
        )", NKikimrSchemeOp::EIndexType_Name(indexType).c_str()));
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            TTLSettings {
              Enabled {
                ColumnName: "modified_at"
                ExpireAfterSeconds: 3600
                Tiers: {
                  ApplyAfterSeconds: 3600
                  Delete: {}
                }
              }
            }
        )");

        env.TestWaitNotification(runtime, txId);
        CheckTtlSettings(runtime, OltpTtlChecker);
    }

    Y_UNIT_TEST(AlterTableShouldSucceedOnIndexedTable) {
        AlterTableOnIndexedTable(NKikimrSchemeOp::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(AlterTableShouldSucceedOnAsyncIndexedTable) {
        AlterTableOnIndexedTable(NKikimrSchemeOp::EIndexTypeGlobalAsync);
    }

    Y_UNIT_TEST(AlterTableShouldSucceedOnUniqueIndexedTable) {
        AlterTableOnIndexedTable(NKikimrSchemeOp::EIndexTypeGlobalUnique);
    }

    void BuildIndex(NKikimrSchemeOp::EIndexType indexType) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            Columns { Name: "modified_at" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "modified_at"
                ExpireAfterSeconds: 3600
                Tiers: {
                  ApplyAfterSeconds: 3600
                  Delete: {}
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        CheckTtlSettings(runtime, OltpTtlChecker);

        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/TTLEnabledTable",
            TBuildIndexConfig{"UserDefinedIndexByValue", indexType, {"value"}, {}, {}});

        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/TTLEnabledTable"), {
            NLs::PathExist,
            NLs::Finished,
            NLs::IndexesCount(1),
        });
    }

    Y_UNIT_TEST(BuildIndexShouldSucceed) {
        BuildIndex(NKikimrSchemeOp::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(BuildAsyncIndexShouldSucceed) {
        BuildIndex(NKikimrSchemeOp::EIndexTypeGlobalAsync);
    }

    Y_UNIT_TEST(BuildUniqueIndexShouldSucceed) {
        BuildIndex(NKikimrSchemeOp::EIndexTypeGlobalUnique);
    }

    using TEvCondEraseReq = TEvDataShard::TEvConditionalEraseRowsRequest;
    using TEvCondEraseResp = TEvDataShard::TEvConditionalEraseRowsResponse;

    void WaitForCondErase(TTestActorRuntimeBase& runtime, TEvCondEraseResp::ProtoRecordType::EStatus status = TEvCondEraseResp::ProtoRecordType::OK, ui32 count = 1) {
        TDispatchOptions opts;
        opts.FinalEvents.emplace_back([status, &count](IEventHandle& ev) -> bool {
            if (ev.GetTypeRewrite() != TEvCondEraseResp::EventType) {
                return false;
            }

            const auto& response = ev.Get<TEvCondEraseResp>()->Record;

            if (response.GetStatus() == TEvCondEraseResp::ProtoRecordType::ACCEPTED
                || response.GetStatus() == TEvCondEraseResp::ProtoRecordType::PARTIAL) {
                return false;
            }

            UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(), status, response.GetErrorDescription());
            return (--count == 0);
        });

        runtime.DispatchEvents(opts);
    }

    TPathId GetTablePathId(TTestActorRuntime& runtime, const TString& tablePath) {
        const auto& describe = DescribePath(runtime, tablePath);
        TestDescribeResult(describe, {NLs::PathExist, NLs::IsTable});
        return TPathId(describe.GetPathDescription().GetSelf().GetSchemeshardId(), describe.GetPathDescription().GetSelf().GetPathId());
    };

    THashMap<TPathId, TCondEraseAffectedTable> WaitForCondEraseBatch(TTestActorRuntimeBase& runtime, TPathId tablePathId, TDuration duration) {
        TInstant batchStartTime;
        THashMap<TPathId, TCondEraseAffectedTable> lastBatch;
        NSchemeShard::CondEraseTestObserver = [&](const auto batchStartTime_, const auto& affectedTables) {
            lastBatch = affectedTables;
            batchStartTime = batchStartTime_;
        };

        const auto startTime = runtime.GetCurrentTime();

        runtime.AdvanceCurrentTime(duration);

        runtime.WaitFor("single conditional erase batch completed", [&]() {
            return batchStartTime > startTime && !lastBatch.empty() && lastBatch.contains(tablePathId);
        });

        NSchemeShard::CondEraseTestObserver = nullptr;

        return lastBatch;
    }

    Y_UNIT_TEST(ConditionalEraseRequestContainsVectorIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableVectorIndexTtl(true));
        ui64 txId = 100;

        TVector<TEvCondEraseReq::ProtoRecordType> requests;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvCondEraseReq::EventType) {
                const auto& record = ev->Get<TEvCondEraseReq>()->Record;
                // Skip requests that raced with the index build.
                if (record.VectorIndexesSize()) {
                    requests.push_back(record);
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "vectors"
              Columns { Name: "id" Type: "Uint64" }
              Columns { Name: "embedding" Type: "String" }
              Columns { Name: "modified_at" Type: "Timestamp" }
              KeyColumnNames: ["id"]
              TTLSettings {
                Enabled {
                  ColumnName: "modified_at"
                  ExpireAfterSeconds: 3600
                }
              }
            }
            IndexDescription {
              Name: "idx_vector"
              KeyColumnNames: ["embedding"]
              DataColumnNames: ["embedding"]
              Type: EIndexTypeGlobalVectorKmeansTree
              VectorIndexKmeansTreeDescription: {
                Settings: {
                  settings: {
                    metric: DISTANCE_COSINE
                    vector_type: VECTOR_TYPE_FLOAT
                    vector_dimension: 1024
                  }
                  clusters: 4
                  levels: 5
                  overlap_clusters: 2
                  overlap_ratio: 0.1
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        if (requests.empty()) {
            // Make sure the next conditional erase batch runs after the index
            // has been created, even if an earlier batch raced with the build.
            runtime.AdvanceCurrentTime(TDuration::Hours(1));

            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&requests](IEventHandle&) {
                return !requests.empty();
            });
            runtime.DispatchEvents(opts);
        }

        runtime.SetObserverFunc(prevObserver);

        UNIT_ASSERT(!requests.empty());
        const auto& request = requests.front();

        UNIT_ASSERT(request.HasVectorExpiration());
        UNIT_ASSERT_VALUES_EQUAL(request.VectorIndexesSize(), 1);
        const auto& vector = request.GetVectorIndexes(0);

        UNIT_ASSERT(vector.GetOwnerId() != 0);
        UNIT_ASSERT(vector.GetPathId() != 0);
        UNIT_ASSERT(vector.GetSchemaVersion() != 0);
        UNIT_ASSERT(vector.GetParentColumnId() != 0);
        UNIT_ASSERT(vector.GetEmbeddingColumnId() != 0);
        UNIT_ASSERT_VALUES_EQUAL(vector.PrefixColumnIdsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(vector.PrefixColumnNamesSize(), 0);
        UNIT_ASSERT_STRING_CONTAINS(vector.GetLevelTablePath(), "indexImplLevelTable");
        UNIT_ASSERT(vector.GetPrefixTablePath().empty());
        UNIT_ASSERT_VALUES_EQUAL(vector.KeyMapSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(vector.GetOverlapClusters(), 2);
        UNIT_ASSERT_DOUBLES_EQUAL(vector.GetOverlapRatio(), 0.1, 1e-9);
        UNIT_ASSERT_VALUES_EQUAL(vector.GetSettings().vector_dimension(), 1024);

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        UNIT_ASSERT(DescribePath(runtime, "/MyRoot/vectors").GetPathDescription().GetTable().GetTTLSettings().HasEnabled());
    }

    Y_UNIT_TEST(ConditionalEraseSkipsVectorIndexUnderConstruction) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableVectorIndexTtl(true)
            .DataShardStatsReportIntervalSeconds(3600));
        ui64 txId = 100;

        TVector<TEvCondEraseReq::ProtoRecordType> buildingRequests;
        TVector<TEvCondEraseReq::ProtoRecordType> readyRequests;
        bool building = true;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvCondEraseReq::EventType) {
                (building ? buildingRequests : readyRequests).push_back(ev->Get<TEvCondEraseReq>()->Record);
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "vectors"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "modified_at" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "modified_at"
                ExpireAfterSeconds: 3600
                SysSettings {
                  RunInterval: 900000000
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const auto tablePathId = GetTablePathId(runtime, "/MyRoot/vectors");

        // Drain the initial run scheduled at table creation.
        WaitForCondEraseBatch(runtime, tablePathId, TDuration::Minutes(1));

        auto waitForRequest = [&](TVector<TEvCondEraseReq::ProtoRecordType>& sink, size_t before, TDuration advance) {
            runtime.AdvanceCurrentTime(advance);
            runtime.WaitFor("conditional erase request", [&] {
                return sink.size() > before;
            });
        };

        // The build starts sampling when the table has rows. Use a future TTL
        // timestamp to keep the rows while observing conditional erase requests.
        constexpr ui32 rowCount = 8;
        TVector<TString> embeddings;
        embeddings.reserve(rowCount);
        for (ui32 key = 0; key < rowCount; ++key) {
            float vector[4] = {float(key + 1), float(key + 2), float(key + 3), float(key + 4)};
            TString embedding(reinterpret_cast<const char*>(vector), sizeof(vector));
            embedding.push_back(static_cast<char>(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT));
            embeddings.push_back(std::move(embedding));
        }

        const ui64 notExpiredAt = (runtime.GetCurrentTime() + TDuration::Hours(1)).MicroSeconds();
        TVector<TCell> cells;
        cells.reserve(rowCount * 3);
        for (ui32 key = 0; key < rowCount; ++key) {
            cells.push_back(TCell::Make(key));
            cells.emplace_back(embeddings[key].data(), embeddings[key].size());
            cells.push_back(TCell::Make(notExpiredAt));
        }

        WriteOp(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot/vectors", 0,
            NKikimrDataEvents::TEvWrite_TOperation::OPERATION_UPSERT,
            {1, 2, 3}, TSerializedCellMatrix(cells, rowCount, 3), true);

        // Keep the build in the filling state, where the index is WriteOnly.
        TBlockEvents<TEvDataShard::TEvLocalKMeansResponse> kmeansBlocker(runtime);

        Ydb::Table::TableIndex index;
        index.set_name("idx");
        index.add_index_columns("embedding");
        auto* vectorSettings = index.mutable_global_vector_kmeans_tree_index()->mutable_vector_settings();
        vectorSettings->set_clusters(4);
        vectorSettings->set_levels(1);
        vectorSettings->mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        vectorSettings->mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        vectorSettings->mutable_settings()->set_vector_dimension(4);

        const ui64 buildTx = ++txId;
        TestBuildIndex(runtime, buildTx, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/vectors", index);

        runtime.WaitFor("vector index build to request local kmeans", [&] {
            return !kmeansBlocker.empty();
        });
        TestDescribeResult(DescribePath(runtime, "/MyRoot/vectors/idx"), {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexStateWriteOnly),
        });

        // The next TTL run happens while the index is still under construction.
        // While the level table is incomplete TTL must not start at all:
        // resolved cluster ids would not match the rows the build is writing.
        const size_t beforeBuilding = buildingRequests.size();
        runtime.AdvanceCurrentTime(TDuration::Minutes(16));
        runtime.DispatchEvents(TDispatchOptions(), TDuration::Seconds(10));

        UNIT_ASSERT_VALUES_EQUAL_C(buildingRequests.size(), beforeBuilding,
            "TTL must not start while a vector index is under construction");

        kmeansBlocker.Stop().Unblock();
        env.TestWaitNotification(runtime, buildTx);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/vectors/idx"), {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });

        // Disable and re-enable TTL to schedule a fresh run now that the index
        // is Ready.
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "vectors"
            TTLSettings { Disabled {} }
        )");
        env.TestWaitNotification(runtime, txId);

        building = false;
        readyRequests.clear();
        const size_t beforeReady = readyRequests.size();

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "vectors"
            TTLSettings {
              Enabled {
                ColumnName: "modified_at"
                ExpireAfterSeconds: 3600
                SysSettings {
                  RunInterval: 900000000
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        waitForRequest(readyRequests, beforeReady, TDuration::Minutes(16));

        UNIT_ASSERT(!readyRequests.empty());
        UNIT_ASSERT_VALUES_EQUAL(readyRequests.front().VectorIndexesSize(), 1);

        runtime.SetObserverFunc(prevObserver);
    }

    Y_UNIT_TEST(ConditionalEraseRemovesVectorIndexPostings) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableVectorIndexTtl(true));
        ui64 txId = 100;

        const TInstant now = TInstant::ParseIso8601("2020-09-18T18:00:00.000000Z");
        runtime.UpdateCurrentTime(now);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "vectors"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "ts" Type: "Timestamp" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        constexpr ui32 rowCount = 8;
        const ui64 expiredAt = (now - TDuration::Hours(2)).MicroSeconds();

        TVector<TString> embeddings;
        embeddings.reserve(rowCount);
        for (ui32 key = 0; key < rowCount; ++key) {
            TString embedding;
            embedding.push_back(static_cast<char>(key + 1));
            embedding.push_back(static_cast<char>(key + 11));
            embedding.push_back(static_cast<char>(key + 21));
            embedding.push_back(static_cast<char>(key + 31));
            embedding.push_back(static_cast<char>(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT8));
            embeddings.push_back(std::move(embedding));
        }

        TVector<TCell> cells;
        cells.reserve(rowCount * 3);
        for (ui32 key = 0; key < rowCount; ++key) {
            cells.push_back(TCell::Make(key));
            cells.emplace_back(embeddings[key].data(), embeddings[key].size());
            cells.push_back(TCell::Make(expiredAt));
        }

        WriteOp(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot/vectors", 0,
            NKikimrDataEvents::TEvWrite_TOperation::OPERATION_UPSERT,
            {1, 2, 3}, TSerializedCellMatrix(cells, rowCount, 3), true);

        const TString postingPath = "/MyRoot/vectors/idx/indexImplPostingTable";
        const TString levelPath = "/MyRoot/vectors/idx/indexImplLevelTable";

        TestBuildVectorIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/vectors", "idx", {"embedding"});
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, "/MyRoot/vectors"), rowCount);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, postingPath), rowCount);
        UNIT_ASSERT(CountRows(runtime, levelPath) > 0);

        bool erased = false;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvCondEraseResp::EventType) {
                const auto& response = ev->Get<TEvCondEraseResp>()->Record;
                if (response.GetStatus() == TEvCondEraseResp::ProtoRecordType::OK) {
                    erased = true;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "vectors"
            TTLSettings {
              Enabled {
                ColumnName: "ts"
                ExpireAfterSeconds: 3600
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        if (!erased) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&erased](IEventHandle&) {
                return erased;
            });
            runtime.DispatchEvents(opts);
        }
        runtime.SetObserverFunc(prevObserver);

        UNIT_ASSERT_C(erased, "Conditional erase did not finish");
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, "/MyRoot/vectors"), 0);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, postingPath), 0);
        // The level table is not a subject for TTL erasure.
        UNIT_ASSERT(CountRows(runtime, levelPath) > 0);
    }

    void RunConditionalEraseWithEmptyEmbeddings(bool prefixed, bool reinsert = false) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableVectorIndexTtl(true)
            .DataShardStatsReportIntervalSeconds(3600));
        ui64 txId = 100;
        THashMap<ui64, std::pair<ui64, ui64>> planSteps;
        auto planObserver = runtime.AddObserver<TEvTxProcessing::TEvPlanStep>(
            [&](TEvTxProcessing::TEvPlanStep::TPtr& ev) {
                const auto& plan = ev->Get()->Record;
                auto& last = planSteps[plan.GetTabletID()];
                if (plan.GetStep() >= last.first) {
                    last = {plan.GetStep(), plan.GetMediatorID()};
                }
            });

        const TInstant now = TInstant::ParseIso8601("2020-09-18T18:00:00.000000Z");
        runtime.UpdateCurrentTime(now);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "vectors"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "modified_at" Type: "Timestamp" }
            Columns { Name: "prefix" Type: "Uint32" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "modified_at"
                ExpireAfterSeconds: 3600
                SysSettings {
                  RunInterval: 900000000
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const auto tablePathId = GetTablePathId(runtime, "/MyRoot/vectors");
        WaitForCondEraseBatch(runtime, tablePathId, TDuration::Minutes(1));

        constexpr ui32 prefix = 7;
        const ui64 expiredAt = (now - TDuration::Hours(2)).MicroSeconds();
        const ui32 rowCount = prefixed ? 2 : 1;
        TVector<TCell> cells{TCell::Make(0u), TCell(), TCell::Make(expiredAt), TCell::Make(prefix)};
        if (prefixed) {
            cells.insert(cells.end(), {TCell::Make(1u), TCell("", 0), TCell::Make(expiredAt), TCell::Make(prefix)});
        }
        WriteOp(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot/vectors", 0,
            NKikimrDataEvents::TEvWrite_TOperation::OPERATION_UPSERT,
            {1, 2, 3, 4}, TSerializedCellMatrix(cells, rowCount, 4), true);

        const TString postingPath = "/MyRoot/vectors/idx/indexImplPostingTable";
        const auto indexColumns = prefixed ? TVector<TString>{"prefix", "embedding"} : TVector<TString>{"embedding"};
        TestBuildVectorIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/vectors", "idx", indexColumns);
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, "/MyRoot/vectors"), rowCount);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, postingPath), 0);

        if (prefixed) {
            // SQL writes can use an existing direct posting parent for either embedding.
            const auto parent = NTableIndex::NKMeans::SetPostingParentFlag(42);
            const TVector<TCell> prefixCells{TCell::Make(prefix), TCell::Make(parent)};
            const TVector<TCell> postingCells{TCell::Make(parent), TCell::Make(0u), TCell::Make(parent), TCell::Make(1u)};
            auto writePostings = [&] {
                WriteOp(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot/vectors/idx/indexImplPrefixTable", 0,
                    NKikimrDataEvents::TEvWrite_TOperation::OPERATION_UPSERT,
                    {1, 2}, TSerializedCellMatrix(prefixCells, 1, 2), true);
                WriteOp(runtime, TTestTxConfig::SchemeShard, ++txId, postingPath, 0,
                    NKikimrDataEvents::TEvWrite_TOperation::OPERATION_UPSERT,
                    {1, 2}, TSerializedCellMatrix(postingCells, rowCount, 2), true);
            };

            if (reinsert) {
                TBlockEvents<TEvDataShard::TEvProposeTransaction> blocker(runtime,
                    [](const TEvDataShard::TEvProposeTransaction::TPtr& ev) {
                        return ev->Get()->Record.GetTxKind() == NKikimrTxDataShard::TX_KIND_DISTRIBUTED_ERASE;
                    });
                runtime.AdvanceCurrentTime(TDuration::Minutes(16));
                runtime.WaitFor("TTL proposal after absent prefix lookup", [&] { return !blocker.empty(); });

                const auto& proposal = blocker.front()->Get()->Record;
                NKikimrTxDataShard::TDistributedEraseTransaction tx;
                UNIT_ASSERT(tx.ParseFromString(proposal.GetTxBody()));
                const ui64 fenceStep = tx.GetEraseRowsRequest().GetVectorScanBoundary().GetStep();
                // Simulate the mediator closing a step on each shard for
                // immediate writes following the fence and the index reads.
                for (const TString& path : {TString("/MyRoot/vectors"),
                        TString("/MyRoot/vectors/idx/indexImplPrefixTable"), postingPath})
                {
                    const auto desc = DescribePath(runtime, path, true, true, true);
                    const ui64 tablet = desc.GetPathDescription().GetTablePartitions(0).GetDatashardId();
                    UNIT_ASSERT(planSteps.contains(tablet));
                    const auto [lastStep, mediator] = planSteps.at(tablet);
                    auto sender = runtime.AllocateEdgeActor();
                    ForwardToTablet(runtime, tablet, sender,
                        new TEvTxProcessing::TEvPlanStep(Max(lastStep, fenceStep) + 1, mediator, tablet));
                    runtime.GrabEdgeEventRethrow<TEvTxProcessing::TEvPlanStepAccepted>(sender);
                }

                const TVector<TCell> keys{TCell::Make(0u), TCell::Make(1u)};
                WriteOp(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot/vectors", 0,
                    NKikimrDataEvents::TEvWrite_TOperation::OPERATION_DELETE,
                    {1}, TSerializedCellMatrix(keys, rowCount, 1), true);
                WriteOp(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot/vectors", 0,
                    NKikimrDataEvents::TEvWrite_TOperation::OPERATION_UPSERT,
                    {1, 2, 3, 4}, TSerializedCellMatrix(cells, rowCount, 4), true);
                writePostings();
                blocker.Stop().Unblock();
                WaitForCondErase(runtime);
                UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, "/MyRoot/vectors"), rowCount);
                UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, postingPath), rowCount);
                return;
            }

            writePostings();
            UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, postingPath), rowCount);
        }

        WaitForCondEraseBatch(runtime, tablePathId, TDuration::Minutes(16));

        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, "/MyRoot/vectors"), 0);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, postingPath), 0);
    }

    Y_UNIT_TEST(ConditionalEraseRemovesRowWithNullEmbedding) {
        RunConditionalEraseWithEmptyEmbeddings(false);
    }

    Y_UNIT_TEST(ConditionalEraseRemovesDirectPrefixPostingsWithEmptyEmbeddings) {
        RunConditionalEraseWithEmptyEmbeddings(true);
    }

    Y_UNIT_TEST(ConditionalErasePreservesReinsertedVectorPostings) {
        RunConditionalEraseWithEmptyEmbeddings(true, /* reinsert */ true);
    }

    void RunConditionalEraseFindsHistoricalVectorPostings(bool mixedPolicies) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableVectorIndexTtl(true));
        ui64 txId = 100;
        const auto now = TInstant::ParseIso8601("2020-09-18T18:00:00.000000Z");
        runtime.UpdateCurrentTime(now);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableDescription {
              Name: "vectors"
              Columns { Name: "key" Type: "String" }
              Columns { Name: "embedding" Type: "String" }
              Columns { Name: "ts" Type: "Timestamp" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "idx"
              KeyColumnNames: ["embedding"]
              Type: EIndexTypeGlobalVectorKmeansTree
              VectorIndexKmeansTreeDescription {
                Settings {
                  settings {
                    metric: DISTANCE_COSINE
                    vector_type: VECTOR_TYPE_UINT8
                    vector_dimension: 2
                  }
                  clusters: 32
                  levels: 2
                  overlap_clusters: %u
                }
              }
            }
        )", mixedPolicies ? 1u : 32u));
        env.TestWaitNotification(runtime, txId);

        const TString key = mixedPolicies ? TString("mixed") : TString(600 * 1024, 'x');
        const auto keyCell = TCell(key.data(), key.size());
        const TCell embedding(mixedPolicies ? "\x08\x08\x02" : "bad", 3);
        const TVector<TCell> row{keyCell, embedding, TCell::Make((now - TDuration::Hours(2)).MicroSeconds())};
        WriteOp(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot/vectors", 0,
            NKikimrDataEvents::TEvWrite_TOperation::OPERATION_UPSERT,
            {1, 2, 3}, TSerializedCellMatrix(row, 1, 3), true);

        auto postingParent = NTableIndex::NKMeans::SetPostingParentFlag;
        if (mixedPolicies) {
            const TCell centroidA("\x10\x00\x02", 3);
            const TCell centroidB("\x00\x10\x02", 3);
            const TVector<TCell> levels{
                TCell::Make(ui64(0)), TCell::Make(ui64(1)), centroidA,
                TCell::Make(ui64(0)), TCell::Make(ui64(2)), centroidB,
                TCell::Make(ui64(1)), TCell::Make(postingParent(11)), centroidA,
                TCell::Make(ui64(2)), TCell::Make(postingParent(21)), centroidA,
                TCell::Make(ui64(2)), TCell::Make(postingParent(22)), centroidB,
            };
            WriteOp(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot/vectors/idx/indexImplLevelTable", 0,
                NKikimrDataEvents::TEvWrite_TOperation::OPERATION_UPSERT,
                {1, 2, 3}, TSerializedCellMatrix(levels, 5, 3), true);
        }

        const TString postingPath = "/MyRoot/vectors/idx/indexImplPostingTable";
        const ui64 postingCount = mixedPolicies ? 1 : 32;
        for (ui64 cluster = 1; cluster <= postingCount; ++cluster) {
            // In the mixed build the old rule picked root 2, and the newer
            // rule picked leaf 21. Neither uniform traversal reaches leaf 21.
            const TVector<TCell> cells{TCell::Make(postingParent(mixedPolicies ? 21 : cluster)), keyCell};
            WriteOp(runtime, TTestTxConfig::SchemeShard, ++txId, postingPath, 0,
                NKikimrDataEvents::TEvWrite_TOperation::OPERATION_UPSERT,
                {1, 2}, TSerializedCellMatrix(cells, 1, 2), true);
        }
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, postingPath), postingCount);

        bool erased = false;
        auto observer = runtime.AddObserver<TEvCondEraseResp>([&](TEvCondEraseResp::TPtr& ev) {
            erased |= ev->Get()->Record.GetStatus() == TEvCondEraseResp::ProtoRecordType::OK;
        });
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "vectors"
            TTLSettings { Enabled { ColumnName: "ts" ExpireAfterSeconds: 3600 } }
        )");
        env.TestWaitNotification(runtime, txId);
        runtime.AdvanceCurrentTime(TDuration::Minutes(1));
        runtime.WaitFor("historical vector postings erased", [&] { return erased; });

        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, "/MyRoot/vectors"), 0);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, postingPath), 0);
    }

    Y_UNIT_TEST(ConditionalEraseFindsHistoricalVectorPostingsWithLargeKeys) {
        RunConditionalEraseFindsHistoricalVectorPostings(false);
    }

    Y_UNIT_TEST(ConditionalEraseFindsMixedPolicyVectorPosting) {
        RunConditionalEraseFindsHistoricalVectorPostings(true);
    }

    Y_UNIT_TEST(ConditionalEraseRemovesPrefixedVectorIndexPostings) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableVectorIndexTtl(true));
        ui64 txId = 100;

        const TInstant now = TInstant::ParseIso8601("2020-09-18T18:00:00.000000Z");
        runtime.UpdateCurrentTime(now);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "vectors"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "prefix" Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "ts" Type: "Timestamp" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        constexpr ui32 rowCount = 8;
        constexpr ui32 prefixCount = 2;
        const ui64 expiredAt = (now - TDuration::Hours(2)).MicroSeconds();

        TVector<TString> embeddings;
        embeddings.reserve(rowCount);
        for (ui32 key = 0; key < rowCount; ++key) {
            TString embedding;
            embedding.push_back(static_cast<char>(key + 1));
            embedding.push_back(static_cast<char>(key + 11));
            embedding.push_back(static_cast<char>(key + 21));
            embedding.push_back(static_cast<char>(key + 31));
            embedding.push_back(static_cast<char>(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT8));
            embeddings.push_back(std::move(embedding));
        }

        TVector<TCell> cells;
        cells.reserve(rowCount * 4);
        for (ui32 key = 0; key < rowCount; ++key) {
            cells.push_back(TCell::Make(key));
            cells.push_back(TCell::Make(key % prefixCount));
            cells.emplace_back(embeddings[key].data(), embeddings[key].size());
            cells.push_back(TCell::Make(expiredAt));
        }

        WriteOp(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot/vectors", 0,
            NKikimrDataEvents::TEvWrite_TOperation::OPERATION_UPSERT,
            {1, 2, 3, 4}, TSerializedCellMatrix(cells, rowCount, 4), true);

        const TString postingPath = "/MyRoot/vectors/idx/indexImplPostingTable";
        const TString levelPath = "/MyRoot/vectors/idx/indexImplLevelTable";
        const TString prefixPath = "/MyRoot/vectors/idx/indexImplPrefixTable";

        TestBuildVectorIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/vectors", "idx",
            {"prefix", "embedding"});
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, "/MyRoot/vectors"), rowCount);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, postingPath), rowCount);
        UNIT_ASSERT(CountRows(runtime, levelPath) > 0);
        UNIT_ASSERT(CountRows(runtime, prefixPath) > 0);

        bool erased = false;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvCondEraseResp::EventType) {
                const auto& response = ev->Get<TEvCondEraseResp>()->Record;
                if (response.GetStatus() == TEvCondEraseResp::ProtoRecordType::OK) {
                    erased = true;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "vectors"
            TTLSettings {
              Enabled {
                ColumnName: "ts"
                ExpireAfterSeconds: 3600
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        if (!erased) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&erased](IEventHandle&) {
                return erased;
            });
            runtime.DispatchEvents(opts);
        }
        runtime.SetObserverFunc(prevObserver);

        UNIT_ASSERT_C(erased, "Conditional erase did not finish");
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, "/MyRoot/vectors"), 0);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, postingPath), 0);
        // Level and prefix tables are not a subject for TTL erasure.
        UNIT_ASSERT(CountRows(runtime, levelPath) > 0);
        UNIT_ASSERT(CountRows(runtime, prefixPath) > 0);
    }

    struct TCompactPostingRow {
        bool Added = false;
        ui64 Gen = 0;
        TString Segment;
    };

    THashMap<TString, TVector<TCompactPostingRow>> ReadCompactPostings(
            TTestActorRuntime& runtime, const TString& tablePath) {
        THashMap<TString, TVector<TCompactPostingRow>> result;

        const auto description = DescribePath(runtime, tablePath, true, true, true);
        const auto& pathDesc = description.GetPathDescription();
        const auto& keys = pathDesc.GetTable().GetKeyColumnNames();

        TVector<TString> columns{keys.begin(), keys.end()};
        columns.push_back("__ydb_added");
        columns.push_back("__ydb_segment");

        for (ui64 tablet : GetTableShards(runtime, TTestTxConfig::SchemeShard, tablePath)) {
            const auto read = ReadTable(runtime, tablet, pathDesc.GetSelf().GetName(),
                {keys.begin(), keys.end()}, columns);
            const auto list = NClient::TValue::Create(read)["Result"]["List"];
            for (size_t i = 0; i < list.Size(); ++i) {
                const TString token = TString(list[i]["__ydb_token"]);

                TCompactPostingRow row;
                row.Added = bool(list[i]["__ydb_added"]);
                row.Gen = ui64(list[i]["__ydb_generation"]);
                row.Segment = TString(list[i]["__ydb_segment"]);

                result[token].push_back(std::move(row));
            }
        }

        return result;
    }

    THashSet<ui64> CollectCompactDocs(TTestActorRuntime& runtime, const TString& tablePath, bool withRelevance) {
        THashSet<ui64> docs;
        const auto postings = ReadCompactPostings(runtime, tablePath);

        for (const auto& [_, rows] : postings) {
            NKikimr::NFulltext::TMultiDeltaReader reader;
            reader.Reset(withRelevance, /*sign=*/false);
            for (const auto& row : rows) {
                reader.Add(row.Added, TConstArrayRef<ui8>(reinterpret_cast<const ui8*>(row.Segment.data()), row.Segment.size()));
            }
            reader.Start();

            ui64 docId = 0;
            ui32 freq = 0;
            while (reader.ReadPositive(docId, freq)) {
                docs.insert(docId);
            }
        }

        return docs;
    }

    void AssertCompactPostingsDeleted(TTestActorRuntime& runtime, const TString& tablePath, bool withRelevance) {
        UNIT_ASSERT_C(!ReadCompactPostings(runtime, tablePath).empty(), "No posting segments found");
        UNIT_ASSERT_C(CollectCompactDocs(runtime, tablePath, withRelevance).empty(),
            "Some documents are still present in the index");
    }

    ui64 ReadStat(TTestActorRuntime& runtime, const TString& statsPath, const char* column) {
        const auto description = DescribePath(runtime, statsPath, true, true, true);
        const auto& pathDesc = description.GetPathDescription();
        const auto& keys = pathDesc.GetTable().GetKeyColumnNames();

        ui64 result = 0;
        for (ui64 tablet : GetTableShards(runtime, TTestTxConfig::SchemeShard, statsPath)) {
            const auto read = ReadTable(runtime, tablet, pathDesc.GetSelf().GetName(),
                {keys.begin(), keys.end()}, {column});
            const auto list = NClient::TValue::Create(read)["Result"]["List"];
            for (size_t i = 0; i < list.Size(); ++i) {
                result += ui64(list[i][column]);
            }
        }
        return result;
    }

    void AssertStatsEmpty(TTestActorRuntime& runtime, const TString& statsPath) {
        const auto description = DescribePath(runtime, statsPath, true, true, true);
        const auto& pathDesc = description.GetPathDescription();
        const auto& keys = pathDesc.GetTable().GetKeyColumnNames();

        for (ui64 tablet : GetTableShards(runtime, TTestTxConfig::SchemeShard, statsPath)) {
            const auto read = ReadTable(runtime, tablet, pathDesc.GetSelf().GetName(),
                {keys.begin(), keys.end()}, {"__ydb_doc_count", "__ydb_sum_doc_length"});
            const auto list = NClient::TValue::Create(read)["Result"]["List"];
            for (size_t i = 0; i < list.Size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(ui64(list[i]["__ydb_doc_count"]), 0u);
                UNIT_ASSERT_VALUES_EQUAL(ui64(list[i]["__ydb_sum_doc_length"]), 0u);
            }
        }
    }

    enum class ECompactIndexKind {
        Fulltext,
        FulltextNullPayload,
        FulltextRelevance,
        Json,
    };

    void RunCompactIndexTtlTest(ECompactIndexKind kind) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableCompactFulltextIndex(true)
            .EnableFulltextIndexTtl(true));
        ui64 txId = 100;

        const TInstant now = TInstant::ParseIso8601("2020-09-18T18:00:00.000000Z");
        runtime.UpdateCurrentTime(now);

        const bool isJson = kind == ECompactIndexKind::Json;
        const bool withRelevance = kind == ECompactIndexKind::FulltextRelevance;

        TestCreateTable(runtime, ++txId, "/MyRoot", isJson
            ? R"(
                Name: "docs"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "payload" Type: "Json" }
                Columns { Name: "ts" Type: "Timestamp" }
                KeyColumnNames: ["key"]
            )"
            : R"(
                Name: "docs"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "payload" Type: "String" }
                Columns { Name: "ts" Type: "Timestamp" }
                KeyColumnNames: ["key"]
            )");
        env.TestWaitNotification(runtime, txId);

        const bool nullPayload = kind == ECompactIndexKind::FulltextNullPayload;
        const ui32 rowCount = nullPayload ? 1 : 3;
        const ui64 expiredAt = (now - TDuration::Hours(2)).MicroSeconds();

        const TVector<TString> payloads = isJson
            ? TVector<TString>{R"({"a": 1})", R"({"b": 2})", R"({"a": 3})"}
            : TVector<TString>{"green apple", "red apple", "yellow car"};

        TVector<TCell> cells;
        cells.reserve(rowCount * 3);
        for (ui32 key = 0; key < rowCount; ++key) {
            cells.push_back(TCell::Make(key));
            cells.push_back(nullPayload ? TCell() : TCell(payloads[key].data(), payloads[key].size()));
            cells.push_back(TCell::Make(expiredAt));
        }

        WriteOp(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot/docs", 0,
            NKikimrDataEvents::TEvWrite_TOperation::OPERATION_UPSERT,
            {1, 2, 3}, TSerializedCellMatrix(cells, rowCount, 3), true);

        Ydb::Table::TableIndex index;
        index.set_name("idx");
        index.add_index_columns("payload");
        if (isJson) {
            index.mutable_global_json_index();
        } else {
            auto& fulltext = withRelevance
                ? *index.mutable_global_fulltext_relevance_index()->mutable_fulltext_settings()
                : *index.mutable_global_fulltext_plain_index()->mutable_fulltext_settings();
            auto& analyzers = *fulltext.add_columns()->mutable_analyzers();
            fulltext.mutable_columns()->at(0).set_column("payload");
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
        }

        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/docs", index);
        env.TestWaitNotification(runtime, txId);

        const TString postingPath = "/MyRoot/docs/idx/indexImplTable";
        const TString docsPath = "/MyRoot/docs/idx/indexImplDocsTable";
        const TString statsPath = "/MyRoot/docs/idx/indexImplStatsTable";

        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, "/MyRoot/docs"), rowCount);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, postingPath) == 0, nullPayload);

        const TPathId mainTableId = GetTablePathId(runtime, "/MyRoot/docs");
        ui32 mainOnlyProposals = 0;
        bool erased = false;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (nullPayload && ev->GetTypeRewrite() == TEvDataShard::TEvProposeTransaction::EventType) {
                const auto& proposal = ev->Get<TEvDataShard::TEvProposeTransaction>()->Record;
                if (proposal.GetTxKind() == NKikimrTxDataShard::TX_KIND_DISTRIBUTED_ERASE) {
                    NKikimrTxDataShard::TDistributedEraseTransaction tx;
                    UNIT_ASSERT(tx.ParseFromString(proposal.GetTxBody()));
                    UNIT_ASSERT_VALUES_EQUAL(tx.GetEraseRowsRequest().GetTableId(), mainTableId.LocalPathId);
                    UNIT_ASSERT_VALUES_EQUAL(tx.GetEraseRowsRequest().KeyColumnsSize(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(tx.DependenciesSize(), 0);
                    UNIT_ASSERT_VALUES_EQUAL(tx.DependentsSize(), 0);
                    UNIT_ASSERT_VALUES_EQUAL(tx.WritesSize(), 0);
                    ++mainOnlyProposals;
                }
            }
            if (ev->GetTypeRewrite() == TEvCondEraseResp::EventType) {
                const auto& response = ev->Get<TEvCondEraseResp>()->Record;
                if (response.GetStatus() == TEvCondEraseResp::ProtoRecordType::OK) {
                    erased = true;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "docs"
            TTLSettings {
              Enabled {
                ColumnName: "ts"
                ExpireAfterSeconds: 3600
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        if (!erased) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&erased](IEventHandle&) {
                return erased;
            });
            runtime.DispatchEvents(opts);
        }
        runtime.SetObserverFunc(prevObserver);

        UNIT_ASSERT_C(erased, "Conditional erase did not finish");
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, "/MyRoot/docs"), 0);

        if (nullPayload) {
            UNIT_ASSERT_VALUES_EQUAL(mainOnlyProposals, 1);
            UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, postingPath), 0);
            return;
        }

        // The TTL appends negative delta segments on top of the base segments;
        // merging all segments must produce no documents for any token.
        AssertCompactPostingsDeleted(runtime, postingPath, withRelevance);

        if (withRelevance) {
            UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, docsPath), 0);
            AssertStatsEmpty(runtime, statsPath);
        }
    }

    Y_UNIT_TEST(ConditionalEraseRemovesCompactFulltextIndexDocs) {
        RunCompactIndexTtlTest(ECompactIndexKind::Fulltext);
    }

    Y_UNIT_TEST(ConditionalEraseRemovesCompactFulltextRowWithoutPostings) {
        RunCompactIndexTtlTest(ECompactIndexKind::FulltextNullPayload);
    }

    Y_UNIT_TEST(ConditionalEraseRemovesCompactFulltextRelevanceIndexDocs) {
        RunCompactIndexTtlTest(ECompactIndexKind::FulltextRelevance);
    }

    Y_UNIT_TEST(ConditionalEraseRemovesCompactJsonIndexDocs) {
        RunCompactIndexTtlTest(ECompactIndexKind::Json);
    }

    // KEYWORD emits one empty token for a non-NULL empty string. The compact
    // writer indexes that token and counts it in the document length, so TTL
    // must erase the same posting and decrement the length by one.
    Y_UNIT_TEST(ConditionalEraseRemovesCompactFulltextEmptyKeywordDoc) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableCompactFulltextIndex(true)
            .EnableFulltextIndexTtl(true));
        ui64 txId = 100;

        const TInstant now = TInstant::ParseIso8601("2020-09-18T18:00:00.000000Z");
        runtime.UpdateCurrentTime(now);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "docs"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "payload" Type: "String" }
            Columns { Name: "ts" Type: "Timestamp" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        const ui64 expiredAt = (now - TDuration::Hours(2)).MicroSeconds();
        TVector<TCell> cells;
        cells.push_back(TCell::Make(0u));
        cells.emplace_back("", 0);
        cells.push_back(TCell::Make(expiredAt));

        WriteOp(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot/docs", 0,
            NKikimrDataEvents::TEvWrite_TOperation::OPERATION_UPSERT,
            {1, 2, 3}, TSerializedCellMatrix(cells, 1, 3), true);

        Ydb::Table::TableIndex index;
        index.set_name("idx");
        index.add_index_columns("payload");
        auto& fulltext = *index.mutable_global_fulltext_relevance_index()->mutable_fulltext_settings();
        auto& analyzers = *fulltext.add_columns()->mutable_analyzers();
        fulltext.mutable_columns()->at(0).set_column("payload");
        analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::KEYWORD);

        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/docs", index);
        env.TestWaitNotification(runtime, txId);

        const TString postingPath = "/MyRoot/docs/idx/indexImplTable";
        const TString docsPath = "/MyRoot/docs/idx/indexImplDocsTable";
        const TString statsPath = "/MyRoot/docs/idx/indexImplStatsTable";

        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, "/MyRoot/docs"), 1);
        // The compact writer counts the empty KEYWORD token in the document
        // length, so the stats must start with one token and one document.
        UNIT_ASSERT_VALUES_EQUAL(ReadStat(runtime, statsPath, "__ydb_doc_count"), 1u);
        UNIT_ASSERT_VALUES_EQUAL(ReadStat(runtime, statsPath, "__ydb_sum_doc_length"), 1u);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, docsPath), 1);

        bool erased = false;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvCondEraseResp::EventType) {
                const auto& response = ev->Get<TEvCondEraseResp>()->Record;
                if (response.GetStatus() == TEvCondEraseResp::ProtoRecordType::OK) {
                    erased = true;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "docs"
            TTLSettings {
              Enabled {
                ColumnName: "ts"
                ExpireAfterSeconds: 3600
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        if (!erased) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&erased](IEventHandle&) {
                return erased;
            });
            runtime.DispatchEvents(opts);
        }
        runtime.SetObserverFunc(prevObserver);

        UNIT_ASSERT_C(erased, "Conditional erase did not finish");
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, "/MyRoot/docs"), 0);

        // The build may not materialize the empty-token posting, but if it did,
        // the TTL delta must remove it from the merged view.
        UNIT_ASSERT(CollectCompactDocs(runtime, postingPath, true).empty());
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, docsPath), 0);
        AssertStatsEmpty(runtime, statsPath);
    }

    // A row that stops being expired between the scan and the build must stay in
    // the compact index: the build does not confirm it, and its doc id is dropped
    // from the delta segment on execution.
    Y_UNIT_TEST(ConditionalEraseRecheckKeepsUpdatedDocument) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableCompactFulltextIndex(true)
            .EnableFulltextIndexTtl(true));
        ui64 txId = 100;

        const TInstant now = TInstant::ParseIso8601("2020-09-18T18:00:00.000000Z");
        runtime.UpdateCurrentTime(now);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "docs"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "payload" Type: "String" }
            Columns { Name: "ts" Type: "Timestamp" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        const ui64 expiredAt = (now - TDuration::Hours(2)).MicroSeconds();

        TVector<TCell> cells;
        cells.push_back(TCell::Make(0));
        cells.emplace_back("green apple", 11);
        cells.push_back(TCell::Make(expiredAt));
        cells.push_back(TCell::Make(1));
        cells.emplace_back("red apple", 9);
        cells.push_back(TCell::Make(expiredAt));

        WriteOp(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot/docs", 0,
            NKikimrDataEvents::TEvWrite_TOperation::OPERATION_UPSERT,
            {1, 2, 3}, TSerializedCellMatrix(cells, 2, 3), true);

        Ydb::Table::TableIndex index;
        index.set_name("idx");
        index.add_index_columns("payload");
        auto& fulltext = *index.mutable_global_fulltext_plain_index()->mutable_fulltext_settings();
        auto& analyzers = *fulltext.add_columns()->mutable_analyzers();
        fulltext.mutable_columns()->at(0).set_column("payload");
        analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);

        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/docs", index);
        env.TestWaitNotification(runtime, txId);

        const TString postingPath = "/MyRoot/docs/idx/indexImplTable";
        UNIT_ASSERT(CountRows(runtime, postingPath) > 0);

        // Hold the writer at the generation allocation stage: the conditional
        // erase scan has already read the rows, but the build stage has not
        // re-checked them yet. Holding the proposal keeps the transaction from
        // reaching the main datashard, which performs the re-check.
        TBlockEvents<TEvDataShard::TEvProposeTransaction> proposeBlocker(runtime,
            [](const TEvDataShard::TEvProposeTransaction::TPtr& ev) {
                return ev->Get()->Record.GetTxKind() == NKikimrTxDataShard::TX_KIND_DISTRIBUTED_ERASE;
            });

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "docs"
            TTLSettings {
              Enabled {
                ColumnName: "ts"
                ExpireAfterSeconds: 3600
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        {
            TDispatchOptions opts;
            opts.CustomFinalCondition = [&proposeBlocker]() {
                return !proposeBlocker.empty();
            };
            runtime.DispatchEvents(opts);
        }
        UNIT_ASSERT_C(!proposeBlocker.empty(), "Writer did not propose a distributed erase transaction");

        // Make the first document non-expired. The build stage re-checks the
        // condition and must not confirm it.
        TVector<TCell> updatedRows;
        updatedRows.push_back(TCell::Make(0));
        updatedRows.emplace_back("green apple", 11);
        updatedRows.push_back(TCell::Make((now + TDuration::Hours(1)).MicroSeconds()));

        WriteOp(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot/docs", 0,
            NKikimrDataEvents::TEvWrite_TOperation::OPERATION_UPSERT,
            {1, 2, 3}, TSerializedCellMatrix(updatedRows, 1, 3), true);

        proposeBlocker.Unblock().Stop();
        WaitForCondErase(runtime);

        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, "/MyRoot/docs"), 1);

        const auto docs = CollectCompactDocs(runtime, postingPath, /*withRelevance=*/false);
        UNIT_ASSERT_VALUES_EQUAL(docs.size(), 1u);
        UNIT_ASSERT(docs.contains(0));
    }

    Y_UNIT_TEST_FLAG(ConditionalErase, EnableConditionalEraseResponseBatching) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableConditionalEraseResponseBatching(EnableConditionalEraseResponseBatching)
            .CondEraseResponseBatchSize(5)
        );

        auto writeRow = [&](ui64 tabletId, ui64 key, TInstant ts, const char* table, const char* ct = "Timestamp") {
            NKikimrMiniKQL::TResult result;
            TString error;
            NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, tabletId, Sprintf(R"(
                (
                    (let key   '( '('key (Uint64 '%lu ) ) ) )
                    (let row   '( '('ts (%s '%lu) ) ) )
                    (return (AsList (UpdateRow '__user__%s key row) ))
                )
            )", key, ct, ts.GetValue(), table), result, error);

            UNIT_ASSERT_VALUES_EQUAL_C(status, NKikimrProto::EReplyStatus::OK, error);
            UNIT_ASSERT_VALUES_EQUAL(error, "");
        };

        auto readTable = [&](ui64 tabletId, const char* table) {
            NKikimrMiniKQL::TResult result;
            TString error;
            NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, tabletId, Sprintf(R"(
                (
                    (let range '( '('key (Uint64 '0) (Void) )))
                    (let columns '('key) )
                    (let result (SelectRange '__user__%s range columns '()))
                    (return (AsList (SetResult 'Result result) ))
                )
            )", table), result, error);

            UNIT_ASSERT_VALUES_EQUAL_C(status, NKikimrProto::EReplyStatus::OK, error);
            UNIT_ASSERT_VALUES_EQUAL(error, "");

            return result;
        };

        auto waitForScheduleCondErase = [&]() {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvPrivate::EvRunConditionalErase));
            runtime.DispatchEvents(options);
        };

        auto setAllowConditionalEraseOperations = [&](bool value) {
            TControlBoard::SetValue(value, runtime.GetAppData().Icb->SchemeShardControls.AllowConditionalEraseOperations);
        };

        const TInstant now = TInstant::ParseIso8601("2020-09-18T18:00:00.000000Z");
        runtime.UpdateCurrentTime(now);

        ui64 tabletId = TTestTxConfig::FakeHiveTablets;
        ui64 txId = 100;

        {
            Cerr << "TEST 1" << Endl;

            TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                Name: "TTLEnabledTable1"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "ts" Type: "Timestamp" }
                KeyColumnNames: ["key"]
                TTLSettings {
                  Enabled {
                    ColumnName: "ts"
                  }
                }
            )");
            env.TestWaitNotification(runtime, txId);

            auto tablePathId = GetTablePathId(runtime, "/MyRoot/TTLEnabledTable1");

            writeRow(tabletId, 1, now, "TTLEnabledTable1");
            {
                auto result = readTable(tabletId, "TTLEnabledTable1");
                NKqp::CompareYson(R"([[[[[["1"]]];%false]]])", result);
            }

            WaitForCondEraseBatch(runtime, tablePathId, TDuration::Minutes(1));

            {
                auto result = readTable(tabletId, "TTLEnabledTable1");
                NKqp::CompareYson(R"([[[[];%false]]])", result);
            }
        }

        {
            Cerr << "TEST 2" << Endl;

            ++tabletId;
            TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                Name: "TTLEnabledTable2"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "ts" Type: "Timestamp" }
                KeyColumnNames: ["key"]
                TTLSettings {
                  Enabled {
                    ColumnName: "ts"
                    ExpireAfterSeconds: 3600
                    Tiers: {
                      ApplyAfterSeconds: 3600
                      Delete: {}
                    }
                  }
                }
            )");
            env.TestWaitNotification(runtime, txId);

            auto tablePathId = GetTablePathId(runtime, "/MyRoot/TTLEnabledTable2");

            writeRow(tabletId, 1, now - TDuration::Hours(1), "TTLEnabledTable2");
            writeRow(tabletId, 2, now, "TTLEnabledTable2");
            {
                auto result = readTable(tabletId, "TTLEnabledTable2");
                NKqp::CompareYson(R"([[[[[["1"]];[["2"]]];%false]]])", result);
            }

            Cerr << "TEST 2.1" << Endl;

            // Trigger immediate conditional erase since NextCondErase is set to 'now' at table creation
            // This should delete row 1 (expired) but keep row 2 (not expired yet)
            WaitForCondEraseBatch(runtime, tablePathId, TDuration::Minutes(1));

            {
                auto result = readTable(tabletId, "TTLEnabledTable2");
                NKqp::CompareYson(R"([[[[[["2"]]];%false]]])", result);
            }

            Cerr << "TEST 2.2" << Endl;

            // Wait for conditional erase to delete row 2
            // The conditional erase should run now that we've advanced past NextCondErase
            WaitForCondEraseBatch(runtime, tablePathId, TDuration::Hours(1));

            {
                auto result = readTable(tabletId, "TTLEnabledTable2");
                NKqp::CompareYson(R"([[[[];%false]]])", result);
            }
        }

        {
            Cerr << "TEST 3" << Endl;

            setAllowConditionalEraseOperations(false);

            ++tabletId;
            TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                Name: "TTLEnabledTable3"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "ts" Type: "Timestamp" }
                KeyColumnNames: ["key"]
                TTLSettings {
                  Enabled {
                    ColumnName: "ts"
                  }
                }
            )");
            env.TestWaitNotification(runtime, txId);

            writeRow(tabletId, 1, now, "TTLEnabledTable3");
            {
                auto result = readTable(tabletId, "TTLEnabledTable3");
                NKqp::CompareYson(R"([[[[[["1"]]];%false]]])", result);
            }

            runtime.AdvanceCurrentTime(TDuration::Minutes(1));
            waitForScheduleCondErase();
            {
                auto result = readTable(tabletId, "TTLEnabledTable3");
                NKqp::CompareYson(R"([[[[[["1"]]];%false]]])", result);
            }

            runtime.AdvanceCurrentTime(TDuration::Hours(1));
            waitForScheduleCondErase();
            {
                auto result = readTable(tabletId, "TTLEnabledTable3");
                NKqp::CompareYson(R"([[[[[["1"]]];%false]]])", result);
            }
        }

        {
            Cerr << "TEST 4" << Endl;

            setAllowConditionalEraseOperations(true);

            ++tabletId;
            TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                Name: "TTLEnabledTable4"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "ts" Type: "Uint64" }
                KeyColumnNames: ["key"]
                TTLSettings {
                  Enabled {
                    ColumnName: "ts"
                    ColumnUnit: UNIT_MICROSECONDS
                  }
                }
            )");
            env.TestWaitNotification(runtime, txId);

            auto tablePathId = GetTablePathId(runtime, "/MyRoot/TTLEnabledTable4");

            writeRow(tabletId, 1, now, "TTLEnabledTable4", "Uint64");
            writeRow(tabletId, 2, now + TDuration::Days(1), "TTLEnabledTable4", "Uint64");
            {
                auto result = readTable(tabletId, "TTLEnabledTable4");
                NKqp::CompareYson(R"([[[[[["1"]];[["2"]]];%false]]])", result);
            }

            WaitForCondEraseBatch(runtime, tablePathId, TDuration::Minutes(1));
            {
                auto result = readTable(tabletId, "TTLEnabledTable4");
                NKqp::CompareYson(R"([[[[[["2"]]];%false]]])", result);
            }
        }

        {
            Cerr << "TEST 5" << Endl;

            ++tabletId;
            TestConsistentCopyTables(runtime, ++txId, "/", R"(
                CopyTableDescriptions {
                  SrcPath: "/MyRoot/TTLEnabledTable4"
                  DstPath: "/MyRoot/TTLEnabledTable5"
                }
            )");
            env.TestWaitNotification(runtime, txId);

            auto tablePathId = GetTablePathId(runtime, "/MyRoot/TTLEnabledTable5");

            writeRow(tabletId, 1, now, "TTLEnabledTable5", "Uint64");
            {
                auto result = readTable(tabletId, "TTLEnabledTable5");
                NKqp::CompareYson(R"([[[[[["1"]];[["2"]]];%false]]])", result);
            }

            WaitForCondEraseBatch(runtime, tablePathId, TDuration::Hours(1));

            {
                auto result = readTable(tabletId, "TTLEnabledTable5");
                NKqp::CompareYson(R"([[[[[["2"]]];%false]]])", result);
            }
        }

        {
            Cerr << "TEST 6" << Endl;

            ++tabletId;
            TestCopyTable(runtime, ++txId, "/MyRoot", "TTLEnabledTable6", "/MyRoot/TTLEnabledTable5");
            env.TestWaitNotification(runtime, txId);

            auto tablePathId = GetTablePathId(runtime, "/MyRoot/TTLEnabledTable6");

            writeRow(tabletId, 1, now, "TTLEnabledTable6", "Uint64");
            {
                auto result = readTable(tabletId, "TTLEnabledTable6");
                NKqp::CompareYson(R"([[[[[["1"]];[["2"]]];%false]]])", result);
            }

            WaitForCondEraseBatch(runtime, tablePathId, TDuration::Hours(1));

            {
                auto result = readTable(tabletId, "TTLEnabledTable6");
                NKqp::CompareYson(R"([[[[[["2"]]];%false]]])", result);
            }
        }
    }

    Y_UNIT_TEST(BackupCopyHasNoTtlSettings) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "ts" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "ts"
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestConsistentCopyTables(runtime, ++txId, "/", R"(
            CopyTableDescriptions {
              SrcPath: "/MyRoot/TTLEnabledTable"
              DstPath: "/MyRoot/TTLEnabledTableCopy"
              IsBackup: true
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(
            DescribePath(runtime, "/MyRoot/TTLEnabledTableCopy"), {
                NLs::PathExist,
                NLs::Finished, [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    UNIT_ASSERT(!record.GetPathDescription().GetTable().HasTTLSettings());
                }
            }
        );
    }

    Y_UNIT_TEST(RacyAlterTableAndConditionalErase) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto delayConditionalErase = [&]() -> THolder<IEventHandle> {
            THolder<IEventHandle> delayed;

            auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
                switch (ev->GetTypeRewrite()) {
                case TEvCondEraseReq::EventType:
                    delayed.Reset(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                default:
                    return TTestActorRuntime::EEventAction::PROCESS;
                }
            });

            if (!delayed) {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&delayed](IEventHandle&) -> bool {
                    return bool(delayed);
                });
                runtime.DispatchEvents(opts);
            }

            runtime.SetObserverFunc(prevObserver);
            return delayed;
        };

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "ts" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "ts"
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        auto delayed = delayConditionalErase();

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            Columns { Name: "value" Type: "String" }
        )");
        env.TestWaitNotification(runtime, txId);

        runtime.Send(delayed.Release(), 0, true);
        WaitForCondErase(runtime, TEvCondEraseResp::ProtoRecordType::SCHEME_ERROR);
    }

    Y_UNIT_TEST(SplitDuringInFlightCondErase) {
        // Regression: VerifyConsistency() asserted CondEraseSchedule.size() ==
        // Partitions.size(), which fails when one shard has a TTL erase in-flight
        // (AddInFlightCondErase pops it from CondEraseSchedule) while a *different*
        // shard is split. The correct invariant is
        //   CondEraseSchedule.size() + InFlightCondErase.size() == Partitions.size().
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        // Two partitions: (-inf,100) → FakeHiveTablets+0, [100,+inf) → FakeHiveTablets+1.
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "ts"  Type: "Timestamp" }
            KeyColumnNames: ["key"]
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint64: 100 } } } }
            TTLSettings { Enabled { ColumnName: "ts" } }
        )");
        env.TestWaitNotification(runtime, txId);

        // Intercept the first TEvConditionalEraseRowsRequest.
        // The TTL min-heap fires FakeHiveTablets+0 first (smaller ShardIdx), so
        // FakeHiveTablets+0 ends up in InFlightCondErase while FakeHiveTablets+1
        // remains in CondEraseSchedule.
        THolder<IEventHandle> blocked;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (!blocked && ev->GetTypeRewrite() == TEvCondEraseReq::EventType) {
                blocked.Reset(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        runtime.AdvanceCurrentTime(TDuration::Hours(1));
        {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&blocked](IEventHandle&) { return bool(blocked); });
            runtime.DispatchEvents(opts);
        }
        runtime.SetObserverFunc(prevObserver);

        // Split FakeHiveTablets+1 (still in CondEraseSchedule, not in-flight).
        // ApplySplitMerge calls VerifyConsistency at the end. State after split:
        //   Partitions = [F+0, dst1, dst2]  (size 3)
        //   CondEraseSchedule = {dst1, dst2} (size 2)
        //   InFlightCondErase = {F+0}        (size 1)
        // Old broken check: 2 == 3 → abort. Fixed check: 2 + 1 == 3 → ok.
        TestSplitTable(runtime, ++txId, "/MyRoot/TTLTable", Sprintf(R"(
            SourceTabletId: %lu
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint64: 150 } } } }
        )", TTestTxConfig::FakeHiveTablets + 1));
        env.TestWaitNotification(runtime, txId);

        // Release the held erase so FakeHiveTablets+0 can respond.
        runtime.Send(blocked.Release(), 0, true);
        WaitForCondErase(runtime);
    }

    Y_UNIT_TEST(MoveTableDuringInFlightCondErase) {
        // MovePartitioning (called during MoveTable) clears InFlightCondErase and
        // reschedules all partitions.  After the move, the shard is in CondEraseSchedule
        // and fires exactly one erase request in the next TTL cycle.
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "ts"  Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings { Enabled { ColumnName: "ts" SysSettings { MaxShardsInFlight: 0 } } }
        )");
        env.TestWaitNotification(runtime, txId);

        // Block the erase request so the shard enters InFlightCondErase.
        THolder<IEventHandle> blocked;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (!blocked && ev->GetTypeRewrite() == TEvCondEraseReq::EventType) {
                blocked.Reset(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        runtime.AdvanceCurrentTime(TDuration::Hours(1));
        {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&blocked](IEventHandle&) { return bool(blocked); });
            runtime.DispatchEvents(opts);
        }
        runtime.SetObserverFunc(prevObserver);

        // Move the table while the shard is in InFlightCondErase.
        TestMoveTable(runtime, ++txId, "/MyRoot/TTLTable", "/MyRoot/TTLTableMoved");
        env.TestWaitNotification(runtime, txId);

        // Drop the blocked request; after repartitioning the shard is in CondEraseSchedule.
        blocked.Reset();

        // Count erase requests emitted in the next TTL cycle.
        ui32 extraRequests = 0;
        auto countObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvCondEraseReq::EventType) {
                ++extraRequests;
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        runtime.AdvanceCurrentTime(TDuration::Hours(1));
        runtime.DispatchEvents({}, TDuration::Seconds(10));
        runtime.SetObserverFunc(countObserver);

        UNIT_ASSERT_VALUES_EQUAL_C(extraRequests, 1,
            "Shard must be rescheduled on the destination table after MoveTable");
    }

    Y_UNIT_TEST(DisableTTLClearsPendingCondErase) {
        // ClearCondEraseSchedule() must also clear InFlightCondErase when TTL is
        // disabled.  If it does not, re-enabling TTL leaves a stale entry in
        // InFlightCondErase while ScheduleAllCondErase() repopulates
        // CondEraseSchedule with the same shard.  TTxRunConditionalErase then
        // checks InFlightCondErase.size() >= MaxShardsInFlight and skips the
        // request — no TEvConditionalEraseRowsRequest is ever sent.
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        // Single partition, MaxShardsInFlight=1 so one stale InFlightCondErase
        // entry is enough to block all subsequent erase requests.
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "ts"  Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings {
                Enabled {
                    ColumnName: "ts"
                    SysSettings { MaxShardsInFlight: 1 }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Hold one erase request so the shard lands in InFlightCondErase.
        THolder<IEventHandle> blocked;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (!blocked && ev->GetTypeRewrite() == TEvCondEraseReq::EventType) {
                blocked.Reset(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        runtime.AdvanceCurrentTime(TDuration::Hours(1));
        {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&blocked](IEventHandle&) { return bool(blocked); });
            runtime.DispatchEvents(opts);
        }
        runtime.SetObserverFunc(prevObserver);
        // Drop the request — datashard never sees it, no response will arrive.
        blocked.Reset();

        // Disable TTL.  Must clear InFlightCondErase, not only CondEraseSchedule.
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLTable"
            TTLSettings { Disabled {} }
        )");
        env.TestWaitNotification(runtime, txId);

        // Re-enable TTL.  ScheduleAllCondErase() repopulates CondEraseSchedule.
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLTable"
            TTLSettings {
                Enabled {
                    ColumnName: "ts"
                    SysSettings { MaxShardsInFlight: 1 }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // After re-enabling TTL, the erase request must arrive within the first
        // scheduler cycle.  ScheduleConditionalEraseRun always posts the next
        // wakeup at +1 minute, so a 10-second deadline is enough to catch the
        // already-past-due timer, but not enough to spin through repeated retries.
        // In the bug case InFlightCondErase.size() >= MaxShardsInFlight (1 >= 1)
        // blocks every TTxRunConditionalErase attempt; no request is ever sent;
        // the next timer lands outside the 10-second window; DispatchEvents
        // returns at quiescence instantly, and UNIT_ASSERT_C fires immediately.
        TBlockEvents<TEvCondEraseReq> eraseReqs(runtime);
        runtime.AdvanceCurrentTime(TDuration::Hours(1));
        {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&eraseReqs](IEventHandle&) { return !eraseReqs.empty(); });
            runtime.DispatchEvents(opts, TDuration::Seconds(10));
        }
        UNIT_ASSERT_C(!eraseReqs.empty(), "TTL erase was blocked — InFlightCondErase was not cleared on disable");
    }

    Y_UNIT_TEST(ShouldCheckQuotas) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "SubDomain"
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
            DatabaseQuotas {
              ttl_min_run_internal_seconds: 1800
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // ok without sys settings
        TestCreateTable(runtime, ++txId, "/MyRoot/SubDomain", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "modified_at" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "modified_at"
                ExpireAfterSeconds: 3600
                Tiers: {
                  ApplyAfterSeconds: 3600
                  Delete: {}
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // ok (RunInterval >= limit)
        TestCreateTable(runtime, ++txId, "/MyRoot/SubDomain", R"(
            Name: "Table3"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "modified_at" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "modified_at"
                ExpireAfterSeconds: 3600
                SysSettings {
                  RunInterval: 1800000000
                }
                Tiers: {
                  ApplyAfterSeconds: 3600
                  Delete: {}
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // error (RunInterval < limit)
        TestCreateTable(runtime, ++txId, "/MyRoot/SubDomain", R"(
            Name: "Table4"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "modified_at" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "modified_at"
                ExpireAfterSeconds: 3600
                SysSettings {
                  RunInterval: 1799999999
                }
                Tiers: {
                  ApplyAfterSeconds: 3600
                  Delete: {}
                }
              }
            }
        )", {{NKikimrScheme::StatusSchemeError, "TTL run interval cannot be less than limit"}});
    }

    Y_UNIT_TEST(ShouldSkipDroppedColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "TTLEnabledTable"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "ts" Type: "Timestamp" }
              Columns { Name: "indexed" Type: "Uint64" }
              Columns { Name: "extra" Type: "Uint64" }
              KeyColumnNames: ["key"]
              TTLSettings {
                Enabled {
                  ColumnName: "ts"
                }
              }
            }
            IndexDescription {
              Name: "Index"
              KeyColumnNames: ["indexed"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            DropColumns { Name: "extra" }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            Columns { Name: "extra" Type: "Uint64" }
        )");
        env.TestWaitNotification(runtime, txId);

        WaitForCondErase(runtime);
    }

    Y_UNIT_TEST(LegacyTtlSettingsNoTiers) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            Name: "TTLEnabledTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "modified_at" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "modified_at"
                ExpireAfterSeconds: 3600
              }
            }
        )"));
        env.TestWaitNotification(runtime, txId);
        CheckTtlSettings(runtime, LegacyOltpTtlChecker);
    }

    Y_UNIT_TEST(LegacyTtlSettingsNoTiersAlterTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            Name: "TTLEnabledTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "modified_at" Type: "Timestamp" }
            KeyColumnNames: ["key"]
        )"));
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            TTLSettings {
              Enabled {
                ColumnName: "modified_at"
                ExpireAfterSeconds: 3600
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        CheckTtlSettings(runtime, LegacyOltpTtlChecker);
    }

    NKikimrTabletBase::TEvGetCountersResponse GetCounters(TTestBasicRuntime& runtime) {
        const auto sender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(TTestTxConfig::SchemeShard, sender, new TEvTablet::TEvGetCounters);
        auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvGetCountersResponse>(sender);

        UNIT_ASSERT(ev);
        return ev->Get()->Record;
    }

    ui64 GetSimpleCounter(TTestBasicRuntime& runtime, const TString& name) {
        const auto counters = GetCounters(runtime);
        for (const auto& counter : counters.GetTabletCounters().GetAppCounters().GetSimpleCounters()) {
            if (name != counter.GetName()) {
                continue;
            }

            return counter.GetValue();
        }

        UNIT_ASSERT_C(false, "Counter not found: " << name);
        return 0; // unreachable
    }

    void CheckSimpleCounter(TTestBasicRuntime& runtime, const TString& name, ui64 value) {
        UNIT_ASSERT_VALUES_EQUAL(value, GetSimpleCounter(runtime, name));
    }

    auto GetPercentileCounters(TTestBasicRuntime& runtime, const TString& name) {
        const auto counters = GetCounters(runtime);
        for (const auto& counter : counters.GetTabletCounters().GetAppCounters().GetPercentileCounters()) {
            if (name != counter.GetName()) {
                continue;
            }

            return counter;
        }

        Y_FAIL("Counter not found: %s", name.c_str());
    }

    ui64 GetPercentileCounter(const auto& counters, const TString& range) {
        for (ui32 i = 0; i < counters.RangesSize(); ++i) {
            if (range != counters.GetRanges(i)) {
                continue;
            }

            UNIT_ASSERT(i < counters.ValuesSize());
            return counters.GetValues(i);
        }

        Y_FAIL("Range not found: %s", range.c_str());
    }

    ui64 GetPercentileCounter(TTestBasicRuntime& runtime, const TString& name, const TString& range) {
        auto counters = GetPercentileCounters(runtime, name);
        return GetPercentileCounter(counters, range);
    }

    void CheckPercentileCounter(TTestBasicRuntime& runtime, const TString& name, const THashMap<TString, ui64>& rangeValues) {
        auto counters = GetPercentileCounters(runtime, name);
        Cerr << counters.DebugString();
        for (const auto& [range, value] : rangeValues) {
            const auto v = GetPercentileCounter(counters, range);
            UNIT_ASSERT_VALUES_EQUAL_C(v, value, "Unexpected value in range"
                << ": range# " << range
                << ", expected# " << value
                << ", got# " << v);
        }
    }

    void WaitForStats(TTestActorRuntimeBase& runtime, ui32 count) {
        TDispatchOptions opts;
        opts.FinalEvents.emplace_back(TEvDataShard::EvPeriodicTableStats, count);
        runtime.DispatchEvents(opts);
    }

    Y_UNIT_TEST(CheckCounters) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnablePersistentQueryStats(false)
            .DisableStatsBatching(true));
        ui64 txId = 100;

        runtime.UpdateCurrentTime(TInstant::Now());
        CheckSimpleCounter(runtime, "SchemeShard/TTLEnabledTables", 0);
        CheckPercentileCounter(runtime, "SchemeShard/NumShardsByTtlLag", {{"900", 0}, {"1800", 0}, {"inf", 0}});

        // create
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "ts" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "ts"
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        Cerr << "TEST 1" << Endl;

        // just after create
        CheckSimpleCounter(runtime, "SchemeShard/TTLEnabledTables", 1);
        CheckPercentileCounter(runtime, "SchemeShard/NumShardsByTtlLag", {{"900", 0}, {"1800", 0}, {"inf", 1}});

        Cerr << "TEST 2" << Endl;

        // after erase
        WaitForCondErase(runtime);
        WaitForStats(runtime, 1);
        if (GetPercentileCounter(runtime, "SchemeShard/NumShardsByTtlLag", "0") > 0) {
            // Sometimes stats arrive too quickly?
            WaitForStats(runtime, 1);
        }
        CheckPercentileCounter(runtime, "SchemeShard/NumShardsByTtlLag", {{"30", 1}, {"900", 0}, {"1800", 0}, {"inf", 0}});

        Cerr << "TEST 3" << Endl;

        // after a little more time
        runtime.AdvanceCurrentTime(TDuration::Minutes(20));
        WaitForStats(runtime, 1);
        CheckPercentileCounter(runtime, "SchemeShard/NumShardsByTtlLag", {{"900", 0}, {"1800", 1}, {"inf", 0}});

        Cerr << "TEST 4" << Endl;

        // copy table
        TestCopyTable(runtime, ++txId, "/MyRoot", "TTLEnabledTableCopy", "/MyRoot/TTLEnabledTable");
        env.TestWaitNotification(runtime, txId);

        Cerr << "TEST 5" << Endl;

        // just after copy
        CheckSimpleCounter(runtime, "SchemeShard/TTLEnabledTables", 2);
        CheckPercentileCounter(runtime, "SchemeShard/NumShardsByTtlLag", {{"900", 0}, {"1800", 2}, {"inf", 0}});

        Cerr << "TEST 6" << Endl;

        // after erase
        runtime.AdvanceCurrentTime(TDuration::Hours(1));
        WaitForCondErase(runtime);
        WaitForStats(runtime, 2);
        CheckPercentileCounter(runtime, "SchemeShard/NumShardsByTtlLag", {{"30", 2}, {"900", 0}, {"1800", 0}, {"inf", 0}});

        Cerr << "TEST 7" << Endl;

        // alter (disable ttl)
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            TTLSettings {
              Disabled {
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // just after alter
        CheckSimpleCounter(runtime, "SchemeShard/TTLEnabledTables", 1);
        CheckPercentileCounter(runtime, "SchemeShard/NumShardsByTtlLag", {{"30", 1}, {"900", 0}, {"1800", 0}, {"inf", 0}});

        Cerr << "TEST 8" << Endl;

        // drop
        TestDropTable(runtime, ++txId, "/MyRoot", "TTLEnabledTableCopy");
        env.TestWaitNotification(runtime, txId);

        // just after drop
        CheckSimpleCounter(runtime, "SchemeShard/TTLEnabledTables", 0);
        CheckPercentileCounter(runtime, "SchemeShard/NumShardsByTtlLag", {{"900", 0}, {"1800", 0}, {"inf", 0}});

        Cerr << "TEST 9" << Endl;

        // alter (enable ttl)
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            TTLSettings {
              Enabled {
                ColumnName: "ts"
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // just after alter
        CheckSimpleCounter(runtime, "SchemeShard/TTLEnabledTables", 1);
        CheckPercentileCounter(runtime, "SchemeShard/NumShardsByTtlLag", {{"30", 1}, {"900", 0}, {"1800", 0}, {"inf", 0}});

        Cerr << "TEST 10" << Endl;

        // after a little more time
        runtime.AdvanceCurrentTime(TDuration::Minutes(20));
        WaitForStats(runtime, 1);
        CheckPercentileCounter(runtime, "SchemeShard/NumShardsByTtlLag", {{"900", 0}, {"1800", 1}, {"inf", 0}});

        Cerr << "TEST 11" << Endl;

        // split
        TestSplitTable(runtime, ++txId, "/MyRoot/TTLEnabledTable", Sprintf(R"(
            SourceTabletId: %lu
            SplitBoundary {
              KeyPrefix {
                Tuple { Optional { Uint64: 100 } }
              }
            }
        )", TTestTxConfig::FakeHiveTablets));
        env.TestWaitNotification(runtime, txId);

        // after erase
        runtime.AdvanceCurrentTime(TDuration::Hours(1));
        WaitForCondErase(runtime, TEvCondEraseResp::ProtoRecordType::OK, 2);
        WaitForStats(runtime, 2);
        CheckPercentileCounter(runtime, "SchemeShard/NumShardsByTtlLag", {{"30", 2}, {"900", 0}, {"1800", 0}, {"inf", 0}});

        Cerr << "TEST 12" << Endl;

        // move table
        TestMoveTable(runtime, ++txId, "/MyRoot/TTLEnabledTable", "/MyRoot/TTLEnabledTableMoved");
        env.TestWaitNotification(runtime, txId);

        // just after move
        CheckSimpleCounter(runtime, "SchemeShard/TTLEnabledTables", 1);
        CheckPercentileCounter(runtime, "SchemeShard/NumShardsByTtlLag", {{"30", 2}, {"900", 0}, {"1800", 0}, {"inf", 0}});

        // after a while
        runtime.AdvanceCurrentTime(TDuration::Minutes(20));
        WaitForStats(runtime, 2);
        CheckPercentileCounter(runtime, "SchemeShard/NumShardsByTtlLag", {{"900", 0}, {"1800", 2}, {"inf", 0}});

        Cerr << "TEST 13" << Endl;

        // after erase
        runtime.AdvanceCurrentTime(TDuration::Minutes(40));
        // runtime.SimulateSleep(TDuration::Minutes(1));
        WaitForCondErase(runtime, TEvCondEraseResp::ProtoRecordType::OK, 2);
        Cerr << "TEST 13.2" << Endl;
        WaitForStats(runtime, 2);
        Cerr << "TEST 13.3" << Endl;
        CheckPercentileCounter(runtime, "SchemeShard/NumShardsByTtlLag", {{"0", 2}, {"900", 0}, {"1800", 0}, {"inf", 0}});

        Cerr << "TEST 14" << Endl;

        // after a while
        runtime.AdvanceCurrentTime(TDuration::Minutes(10));
        WaitForStats(runtime, 2);
        CheckPercentileCounter(runtime, "SchemeShard/NumShardsByTtlLag", {{"600", 2}, {"900", 0}, {"1800", 0}, {"inf", 0}});

        Cerr << "TEST 15" << Endl;

    }

    Y_UNIT_TEST_FLAG(BatchingDoesNotAffectCorrectness, EnableConditionalEraseResponseBatching) {
        // Test that batching and non-batching produce identical results
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableConditionalEraseResponseBatching(EnableConditionalEraseResponseBatching)
        );

        const TInstant now = TInstant::ParseIso8601("2020-09-18T18:00:00.000000Z");
        runtime.UpdateCurrentTime(now);

        ui64 tabletId = TTestTxConfig::FakeHiveTablets;
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLTableCorrectness"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "ts" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "ts"
                ExpireAfterSeconds: 3600
                Tiers: {
                  ApplyAfterSeconds: 3600
                  Delete: {}
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Write test data - half expired, half not
        for (ui32 i = 0; i < 10; ++i) {
            TInstant ts = (i % 2 == 0) ? now - TDuration::Hours(2) : now - TDuration::Minutes(30);
            WriteTTLRow(runtime, tabletId, i, ts, "TTLTableCorrectness");
        }

        // Trigger conditional erase
        runtime.AdvanceCurrentTime(TDuration::Minutes(1));
        WaitForCondErase(runtime);

        // Verify that half the rows remain (5 out of 10)
        ui32 remainingRows = CountRows(runtime, "/MyRoot/TTLTableCorrectness");
        UNIT_ASSERT_VALUES_EQUAL(remainingRows, 5);
    }

    Y_UNIT_TEST(DynamicBatchingToggle) {
        TTestBasicRuntime runtime;
        // Start with batching disabled
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableConditionalEraseResponseBatching(false)
            .CondEraseResponseBatchSize(1)
        );

        const TInstant now = TInstant::ParseIso8601("2020-09-18T18:00:00.000000Z");
        runtime.UpdateCurrentTime(now);

        ui64 txId = 100;
        ui64 tabletId = TTestTxConfig::FakeHiveTablets;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLTableDynamic"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "ts" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "ts"
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);


        auto readTable = [&]() {
            NKikimrMiniKQL::TResult result;
            TString error;
            NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, tabletId, R"(
                (
                    (let range '( '('key (Uint64 '0) (Void) )))
                    (let columns '('key) )
                    (let result (SelectRange '__user__TTLTableDynamic range columns '()))
                    (return (AsList (SetResult 'Result result) ))
                )
            )", result, error);
            UNIT_ASSERT_VALUES_EQUAL_C(status, NKikimrProto::EReplyStatus::OK, error);
            return result;
        };

        // Write rows immediately after table creation
        // Row 1: expired (ts = now - 1h, with ExpireAfterSeconds=0 expires at now - 1h, already expired)
        WriteTTLRow(runtime, tabletId, 1, now - TDuration::Hours(1), "TTLTableDynamic");
        // Row 2: not expired (ts = now + 2h, with ExpireAfterSeconds=0 expires at now + 2h, not yet expired)
        WriteTTLRow(runtime, tabletId, 2, now + TDuration::Hours(2), "TTLTableDynamic");

        // Trigger conditional erase with batching disabled
        // NextCondErase is set to 'now' at table creation, so advancing by 1 minute triggers it
        runtime.AdvanceCurrentTime(TDuration::Minutes(1));
        WaitForCondErase(runtime);

        {
            auto result = readTable();
            NKqp::CompareYson(R"([[[[[["2"]]];%false]]])", result);
        }

        // Enable batching dynamically
        runtime.GetAppData().FeatureFlags.SetEnableConditionalEraseResponseBatching(true);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        // Write more rows and erase with batching enabled
        // Row 3: expired (ts = now - 1h, with ExpireAfterSeconds=0 expires at now - 1h, already expired)
        WriteTTLRow(runtime, tabletId, 3, now - TDuration::Hours(1), "TTLTableDynamic");
        // Row 4: not expired (ts = now + 2h, with ExpireAfterSeconds=0 expires at now + 2h, not yet expired)
        WriteTTLRow(runtime, tabletId, 4, now + TDuration::Hours(2), "TTLTableDynamic");

        // After first conditional erase, NextCondErase is set to now + RunInterval (1 hour)
        // So we need to advance by more than 1 hour to trigger the second conditional erase
        runtime.AdvanceCurrentTime(TDuration::Hours(1) + TDuration::Minutes(1));
        WaitForCondErase(runtime);

        {
            auto result = readTable();
            NKqp::CompareYson(R"([[[[[["2"]];[["4"]]];%false]]])", result);
        }
    }

    Y_UNIT_TEST_FLAG(MultipleTablesConditionalErase, EnableConditionalEraseResponseBatching) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableConditionalEraseResponseBatching(EnableConditionalEraseResponseBatching)
            .CondEraseResponseBatchSize(1)
        );

        const TInstant now = TInstant::ParseIso8601("2020-09-18T18:00:00.000000Z");
        runtime.UpdateCurrentTime(now);

        ui64 txId = 100;
        ui64 tabletId = TTestTxConfig::FakeHiveTablets;

        // Create a table with TTL
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLTableMulti"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "ts" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "ts"
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Write rows
        // Row 1: expired (ts = now - 1h, with ExpireAfterSeconds=0 expires at now - 1h, already expired)
        WriteTTLRow(runtime, tabletId, 1, now - TDuration::Hours(1), "TTLTableMulti");
        // Row 2: not expired (ts = now + 1h, with ExpireAfterSeconds=0 expires at now + 1h, not yet expired)
        WriteTTLRow(runtime, tabletId, 2, now + TDuration::Hours(1), "TTLTableMulti");

        // Trigger conditional erase
        runtime.AdvanceCurrentTime(TDuration::Minutes(1));
        WaitForCondErase(runtime);

        // Verify expired row is deleted
        NKikimrMiniKQL::TResult result;
        TString error;
        NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, tabletId, R"(
            (
                (let range '( '('key (Uint64 '0) (Void) )))
                (let columns '('key) )
                (let result (SelectRange '__user__TTLTableMulti range columns '()))
                (return (AsList (SetResult 'Result result) ))
            )
        )", result, error);
        UNIT_ASSERT_VALUES_EQUAL_C(status, NKikimrProto::EReplyStatus::OK, error);

        NKqp::CompareYson(R"([[[[[["2"]]];%false]]])", result);
    }

    struct TBatchSizeTestCase {
        TString Tag;
        bool EnableBatching;
        ui32 BatchSize;
    };

    void ConfigurableBatchSize_TestImpl(NUnitTest::TTestContext&, const TBatchSizeTestCase& params) {
        TTestBasicRuntime runtime;
        // Configure batch size and feature flag
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableConditionalEraseResponseBatching(params.EnableBatching)
            .CondEraseResponseBatchSize(params.BatchSize)
        );

        const TInstant now = TInstant::ParseIso8601("2020-09-18T18:00:00.000000Z");
        runtime.UpdateCurrentTime(now);

        ui64 txId = 100;
        ui64 tabletId = TTestTxConfig::FakeHiveTablets;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLTableBatchSize"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "ts" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "ts"
                ExpireAfterSeconds: 3600
                Tiers: {
                  ApplyAfterSeconds: 3600
                  Delete: {}
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Write 10 rows: 5 expired (> 1 hour old), 5 not expired (< 1 hour old)
        for (ui32 i = 0; i < 10; ++i) {
            TInstant ts = (i % 2 == 0) ? now - TDuration::Hours(2) : now - TDuration::Minutes(30);
            WriteTTLRow(runtime, tabletId, i, ts, "TTLTableBatchSize");
        }

        // Verify all rows are present before conditional erase
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, "/MyRoot/TTLTableBatchSize"), 10);

        // Trigger conditional erase
        runtime.AdvanceCurrentTime(TDuration::Minutes(1));
        WaitForCondErase(runtime);

        // Verify that expired rows were deleted (5 should remain)
        ui32 remainingRows = CountRows(runtime, "/MyRoot/TTLTableBatchSize");
        UNIT_ASSERT_VALUES_EQUAL_C(remainingRows, 5,
            "Expected 5 rows to remain after conditional erase with BatchSize=" << params.BatchSize
            << ", EnableBatching=" << params.EnableBatching);

        // Verify the table still exists and is functional
        TestDescribeResult(DescribePath(runtime, "/MyRoot/TTLTableBatchSize"),
            {NLs::PathExist});
    }

    static const std::vector<TBatchSizeTestCase> ConfigurableBatchSize_Tests = {
        { .Tag = "BatchingDisabled-Size0", .EnableBatching = true, .BatchSize = 0 },      // Batch size 0 disables batching
        { .Tag = "BatchingDisabled-FlagOff", .EnableBatching = false, .BatchSize = 100 }, // Feature flag off
        { .Tag = "BatchSize1", .EnableBatching = true, .BatchSize = 1 },                  // Process one at a time via batch path
        { .Tag = "BatchSize10", .EnableBatching = true, .BatchSize = 10 },                // Small batch
        { .Tag = "BatchSize100", .EnableBatching = true, .BatchSize = 100 },              // Default batch size
        { .Tag = "BatchSize1000", .EnableBatching = true, .BatchSize = 1000 },            // Large batch
    };

    struct TTestRegistration_ConfigurableBatchSize {
        TTestRegistration_ConfigurableBatchSize() {
            static std::vector<TString> TestNames;
            for (size_t testId = 0; const auto& entry : ConfigurableBatchSize_Tests) {
                TestNames.emplace_back(TStringBuilder() << "ConfigurableBatchSize-" << entry.Tag << "-" << ++testId);
                TCurrentTest::AddTest(TestNames.back().c_str(), std::bind(ConfigurableBatchSize_TestImpl, std::placeholders::_1, entry), false);
            }
        }
    };
    static TTestRegistration_ConfigurableBatchSize testRegistration_ConfigurableBatchSize;

    Y_UNIT_TEST(CondEraseOverReboot) {
        // Test: Verify TTL operations work correctly with explicit tablet reboots
        // This test uses RebootTablet() instead of complex reboot framework
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableConditionalEraseResponseBatching(true)
            .CondEraseResponseBatchSize(2)
        );
        ui64 txId = 100;

        const TInstant now = TInstant::ParseIso8601("2020-09-18T18:00:00.000000Z");
        runtime.UpdateCurrentTime(now);

        ui64 tabletId = TTestTxConfig::FakeHiveTablets;

        // Create table with TTL
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLRebootTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "ts" Type: "Timestamp" }
            KeyColumnNames: ["key"]
            TTLSettings {
              Enabled {
                ColumnName: "ts"
                ExpireAfterSeconds: 3600
                SysSettings {
                  RunInterval: 900000000
                  RetryInterval: 900000000
                }
                Tiers: {
                  ApplyAfterSeconds: 3600
                  Delete: {}
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        auto tablePathId = GetTablePathId(runtime, "/MyRoot/TTLRebootTable");

        WriteTTLRow(runtime, tabletId, 1, now - TDuration::Hours(1), "TTLRebootTable");

        Cerr << "TEST 1" << Endl;

        WaitForCondEraseBatch(runtime, tablePathId, TDuration::Minutes(1));
        WaitForStats(runtime, 1);

        Cerr << "TEST 2" << Endl;

        // Verify row is deleted
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, "/MyRoot/TTLRebootTable"), 0);

        // Write another expired row with batch size 2
        WriteTTLRow(runtime, tabletId, 2, now - TDuration::Hours(1), "TTLRebootTable");

        Cerr << "TEST 3" << Endl;

        // Reboot the datashard tablet before waiting for conditional erase
        RebootTablet(runtime, tabletId, runtime.AllocateEdgeActor());

        Cerr << "TEST 4" << Endl;

        // Wait for TTL processing after reboot - with RunInterval: 900000000 (900 seconds), TTL runs every 15 minutes
        WaitForCondEraseBatch(runtime, tablePathId, TDuration::Minutes(15));
        WaitForStats(runtime, 1);

        Cerr << "TEST 5" << Endl;

        // Verify row is deleted after reboot
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, "/MyRoot/TTLRebootTable"), 0);

        Cerr << "TEST 6" << Endl;

        // Change batch size to 5
        runtime.GetAppData().SchemeShardConfig.SetCondEraseResponseBatchSize(5);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        // Write another expired row with batch size 5
        WriteTTLRow(runtime, tabletId, 3, now - TDuration::Hours(2), "TTLRebootTable");

        // Reboot the datashard tablet again
        RebootTablet(runtime, tabletId, runtime.AllocateEdgeActor());

        Cerr << "TEST 7" << Endl;

        // Wait for TTL processing after reboot with new batch size
        WaitForCondEraseBatch(runtime, tablePathId, TDuration::Minutes(15));
        WaitForStats(runtime, 1);

        Cerr << "TEST 8" << Endl;

        // Verify row is deleted after reboot with new batch size
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, "/MyRoot/TTLRebootTable"), 0);
    }

    Y_UNIT_TEST(TtlTiersValidation) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            Name: "TTLEnabledTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "modified_at" Type: "Timestamp" }
            KeyColumnNames: ["key"]
        )"));
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            TTLSettings {
              Enabled {
                ColumnName: "modified_at"
                Tiers {
                    Delete {}
                    ApplyAfterSeconds: 3600
                }
                Tiers {
                    Delete {}
                    ApplyAfterSeconds: 7200
                }
              }
            }
        )", {{NKikimrScheme::StatusInvalidParameter, "Tier 0: only the last tier in TTL settings can have Delete action"}});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            TTLSettings {
              Enabled {
                ColumnName: "modified_at"
                Tiers {
                    EvictToExternalStorage {
                        Storage: "/Root/abc"
                    }
                    ApplyAfterSeconds: 3600
                }
                Tiers {
                    Delete {}
                    ApplyAfterSeconds: 7200
                }
              }
            }
        )", {{NKikimrScheme::StatusInvalidParameter, "Only DELETE via TTL is allowed for row-oriented tables"}});
    }
}

Y_UNIT_TEST_SUITE(TSchemeShardColumnTableTTL) {
    static void CreateColumnTableShouldSucceed(const char* name, const char* ttlColumnType, const char* unit = "UNIT_AUTO") {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            Name: "%s"
            Schema {
                Columns { Name: "key" Type: "Uint64" NotNull: true }
                Columns { Name: "modified_at" Type: "%s" NotNull: true }
                KeyColumnNames: ["modified_at"]
            }
            TtlSettings {
                Enabled {
                    ColumnName: "modified_at"
                    ExpireAfterSeconds: 3600
                    ColumnUnit: %s
                    Tiers: {
                      ApplyAfterSeconds: 3600
                      Delete: {}
                    }
                }
            }
        )", name, ttlColumnType, unit));
        env.TestWaitNotification(runtime, txId);
        CheckTtlSettings(runtime, OlapTtlChecker(), name);
    }

    Y_UNIT_TEST(CreateColumnTable) {
        for (auto ct : {/*"Date",*/ "Datetime", "Timestamp"}) {
            CreateColumnTableShouldSucceed("TTLEnabledTable", ct);
        }

        for (auto ct : {"Uint32", "Uint64"/*, "DyNumber"*/}) {
            for (auto unit : {"UNIT_SECONDS"/*, "UNIT_MILLISECONDS", "UNIT_MICROSECONDS", "UNIT_NANOSECONDS"*/}) {
                CreateColumnTableShouldSucceed("TTLEnabledTable", ct, unit);
            }
        }
    }

    Y_UNIT_TEST(CreateColumnTableNegative_ColumnType) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto createTableWithTtlColumn = [&](const char* columnType) {
            return Sprintf(R"(
                Name: "TTLEnabledTable"
                Schema {
                    Columns { Name: "key" Type: "Uint64" NotNull: true }
                    Columns { Name: "modified_at" Type: "%s" }
                    KeyColumnNames: ["key"]
                }
                TtlSettings {
                    Enabled {
                        ColumnName: "modified_at"
                        ExpireAfterSeconds: 3600
                        Tiers: {
                            ApplyAfterSeconds: 3600
                            Delete: {}
                        }
                    }
                }
            )", columnType);
        };

        TestCreateColumnTable(runtime, ++txId, "/MyRoot",
            createTableWithTtlColumn("String"),
            {{ NKikimrScheme::StatusSchemeError, "Unsupported column type" }});

        runtime.GetAppData().FeatureFlags.SetEnableColumnshardDyNumber(true);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot",
            createTableWithTtlColumn("DyNumber"),
            {{ NKikimrScheme::StatusSchemeError, "Unsupported column type for TTL in column tables" }});
    }

    Y_UNIT_TEST(CreateColumnTableNegative_UnknownColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            Schema {
                Columns { Name: "key" Type: "Uint64" NotNull: true }
                Columns { Name: "modified_at" Type: "Timestamp" }
                KeyColumnNames: ["key"]
            }
            TtlSettings {
              Enabled {
                ColumnName: "created_at"
              }
            }
        )", {{NKikimrScheme::StatusSchemeError, "Incorrect ttl column - not found in scheme"}});
    }

    Y_UNIT_TEST(AlterColumnTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            Schema {
                Columns { Name: "key" Type: "Uint64" NotNull: true }
                Columns { Name: "modified_at" Type: "Timestamp" NotNull: true }
                Columns { Name: "saved_at" Type: "Datetime" }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: ["modified_at"]
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(
            DescribePath(runtime, "/MyRoot/TTLEnabledTable"), {
                NLs::PathExist,
                NLs::Finished, [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    const auto& table = record.GetPathDescription().GetColumnTableDescription();
                    UNIT_ASSERT(!table.HasTtlSettings());
                }
            }
        );

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            AlterTtlSettings {
              Enabled {
                ColumnName: "modified_at"
                ExpireAfterSeconds: 3600
                Tiers: {
                  ApplyAfterSeconds: 3600
                  Delete: {}
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        CheckTtlSettings(runtime, OlapTtlChecker());

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            AlterTtlSettings {
              Disabled {
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(
            DescribePath(runtime, "/MyRoot/TTLEnabledTable"), {
                NLs::PathExist,
                NLs::Finished, [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    const auto& table = record.GetPathDescription().GetColumnTableDescription();
                    UNIT_ASSERT(table.HasTtlSettings());
                    UNIT_ASSERT(table.GetTtlSettings().HasDisabled());
                }
            }
        );
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            AlterSchema {
                AlterColumns {Name: "data" DefaultValue: "10"}
            }
        )", {{NKikimrScheme::StatusSchemeError, "sparsed columns are disabled"}});
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(AlterColumnTable_Negative) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            Schema {
                Columns { Name: "key" Type: "Uint64" NotNull: true }
                Columns { Name: "modified_at" Type: "Timestamp" }
                Columns { Name: "str" Type: "String" }
                KeyColumnNames: ["key"]
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(
            DescribePath(runtime, "/MyRoot/TTLEnabledTable"), {
                NLs::PathExist,
                NLs::Finished, [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    const auto& table = record.GetPathDescription().GetColumnTableDescription();
                    UNIT_ASSERT(!table.HasTtlSettings());
                }
            }
        );

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TTLEnabledTable"
            AlterTtlSettings {
              Enabled {
                ColumnName: "str"
                ExpireAfterSeconds: 3600
                Tiers: {
                  ApplyAfterSeconds: 3600
                  Delete: {}
                }
              }
            }
        )", {{NKikimrScheme::StatusSchemeError, "Unsupported column type"}});
    }
}

Y_UNIT_TEST_SUITE(TSchemeShardTTLTestsWithReboots) {
    Y_UNIT_TEST(CreateTable) {
        TTestWithReboots t;
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                Name: "TTLEnabledTable"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "modified_at" Type: "Timestamp" }
                KeyColumnNames: ["key"]
                TTLSettings {
                  Enabled {
                    ColumnName: "modified_at"
                    ExpireAfterSeconds: 3600
                    Tiers: {
                      ApplyAfterSeconds: 3600
                      Delete: {}
                    }
                  }
                }
            )");
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            {
                TInactiveZone inactive(activeZone);
                CheckTtlSettings(runtime, OltpTtlChecker);
            }
        });
    }

    Y_UNIT_TEST(AlterTable) {
        TTestWithReboots t;
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);
                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "TTLEnabledTable"
                    Columns { Name: "key" Type: "Uint64" }
                    Columns { Name: "modified_at" Type: "Timestamp" }
                    KeyColumnNames: ["key"]
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
            }

            TestAlterTable(runtime, ++t.TxId, "/MyRoot", R"(
                Name: "TTLEnabledTable"
                TTLSettings {
                  Enabled {
                    ColumnName: "modified_at"
                    ExpireAfterSeconds: 3600
                    Tiers: {
                      ApplyAfterSeconds: 3600
                      Delete: {}
                    }
                  }
                }
            )");
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            {
                TInactiveZone inactive(activeZone);
                CheckTtlSettings(runtime, OltpTtlChecker);
            }
        });
    }

    Y_UNIT_TEST(CopyTable) {
        TTestWithReboots t;
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);
                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "TTLEnabledTable"
                    Columns { Name: "key" Type: "Uint64" }
                    Columns { Name: "modified_at" Type: "Timestamp" }
                    KeyColumnNames: ["key"]
                    TTLSettings {
                      Enabled {
                        ColumnName: "modified_at"
                        ExpireAfterSeconds: 3600
                        Tiers: {
                          ApplyAfterSeconds: 3600
                          Delete: {}
                        }
                      }
                    }
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
            }

            TestCopyTable(runtime, ++t.TxId, "/MyRoot", "TTLEnabledTableCopy", "/MyRoot/TTLEnabledTable");
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            {
                TInactiveZone inactive(activeZone);
                CheckTtlSettings(runtime, OltpTtlChecker, "TTLEnabledTableCopy");
            }
        });
    }

    Y_UNIT_TEST(MoveTable) {
        TTestWithReboots t;
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);
                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "TTLEnabledTable"
                    Columns { Name: "key" Type: "Uint64" }
                    Columns { Name: "modified_at" Type: "Timestamp" }
                    KeyColumnNames: ["key"]
                    TTLSettings {
                      Enabled {
                        ColumnName: "modified_at"
                        ExpireAfterSeconds: 3600
                        Tiers: {
                          ApplyAfterSeconds: 3600
                          Delete: {}
                        }
                      }
                    }
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
            }

            TestMoveTable(runtime, ++t.TxId, "/MyRoot/TTLEnabledTable", "/MyRoot/TTLEnabledTableMoved");
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            {
                TInactiveZone inactive(activeZone);
                CheckTtlSettings(runtime, OltpTtlChecker, "TTLEnabledTableMoved");
            }
        });
    }
}
