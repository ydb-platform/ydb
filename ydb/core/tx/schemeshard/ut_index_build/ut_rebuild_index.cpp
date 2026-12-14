#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/counters_schemeshard.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/schemeshard_counters.h>
#include <ydb/core/tx/sequenceshard/public/events.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/public/lib/deprecated/kicli/kicli.h>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

enum class EKind {
    Sync,
    Unique,
    UniqueOffline,
    FulltextPlain,
    FulltextRelevance,
    FulltextCompact,
    FulltextCompactRelevance,
    Json,
    JsonCompact,
};

bool IsCompact(EKind kind) {
    return kind == EKind::FulltextCompact || kind == EKind::FulltextCompactRelevance || kind == EKind::JsonCompact;
}

Ydb::Table::TableIndex MakeIndex(EKind kind, bool rebuild) {
    Ydb::Table::TableIndex index;
    index.set_name("idx");
    switch (kind) {
    case EKind::Sync:
        index.mutable_global_index();
        index.add_index_columns("value");
        break;
    case EKind::Unique:
    case EKind::UniqueOffline:
        index.mutable_global_unique_index();
        index.add_index_columns("value");
        break;
    case EKind::FulltextPlain:
    case EKind::FulltextRelevance:
    case EKind::FulltextCompact:
    case EKind::FulltextCompactRelevance: {
        index.add_index_columns("text");
        const bool relevance = kind == EKind::FulltextRelevance || kind == EKind::FulltextCompactRelevance;
        auto* settings = relevance
            ? index.mutable_global_fulltext_relevance_index()->mutable_fulltext_settings()
            : index.mutable_global_fulltext_plain_index()->mutable_fulltext_settings();
        if (!rebuild) {
            auto* column = settings->add_columns();
            column->set_column("text");
            column->mutable_analyzers()->set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
        }
        break;
    }
    case EKind::Json:
    case EKind::JsonCompact:
        index.mutable_global_json_index();
        index.add_index_columns("json");
        break;
    }
    if (!rebuild && kind != EKind::Json && kind != EKind::JsonCompact) {
        index.add_data_columns("payload");
    }
    // Exercise independent inheritance of keys, covered columns and specialized settings.
    if (rebuild) {
        index.clear_index_columns();
    }
    return index;
}

using TSchemeBlocker = TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction>;

auto IsOperation(NKikimrSchemeOp::EOperationType type) {
    return [type](const TEvSchemeShard::TEvModifySchemeTransaction::TPtr& ev) {
        return ev->Get()->Record.TransactionSize() && ev->Get()->Record.GetTransaction(0).GetOperationType() == type;
    };
}

// Every implementation reaches one of these scan requests in Filling. Blocking requests rather
// than elapsed time also works for small tables, empty event queues and SchemeShard restarts.
struct TFillingBlocker {
    TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> Secondary;
    TBlockEvents<TEvDataShard::TEvBuildFulltextIndexRequest> Fulltext;

    explicit TFillingBlocker(TTestActorRuntime& runtime)
        : Secondary(runtime)
        , Fulltext(runtime)
    {}

    bool Empty() const {
        return Secondary.empty() && Fulltext.empty();
    }

    void Release() {
        Secondary.Stop().Unblock();
        Fulltext.Stop().Unblock();
    }
};

struct TRebuildTest {
    static constexpr ui64 SchemeShard = TTestTxConfig::SchemeShard;
    const ui64 RowCount;
    const TString Database;
    const TString Table = Database + "/Table";
    const TString IndexPath = Table + "/idx";
    const EKind Kind;
    TTestBasicRuntime Runtime;
    TTestEnv Env;
    ui64 TxId = 100;
    ui64 LivePathId = 0;
    NKikimrSchemeOp::TIndexDescription LiveDescription;
    TMap<TString, ui64> LiveChildren;
    TMap<TString, ui32> LiveRows;
    TVector<TString> SecondaryRows;

    explicit TRebuildTest(EKind kind, Ydb::Table::TableIndex initialIndex = {}, bool storageConfig = false, bool inTenant = false)
        : RowCount(inTenant ? 0 : 32)
        , Database(inTenant ? "/MyRoot/Tenant" : "/MyRoot")
        , Kind(kind)
        , Env(Runtime, TTestEnvOptions().EnableRebuildGlobalSyncIndexes(true).EnableCompactFulltextIndex(IsCompact(kind)))
    {
        if (kind == EKind::UniqueOffline) {
            Runtime.GetAppData().FeatureFlags.SetEnableOnlineAddUniqueIndex(false);
            Reboot(); // This feature flag is cached by SchemeShard at activation.
        }
        if (inTenant) {
            TestCreateSubDomain(Runtime, ++TxId, "/MyRoot", R"(Name: "Tenant")");
            Env.TestWaitNotification(Runtime, TxId);
            TestAlterSubDomain(Runtime, ++TxId, "/MyRoot", R"(
                Name: "Tenant"
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
            )");
            Env.TestWaitNotification(Runtime, TxId);
        }
        TestCreateTable(Runtime, ++TxId, Database, TStringBuilder() << R"(
            Name: "Table"
            Columns { Name: "id" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            Columns { Name: "text" Type: "String" }
            Columns { Name: "json" Type: "Json" }
            Columns { Name: "payload" Type: "String" }
            KeyColumnNames: ["id"]
        )" << (storageConfig ? R"(
            PartitionConfig {
                ColumnFamilies {
                    Id: 0
                    ColumnCodec: ColumnCodecPlain
                    StorageConfig {
                        SysLog { PreferredPoolKind: "pool-kind-1" }
                        Log { PreferredPoolKind: "pool-kind-1" }
                        Data { PreferredPoolKind: "pool-kind-1" }
                    }
                }
            }
        )" : ""));
        Env.TestWaitNotification(Runtime, TxId);
        for (ui64 id = 1; id <= RowCount; ++id) {
            const ui64 value = id * 10;
            const TString text = id % 2 ? "green apple" : "red apple";
            const TString json = id % 2 ? R"({"color":"green","n":1})" : R"({"color":"red","n":2})";
            const TString payload = TStringBuilder() << "payload-" << id;
            UploadRow(Runtime, Table, 0, {1}, {2, 3, 4, 5},
                {TCell::Make(id)},
                {TCell::Make(value), TCell(text.data(), text.size()), TCell(json.data(), json.size()),
                    TCell(payload.data(), payload.size())});
        }
        if (initialIndex.type_case() == Ydb::Table::TableIndex::TYPE_NOT_SET) {
            initialIndex = MakeIndex(kind, false);
        }
        const ui64 buildId = Start(initialIndex, false);
        Wait(buildId, Ydb::Table::IndexBuildState::STATE_DONE);
        auto description = DescribePrivatePath(Runtime, IndexPath);
        TestDescribeResult(description, {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
            NLs::IndexType(NTableIndex::ConvertIndexType(initialIndex.type_case(), IsCompact(kind)))});
        RememberLivePaths(description.GetPathDescription());
        LiveDescription = description.GetPathDescription().GetTableIndex();
        for (const auto& child : description.GetPathDescription().GetChildren()) {
            if (child.GetPathType() == NKikimrSchemeOp::EPathTypeTable) {
                LiveRows.emplace(child.GetName(), CountRows(Runtime, SchemeShard, IndexPath + "/" + child.GetName()));
            }
        }
        UNIT_ASSERT(!LiveRows.empty());
        for (const auto& [name, rows] : LiveRows) {
            UNIT_ASSERT_VALUES_EQUAL_C(rows > 0, RowCount > 0, name);
        }
        if (IsSecondary()) {
            SecondaryRows = ReadShards(Runtime, SchemeShard, IndexPath + "/indexImplTable");
            UNIT_ASSERT_VALUES_EQUAL(LiveRows.at("indexImplTable"), RowCount);
        }
        TestForgetBuildIndex(Runtime, ++TxId, SchemeShard, Database, buildId);
    }

    void RememberLivePaths(const NKikimrSchemeOp::TPathDescription& path) {
        LivePathId = path.GetSelf().GetPathId();
        LiveChildren.clear();
        for (const auto& child : path.GetChildren()) {
            LiveChildren.emplace(child.GetName(), child.GetPathId());
        }
    }

    bool IsSecondary() const {
        return Kind == EKind::Sync || Kind == EKind::Unique || Kind == EKind::UniqueOffline;
    }

    ui64 Start(const Ydb::Table::TableIndex& index, bool rebuild = true,
        Ydb::StatusIds::StatusCode expected = Ydb::StatusIds::SUCCESS)
    {
        if (rebuild && expected == Ydb::StatusIds::SUCCESS) {
            RememberLivePaths(DescribePrivatePath(Runtime, IndexPath).GetPathDescription());
        }
        const ui64 id = ++TxId;
        auto* request = CreateBuildIndexRequest(id, Database, Table, index);
        request->Record.MutableSettings()->set_is_rebuild(rebuild);
        const auto sender = Runtime.AllocateEdgeActor();
        Runtime.SendToPipe(SchemeShard, sender, request);
        const auto response = Runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), expected, response->Get()->Record.DebugString());
        return id;
    }

    ui64 Start() {
        return Start(MakeIndex(Kind, true));
    }

    TString TemporaryPath(ui64 id) const {
        return TStringBuilder() << Table << "/__ydb_rebuild_" << id;
    }

    void State(ui64 id, Ydb::Table::IndexBuildState::State expected) {
        const auto result = TestGetBuildIndex(Runtime, SchemeShard, Database, id);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetIndexBuild().GetState(), expected, result.DebugString());
    }

    void Wait(ui64 id, Ydb::Table::IndexBuildState::State expected) {
        Env.TestWaitNotification(Runtime, id);
        State(id, expected);
    }

    void Reboot() {
        RebootTablet(Runtime, SchemeShard, Runtime.AllocateEdgeActor());
    }

    void CheckMetadata(const NKikimrSchemeOp::TIndexDescription& index) {
        UNIT_ASSERT_VALUES_EQUAL(index.GetType(), LiveDescription.GetType());
        UNIT_ASSERT_VALUES_EQUAL(index.KeyColumnNamesSize(), LiveDescription.KeyColumnNamesSize());
        for (size_t i = 0; i < index.KeyColumnNamesSize(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(index.GetKeyColumnNames(i), LiveDescription.GetKeyColumnNames(i));
        }
        UNIT_ASSERT_VALUES_EQUAL(index.DataColumnNamesSize(), LiveDescription.DataColumnNamesSize());
        for (size_t i = 0; i < index.DataColumnNamesSize(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(index.GetDataColumnNames(i), LiveDescription.GetDataColumnNames(i));
        }
        UNIT_ASSERT_VALUES_EQUAL(index.GetFulltextIndexDescription().SerializeAsString(),
            LiveDescription.GetFulltextIndexDescription().SerializeAsString());
    }

    void CheckLive() {
        const auto description = DescribePrivatePath(Runtime, IndexPath);
        TestDescribeResult(description, {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexStateReady)});
        UNIT_ASSERT_VALUES_EQUAL(description.GetPathDescription().GetSelf().GetPathId(), LivePathId);
        CheckMetadata(description.GetPathDescription().GetTableIndex());
        UNIT_ASSERT_VALUES_EQUAL(description.GetPathDescription().ChildrenSize(), LiveChildren.size());
        for (const auto& child : description.GetPathDescription().GetChildren()) {
            UNIT_ASSERT_VALUES_EQUAL_C(child.GetPathId(), LiveChildren.at(child.GetName()), child.GetName());
        }
    }

    void CheckFinished(ui64 id, bool replaced) {
        TestDescribeResult(DescribePrivatePath(Runtime, TemporaryPath(id)), {NLs::PathNotExist});
        TestDescribeResult(DescribePath(Runtime, Table), {NLs::IndexesCount(1)});
        const auto description = DescribePrivatePath(Runtime, IndexPath);
        TestDescribeResult(description, {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexStateReady)});
        CheckMetadata(description.GetPathDescription().GetTableIndex());
        if (replaced) {
            UNIT_ASSERT(description.GetPathDescription().GetSelf().GetPathId() != LivePathId);
            UNIT_ASSERT_VALUES_EQUAL(description.GetPathDescription().ChildrenSize(), LiveChildren.size());
            for (const auto& child : description.GetPathDescription().GetChildren()) {
                UNIT_ASSERT_C(child.GetPathId() != LiveChildren.at(child.GetName()), child.GetName());
            }
        } else {
            CheckLive();
        }
        for (const auto& [name, rows] : LiveRows) {
            const auto actual = CountRows(Runtime, SchemeShard, IndexPath + "/" + name);
            UNIT_ASSERT_VALUES_EQUAL_C(actual, rows, name);
        }
        if (IsSecondary()) {
            UNIT_ASSERT_VALUES_EQUAL(ReadShards(Runtime, SchemeShard, IndexPath + "/indexImplTable"), SecondaryRows);
        }
        const auto snapshotResult = ReadSystemTable(Runtime, SchemeShard,
            "SnapshotTables", {"Id", "TableOwnerId", "TableLocalId"}, {"Id"});
        const auto snapshots = NClient::TValue::Create(snapshotResult);
        UNIT_ASSERT_VALUES_EQUAL_C(snapshots["Result"]["List"].Size(), 0, "Rebuild leaked a snapshot");
    }

    void Cancel(ui64 id, Ydb::StatusIds::StatusCode expected = Ydb::StatusIds::SUCCESS) {
        TestCancelBuildIndex(Runtime, ++TxId, SchemeShard, Database, id, {expected});
    }
};

void CheckRejectedCounterRebuild(TRebuildTest& test, ui64 build, TStringBuf issue) {
    const auto response = TestGetBuildIndex(test.Runtime, test.SchemeShard, test.Database, build);
    UNIT_ASSERT_STRING_CONTAINS(response.GetIndexBuild().DebugString(), issue);
    test.CheckFinished(build, false);
    const auto retry = test.Start();
    test.Wait(retry, Ydb::Table::IndexBuildState::STATE_DONE);
    test.CheckFinished(retry, true);
}

void CheckPartitioning(TRebuildTest& test, const TString& name, ui32 partitions, ui32 maxPartitions,
    ui32 sizeMb, ui32 replicas)
{
    const auto description = DescribePrivatePath(test.Runtime, test.IndexPath + "/" + name, true, true);
    TestDescribeResult(description, {NLs::IsTable, NLs::PartitionCount(partitions),
        NLs::MinPartitionsCountEqual(partitions), NLs::MaxPartitionsCountEqual(maxPartitions)});
    const auto& config = description.GetPathDescription().GetTable().GetPartitionConfig();
    UNIT_ASSERT_VALUES_EQUAL(config.GetPartitioningPolicy().GetSizeToSplit(), ui64(sizeMb) << 20);
    ui32 followers = 0;
    for (const auto& group : config.GetFollowerGroups()) {
        followers += group.GetFollowerCount();
        UNIT_ASSERT(!group.GetRequireAllDataCenters());
    }
    UNIT_ASSERT_VALUES_EQUAL(followers, replicas);
}

void PreservesPartitioning(EKind kind) {
    auto index = MakeIndex(kind, false);
    auto* settings = kind == EKind::Sync ? index.mutable_global_index()->mutable_settings()
        : index.mutable_global_unique_index()->mutable_settings();
    settings->mutable_partitioning_settings()->set_min_partitions_count(3);
    settings->mutable_partitioning_settings()->set_max_partitions_count(3);
    settings->mutable_partitioning_settings()->set_partition_size_mb(64);
    settings->mutable_read_replicas_settings()->set_any_az_read_replicas_count(1);
    for (ui64 boundary : {160u, 250u}) {
        auto* point = settings->mutable_partition_at_keys()->add_split_points();
        point->mutable_type()->mutable_tuple_type()->add_elements()->mutable_optional_type()
            ->mutable_item()->set_type_id(Ydb::Type::UINT64);
        point->mutable_value()->add_items()->set_uint64_value(boundary);
    }
    TRebuildTest test(kind, index);
    CheckPartitioning(test, "indexImplTable", 3, 3, 64, 1);
    const auto before = DescribePrivatePath(test.Runtime, test.IndexPath + "/indexImplTable", true, true);
    const ui64 id = test.Start(); // Omit all implementation settings in the rebuild request.
    test.Wait(id, Ydb::Table::IndexBuildState::STATE_DONE);
    test.CheckFinished(id, true);
    test.Reboot();
    CheckPartitioning(test, "indexImplTable", 3, 3, 64, 1);
    const auto after = DescribePrivatePath(test.Runtime, test.IndexPath + "/indexImplTable", true, true);
    const auto& oldPartitions = before.GetPathDescription().GetTablePartitions();
    const auto& newPartitions = after.GetPathDescription().GetTablePartitions();
    UNIT_ASSERT_VALUES_EQUAL(oldPartitions.size(), newPartitions.size());
    for (int i = 0; i < oldPartitions.size(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL(oldPartitions.Get(i).GetEndOfRangeKeyPrefix(),
            newPartitions.Get(i).GetEndOfRangeKeyPrefix());
    }

    // Partial policy overrides must not replace the inherited minimum with a creation default.
    for (bool byLoad : {false, true}) {
        auto partial = MakeIndex(kind, true);
        settings = kind == EKind::Sync ? partial.mutable_global_index()->mutable_settings()
            : partial.mutable_global_unique_index()->mutable_settings();
        if (byLoad) {
            settings->mutable_partitioning_settings()->set_partitioning_by_load(Ydb::FeatureFlag::ENABLED);
        } else {
            settings->mutable_partitioning_settings()->set_partition_size_mb(32);
        }
        const ui64 partialId = test.Start(partial);
        test.Wait(partialId, Ydb::Table::IndexBuildState::STATE_DONE);
        test.Reboot();
        CheckPartitioning(test, "indexImplTable", 3, 3, 32, 1);
        const auto description = DescribePrivatePath(test.Runtime, test.IndexPath + "/indexImplTable", true, true);
        const auto& partitions = description.GetPathDescription().GetTablePartitions();
        UNIT_ASSERT_VALUES_EQUAL(partitions.size(), oldPartitions.size());
        for (int i = 0; i < partitions.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(partitions.Get(i).GetEndOfRangeKeyPrefix(),
                oldPartitions.Get(i).GetEndOfRangeKeyPrefix());
        }
        if (byLoad) {
            UNIT_ASSERT(description.GetPathDescription().GetTable().GetPartitionConfig()
                .GetPartitioningPolicy().GetSplitByLoadSettings().GetEnabled());
        }
        UNIT_ASSERT_VALUES_EQUAL(CountRows(test.Runtime, test.SchemeShard, test.IndexPath + "/indexImplTable"), test.RowCount);
        TestDescribeResult(DescribePrivatePath(test.Runtime, test.TemporaryPath(partialId)), {NLs::PathNotExist});
    }

    // Explicit settings must replace inherited boundaries and may remove read replicas.
    auto override = MakeIndex(kind, true);
    settings = kind == EKind::Sync ? override.mutable_global_index()->mutable_settings()
        : override.mutable_global_unique_index()->mutable_settings();
    settings->set_uniform_partitions(2);
    settings->mutable_partitioning_settings()->set_min_partitions_count(2);
    settings->mutable_partitioning_settings()->set_max_partitions_count(4);
    settings->mutable_partitioning_settings()->set_partition_size_mb(32);
    settings->mutable_read_replicas_settings()->set_any_az_read_replicas_count(0);
    const ui64 next = test.Start(override);
    test.Wait(next, Ydb::Table::IndexBuildState::STATE_DONE);
    test.Reboot();
    CheckPartitioning(test, "indexImplTable", 2, 4, 32, 0);
    test.CheckMetadata(DescribePrivatePath(test.Runtime, test.IndexPath).GetPathDescription().GetTableIndex());
    UNIT_ASSERT_VALUES_EQUAL(CountRows(test.Runtime, test.SchemeShard, test.IndexPath + "/indexImplTable"), test.RowCount);
    TestDescribeResult(DescribePrivatePath(test.Runtime, test.TemporaryPath(next)), {NLs::PathNotExist});

    // An explicitly empty split list requests one partition; it is not an omitted list.
    settings->mutable_partition_at_keys();
    settings->mutable_partitioning_settings()->set_partitioning_by_size(Ydb::FeatureFlag::DISABLED);
    settings->mutable_partitioning_settings()->clear_partition_size_mb();
    settings->mutable_partitioning_settings()->set_min_partitions_count(1);
    settings->mutable_partitioning_settings()->set_max_partitions_count(1);
    const ui64 single = test.Start(override);
    test.Wait(single, Ydb::Table::IndexBuildState::STATE_DONE);
    test.Reboot();
    CheckPartitioning(test, "indexImplTable", 1, 1, 0, 0);
    UNIT_ASSERT_VALUES_EQUAL(CountRows(test.Runtime, test.SchemeShard, test.IndexPath + "/indexImplTable"), test.RowCount);
    TestDescribeResult(DescribePrivatePath(test.Runtime, test.TemporaryPath(single)), {NLs::PathNotExist});
}

void PreservesColumnFamilies(EKind kind) {
    TRebuildTest test(kind, {}, true);
    TMap<TString, NKikimrSchemeOp::TFamilyDescription> families;
    for (const auto& [name, rows] : test.LiveRows) {
        Y_UNUSED(rows);
        TestAlterTable(test.Runtime, ++test.TxId, test.IndexPath, TStringBuilder() << R"(
            Name: ")" << name << R"("
            PartitionConfig {
                ColumnFamilies {
                    Id: 0
                    ColumnCodec: ColumnCodecLZ4
                    StorageConfig { Data { PreferredPoolKind: "pool-kind-2" } }
                }
            }
        )");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        const auto description = DescribePrivatePath(test.Runtime, test.IndexPath + "/" + name, true);
        const auto& family = description.GetPathDescription().GetTable().GetPartitionConfig().GetColumnFamilies(0);
        UNIT_ASSERT_C(family.GetColumnCodec() == NKikimrSchemeOp::ColumnCodecLZ4, family.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(family.GetStorageConfig().GetData().GetPreferredPoolKind(), "pool-kind-2");
        families.emplace(name, family);
    }
    for (ui32 round = 0; round != 2; ++round) {
        const ui64 id = test.Start();
        test.Wait(id, Ydb::Table::IndexBuildState::STATE_DONE);
        test.Reboot();
        test.CheckFinished(id, true);
        for (const auto& [name, expected] : families) {
            const auto description = DescribePrivatePath(test.Runtime, test.IndexPath + "/" + name, true);
            const auto& config = description.GetPathDescription().GetTable().GetPartitionConfig();
            UNIT_ASSERT_VALUES_EQUAL(config.ColumnFamiliesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL_C(config.GetColumnFamilies(0).SerializeAsString(), expected.SerializeAsString(),
                name << ": actual " << config.GetColumnFamilies(0).ShortDebugString()
                    << "; expected " << expected.ShortDebugString());
        }
    }
    const auto base = DescribePath(test.Runtime, test.Table, true);
    const auto& family = base.GetPathDescription().GetTable().GetPartitionConfig().GetColumnFamilies(0);
    UNIT_ASSERT_C(family.GetColumnCodec() == NKikimrSchemeOp::ColumnCodecPlain, family.ShortDebugString());
    UNIT_ASSERT_VALUES_EQUAL(family.GetStorageConfig().GetData().GetPreferredPoolKind(), "pool-kind-1");
}

void Lifecycle(EKind kind) {
    TRebuildTest test(kind);
    auto& runtime = test.Runtime;
    TSchemeBlocker initialization(runtime, IsOperation(NKikimrSchemeOp::ESchemeOpCreateIndexBuild));
    TFillingBlocker filling(runtime);
    TSchemeBlocker applying(runtime, IsOperation(NKikimrSchemeOp::ESchemeOpApplyIndexBuild));
    TSchemeBlocker replacement(runtime, IsOperation(NKikimrSchemeOp::ESchemeOpMoveIndex));
    const ui64 id = test.Start();

    runtime.WaitFor("rebuild initialization", [&] { return !initialization.empty(); });
    test.State(id, Ydb::Table::IndexBuildState::STATE_PREPARING);
    test.CheckLive();
    TestDescribeResult(DescribePrivatePath(runtime, test.TemporaryPath(id)), {NLs::PathNotExist});
    test.Reboot();
    test.State(id, Ydb::Table::IndexBuildState::STATE_PREPARING);
    test.CheckLive();
    initialization.Stop().Unblock();

    runtime.WaitFor("rebuild filling", [&] { return !filling.Empty(); });
    test.State(id, Ydb::Table::IndexBuildState::STATE_TRANSFERING_DATA);
    test.CheckLive();
    const auto temporary = DescribePrivatePath(runtime, test.TemporaryPath(id));
    TestDescribeResult(temporary,
        {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexStateWriteOnly)});
    UNIT_ASSERT(temporary.GetPathDescription().GetSelf().GetPathId() != test.LivePathId);
    test.CheckMetadata(temporary.GetPathDescription().GetTableIndex());
    // The source table lock must protect both the public index and another rebuild.
    const ui64 competing = test.Start(MakeIndex(kind, true), true, Ydb::StatusIds::OVERLOADED);
    TestDescribeResult(DescribePrivatePath(runtime, test.TemporaryPath(competing)), {NLs::PathNotExist});
    TestDropTableIndex(runtime, ++test.TxId, "/MyRoot", R"(TableName: "Table" IndexName: "idx")",
        {NKikimrScheme::StatusMultipleModifications});
    test.Reboot();
    test.State(id, Ydb::Table::IndexBuildState::STATE_TRANSFERING_DATA);
    test.CheckLive();
    filling.Release();

    runtime.WaitFor("rebuild applying", [&] { return !applying.empty(); });
    test.State(id, Ydb::Table::IndexBuildState::STATE_APPLYING);
    test.CheckLive();
    test.Cancel(id, Ydb::StatusIds::PRECONDITION_FAILED);
    test.Reboot();
    test.State(id, Ydb::Table::IndexBuildState::STATE_APPLYING);
    test.CheckLive();
    applying.Stop().Unblock();

    runtime.WaitFor("rebuild replacement", [&] { return !replacement.empty(); });
    test.State(id, Ydb::Table::IndexBuildState::STATE_APPLYING);
    test.CheckLive();
    const auto readyTemporary = DescribePrivatePath(runtime, test.TemporaryPath(id));
    TestDescribeResult(readyTemporary, {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexStateReady)});
    test.CheckMetadata(readyTemporary.GetPathDescription().GetTableIndex());
    test.Cancel(id, Ydb::StatusIds::PRECONDITION_FAILED);
    test.Reboot();
    test.State(id, Ydb::Table::IndexBuildState::STATE_APPLYING);
    test.CheckLive();
    replacement.Stop().Unblock();

    test.Wait(id, Ydb::Table::IndexBuildState::STATE_DONE);
    test.CheckFinished(id, true);
    test.Cancel(id, Ydb::StatusIds::PRECONDITION_FAILED);
    test.Reboot();
    test.State(id, Ydb::Table::IndexBuildState::STATE_DONE);
    test.CheckFinished(id, true);
    TestForgetBuildIndex(runtime, ++test.TxId, test.SchemeShard, "/MyRoot", id);
    UNIT_ASSERT_VALUES_EQUAL(TestListBuildIndex(runtime, test.SchemeShard, "/MyRoot").EntriesSize(), 0);
}

void Cancellation(EKind kind, bool preparing = false) {
    TRebuildTest test(kind);
    auto& runtime = test.Runtime;
    TSchemeBlocker initialization(runtime, IsOperation(NKikimrSchemeOp::ESchemeOpCreateIndexBuild));
    TFillingBlocker filling(runtime);
    TSchemeBlocker cleanup(runtime, IsOperation(NKikimrSchemeOp::ESchemeOpCancelIndexBuild));
    const ui64 id = test.Start();
    runtime.WaitFor("rebuild initialization", [&] { return !initialization.empty(); });
    if (preparing) {
        test.State(id, Ydb::Table::IndexBuildState::STATE_PREPARING);
        test.Cancel(id);
        initialization.Stop().Unblock();
    } else {
        initialization.Stop().Unblock();
        runtime.WaitFor("rebuild filling", [&] { return !filling.Empty(); });
        test.State(id, Ydb::Table::IndexBuildState::STATE_TRANSFERING_DATA);
        test.CheckLive();
        test.Cancel(id);
    }
    filling.Release();
    runtime.WaitFor("rebuild cancellation cleanup", [&] { return !cleanup.empty(); });
    test.State(id, Ydb::Table::IndexBuildState::STATE_CANCELLATION);
    test.CheckLive();
    test.Cancel(id, Ydb::StatusIds::PRECONDITION_FAILED);
    test.Reboot();
    test.State(id, Ydb::Table::IndexBuildState::STATE_CANCELLATION);
    test.CheckLive();
    cleanup.Stop().Unblock();
    test.Wait(id, Ydb::Table::IndexBuildState::STATE_CANCELLED);
    test.CheckFinished(id, false);
    test.Reboot();
    test.State(id, Ydb::Table::IndexBuildState::STATE_CANCELLED);
    test.CheckFinished(id, false);
    // A fresh rebuild proves that cancellation released the source table lock.
    const ui64 retry = test.Start();
    test.Wait(retry, Ydb::Table::IndexBuildState::STATE_DONE);
    test.CheckFinished(retry, true);
}

void Rejection(EKind kind, bool finalized = true, bool rejectCleanup = false) {
    TRebuildTest test(kind, {}, /*storageConfig=*/false, /*inTenant=*/rejectCleanup);
    auto& runtime = test.Runtime;
    const auto operation = finalized ? NKikimrSchemeOp::ESchemeOpMoveIndex : NKikimrSchemeOp::ESchemeOpApplyIndexBuild;
    TSchemeBlocker application(runtime, IsOperation(operation));
    TSchemeBlocker cleanup(runtime, IsOperation(finalized
        ? NKikimrSchemeOp::ESchemeOpDropIndex : NKikimrSchemeOp::ESchemeOpCancelIndexBuild));
    const ui64 id = test.Start();
    runtime.WaitFor("rebuild application", [&] { return !application.empty(); }, TDuration::Seconds(60));
    test.CheckLive();
    test.State(id, Ydb::Table::IndexBuildState::STATE_APPLYING);
    TestDescribeResult(DescribePrivatePath(runtime, test.TemporaryPath(id)), {NLs::PathExist,
        NLs::IndexState(finalized ? NKikimrSchemeOp::EIndexStateReady : NKikimrSchemeOp::EIndexStateWriteOnly)});
    // Exercise real proposal validation on both sides of snapshot finalization. No injected
    // success/failure responses: the rejected operation must leave cleanup to the state machine.
    auto reject = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
        if (IsOperation(operation)(ev)) {
            auto* tx = ev->Get()->Record.MutableTransaction(0);
            if (finalized) {
                tx->MutableMoveIndex()->SetAllowOverwrite(false);
            } else {
                tx->MutableApplyIndexBuild()->SetForReplication(true);
            }
        }
    });
    application.Stop().Unblock();
    runtime.WaitFor("rejected rebuild cleanup", [&] { return !cleanup.empty(); });
    test.State(id, Ydb::Table::IndexBuildState::STATE_REJECTION);
    test.CheckLive();
    const auto rejected = TestGetBuildIndex(runtime, test.SchemeShard, test.Database, id);
    UNIT_ASSERT_STRING_CONTAINS(rejected.DebugString(), finalized
        ? "overwrite flag has not been set"
        : "Replication index finalization requires an internal operation on a replica");
    test.Reboot();
    test.State(id, Ydb::Table::IndexBuildState::STATE_REJECTION);
    test.CheckLive();
    if (rejectCleanup) {
        // Reject every delivery of the first cleanup transaction, including replays after reboot.
        const auto firstCleanup = cleanup.front()->Get()->Record.GetTxId();
        auto failFirst = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            if (ev->Get()->Record.GetTxId() == firstCleanup && IsOperation(NKikimrSchemeOp::ESchemeOpDropIndex)(ev)) {
                ev->Get()->Record.MutableTransaction(0)->MutableDropIndex()->SetIndexName("missing");
            }
        });
        TSchemeBlocker retry(runtime, [&](const auto& ev) {
            return ev->Get()->Record.GetTxId() != firstCleanup && IsOperation(NKikimrSchemeOp::ESchemeOpDropIndex)(ev);
        });
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletionResult> wakeup(runtime, [&](const auto& ev) {
            return ev->Get()->Record.GetTxId() == firstCleanup;
        });
        cleanup.Stop().Unblock();
        runtime.WaitFor("failed cleanup retry timer", [&] { return !wakeup.empty(); }, TDuration::Seconds(10));
        test.Reboot();
        wakeup.Stop().Unblock();
        runtime.WaitFor("another cleanup transaction", [&] { return !retry.empty(); }, TDuration::Seconds(10));
        test.State(id, Ydb::Table::IndexBuildState::STATE_REJECTION);
        TestForgetBuildIndex(runtime, ++test.TxId, test.SchemeShard, test.Database, id, Ydb::StatusIds::PRECONDITION_FAILED);
        test.Reboot();
        retry.Stop().Unblock();
    } else {
        cleanup.Stop().Unblock();
    }
    test.Wait(id, Ydb::Table::IndexBuildState::STATE_REJECTED);
    if (rejectCleanup) {
        TestForgetBuildIndex(runtime, ++test.TxId, test.SchemeShard, test.Database, id);
        test.Reboot();
        test.CheckFinished(id, false);

        TestUpgradeSubDomain(runtime, ++test.TxId, "/MyRoot", "Tenant");
        test.Env.TestWaitNotification(runtime, test.TxId);
        TestUpgradeSubDomainDecision(runtime, ++test.TxId, "/MyRoot", "Tenant", NKikimrSchemeOp::TUpgradeSubDomain::Commit);
        test.Env.TestWaitNotification(runtime, test.TxId);
        ui64 tenantSchemeShard = 0;
        TestDescribeResult(DescribePath(runtime, test.Database), {
            NLs::IsExternalSubDomain("Tenant"), NLs::ExtractTenantSchemeshard(&tenantSchemeShard)
        });
        RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());
        const auto migrated = DescribePrivatePath(runtime, tenantSchemeShard, test.TemporaryPath(id));
        TestDescribeResult(migrated, {NLs::PathNotExist});
        const auto migratedLive = DescribePrivatePath(runtime, tenantSchemeShard, test.IndexPath);
        TestDescribeResult(migratedLive, {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexStateReady)});
        UNIT_ASSERT(!migratedLive.GetPathDescription().GetTableIndex().GetIsRebuildShadow());
        return;
    }
    test.CheckFinished(id, false);
    test.Reboot();
    test.State(id, Ydb::Table::IndexBuildState::STATE_REJECTED);
    test.CheckFinished(id, false);
    reject.Remove();
    const ui64 retry = test.Start();
    test.Wait(retry, Ydb::Table::IndexBuildState::STATE_DONE);
    test.CheckFinished(retry, true);
    UNIT_ASSERT(!DescribePrivatePath(runtime, test.IndexPath).GetPathDescription().GetTableIndex().GetIsRebuildShadow());
}

} // namespace

Y_UNIT_TEST_SUITE(RebuildIndexLifecycle) {

// Each kind runs the same public invariants, with real scans and all its implementation tables.
// Each kind also retains implementation-table family settings over repeated rebuilds.
#define REBUILD_INDEX_TESTS(Name) \
    Y_UNIT_TEST(Name##StagesAndReboots) { Lifecycle(EKind::Name); } \
    Y_UNIT_TEST(Name##CancelFilling) { Cancellation(EKind::Name); } \
    Y_UNIT_TEST(Name##RejectReplacement) { Rejection(EKind::Name); } \
    Y_UNIT_TEST(Name##PreservesColumnFamilies) { PreservesColumnFamilies(EKind::Name); }

    REBUILD_INDEX_TESTS(Sync)
    REBUILD_INDEX_TESTS(Unique)
    REBUILD_INDEX_TESTS(UniqueOffline)
    REBUILD_INDEX_TESTS(FulltextPlain)
    REBUILD_INDEX_TESTS(FulltextRelevance)
    REBUILD_INDEX_TESTS(FulltextCompact)
    REBUILD_INDEX_TESTS(FulltextCompactRelevance)
    REBUILD_INDEX_TESTS(Json)
    REBUILD_INDEX_TESTS(JsonCompact)

#undef REBUILD_INDEX_TESTS

    Y_UNIT_TEST_FLAG(RelevanceCounterProtocolRejectsOldShard, DictionaryScan) {
        TRebuildTest test(EKind::FulltextRelevance);
        bool stripped = false;
        // An older recipient ignores its unknown protocol field and sees only the legacy fields.
        auto upload = test.Runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            if (!DictionaryScan && record.HasIndexBuildCounterTableId()) {
                UNIT_ASSERT(!record.HasTableId());
                record.ClearIndexBuildCounterTableId();
                stripped = true;
            }
        });
        auto dictionary = test.Runtime.AddObserver<TEvDataShard::TEvBuildFulltextDictRequest>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            if (DictionaryScan && record.HasCounterSeedIndexType()) {
                UNIT_ASSERT(!record.HasIndexType());
                record.ClearCounterSeedIndexType();
                stripped = true;
            }
        });
        bool proposedMove = false;
        auto move = test.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            proposedMove |= IsOperation(NKikimrSchemeOp::ESchemeOpMoveIndex)(ev);
        });
        const auto build = test.Start();
        test.Wait(build, Ydb::Table::IndexBuildState::STATE_REJECTED);
        UNIT_ASSERT(stripped);
        UNIT_ASSERT(!proposedMove);
        upload.Remove();
        dictionary.Remove();
        move.Remove();
        CheckRejectedCounterRebuild(test, build, DictionaryScan ? "Unsupported index type" : "Unknown table id 0");
    }

    Y_UNIT_TEST(RejectIncompatibleFulltextAnalyzerOverrides) {
        TRebuildTest test(EKind::Sync);
        auto check = [&](const Ydb::Table::TableIndex& index, bool rebuild) {
            auto* request = CreateBuildIndexRequest(++test.TxId, test.Database, test.Table, index);
            auto& settings = *request->Record.MutableSettings();
            if (index.type_case() == Ydb::Table::TableIndex::TYPE_NOT_SET) {
                settings.clear_index();
                settings.mutable_column_build_operation();
            }
            settings.set_is_rebuild(rebuild);
            settings.mutable_fulltext_analyzer_overrides()->mutable_analyzers()->set_use_filter_lowercase(true);
            auto sender = test.Runtime.AllocateEdgeActor();
            test.Runtime.SendToPipe(test.SchemeShard, sender, request);
            const auto response = test.Runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
            const auto& result = response->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), Ydb::StatusIds::BAD_REQUEST, result.DebugString());
            UNIT_ASSERT_STRING_CONTAINS(result.DebugString(), "Analyzer overrides require a fulltext index to rebuild");
        };
        for (auto kind : {EKind::Sync, EKind::Unique, EKind::Json}) {
            check(MakeIndex(kind, true), true);
        }
        auto vector = MakeIndex(EKind::Sync, true);
        vector.mutable_global_vector_kmeans_tree_index();
        check(vector, true);
        vector.mutable_global_hnsw_index();
        check(vector, true);
        check(MakeIndex(EKind::FulltextPlain, false), false);
        check({}, false);
    }

    Y_UNIT_TEST(RejectedUniqueCleanupRetriesBeforeForget) {
        Rejection(EKind::Unique, true, true);
    }

    Y_UNIT_TEST_FLAG(RejectedUniqueRebuildWaitsForReplayedCleanup, AfterPlan) {
        TRebuildTest test(EKind::Unique);
        auto& runtime = test.Runtime;
        auto rejectMove = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            if (IsOperation(NKikimrSchemeOp::ESchemeOpMoveIndex)(ev)) {
                ev->Get()->Record.MutableTransaction(0)->MutableMoveIndex()->SetAllowOverwrite(false);
            }
        });
        TSchemeBlocker cleanup(runtime, IsOperation(NKikimrSchemeOp::ESchemeOpDropIndex));
        const auto build = test.Start();
        runtime.WaitFor("cleanup proposal", [&] { return !cleanup.empty(); });
        auto& first = cleanup.front();
        auto replay = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>();
        replay->Record = first->Get()->Record;
        const auto txId = replay->Record.GetTxId();
        auto replayHandle = MakeHolder<IEventHandle>(first->Recipient, first->Sender, replay.Release(), 0, first->Cookie);
        first->Get()->Record.MutableTransaction(0)->MutableDropIndex()->SetIndexName("missing");
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletionResult> stale(runtime, [&](const auto& ev) {
            return ev->Get()->Record.GetTxId() == txId;
        });
        cleanup.Stop().Unblock();
        runtime.WaitFor("rejected cleanup completion", [&] { return !stale.empty(); });

        TBlockEvents<TEvDataShard::TEvProposeTransaction> dropping(runtime, [&](const auto& ev) {
            return !AfterPlan && ev->Get()->Record.GetTxId() == txId;
        });
        const auto impl = DescribePrivatePath(runtime, test.TemporaryPath(build) + "/indexImplTable", true);
        const auto implTablet = impl.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        TBlockEvents<TEvDataShard::TEvSchemaChanged> changed(runtime, [&](const auto& ev) {
            return AfterPlan && ev->Get()->Record.GetTxId() == txId && ev->Get()->Record.GetOrigin() == implTablet;
        });
        runtime.Send(replayHandle.Release());
        runtime.WaitFor("accepted cleanup reaches DataShard", [&] { return !dropping.empty() || !changed.empty(); });
        if (AfterPlan) {
            test.Env.SimulateSleep(runtime, TDuration::Seconds(2));
            TestDescribeResult(DescribePrivatePath(runtime, test.TemporaryPath(build)), {NLs::PathNotExist});
        }
        stale.Stop().Unblock();
        test.Env.SimulateSleep(runtime, TDuration::Seconds(2));
        test.State(build, Ydb::Table::IndexBuildState::STATE_REJECTION);
        TestForgetBuildIndex(runtime, ++test.TxId, test.SchemeShard, test.Database, build, Ydb::StatusIds::PRECONDITION_FAILED);
        dropping.Stop().Unblock();
        changed.Stop().Unblock();
        test.Wait(build, Ydb::Table::IndexBuildState::STATE_REJECTED);
        test.CheckFinished(build, false);
    }

    Y_UNIT_TEST(PreserveOwnerOfReplacedIndexPaths) {
        TRebuildTest test(EKind::JsonCompact);
        const auto posting = test.IndexPath + "/" + NTableIndex::ImplTable;
        const TVector<TString> paths = {test.IndexPath, posting, posting + "/" + NTableIndex::NFulltext::GenSequence};
        TestModifyACL(test.Runtime, ++test.TxId, "/MyRoot", "Table", {}, "owner@staff");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        auto checkOwners = [&](const TString& expected) {
            for (const auto& path : paths) {
                const auto description = DescribePrivatePath(test.Runtime, path);
                UNIT_ASSERT_VALUES_EQUAL_C(description.GetPathDescription().GetSelf().GetOwner(), expected, path);
            }
        };
        checkOwners("owner@staff");
        TBlockEvents<TEvDataShard::TEvProposeTransaction> move(test.Runtime, [](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
                return false;
            }
            NKikimrTxDataShard::TFlatSchemeTransaction tx;
            UNIT_ASSERT(tx.ParseFromString(record.GetTxBody()));
            return tx.HasMoveIndex();
        });
        const auto build = test.Start();
        test.Runtime.WaitFor("replacement paths allocated", [&] { return !move.empty(); }, TDuration::Seconds(60));
        TestModifyACL(test.Runtime, ++test.TxId, "/MyRoot", "Table", {}, "next@staff",
            NKikimrScheme::StatusMultipleModifications);
        move.Stop().Unblock();
        test.Wait(build, Ydb::Table::IndexBuildState::STATE_DONE);
        test.Reboot();
        checkOwners("owner@staff");
        TestModifyACL(test.Runtime, ++test.TxId, "/MyRoot", "Table", {}, "next@staff");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        checkOwners("next@staff");
    }

    Y_UNIT_TEST(RejectRebuildWithPendingImplTableAlter) {
        auto index = MakeIndex(EKind::Sync, false);
        index.mutable_global_index()->mutable_settings()->mutable_partitioning_settings()->set_partition_size_mb(64);
        TRebuildTest test(EKind::Sync, index);
        auto sizeToSplit = [&] {
            const auto description = DescribePrivatePath(test.Runtime, test.IndexPath + "/indexImplTable", true, true);
            return description.GetPathDescription().GetTable().GetPartitionConfig().GetPartitioningPolicy().GetSizeToSplit();
        };
        UNIT_ASSERT_VALUES_EQUAL(sizeToSplit(), 64ull << 20);
        TSchemeBlocker lock(test.Runtime, IsOperation(NKikimrSchemeOp::ESchemeOpCreateLock));
        const ui64 build = ++test.TxId;
        const auto sender = test.Runtime.AllocateEdgeActor();
        auto* create = CreateBuildIndexRequest(build, "/MyRoot", test.Table, MakeIndex(EKind::Sync, true));
        create->Record.MutableSettings()->set_is_rebuild(true);
        test.Runtime.SendToPipe(test.SchemeShard, sender, create);
        test.Runtime.WaitFor("rebuild requests base-table lock", [&] { return !lock.empty(); });

        const ui64 alter = ++test.TxId;
        TBlockEvents<TEvDataShard::TEvProposeTransaction> alterShard(test.Runtime, [&](const auto& ev) {
            return ev->Get()->Record.GetTxId() == alter;
        });
        auto* request = AlterTableRequest(alter, test.IndexPath, R"(
            Name: "indexImplTable"
            PartitionConfig { PartitioningPolicy { SizeToSplit: 33554432 } }
        )");
        AsyncSend(test.Runtime, test.SchemeShard, request);
        TestModificationResult(test.Runtime, alter, NKikimrScheme::StatusAccepted);
        test.Runtime.WaitFor("accepted ALTER reaches its shard", [&] { return !alterShard.empty(); });
        TSchemeBlocker initiation(test.Runtime, IsOperation(NKikimrSchemeOp::ESchemeOpCreateIndexBuild));
        TSchemeBlocker unlock(test.Runtime, IsOperation(NKikimrSchemeOp::ESchemeOpDropLock));
        lock.Stop().Unblock();
        const auto response = test.Runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        test.Runtime.WaitFor("rebuild checks the source under lock", [&] { return !initiation.empty() || !unlock.empty(); });
        UNIT_ASSERT_C(initiation.empty(), "Rebuild started creating a replacement during an impl-table ALTER");
        initiation.Stop().Unblock();
        unlock.Stop().Unblock();
        test.Wait(build, Ydb::Table::IndexBuildState::STATE_REJECTED);
        const auto rejected = TestGetBuildIndex(test.Runtime, test.SchemeShard, "/MyRoot", build);
        UNIT_ASSERT_STRING_CONTAINS(rejected.DebugString(), "the source index is being modified");

        alterShard.Stop().Unblock();
        test.Env.TestWaitNotification(test.Runtime, alter);
        test.CheckFinished(build, false);
        UNIT_ASSERT_VALUES_EQUAL(sizeToSplit(), 32ull << 20);
        const ui64 retry = test.Start();
        test.Wait(retry, Ydb::Table::IndexBuildState::STATE_DONE);
        test.CheckFinished(retry, true);
        UNIT_ASSERT_VALUES_EQUAL(sizeToSplit(), 32ull << 20);
    }

    Y_UNIT_TEST(ImplTablePartitionChangesDuringGlobalIndexRebuild) {
        auto index = MakeIndex(EKind::Sync, false);
        auto* policy = index.mutable_global_index()->mutable_settings()->mutable_partitioning_settings();
        policy->set_min_partitions_count(1);
        policy->set_partitioning_by_size(Ydb::FeatureFlag::DISABLED);
        TRebuildTest test(EKind::Sync, index);
        const TString impl = test.IndexPath + "/indexImplTable";
        auto describe = [&] { return DescribePrivatePath(test.Runtime, impl, true, true); };
        const auto initial = describe();
        const TString split = TStringBuilder() << "SourceTabletId: "
            << initial.GetPathDescription().GetTablePartitions(0).GetDatashardId() << R"(
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint64: 160 } } } }
        )";
        TBlockEvents<TEvDataShard::TEvInitSplitMergeDestination> destination(test.Runtime);
        const ui64 splitId = ++test.TxId;
        TestSplitTable(test.Runtime, splitId, impl, split);
        test.Runtime.WaitFor("accepted split reaches its destination", [&] { return !destination.empty(); });
        test.Start(MakeIndex(EKind::Sync, true), true, Ydb::StatusIds::PRECONDITION_FAILED);
        destination.Stop().Unblock();
        test.Env.TestWaitNotification(test.Runtime, splitId);
        const auto afterSplit = describe();
        const auto& partitions = afterSplit.GetPathDescription().GetTablePartitions();
        UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 2);
        const TString merge = TStringBuilder() << "SourceTabletId: " << partitions.Get(0).GetDatashardId()
            << " SourceTabletId: " << partitions.Get(1).GetDatashardId();

        TSchemeBlocker lock(test.Runtime, IsOperation(NKikimrSchemeOp::ESchemeOpCreateLock));
        const auto buildId = ++test.TxId;
        const auto sender = test.Runtime.AllocateEdgeActor();
        auto* create = CreateBuildIndexRequest(buildId, "/MyRoot", test.Table, MakeIndex(EKind::Sync, true));
        create->Record.MutableSettings()->set_is_rebuild(true);
        test.Runtime.SendToPipe(test.SchemeShard, sender, create);
        test.Runtime.WaitFor("rebuild requests base-table lock", [&] { return !lock.empty(); });
        TestSplitTable(test.Runtime, ++test.TxId, impl, merge, {NKikimrScheme::StatusMultipleModifications});
        TFillingBlocker filling(test.Runtime);
        lock.Stop().Unblock();
        const auto response = test.Runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        test.Runtime.WaitFor("build reaches filling", [&] { return !filling.Empty(); });
        test.Reboot();
        TestSplitTable(test.Runtime, ++test.TxId, impl, merge, {NKikimrScheme::StatusMultipleModifications});
        TSchemeBlocker move(test.Runtime, IsOperation(NKikimrSchemeOp::ESchemeOpMoveIndex));
        filling.Release();
        test.Runtime.WaitFor("replacement ready to move", [&] { return !move.empty(); });
        const TString shadow = test.TemporaryPath(buildId) + "/indexImplTable";
        const auto ready = DescribePrivatePath(test.Runtime, shadow, true, true);
        const auto& shadowParts = ready.GetPathDescription().GetTablePartitions();
        UNIT_ASSERT_VALUES_EQUAL(shadowParts.size(), 2);
        TestSplitTable(test.Runtime, ++test.TxId, shadow, TStringBuilder() << "SourceTabletId: "
            << shadowParts.Get(0).GetDatashardId() << " SourceTabletId: " << shadowParts.Get(1).GetDatashardId(),
            {NKikimrScheme::StatusMultipleModifications});
        move.Stop().Unblock();
        test.Wait(buildId, Ydb::Table::IndexBuildState::STATE_DONE);
        const auto replacement = describe();
        const auto& rebuilt = replacement.GetPathDescription().GetTablePartitions();
        UNIT_ASSERT_VALUES_EQUAL(rebuilt.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(rebuilt.Get(0).GetEndOfRangeKeyPrefix(), partitions.Get(0).GetEndOfRangeKeyPrefix());
        TestSplitTable(test.Runtime, ++test.TxId, impl, TStringBuilder() << "SourceTabletId: "
            << rebuilt.Get(0).GetDatashardId() << " SourceTabletId: " << rebuilt.Get(1).GetDatashardId());
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        TestDescribeResult(describe(), {NLs::PartitionCount(1)});
    }

    Y_UNIT_TEST(SchemaChangesDuringGlobalIndexRebuild) {
        TRebuildTest test(EKind::Sync);
        const auto source = DescribePrivatePath(test.Runtime, test.Table, true, true);
        const TString split = TStringBuilder() << "SourceTabletId: "
            << source.GetPathDescription().GetTablePartitions(0).GetDatashardId() << R"(
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint64: 2 } } } }
        )";
        const TString alter = R"(
            Name: "Table"
            PartitionConfig { PartitioningPolicy { SizeToSplit: 33554432 } }
        )";
        auto checkIndex = [&](const TString& table, ui32 indexCount = 1) {
            TestDescribeResult(DescribePath(test.Runtime, table), {NLs::IndexesCount(indexCount)});
            const auto description = DescribePrivatePath(test.Runtime, table + "/idx");
            TestDescribeResult(description, {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexStateReady)});
            test.CheckMetadata(description.GetPathDescription().GetTableIndex());
            UNIT_ASSERT_VALUES_EQUAL(ReadShards(test.Runtime, test.SchemeShard, table + "/idx/indexImplTable"),
                test.SecondaryRows);
        };

        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> filling(test.Runtime);
        Y_DEFER { filling.Stop().Unblock(); };
        const ui64 buildId = test.Start();
        test.Runtime.WaitFor("rebuild scan before schema changes", [&] { return !filling.empty(); });
        TestCopyTable(test.Runtime, ++test.TxId, "/MyRoot", "Copy", test.Table, NKikimrScheme::StatusMultipleModifications);
        TestMoveTable(test.Runtime, ++test.TxId, test.Table, "/MyRoot/Moved", {NKikimrScheme::StatusMultipleModifications});
        TestMoveIndex(test.Runtime, ++test.TxId, test.Table, "idx", "Renamed", false,
            {NKikimrScheme::StatusMultipleModifications});
        TestSplitTable(test.Runtime, ++test.TxId, test.Table, split, {NKikimrScheme::StatusMultipleModifications});
        TestAlterTable(test.Runtime, ++test.TxId, "/MyRoot", alter, {NKikimrScheme::StatusMultipleModifications});
        TestDescribeResult(DescribePath(test.Runtime, "/MyRoot/Copy"), {NLs::PathNotExist});
        TestDescribeResult(DescribePath(test.Runtime, "/MyRoot/Moved"), {NLs::PathNotExist});
        TestDescribeResult(DescribePrivatePath(test.Runtime, test.Table + "/Renamed"), {NLs::PathNotExist});
        TestDescribeResult(DescribePath(test.Runtime, test.Table, true), {NLs::PartitionCount(1)});
        test.CheckLive();
        UNIT_ASSERT_VALUES_EQUAL(DescribePrivatePath(test.Runtime, test.Table, true, true)
            .GetPathDescription().GetTable().GetPartitionConfig().GetPartitioningPolicy().GetSizeToSplit(),
            source.GetPathDescription().GetTable().GetPartitionConfig().GetPartitioningPolicy().GetSizeToSplit());
        checkIndex(test.Table, 2);

        filling.Stop().Unblock();
        test.Wait(buildId, Ydb::Table::IndexBuildState::STATE_DONE);
        test.CheckFinished(buildId, true);
        TestForgetBuildIndex(test.Runtime, ++test.TxId, test.SchemeShard, "/MyRoot", buildId);
        TestAlterTable(test.Runtime, ++test.TxId, "/MyRoot", alter);
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        UNIT_ASSERT_VALUES_EQUAL(DescribePrivatePath(test.Runtime, test.Table, true, true)
            .GetPathDescription().GetTable().GetPartitionConfig().GetPartitioningPolicy().GetSizeToSplit(), 33554432);
        TestSplitTable(test.Runtime, ++test.TxId, test.Table, split);
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        TestDescribeResult(DescribePath(test.Runtime, test.Table, true), {NLs::PartitionCount(2)});
        checkIndex(test.Table);

        // A second rebuild also works after changing the source shard layout.
        const ui64 secondBuildId = test.Start();
        test.Wait(secondBuildId, Ydb::Table::IndexBuildState::STATE_DONE);
        test.CheckFinished(secondBuildId, true);
        TestForgetBuildIndex(test.Runtime, ++test.TxId, test.SchemeShard, "/MyRoot", secondBuildId);
        TestCopyTable(test.Runtime, ++test.TxId, "/MyRoot", "Copy", test.Table);
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        checkIndex("/MyRoot/Copy");
        UNIT_ASSERT_VALUES_EQUAL(ReadShards(test.Runtime, test.SchemeShard, "/MyRoot/Copy"),
            ReadShards(test.Runtime, test.SchemeShard, test.Table));
        TestMoveTable(test.Runtime, ++test.TxId, "/MyRoot/Copy", "/MyRoot/Moved");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        TestDescribeResult(DescribePath(test.Runtime, "/MyRoot/Copy"), {NLs::PathNotExist});
        checkIndex("/MyRoot/Moved");
        TestMoveIndex(test.Runtime, ++test.TxId, "/MyRoot/Moved", "idx", "Renamed", false);
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        TestDescribeResult(DescribePrivatePath(test.Runtime, "/MyRoot/Moved/idx"), {NLs::PathNotExist});
        TestDescribeResult(DescribePrivatePath(test.Runtime, "/MyRoot/Moved/Renamed"),
            {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexStateReady), NLs::IndexKeys({"value"})});
        UNIT_ASSERT_VALUES_EQUAL(ReadShards(test.Runtime, test.SchemeShard, "/MyRoot/Moved/Renamed/indexImplTable"),
            test.SecondaryRows);
    }

    Y_UNIT_TEST(CancelPreparingSecondary) {
        Cancellation(EKind::Sync, true);
    }

    Y_UNIT_TEST(CancelPreparingCompactJson) {
        Cancellation(EKind::JsonCompact, true);
    }

    Y_UNIT_TEST(RejectApplyingSecondary) {
        Rejection(EKind::Sync, false);
    }

    Y_UNIT_TEST(RejectApplyingCompactJson) {
        Rejection(EKind::JsonCompact, false);
    }

    Y_UNIT_TEST(DisableFlagAfterAdmission) {
        TRebuildTest test(EKind::Sync);
        TSchemeBlocker initialization(test.Runtime, IsOperation(NKikimrSchemeOp::ESchemeOpCreateIndexBuild));
        const ui64 build = test.Start();
        test.Runtime.WaitFor("rebuild initialization", [&] { return !initialization.empty(); });
        auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        request->Record.MutableConfig()->MutableFeatureFlags()->SetEnableRebuildGlobalSyncIndexes(false);
        SetConfig(test.Runtime, test.SchemeShard, std::move(request));
        initialization.Stop().Unblock();
        test.Wait(build, Ydb::Table::IndexBuildState::STATE_DONE);
        test.CheckFinished(build, true);
        test.Start(MakeIndex(EKind::Sync, true), true, Ydb::StatusIds::PRECONDITION_FAILED);
    }

    Y_UNIT_TEST_FLAG(SyncPreservesCompactionGenerationTier, NamedTier) {
        TRebuildTest test(EKind::Sync, {}, true);
        test.Runtime.GetAppData().FeatureFlags.SetEnableDataTiering(true);
        test.Runtime.GetAppData().AdministrationAllowedSIDs.push_back("root@builtin");
        const auto path = test.IndexPath + "/indexImplTable";
        auto describeConfig = [&] {
            return DescribePrivatePath(test.Runtime, path, true).GetPathDescription().GetTable().GetPartitionConfig();
        };
        auto* request = AlterTableRequest(++test.TxId, test.IndexPath, R"(Name: "indexImplTable")");
        request->Record.SetUserToken(NACLib::TUserToken("root@builtin", {}).SerializeAsString());
        auto& changes = *request->Record.MutableTransaction(0)->MutableAlterTable()->MutablePartitionConfig();
        auto* family = NamedTier ? changes.AddTiers()->MutableFamily() : changes.AddColumnFamilies();
        family->SetId(42);
        family->SetName("archive");
        auto& policy = *changes.MutableCompactionPolicy();
        policy = describeConfig().GetCompactionPolicy();
        const auto generationId = policy.GenerationSize();
        UNIT_ASSERT(generationId > 0);
        auto* generation = policy.AddGeneration();
        *generation = policy.GetGeneration(0);
        generation->SetGenerationId(generationId);
        generation->SetTierId(42);
        if (NamedTier) {
            auto* tiering = changes.MutableTieringPolicy();
            tiering->SetColumnName("value");
            tiering->SetUnit(NKikimrSchemeOp::TTTLSettings::UNIT_SECONDS);
            auto* rule = tiering->AddRules();
            rule->SetTierName("archive");
            auto* range = rule->AddRanges();
            range->MutableTo()->SetRelativeOffsetUs(TDuration::Days(7).MicroSeconds());
            range->SetToInclusive(true);
        }
        AsyncSend(test.Runtime, test.SchemeShard, request);
        TestModificationResult(test.Runtime, test.TxId);
        test.Env.TestWaitNotification(test.Runtime, test.TxId);

        const auto expected = describeConfig();
        UNIT_ASSERT_VALUES_EQUAL(expected.GetCompactionPolicy().GetGeneration(generationId).GetTierId(), 42u);
        const ui64 build = test.Start();
        test.Wait(build, Ydb::Table::IndexBuildState::STATE_DONE);
        test.Reboot();
        test.CheckFinished(build, true);
        auto description = DescribePrivatePath(test.Runtime, path, true);
        if (NamedTier) {
            const auto& tiers = description.GetPathDescription().GetTable().GetPartitionConfig().GetTiers();
            UNIT_ASSERT_VALUES_EQUAL(tiers.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(tiers.Get(0).GetFamily().GetId(), 42u);
            UNIT_ASSERT_VALUES_EQUAL(tiers.Get(0).GetFamily().GetName(), "archive");
            UNIT_ASSERT_VALUES_EQUAL(expected.GetTieringPolicy().RulesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(describeConfig().GetTieringPolicy().DebugString(), expected.GetTieringPolicy().DebugString());

            auto index = MakeIndex(EKind::Sync, true);
            index.add_index_columns("text"); // Removes the column used by the policy.
            const ui64 rejected = test.Start(index);
            test.Wait(rejected, Ydb::Table::IndexBuildState::STATE_REJECTED);
            const auto result = TestGetBuildIndex(test.Runtime, test.SchemeShard, "/MyRoot", rejected);
            UNIT_ASSERT_GT(result.GetIndexBuild().IssuesSize(), 0u);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIndexBuild().GetIssues(0).message(), "cannot preserve tiering policy on column 'value'");
            UNIT_ASSERT_VALUES_EQUAL(DescribePrivatePath(test.Runtime, path).GetPathDescription().GetSelf().GetPathId(),
                description.GetPathDescription().GetSelf().GetPathId());
            UNIT_ASSERT_VALUES_EQUAL(describeConfig().GetTieringPolicy().DebugString(), expected.GetTieringPolicy().DebugString());

            index.add_data_columns("value"); // The same column now gets a different implementation-table tag.
            const ui64 retry = test.Start(index);
            test.Wait(retry, Ydb::Table::IndexBuildState::STATE_DONE);
            test.Reboot();
            const auto replacement = DescribePrivatePath(test.Runtime, path, true);
            const auto& table = replacement.GetPathDescription().GetTable();
            const auto* value = FindIfPtr(table.GetColumns(), [](const auto& column) { return column.GetName() == "value"; });
            UNIT_ASSERT(value);
            auto remapped = expected.GetTieringPolicy();
            UNIT_ASSERT_VALUES_UNEQUAL(remapped.GetColumnTag(), value->GetId());
            remapped.SetColumnTag(value->GetId());
            UNIT_ASSERT_VALUES_EQUAL(table.GetPartitionConfig().GetTieringPolicy().DebugString(), remapped.DebugString());
        } else {
            TestDescribeResult(description, {NLs::ColumnFamiliesHas(42, "archive")});
        }
        UNIT_ASSERT_VALUES_EQUAL(describeConfig().GetCompactionPolicy().DebugString(), expected.GetCompactionPolicy().DebugString());
    }

    Y_UNIT_TEST_FLAG(CancelCompactRebuildDropsOwnedSequence, Json) {
        TRebuildTest test(Json ? EKind::JsonCompact : EKind::FulltextCompact);
        auto* limit = test.Runtime.GetAppData().SchemeShardConfig.AddInFlightCounterConfig();
        limit->SetType(COUNTER_IN_FLIGHT_OPS_TxDropSequence);
        limit->SetInFlightLimit(1);
        test.Reboot();
        auto sequences = [&] {
            return ReadSystemTable(test.Runtime, test.SchemeShard, "Sequences", {"PathId"}, {"PathId"}).SerializeAsString();
        };
        const auto initial = sequences();
        TFillingBlocker filling(test.Runtime);
        const auto build = test.Start();
        test.Runtime.WaitFor("scan", [&] { return !filling.Empty(); });
        const auto sequence = test.TemporaryPath(build) + "/" + NTableIndex::ImplTable + "/" + NTableIndex::NFulltext::GenSequence;
        TestDescribeResult(DescribePrivatePath(test.Runtime, sequence), {NLs::PathExist});
        UNIT_ASSERT_UNEQUAL(sequences(), initial);
        TestCreateSequence(test.Runtime, ++test.TxId, "/MyRoot", R"(Name: "busy")");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        TBlockEvents<NSequenceShard::TEvSequenceShard::TEvDropSequence> occupied(test.Runtime);
        const auto competing = ++test.TxId;
        AsyncDropSequence(test.Runtime, competing, "/MyRoot", "busy");
        test.Runtime.WaitFor("sequence drop occupies the slot", [&] { return !occupied.empty(); });
        bool deferred = false;
        auto observe = test.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransactionResult>([&](auto& ev) {
            const auto& result = ev->Get()->Record;
            deferred |= result.GetStatus() == NKikimrScheme::StatusResourceExhausted;
        });
        test.Cancel(build);
        filling.Release();
        test.Runtime.WaitFor("cleanup waits for sequence drop", [&] { return deferred; });
        occupied.Stop().Unblock();
        test.Env.TestWaitNotification(test.Runtime, competing);
        test.Wait(build, Ydb::Table::IndexBuildState::STATE_CANCELLED);
        test.Reboot();
        TestDescribeResult(DescribePrivatePath(test.Runtime, sequence), {NLs::PathNotExist});
        UNIT_ASSERT_VALUES_EQUAL(sequences(), initial);
    }

    Y_UNIT_TEST_FLAG(CompactRebuildReleasesTemporaryLocks, Cancel) {
        TRebuildTest test(EKind::JsonCompact);
        auto locks = [&] {
            return ReadSystemTable(test.Runtime, test.SchemeShard, "LongLocks",
                {"PathOwnerId", "PathLocalId"}, {"PathOwnerId", "PathLocalId", "LockId"});
        };
        auto initial = locks();
        const auto initialCount = NClient::TValue::Create(initial)["Result"]["List"].Size();
        TFillingBlocker filling(test.Runtime);
        const auto build = test.Start();
        test.Runtime.WaitFor("scan", [&] { return !filling.Empty(); });
        test.Reboot();
        auto active = locks();
        const auto activeCount = NClient::TValue::Create(active)["Result"]["List"].Size();
        UNIT_ASSERT(activeCount > initialCount);
        CheckSimpleCounter(test.Runtime, "SchemeShard/Locks", activeCount);
        if (Cancel) {
            test.Cancel(build);
        }
        filling.Release();
        test.Wait(build, Cancel ? Ydb::Table::IndexBuildState::STATE_CANCELLED : Ydb::Table::IndexBuildState::STATE_DONE);
        CheckSimpleCounter(test.Runtime, "SchemeShard/Locks", initialCount);
        test.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(locks().SerializeAsString(), initial.SerializeAsString());
        CheckSimpleCounter(test.Runtime, "SchemeShard/Locks", initialCount);
    }

    Y_UNIT_TEST_FLAG(RelevanceCounterProtocolSurvivesReboot, UseReceipts) {
        TRebuildTest test(EKind::FulltextRelevance);
        TActorId firstUploader;
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> seed(test.Runtime, [&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (!firstUploader && record.HasIndexBuildCounterTableId() && record.GetRowScheme().ValueColumnIdsSize() == 2) {
                firstUploader = ev->Sender;
            }
            return firstUploader && ev->Sender == firstUploader;
        });
        const auto build = test.Start();
        test.Runtime.WaitFor("stats upload before reboot", [&] { return !seed.empty(); });
        const ui64 statsId = seed.front()->Get()->Record.GetIndexBuildCounterTableId();

        if (!UseReceipts) {
            LocalMiniKQL(test.Runtime, test.SchemeShard, Sprintf(R"(
                (
                    (let key '( '('Id (Uint64 '%lu)) ))
                    (let value '( '('BuildKind (Uint32 '30)) ))
                    (return (AsList (UpdateRow 'IndexBuild key value)))
                )
            )", build));
        }

        bool uploadedStats = false;
        auto uploads = test.Runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (ev->Sender != firstUploader && (record.GetTableId() == statsId || record.GetIndexBuildCounterTableId() == statsId)) {
                UNIT_ASSERT_VALUES_EQUAL(record.HasIndexBuildCounterTableId(), UseReceipts);
                UNIT_ASSERT_VALUES_EQUAL(record.GetWriteToTableShadow(), !UseReceipts);
                uploadedStats = true;
            }
        });
        bool scannedDictionary = false;
        auto dictionary = test.Runtime.AddObserver<TEvDataShard::TEvBuildFulltextDictRequest>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.HasCounterSeedIndexType(), UseReceipts);
            UNIT_ASSERT_VALUES_EQUAL(record.HasIndexType(), !UseReceipts);
            scannedDictionary = true;
        });
        test.Reboot();
        test.Wait(build, Ydb::Table::IndexBuildState::STATE_DONE);
        UNIT_ASSERT(uploadedStats && scannedDictionary);
        test.CheckFinished(build, true);
    }

    Y_UNIT_TEST(PreserveExplicitKeepEraseMarkers) {
        for (const auto kind : {EKind::Sync, EKind::Unique, EKind::UniqueOffline, EKind::FulltextCompactRelevance}) {
            TRebuildTest test(kind);
            test.Runtime.GetAppData().AdministrationAllowedSIDs.push_back("root@builtin");
            auto describe = [&](const TString& impl) {
                return DescribePrivatePath(test.Runtime, test.SchemeShard, impl, true);
            };
            TSet<TString> retained = {NTableIndex::ImplTable};
            if (IsCompact(kind)) {
                for (const auto& [name, _] : test.LiveRows) {
                    if (name != NTableIndex::ImplTable) {
                        retained.insert(name);
                        break;
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL(retained.size(), 2);
            }
            for (const auto& name : retained) {
                auto* request = AlterTableRequest(++test.TxId, test.IndexPath, "");
                auto& alter = *request->Record.MutableTransaction(0)->MutableAlterTable();
                alter.SetName(name);
                auto& policy = *alter.MutablePartitionConfig()->MutableCompactionPolicy();
                const auto description = describe(test.IndexPath + "/" + name);
                policy = description.GetPathDescription().GetTable().GetPartitionConfig().GetCompactionPolicy();
                policy.SetKeepEraseMarkers(true);
                request->Record.SetUserToken(NACLib::TUserToken("root@builtin", {}).SerializeAsString());
                AsyncSend(test.Runtime, test.SchemeShard, request);
                TestModificationResult(test.Runtime, test.TxId);
                test.Env.TestWaitNotification(test.Runtime, test.TxId);
            }
            auto checkPolicies = [&] {
                for (const auto& [name, _] : test.LiveRows) {
                    const auto impl = test.IndexPath + "/" + name;
                    const bool expected = retained.contains(name);
                    const auto description = describe(impl);
                    const auto& d = description.GetPathDescription();
                    UNIT_ASSERT_VALUES_EQUAL_C(d.GetTable().GetPartitionConfig().GetCompactionPolicy().GetKeepEraseMarkers(),
                        expected, impl);
                    UNIT_ASSERT(d.TablePartitionsSize());
                    for (const auto& partition : d.GetTablePartitions()) {
                        const auto sender = test.Runtime.AllocateEdgeActor();
                        test.Runtime.SendToPipe(partition.GetDatashardId(), sender,
                            new TEvDataShard::TEvGetInfoRequest(), 0, GetPipeConfigWithRetries());
                        const auto response = test.Runtime.GrabEdgeEventRethrow<TEvDataShard::TEvGetInfoResponse>(sender);
                        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.UserTablesSize(), 1);
                        const auto& table = response->Get()->Record.GetUserTables(0).GetDescription();
                        UNIT_ASSERT_VALUES_EQUAL_C(table.GetPartitionConfig().GetCompactionPolicy().GetKeepEraseMarkers(),
                            expected, impl);
                    }
                }
            };
            checkPolicies();
            ui64 finalizeTx = 0;
            TSchemeBlocker restore(test.Runtime, [&](const auto& ev) {
                if (!IsOperation(NKikimrSchemeOp::ESchemeOpApplyIndexBuild)(ev)) {
                    return false;
                }
                const auto txId = ev->Get()->Record.GetTxId();
                if (!finalizeTx) {
                    finalizeTx = txId;
                }
                return txId != finalizeTx;
            });
            const auto build = test.Start();
            test.Runtime.WaitFor("restore implementation policies", [&] { return !restore.empty(); });
            test.Reboot();
            const auto firstRestore = restore.front()->Get()->Record.GetTxId();
            TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> accepted(test.Runtime, [&](const auto& ev) {
                return IsCompact(kind) && ev->Get()->Record.GetTxId() == firstRestore;
            });
            restore.Stop().Unblock();
            if (IsCompact(kind)) {
                test.Runtime.WaitFor("first policy restoration accepted", [&] { return !accepted.empty(); });
                test.Env.TestWaitNotification(test.Runtime, firstRestore);
                // Lose the builder's reply after the first table changed on disk.
                accepted.Stop().clear();
                test.Reboot();
            }
            test.Wait(build, Ydb::Table::IndexBuildState::STATE_DONE);
            test.Reboot();
            checkPolicies();
        }
    }

    Y_UNIT_TEST(SyncPreservesPhysicalSettings) {
        TRebuildTest test(EKind::Sync);
        auto& appData = test.Runtime.GetAppData();
        appData.AdministrationAllowedSIDs.push_back("root@builtin");
        appData.FeatureFlags.SetEnableDataShardDetailedMetrics(true);
        appData.FeatureFlags.SetEnableColumnStatistics(true);
        auto* request = AlterTableRequest(++test.TxId, test.IndexPath, R"(
            Name: "indexImplTable"
            PartitionConfig {
                ExecutorFastLogPolicy: false
                TxReadSizeLimit: 1048576
                ByKeyFilterPrefixes { PrefixLength: 1 FalsePositiveProbability: 0.02 }
            }
            DetailedMetricsSettings { Configured { MetricsLevel: MetricsLevelPartition } }
            MultiColumnStatistics { Name: "value_payload" ColumnNames: ["value", "payload"] Types: COUNT_MIN_SKETCH }
        )");
        request->Record.SetUserToken(NACLib::TUserToken("root@builtin", {}).SerializeAsString());
        AsyncSend(test.Runtime, test.SchemeShard, request);
        TestModificationResult(test.Runtime, test.TxId);
        test.Env.TestWaitNotification(test.Runtime, test.TxId);

        auto check = [&] {
            const auto description = DescribePrivatePath(test.Runtime, test.IndexPath + "/indexImplTable", true);
            const auto& table = description.GetPathDescription().GetTable();
            const auto& config = table.GetPartitionConfig();
            UNIT_ASSERT(!config.GetExecutorFastLogPolicy());
            UNIT_ASSERT_VALUES_EQUAL(config.GetTxReadSizeLimit(), 1048576u);
            UNIT_ASSERT_VALUES_EQUAL(config.ByKeyFilterPrefixesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(config.GetByKeyFilterPrefixes(0).GetPrefixLength(), 1u);
            UNIT_ASSERT_DOUBLES_EQUAL(config.GetByKeyFilterPrefixes(0).GetFalsePositiveProbability(), 0.02, 1e-9);
            UNIT_ASSERT(!config.GetShadowData());
            UNIT_ASSERT(!config.GetCompactionPolicy().GetKeepEraseMarkers());
            UNIT_ASSERT(table.GetDetailedMetricsSettings().GetConfigured().GetMetricsLevel()
                == NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelPartition);
            UNIT_ASSERT_VALUES_EQUAL(table.MultiColumnStatisticsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(table.GetMultiColumnStatistics(0).GetName(), "value_payload");
        };
        check();
        const auto build = test.Start();
        test.Wait(build, Ydb::Table::IndexBuildState::STATE_DONE);
        test.Reboot();
        test.CheckFinished(build, true);
        check();

        appData.FeatureFlags.SetEnableDataShardDetailedMetrics(false);
        const auto rejected = test.Start();
        test.Wait(rejected, Ydb::Table::IndexBuildState::STATE_REJECTED);
        const auto result = TestGetBuildIndex(test.Runtime, test.SchemeShard, "/MyRoot", rejected);
        UNIT_ASSERT_STRING_CONTAINS(result.DebugString(), "EnableDataShardDetailedMetrics");
        appData.FeatureFlags.SetEnableDataShardDetailedMetrics(true);
        check();
    }

    Y_UNIT_TEST(UniqueRecalculatesKeySizeOnRebuild) {
        TRebuildTest test(EKind::Unique);
        auto describe = [&] {
            return DescribePrivatePath(test.Runtime, test.IndexPath + "/indexImplTable", true)
                .GetPathDescription().GetTable().GetPartitionConfig();
        };
        UNIT_ASSERT_VALUES_EQUAL(describe().GetUniqueIndexKeySize(), 1u);
        auto index = MakeIndex(EKind::Unique, true);
        index.add_index_columns("value");
        index.add_index_columns("id"); // The unique key now covers the entire physical primary key.
        test.Wait(test.Start(index), Ydb::Table::IndexBuildState::STATE_DONE);
        UNIT_ASSERT(!describe().HasUniqueIndexKeySize());
    }

    Y_UNIT_TEST(SyncPreservesLegacyFollowerCount) {
        TRebuildTest test(EKind::Sync);
        TestAlterTable(test.Runtime, ++test.TxId, test.IndexPath, R"(
            Name: "indexImplTable"
            PartitionConfig { FollowerCount: 1 }
        )");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        auto replicaCount = [&] {
            auto description = DescribePrivatePath(test.Runtime, test.IndexPath + "/indexImplTable", true);
            const auto& config = description.GetPathDescription().GetTable().GetPartitionConfig();
            return config.FollowerGroupsSize() ? config.GetFollowerGroups(0).GetFollowerCount() : config.GetFollowerCount();
        };
        UNIT_ASSERT_VALUES_EQUAL(replicaCount(), 1);
        const ui64 build = test.Start();
        test.Wait(build, Ydb::Table::IndexBuildState::STATE_DONE);
        test.CheckFinished(build, true);
        UNIT_ASSERT_VALUES_EQUAL(replicaCount(), 1);
    }

    Y_UNIT_TEST(SyncPreservesPartitioning) {
        PreservesPartitioning(EKind::Sync);
    }

    Y_UNIT_TEST(UniquePreservesPartitioning) {
        PreservesPartitioning(EKind::Unique);
    }

    Y_UNIT_TEST_FLAG(FulltextPreservesPartitioning, Compact) {
        const auto kind = Compact ? EKind::FulltextCompactRelevance : EKind::FulltextRelevance;
        auto index = MakeIndex(kind, false);
        auto* relevance = index.mutable_global_fulltext_relevance_index();
        auto configure = [](Ydb::Table::GlobalIndexSettings* settings, ui32 sizeMb) {
            settings->mutable_partitioning_settings()->set_min_partitions_count(1);
            settings->mutable_partitioning_settings()->set_max_partitions_count(4);
            settings->mutable_partitioning_settings()->set_partition_size_mb(sizeMb);
            settings->mutable_read_replicas_settings()->set_any_az_read_replicas_count(1);
        };
        configure(relevance->mutable_dict_table_settings(), 64);
        configure(relevance->mutable_docs_table_settings(), 96);
        configure(relevance->mutable_stats_table_settings(), 128);
        configure(relevance->mutable_posting_table_settings(), 160);
        TRebuildTest test(kind, index);
        auto check = [&] {
            if (!Compact) {
                CheckPartitioning(test, "indexImplDictTable", 1, 4, 64, 1);
            }
            CheckPartitioning(test, "indexImplDocsTable", 1, 4, 96, 1);
            CheckPartitioning(test, "indexImplStatsTable", 1, 4, 128, 1);
            CheckPartitioning(test, "indexImplTable", 1, 4, 160, 1);
        };
        check();
        const ui64 id = test.Start();
        test.Wait(id, Ydb::Table::IndexBuildState::STATE_DONE);
        test.CheckFinished(id, true);
        test.Reboot();
        check();
    }

    Y_UNIT_TEST_FLAG(JsonPreservesPartitioning, Compact) {
        const auto kind = Compact ? EKind::JsonCompact : EKind::Json;
        auto index = MakeIndex(kind, false);
        auto* settings = index.mutable_global_json_index()->mutable_settings();
        settings->mutable_partitioning_settings()->set_min_partitions_count(1);
        settings->mutable_partitioning_settings()->set_max_partitions_count(4);
        settings->mutable_partitioning_settings()->set_partition_size_mb(96);
        settings->mutable_read_replicas_settings()->set_any_az_read_replicas_count(1);
        TRebuildTest test(kind, index);
        CheckPartitioning(test, "indexImplTable", 1, 4, 96, 1);
        const ui64 id = test.Start();
        test.Wait(id, Ydb::Table::IndexBuildState::STATE_DONE);
        test.CheckFinished(id, true);
        test.Reboot();
        CheckPartitioning(test, "indexImplTable", 1, 4, 96, 1);
    }

    Y_UNIT_TEST_FLAG(UniqueValidationFailurePreservesLiveIndex, Online) {
        TRebuildTest test(Online ? EKind::Unique : EKind::UniqueOffline);
        auto index = MakeIndex(test.Kind, true);
        index.add_index_columns("text"); // Existing rows contain repeated green/red values.
        const ui64 id = test.Start(index);
        test.Wait(id, Ydb::Table::IndexBuildState::STATE_REJECTED);
        test.CheckFinished(id, false);
        test.Reboot();
        test.CheckFinished(id, false);
        const ui64 retry = test.Start();
        test.Wait(retry, Ydb::Table::IndexBuildState::STATE_DONE);
        test.CheckFinished(retry, true);
    }

    Y_UNIT_TEST(FulltextExplicitAnalyzerSettings) {
        TRebuildTest test(EKind::FulltextPlain);
        auto index = MakeIndex(test.Kind, true);
        auto* settings = index.mutable_global_fulltext_plain_index()->mutable_fulltext_settings();
        auto* column = settings->add_columns();
        column->set_column("text");
        column->mutable_analyzers()->set_tokenizer(Ydb::Table::FulltextIndexSettings::KEYWORD);
        const ui64 id = test.Start(index);
        test.Wait(id, Ydb::Table::IndexBuildState::STATE_DONE);
        *test.LiveDescription.MutableFulltextIndexDescription()->MutableSettings() = *settings;
        // Each "green apple"/"red apple" value now produces one whole token, not two.
        test.LiveRows["indexImplTable"] = test.RowCount;
        test.CheckFinished(id, true);
        test.Reboot();
        test.CheckFinished(id, true);
        const auto description = DescribePrivatePath(test.Runtime, test.IndexPath);
        const auto pathId = description.GetPathDescription().GetSelf().GetPathId();

        column->mutable_analyzers()->clear_tokenizer();
        test.Start(index, true, Ydb::StatusIds::BAD_REQUEST);
        const auto unchanged = DescribePrivatePath(test.Runtime, test.IndexPath);
        UNIT_ASSERT_VALUES_EQUAL(unchanged.GetPathDescription().GetSelf().GetPathId(), pathId);
        test.CheckFinished(id, true);
    }
}
