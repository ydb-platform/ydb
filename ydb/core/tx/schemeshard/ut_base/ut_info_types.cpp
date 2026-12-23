#include <ydb/core/base/domain.h>
#include <ydb/core/tx/schemeshard/schemeshard_info_types.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/index/index_build_info.h>
#include <ydb/core/tx/schemeshard/index/index_utils.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/library/aclib/aclib.h>

#include <util/generic/algorithm.h>
#include <util/string/printf.h>
#include <util/string/strip.h>

#include <optional>
#include <source_location>
#include <tuple>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

struct TVectorBuildRow {
    NKikimrSchemeOp::EIndexType IndexType;
    TString CreationConfig;

    template<class TColumn>
    typename TColumn::Type GetValue() const {
        if constexpr (std::is_same_v<TColumn, Schema::IndexBuild::IndexType>) {
            return IndexType;
        } else if constexpr (std::is_same_v<TColumn, Schema::IndexBuild::CreationConfig>) {
            return CreationConfig;
        } else if constexpr (std::is_same_v<TColumn, Schema::IndexBuild::State>) {
            return typename TColumn::Type(TIndexBuildInfo::EState::Done);
        } else {
            return {};
        }
    }

    template<class TColumn>
    bool HaveValue() const {
        return std::is_same_v<TColumn, Schema::IndexBuild::CreationConfig>;
    }

    template<class TColumn>
    typename TColumn::Type GetValueOrDefault(const typename TColumn::Type& fallback = {}) const {
        return HaveValue<TColumn>() ? GetValue<TColumn>() : fallback;
    }
};

} // namespace

Y_UNIT_TEST_SUITE(TSchemeShardInfoTypesTest) {

    NKikimrSchemeOp::TPartitionConfig MakeCompactionTierConfig() {
        NKikimrSchemeOp::TPartitionConfig config;
        auto* generation = config.MutableCompactionPolicy()->AddGeneration();
        generation->SetGenerationId(0);
        generation->SetSizeToCompact(1000);
        generation->SetCountToCompact(5);
        generation->SetForceSizeToCompact(20000);
        auto* family = config.AddColumnFamilies();
        family->SetId(0);
        family->MutableStorageConfig();
        return config;
    }

    void AddCompactionTierFamily(NKikimrSchemeOp::TPartitionConfig& config) {
        auto* family = config.AddColumnFamilies();
        family->SetId(42);
        family->SetName("archive");
    }

    void AppendCompactionTierGeneration(NKikimrSchemeOp::TPartitionConfig& config, ui32 tierId) {
        auto* policy = config.MutableCompactionPolicy();
        const ui32 generationId = policy->GenerationSize();
        auto* generation = policy->AddGeneration();
        generation->CopyFrom(policy->GetGeneration(0));
        generation->SetGenerationId(generationId);
        generation->SetTierId(tierId);
    }

    Y_UNIT_TEST(CreateCompactionGenerationTierReferences) {
        auto config = MakeCompactionTierConfig();
        config.ClearColumnFamilies();
        TString error;
        // Both an omitted TierId and an explicit zero accept an implicit default family.
        UNIT_ASSERT_C(TPartitionConfigMerger::VerifyCreateParams(config, nullptr, false, error), error);
        auto* generation = config.MutableCompactionPolicy()->MutableGeneration(0);
        generation->SetTierId(0);
        UNIT_ASSERT_C(TPartitionConfigMerger::VerifyCreateParams(config, nullptr, false, error), error);

        generation->SetTierId(42);
        UNIT_ASSERT(!TPartitionConfigMerger::VerifyCreateParams(config, nullptr, false, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "Compaction generation 0 refers to tier 42");
        UNIT_ASSERT_STRING_CONTAINS(error, "not a column family");

        auto* family = config.AddColumnFamilies();
        family->SetId(0);
        family->MutableStorageConfig();
        AddCompactionTierFamily(config);
        error.clear();
        UNIT_ASSERT_C(TPartitionConfigMerger::VerifyCreateParams(config, nullptr, false, error), error);
    }

    Y_UNIT_TEST_FLAG(IndexImplTableDropsTierIdsOfExcludedFamilies, NamedTier) {
        auto base = MakeCompactionTierConfig();
        if constexpr (NamedTier) {
            base.ClearColumnFamilies();
            auto* tier = base.AddTiers()->MutableFamily();
            tier->SetName("archive");
            tier->SetId(42);
        } else {
            AddCompactionTierFamily(base);
            base.MutableCompactionPolicy()->MutableGeneration(0)->SetTierId(0);
        }
        AppendCompactionTierGeneration(base, 42);
        base.MutableCompactionPolicy()->MutableGeneration(1)->SetCountToCompact(17);
        const auto original = base.SerializeAsString();

        const auto index = NTableIndex::CalcVectorKmeansTreeLevelImplTableDesc(base, {});
        const auto& indexConfig = index.GetPartitionConfig();
        UNIT_ASSERT_VALUES_EQUAL(indexConfig.TiersSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(indexConfig.ColumnFamiliesSize(), NamedTier ? 0 : 1);
        if constexpr (!NamedTier) {
            UNIT_ASSERT_VALUES_EQUAL(indexConfig.GetColumnFamilies(0).GetId(), 0u);
        }
        auto expected = base.GetCompactionPolicy();
        expected.MutableGeneration(1)->ClearTierId();
        UNIT_ASSERT_VALUES_EQUAL(indexConfig.GetCompactionPolicy().DebugString(), expected.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(base.SerializeAsString(), original);
        TString error;
        UNIT_ASSERT_C(TPartitionConfigMerger::VerifyCreateParams(indexConfig, nullptr, false, error), error);
    }

    Y_UNIT_TEST(AlterCompactionGenerationTierRequiresAMergedFamily) {
        const auto source = MakeCompactionTierConfig();
        NKikimrSchemeOp::TPartitionConfig changes;
        changes.MutableCompactionPolicy()->CopyFrom(source.GetCompactionPolicy());
        AppendCompactionTierGeneration(changes, 42);
        ::google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TColumnDescription> columns;
        NKikimrSchemeOp::TPartitionConfig result;
        TString error;
        UNIT_ASSERT_C(TPartitionConfigMerger::ApplyChanges(result, source, changes, columns, nullptr, false, error), error);
        UNIT_ASSERT(!TPartitionConfigMerger::VerifyAlterParams(source, result, nullptr, false, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "Compaction generation 1 refers to tier 42");

        // A family and a policy referring to it may be introduced by the same ALTER.
        AddCompactionTierFamily(changes);
        error.clear();
        UNIT_ASSERT_C(TPartitionConfigMerger::ApplyChanges(result, source, changes, columns, nullptr, false, error), error);
        UNIT_ASSERT_C(TPartitionConfigMerger::VerifyAlterParams(source, result, nullptr, false, error), error);
    }

    Y_UNIT_TEST(AlterCompactionGenerationTierUsesInheritedFamilies) {
        auto source = MakeCompactionTierConfig();
        AddCompactionTierFamily(source);
        NKikimrSchemeOp::TPartitionConfig changes;
        changes.MutableCompactionPolicy()->CopyFrom(source.GetCompactionPolicy());
        AppendCompactionTierGeneration(changes, 42);
        ::google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TColumnDescription> columns;
        NKikimrSchemeOp::TPartitionConfig result;
        TString error;
        UNIT_ASSERT_C(TPartitionConfigMerger::ApplyChanges(result, source, changes, columns, nullptr, false, error), error);
        UNIT_ASSERT_C(TPartitionConfigMerger::VerifyAlterParams(source, result, nullptr, false, error), error);
    }

    Y_UNIT_TEST_FLAG(IndexImplTableInheritsOnlyDefaultFamilyTierIds, NamedPolicy) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().NStoragePools(1));

        auto policy = NLocalDb::CreateDefaultUserTablePolicy();
        policy->DefaultTaskPriority = 37;
        policy->Generations.front().TierId = 0;
        policy->Generations.back().TierId = 42;
        NKikimrCompaction::TCompactionPolicy expectedPolicy;
        policy->Serialize(expectedPolicy);
        runtime.GetAppData().DomainsInfo->AddCompactionPolicy(
            NamedPolicy ? "WithArchive" : TDomainsInfo::UserTableDefaultPoicyName(), policy);

        const ui64 txId = 100;
        TestCreateIndexedTable(runtime, txId, "/MyRoot", Sprintf(R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "value" Type: "Uint64" }
                KeyColumnNames: ["key"]
                PartitionConfig {
                    %s
                    ColumnFamilies { Id: 42 Name: "archive" }
                }
            }
            IndexDescription {
                Name: "ByValue"
                KeyColumnNames: ["value"]
                Type: EIndexTypeGlobal
            }
        )", NamedPolicy ? R"(NamedCompactionPolicy: "WithArchive")" : ""));
        env.TestWaitNotification(runtime, txId);

        const auto table = DescribePath(runtime, "/MyRoot/Table", true);
        TestDescribeResult(table, {NLs::IsTable});
        const auto& tablePolicy = table.GetPathDescription().GetTable().GetPartitionConfig().GetCompactionPolicy();
        UNIT_ASSERT_VALUES_EQUAL(tablePolicy.DebugString(), expectedPolicy.DebugString());

        const auto index = DescribePrivatePath(runtime, "/MyRoot/Table/ByValue/indexImplTable", true);
        TestDescribeResult(index, {NLs::IsTable, NLs::ColumnFamiliesCount(1), NLs::ColumnFamiliesHas(0)});
        const auto& indexPolicy = index.GetPathDescription().GetTable().GetPartitionConfig().GetCompactionPolicy();
        expectedPolicy.MutableGeneration(expectedPolicy.GenerationSize() - 1)->ClearTierId();
        UNIT_ASSERT_VALUES_EQUAL(indexPolicy.DebugString(), expectedPolicy.DebugString());
    }

    Y_UNIT_TEST(DirectCreateOfIndexBuildTablePreservesGenerationTierIds) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().NStoragePools(1));
        ui64 txId = 100;
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Vectors"
                Columns { Name: "id" Type: "Uint64" }
                Columns { Name: "embedding" Type: "String" }
                KeyColumnNames: ["id"]
            }
            IndexDescription {
                Name: "ByVector"
                KeyColumnNames: ["embedding"]
                Type: EIndexTypeGlobalVectorKmeansTree
                VectorIndexKmeansTreeDescription { Settings {
                    settings { metric: DISTANCE_COSINE vector_type: VECTOR_TYPE_FLOAT vector_dimension: 2 }
                    clusters: 4 levels: 2
                } }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        auto policy = NLocalDb::CreateDefaultUserTablePolicy();
        policy->Generations.back().TierId = 42;
        runtime.GetAppData().DomainsInfo->AddCompactionPolicy("WithArchive", policy);
        auto* request = InternalTransaction(CreateTableRequest(++txId, "/MyRoot/Vectors/ByVector", R"(
            Name: "indexImplPostingTable0build"
            Columns { Name: "id" Type: "Uint64" }
            KeyColumnNames: ["id"]
            PartitionConfig {
                NamedCompactionPolicy: "WithArchive"
                ColumnFamilies { Id: 42 Name: "archive" }
            }
        )"));
        AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
        TestModificationResult(runtime, txId);
        env.TestWaitNotification(runtime, txId);

        const auto table = DescribePrivatePath(runtime, "/MyRoot/Vectors/ByVector/indexImplPostingTable0build", true);
        TestDescribeResult(table, {NLs::IsTable, NLs::ColumnFamiliesHas(42, "archive")});
        NKikimrCompaction::TCompactionPolicy expected;
        policy->Serialize(expected);
        const auto& actual = table.GetPathDescription().GetTable().GetPartitionConfig().GetCompactionPolicy();
        UNIT_ASSERT_VALUES_EQUAL(actual.DebugString(), expected.DebugString());
    }

    Y_UNIT_TEST(CopyIndexedTablePreservesIndexImplGenerationTier) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().NStoragePools(1));
        runtime.GetAppData().AdministrationAllowedSIDs.push_back("root@builtin");
        ui64 txId = 100;
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "value" Type: "Uint64" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "ByValue"
                KeyColumnNames: ["value"]
                Type: EIndexTypeGlobal
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const TString sourcePath = "/MyRoot/Table/ByValue/indexImplTable";
        const auto index = DescribePrivatePath(runtime, sourcePath, true);
        TestDescribeResult(index, {NLs::IsTable});
        const auto& policy = index.GetPathDescription().GetTable().GetPartitionConfig().GetCompactionPolicy();
        const int generationId = policy.GenerationSize();
        UNIT_ASSERT(generationId > 0);

        auto* request = AlterTableRequest(++txId, "/MyRoot/Table/ByValue", R"(Name: "indexImplTable")");
        auto& changes = *request->Record.MutableTransaction(0)->MutableAlterTable()->MutablePartitionConfig();
        changes.MutableCompactionPolicy()->CopyFrom(policy);
        AddCompactionTierFamily(changes);
        AppendCompactionTierGeneration(changes, 42);
        request->Record.SetUserToken(NACLib::TUserToken("root@builtin", {}).SerializeAsString());
        AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
        TestModificationResult(runtime, txId);
        env.TestWaitNotification(runtime, txId);

        auto checkArchiveTier = [&](const TString& path) {
            const auto index = DescribePrivatePath(runtime, path, true);
            TestDescribeResult(index, {NLs::IsTable, NLs::ColumnFamiliesHas(42, "archive")});
            const auto& policy = index.GetPathDescription().GetTable().GetPartitionConfig().GetCompactionPolicy();
            UNIT_ASSERT_VALUES_EQUAL_C(policy.GenerationSize(), generationId + 1, path);
            UNIT_ASSERT_VALUES_EQUAL_C(policy.GetGeneration(generationId).GetTierId(), 42u, path);
        };
        checkArchiveTier(sourcePath);

        TestCopyTable(runtime, ++txId, "/MyRoot", "Copy", "/MyRoot/Table");
        env.TestWaitNotification(runtime, txId);
        checkArchiveTier("/MyRoot/Copy/ByValue/indexImplTable");
    }

    NKikimrCompaction::TCompactionPolicy CompactionPolicyWithGenerationIds(
            const TVector<std::optional<ui32>>& ids) {
        NKikimrCompaction::TCompactionPolicy policy;
        for (const auto id : ids) {
            auto* generation = policy.AddGeneration();
            if (id) {
                generation->SetGenerationId(*id);
            }
        }
        return policy;
    }

    Y_UNIT_TEST(CompactionPolicyRejectsInvalidGenerationIds) {
        struct TCase {
            TVector<std::optional<ui32>> Ids;
            ui32 Index;
            ui32 ActualId;
        };
        const TCase cases[] = {
            {{1}, 0, 1},
            {{0, 0}, 1, 0},
            {{0, 2}, 1, 2},
            {{0, 2, 1}, 1, 2},
            {{0, std::nullopt}, 1, 0},
        };
        for (const auto& test : cases) {
            const auto policy = CompactionPolicyWithGenerationIds(test.Ids);
            TString error;
            UNIT_ASSERT(!TPartitionConfigMerger::VerifyCompactionPolicy(policy, error));
            UNIT_ASSERT_VALUES_EQUAL(error, Sprintf(
                "Compaction generation %u: expected GenerationId %u, got %u",
                test.Index, test.Index, test.ActualId));
        }
    }

    Y_UNIT_TEST(CompactionPolicyAcceptsSequentialGenerationIds) {
        for (const bool omitFirstId : {false, true}) {
            auto policy = CompactionPolicyWithGenerationIds({0, 1, 2});
            if (omitFirstId) {
                policy.MutableGeneration(0)->ClearGenerationId();
            }
            TString error;
            UNIT_ASSERT_C(TPartitionConfigMerger::VerifyCompactionPolicy(policy, error), error);
        }
    }

    Y_UNIT_TEST(NamedTiersKeepExistingGenerationBindings) {
        NKikimrSchemeOp::TPartitionConfig source;
        source.AddColumnFamilies()->MutableStorageConfig();
        source.AddColumnFamilies()->SetId(7);
        auto* tier = source.AddTiers()->MutableFamily();
        tier->SetId(42);
        tier->SetName("archive");
        tier->SetIsNamedTier(true);
        auto& policy = *source.MutableCompactionPolicy();
        policy = CompactionPolicyWithGenerationIds({0, 1, 2});
        policy.MutableGeneration(1)->SetTierId(7);
        policy.MutableGeneration(2)->SetTierId(42);
        TString error;
        UNIT_ASSERT_C(TPartitionConfigMerger::VerifyCreateParams(source, nullptr, false, error), error);

        auto reordered = source;
        reordered.MutableCompactionPolicy()->MutableGeneration(1)->SetTierId(42);
        reordered.MutableCompactionPolicy()->MutableGeneration(2)->SetTierId(7);
        UNIT_ASSERT(!TPartitionConfigMerger::VerifyAlterParams(source, reordered, nullptr, false, error));
    }

    Y_UNIT_TEST(AddTierPreservesImplicitAndExplicitlyEmptyCompactionPolicies) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataTiering(true);
        NKikimrSchemeOp::TPartitionConfig changes;
        auto* tier = changes.AddTiers()->MutableFamily();
        tier->SetName("archive");
        tier->SetId(42);
        const auto defaults = NLocalDb::CreateDefaultUserTablePolicy();
        for (bool hasEmptyPolicy : {false, true}) {
            NKikimrSchemeOp::TPartitionConfig source;
            if (hasEmptyPolicy) {
                source.MutableCompactionPolicy();
            }
            NKikimrSchemeOp::TPartitionConfig result;
            TString error;
            UNIT_ASSERT_C(TPartitionConfigMerger::ApplyChanges(result, source, changes, {},
                &runtime.GetAppData(), false, error), error);
            UNIT_ASSERT_C(TPartitionConfigMerger::VerifyAlterParams(source, result,
                &runtime.GetAppData(), false, error), error);
            const NLocalDb::TCompactionPolicy policy(result.GetCompactionPolicy());
            const size_t hotCount = hasEmptyPolicy ? 0 : defaults->Generations.size();
            UNIT_ASSERT_VALUES_EQUAL(policy.Generations.size(), hotCount + 1);
            for (size_t i = 0; i < hotCount; ++i) {
                UNIT_ASSERT(policy.Generations[i] == defaults->Generations[i]);
            }
            auto expected = defaults->Generations.back();
            expected.TierId = 42;
            UNIT_ASSERT(policy.Generations.back() == expected);
        }
    }

    Y_UNIT_TEST(NamedTiersReserveLevelsForFinalParts) {
        NKikimrSchemeOp::TPartitionConfig config;
        auto* tier = config.AddTiers()->MutableFamily();
        tier->SetId(42);
        tier->SetName("archive");
        tier->SetIsNamedTier(true);
        auto& policy = *config.MutableCompactionPolicy();
        for (ui32 i = 0; i < 253; ++i) {
            policy.AddGeneration()->SetGenerationId(i);
        }
        policy.MutableGeneration(252)->SetTierId(42);
        TString error;
        UNIT_ASSERT_C(TPartitionConfigMerger::VerifyCreateParams(config, nullptr, false, error), error);

        auto* extra = policy.AddGeneration();
        extra->SetGenerationId(253);
        extra->SetTierId(42);
        UNIT_ASSERT(!TPartitionConfigMerger::VerifyCreateParams(config, nullptr, false, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "final levels");
    }

    NKikimrSchemeOp::TTableDescription MakeTieringPolicyTable() {
        NKikimrSchemeOp::TTableDescription table;
        table.SetName("Table");
        for (const auto& [id, name, type] : {
                std::tuple{1u, "key", "Uint64"},
                std::tuple{2u, "created", "Timestamp"},
                std::tuple{3u, "updated", "Timestamp"}}) {
            auto* column = table.AddColumns();
            column->SetId(id);
            column->SetName(name);
            column->SetType(type);
        }
        table.AddKeyColumnNames("key");
        auto& config = *table.MutablePartitionConfig();
        for (const auto& [id, name] : {std::pair{42u, "warm"}, std::pair{7u, "archive"}}) {
            auto* tier = config.AddTiers()->MutableFamily();
            tier->SetId(id);
            tier->SetName(name);
        }
        auto& policy = *config.MutableTieringPolicy();
        policy.SetColumnName("created");
        for (const auto& [name, seconds] : {std::pair{"archive", 604800u}, std::pair{"warm", 86400u}}) {
            auto* rule = policy.AddRules();
            rule->SetTierName(name);
            auto* range = rule->AddRanges();
            range->MutableTo()->SetRelativeOffsetUs(TDuration::Seconds(seconds).MicroSeconds());
            range->SetToInclusive(true);
        }
        return table;
    }

    struct TTieringPolicyTestEnv {
        TTestBasicRuntime Runtime;
        TTestEnv Env{Runtime};
        TSubDomainInfo Domain;
        TSchemeLimits Limits;
        TString Error;
        bool Enabled = true;

        TTableInfo::TAlterDataPtr Prepare(NKikimrSchemeOp::TTableDescription table,
                TTableInfo::TPtr source = nullptr) {
            Error.clear();
            Runtime.GetAppData().FeatureFlags.SetEnableDataTiering(Enabled);
            const auto& config = table.GetPartitionConfig();
            const bool tieringPolicySpecified = config.HasTieringPolicy();
            const auto sourceConfig = source ? source->PartitionConfig()
                : TPartitionConfigMerger::DefaultConfig(&Runtime.GetAppData(), std::nullopt);
            NKikimrSchemeOp::TPartitionConfig compiled;
            if (!TPartitionConfigMerger::ApplyChanges(compiled, sourceConfig, config,
                    table.GetColumns(), &Runtime.GetAppData(), false, Error)) {
                return nullptr;
            }
            const bool valid = source
                ? TPartitionConfigMerger::VerifyAlterParams(sourceConfig, compiled, &Runtime.GetAppData(), false, Error)
                : TPartitionConfigMerger::VerifyCreateParams(compiled, &Runtime.GetAppData(), false, Error);
            if (!valid) {
                return nullptr;
            }
            table.MutablePartitionConfig()->CopyFrom(compiled);
            return PrepareCompiled(std::move(table), source, tieringPolicySpecified);
        }

        TTableInfo::TAlterDataPtr PrepareCompiled(NKikimrSchemeOp::TTableDescription table,
                TTableInfo::TPtr source = nullptr, bool tieringPolicySpecified = false) {
            Error.clear();
            TTableInfo::TCreateAlterDataFeatureFlags flags{};
            flags.EnableDataTiering = Enabled;
            return TTableInfo::CreateAlterData(source, table, *Runtime.GetAppData().TypeRegistry,
                Limits, Domain, flags, Error, {}, false, tieringPolicySpecified);
        }
    };

    Y_UNIT_TEST(NamedTiersUseTheFamilyIdAllocatorWithSeparateNames) {
        TTieringPolicyTestEnv env;
        auto table = MakeTieringPolicyTable();
        auto& config = *table.MutablePartitionConfig();
        auto* defaultFamily = config.AddColumnFamilies();
        defaultFamily->SetId(0);
        defaultFamily->MutableStorageConfig();
        config.MutableTiers(1)->MutableFamily()->ClearId();
        config.AddColumnFamilies()->SetName("warm");
        table.MutableColumns(2)->SetFamilyName("warm");

        NKikimrSchemeOp::TPartitionConfig expectedFamilies;
        expectedFamilies.AddColumnFamilies()->SetId(0);
        TColumnFamiliesMerger allocator(expectedFamilies, 42);
        TString error;
        auto* ordinary = allocator.AddOrGet("warm", error);
        UNIT_ASSERT_C(ordinary, error);
        const ui32 ordinaryId = ordinary->GetId();
        auto* archive = allocator.AddOrGet("archive", error);
        UNIT_ASSERT_C(archive, error);
        const ui32 archiveId = archive->GetId();

        auto prepared = env.Prepare(table);
        UNIT_ASSERT_C(prepared, env.Error);
        const auto& compiled = prepared->PartitionConfigFull();
        const auto* family = FindIfPtr(compiled.GetColumnFamilies(),
            [](const auto& value) { return value.GetName() == "warm"; });
        UNIT_ASSERT(family);
        UNIT_ASSERT_VALUES_EQUAL(family->GetId(), ordinaryId);
        UNIT_ASSERT(!family->GetIsNamedTier());
        UNIT_ASSERT_VALUES_EQUAL(compiled.GetTiers(0).GetFamily().GetId(), 42u);
        UNIT_ASSERT_VALUES_EQUAL(compiled.GetTiers(0).GetFamily().GetName(), "warm");
        UNIT_ASSERT_VALUES_EQUAL(compiled.GetTiers(1).GetFamily().GetId(), archiveId);
        UNIT_ASSERT_UNEQUAL(ordinaryId, 42u);
        UNIT_ASSERT_VALUES_EQUAL(prepared->Columns.at(3).Family, ordinaryId);

        TTableInfo::TPtr source(new TTableInfo(std::move(*prepared)));
        NKikimrSchemeOp::TTableDescription alter;
        alter.SetName("Table");
        alter.MutablePartitionConfig()->AddColumnFamilies()->SetName("archive");
        const auto changed = env.Prepare(alter, source);
        UNIT_ASSERT_C(changed, env.Error);
        const auto* otherFamily = FindIfPtr(changed->PartitionConfigFull().GetColumnFamilies(),
            [](const auto& value) { return value.GetName() == "archive"; });
        UNIT_ASSERT(otherFamily);
        UNIT_ASSERT_UNEQUAL(otherFamily->GetId(), archiveId);
        UNIT_ASSERT_VALUES_EQUAL(changed->PartitionConfigFull().GetTiers(1).GetFamily().GetId(), archiveId);
    }

    Y_UNIT_TEST(NamedTierFamilyPreservesSettingsOnPartialAlter) {
        TTieringPolicyTestEnv env;
        auto& flags = env.Runtime.GetAppData().FeatureFlags;
        flags.SetEnableRowTableZstdCompression(true);
        flags.SetEnableTableCacheModes(true);
        auto table = MakeTieringPolicyTable();
        auto* defaultFamily = table.MutablePartitionConfig()->AddColumnFamilies();
        defaultFamily->SetId(0);
        defaultFamily->MutableStorageConfig();
        auto* warm = table.MutablePartitionConfig()->MutableTiers(0)->MutableFamily();
        warm->SetColumnCodec(NKikimrSchemeOp::ColumnCodecZSTD);
        warm->SetColumnCodecLevel(4);
        warm->SetColumnCacheMode(NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
        warm->MutableStorageConfig()->MutableData()->SetPreferredPoolKind("pool-kind-1");
        warm->MutableStorageConfig()->MutableExternal()->SetPreferredPoolKind("pool-kind-2");

        auto prepared = env.Prepare(table);
        UNIT_ASSERT_C(prepared, env.Error);
        auto expected = prepared->PartitionConfigFull().GetTiers(0).GetFamily();
        UNIT_ASSERT(expected.GetIsNamedTier());
        UNIT_ASSERT(expected.GetKeyIndexInDescriptor());
        UNIT_ASSERT(expected.GetGroupIndexesInDescriptor());
        TTableInfo::TPtr source(new TTableInfo(std::move(*prepared)));

        NKikimrSchemeOp::TTableDescription alter;
        alter.SetName("Table");
        auto* update = alter.MutablePartitionConfig()->AddTiers()->MutableFamily();
        update->SetName("warm");
        update->MutableStorageConfig()->MutableData()->SetPreferredPoolKind("pool-kind-3");
        expected.MutableStorageConfig()->MutableData()->SetPreferredPoolKind("pool-kind-3");
        auto changed = env.Prepare(alter, source);
        UNIT_ASSERT_C(changed, env.Error);
        UNIT_ASSERT_VALUES_EQUAL(changed->PartitionConfigFull().GetTiers(0).GetFamily().DebugString(),
            expected.DebugString());

        source->PrepareAlter(changed);
        source->FinishAlter();
        update->ClearStorageConfig();
        update->SetColumnCodec(NKikimrSchemeOp::ColumnCodecLZ4);
        expected.SetColumnCodec(NKikimrSchemeOp::ColumnCodecLZ4);
        expected.ClearColumnCodecLevel();
        changed = env.Prepare(alter, source);
        UNIT_ASSERT_C(changed, env.Error);
        UNIT_ASSERT_VALUES_EQUAL(changed->PartitionConfigFull().GetTiers(0).GetFamily().DebugString(),
            expected.DebugString());
    }

    Y_UNIT_TEST_FLAG(DefaultTierCodecMergingIsOrderIndependent, CodecThroughTier) {
        using namespace NKikimrSchemeOp;
        TTieringPolicyTestEnv env;
        env.Runtime.GetAppData().FeatureFlags.SetEnableRowTableZstdCompression(true);
        auto table = MakeTieringPolicyTable();
        auto* config = table.MutablePartitionConfig();
        config->ClearTiers();
        config->ClearTieringPolicy();
        auto* originalFamily = config->AddColumnFamilies();
        originalFamily->SetId(0);
        originalFamily->SetColumnCodec(ColumnCodecZSTD);
        originalFamily->SetColumnCodecLevel(7);
        originalFamily->SetColumnCache(ColumnCacheEver);
        originalFamily->MutableStorageConfig()->MutableExternal()->SetPreferredPoolKind("external-pool");
        auto prepared = env.Prepare(table);
        UNIT_ASSERT_C(prepared, env.Error);
        TTableInfo::TPtr source(new TTableInfo(std::move(*prepared)));
        auto lz4Table = table;
        lz4Table.MutablePartitionConfig()->MutableColumnFamilies(0)->SetColumnCodec(ColumnCodecLZ4);
        lz4Table.MutablePartitionConfig()->MutableColumnFamilies(0)->ClearColumnCodecLevel();
        prepared = env.Prepare(lz4Table);
        UNIT_ASSERT_C(prepared, env.Error);
        TTableInfo::TPtr lz4Source(new TTableInfo(std::move(*prepared)));

        enum class ECase {
            SplitLz4, CombinedLz4, SplitZstd, CombinedZstd, InheritedLevel,
            CodecConflict, LevelConflict, InvalidLevel, MissingCodec,
        };
        for (const bool alter : {false, true}) {
            for (const auto test : {ECase::SplitLz4, ECase::CombinedLz4, ECase::SplitZstd,
                    ECase::CombinedZstd, ECase::InheritedLevel, ECase::CodecConflict,
                    ECase::LevelConflict, ECase::InvalidLevel, ECase::MissingCodec}) {
                auto request = alter ? TTableDescription{} : table;
                request.SetName("Table");
                auto* changes = request.MutablePartitionConfig();
                auto* family = alter ? changes->AddColumnFamilies() : changes->MutableColumnFamilies(0);
                family->SetId(0);
                family->ClearColumnCodec();
                family->ClearColumnCodecLevel();
                auto* tier = changes->AddTiers()->MutableFamily();
                tier->SetName("default");
                tier->MutableStorageConfig()->MutableData()->SetPreferredPoolKind("data-pool");
                auto* codec = CodecThroughTier ? tier : family;
                auto* level = CodecThroughTier ? family : tier;
                EColumnCodec expectedCodec = ColumnCodecLZ4;
                const char* expectedError = nullptr;
                switch (test) {
                    case ECase::SplitLz4:
                        codec->SetColumnCodec(ColumnCodecLZ4);
                        level->SetColumnCodecLevel(4);
                        break;
                    case ECase::CombinedLz4:
                        codec->SetColumnCodec(ColumnCodecLZ4);
                        codec->SetColumnCodecLevel(4);
                        break;
                    case ECase::SplitZstd:
                        codec->SetColumnCodec(ColumnCodecZSTD);
                        level->SetColumnCodecLevel(4);
                        expectedCodec = ColumnCodecZSTD;
                        break;
                    case ECase::CombinedZstd:
                        codec->SetColumnCodec(ColumnCodecZSTD);
                        codec->SetColumnCodecLevel(4);
                        expectedCodec = ColumnCodecZSTD;
                        break;
                    case ECase::InheritedLevel:
                        codec->SetColumnCodec(ColumnCodecLZ4);
                        break;
                    case ECase::CodecConflict:
                        codec->SetColumnCodec(ColumnCodecZSTD);
                        level->SetColumnCodec(ColumnCodecLZ4);
                        expectedError = "Conflicting settings for the default tier and the default column family";
                        break;
                    case ECase::LevelConflict:
                        codec->SetColumnCodec(ColumnCodecZSTD);
                        family->SetColumnCodecLevel(4);
                        tier->SetColumnCodecLevel(5);
                        expectedError = "Conflicting settings for the default tier and the default column family";
                        break;
                    case ECase::InvalidLevel:
                        codec->SetColumnCodec(ColumnCodecZSTD);
                        level->SetColumnCodecLevel(-1);
                        expectedError = "COMPRESSION_LEVEL for ZSTD must be in range";
                        break;
                    case ECase::MissingCodec:
                        level->SetColumnCodecLevel(4);
                        expectedError = "COMPRESSION_LEVEL is supported only for ZSTD compression";
                        break;
                }
                const TTableInfo::TPtr previous = alter
                    ? (test == ECase::MissingCodec ? lz4Source : source) : TTableInfo::TPtr{};
                const TString original = previous ? previous->PartitionConfig().SerializeAsString() : TString();
                const auto result = env.Prepare(request, previous);
                if (expectedError) {
                    UNIT_ASSERT(!result);
                    UNIT_ASSERT_STRING_CONTAINS(env.Error, expectedError);
                } else {
                    UNIT_ASSERT_C(result, env.Error);
                    const auto* merged = FindIfPtr(result->PartitionConfigFull().GetColumnFamilies(),
                        [](const auto& value) { return value.GetId() == 0; });
                    UNIT_ASSERT(merged);
                    UNIT_ASSERT_VALUES_EQUAL(ui32(merged->GetColumnCodec()), ui32(expectedCodec));
                    UNIT_ASSERT_VALUES_EQUAL(merged->HasColumnCodecLevel(), expectedCodec == ColumnCodecZSTD);
                    if (expectedCodec == ColumnCodecZSTD) {
                        UNIT_ASSERT_VALUES_EQUAL(merged->GetColumnCodecLevel(), 4);
                    }
                    UNIT_ASSERT_VALUES_EQUAL(ui32(merged->GetColumnCache()), ui32(ColumnCacheEver));
                    UNIT_ASSERT_VALUES_EQUAL(merged->GetStorageConfig().GetExternal().GetPreferredPoolKind(), "external-pool");
                    UNIT_ASSERT_VALUES_EQUAL(merged->GetStorageConfig().GetData().GetPreferredPoolKind(), "data-pool");
                }
                if (previous) {
                    UNIT_ASSERT_VALUES_EQUAL(previous->PartitionConfig().SerializeAsString(), original);
                }
            }
        }
    }

    Y_UNIT_TEST(OrdinaryFamiliesCannotUseTheNamedTierMarker) {
        TTieringPolicyTestEnv env;
        auto table = MakeTieringPolicyTable();
        auto* family = table.MutablePartitionConfig()->AddColumnFamilies();
        family->SetName("service");
        family->SetIsNamedTier(true);
        UNIT_ASSERT(!env.Prepare(table));
    }

    Y_UNIT_TEST(MaxTiersLimitsCreateAndAlter) {
        TTieringPolicyTestEnv env;
        const auto limit = env.Limits.MaxTiers;
        UNIT_ASSERT_VALUES_EQUAL(limit, 36u);
        auto table = MakeTieringPolicyTable();
        for (ui32 index = table.GetPartitionConfig().TiersSize(); index < limit; ++index) {
            auto* tier = table.MutablePartitionConfig()->AddTiers()->MutableFamily();
            tier->SetName(TStringBuilder() << "tier" << index);
            tier->SetId(100 + index);
        }
        auto prepared = env.Prepare(table);
        UNIT_ASSERT_C(prepared, env.Error);
        UNIT_ASSERT_VALUES_EQUAL(prepared->PartitionConfigFull().TiersSize(), limit);
        TTableInfo::TPtr source(new TTableInfo(std::move(*prepared)));
        const auto original = source->PartitionConfig().SerializeAsString();

        auto tooMany = table;
        auto* extra = tooMany.MutablePartitionConfig()->AddTiers()->MutableFamily();
        extra->SetName("extra");
        extra->SetId(999);
        UNIT_ASSERT(!env.Prepare(tooMany));
        UNIT_ASSERT_STRING_CONTAINS(env.Error, "Too many tiers");

        NKikimrSchemeOp::TTableDescription alter;
        alter.SetName("Table");
        alter.MutablePartitionConfig()->AddTiers()->MutableFamily()->CopyFrom(*extra);
        UNIT_ASSERT(!env.Prepare(alter, source));
        UNIT_ASSERT_STRING_CONTAINS(env.Error, "Too many tiers");
        UNIT_ASSERT_VALUES_EQUAL(source->PartitionConfig().SerializeAsString(), original);

        alter.MutablePartitionConfig()->ClearTiers();
        auto* existing = alter.MutablePartitionConfig()->AddTiers()->MutableFamily();
        existing->SetId(7);
        existing->SetColumnCodec(NKikimrSchemeOp::ColumnCodecLZ4);
        const auto changed = env.Prepare(alter, source);
        UNIT_ASSERT_C(changed, env.Error);
        UNIT_ASSERT_VALUES_EQUAL(changed->PartitionConfigFull().TiersSize(), limit);
        const auto& archive = changed->PartitionConfigFull().GetTiers(1).GetFamily();
        UNIT_ASSERT_VALUES_EQUAL(archive.GetId(), 7u);
        UNIT_ASSERT_VALUES_EQUAL(archive.GetName(), "archive");
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(archive.GetColumnCodec()),
            static_cast<int>(NKikimrSchemeOp::ColumnCodecLZ4));

        alter.MutablePartitionConfig()->ClearTiers();
        auto* defaultTier = alter.MutablePartitionConfig()->AddTiers()->MutableFamily();
        defaultTier->SetId(0);
        defaultTier->SetColumnCodec(NKikimrSchemeOp::ColumnCodecLZ4);
        const auto defaultChanged = env.Prepare(alter, source);
        UNIT_ASSERT_C(defaultChanged, env.Error);
        UNIT_ASSERT_VALUES_EQUAL(defaultChanged->PartitionConfigFull().TiersSize(), limit);

        env.Limits.MaxTiers = 0;
        table.MutablePartitionConfig()->ClearTiers();
        table.MutablePartitionConfig()->ClearTieringPolicy();
        table.MutablePartitionConfig()->AddTiers()->MutableFamily()->CopyFrom(*defaultTier);
        const auto onlyDefault = env.Prepare(table);
        UNIT_ASSERT_C(onlyDefault, env.Error);
        UNIT_ASSERT_VALUES_EQUAL(onlyDefault->PartitionConfigFull().TiersSize(), 0);
        table.MutablePartitionConfig()->AddTiers()->MutableFamily()->SetName("new");
        UNIT_ASSERT(!env.Prepare(table));
        UNIT_ASSERT_STRING_CONTAINS(env.Error, "Too many tiers");
    }

    Y_UNIT_TEST(MaxTiersIsInheritedAndCannotBeOverwrittenByLimitUpdates) {
        const NKikimrSubDomains::TSchemeLimits empty;
        UNIT_ASSERT_VALUES_EQUAL(TSchemeLimits::FromProto(empty).MaxTiers, 36u);

        TSchemeLimits limits;
        limits.MaxTiers = 5;
        limits.MaxTableColumns = 123;
        const auto proto = limits.AsProto();
        UNIT_ASSERT(proto.HasMaxTiers());
        UNIT_ASSERT_VALUES_EQUAL(proto.GetMaxTiers(), 5u);
        auto restored = TSchemeLimits::FromProto(proto);
        UNIT_ASSERT_VALUES_EQUAL(restored.AsProto().DebugString(), proto.DebugString());

        NKikimrSubDomains::TSchemeLimits update;
        update.SetMaxTableColumns(321);
        restored.MergeFromProto(update);
        UNIT_ASSERT_VALUES_EQUAL(restored.MaxTiers, 5u);
        UNIT_ASSERT_VALUES_EQUAL(restored.MaxTableColumns, 321u);

        update.SetMaxTiers(7);
        update.SetMaxTableColumns(456);
        restored.MergeFromProto(update);
        UNIT_ASSERT_VALUES_EQUAL(restored.MaxTiers, 5u);
        UNIT_ASSERT_VALUES_EQUAL(restored.MaxTableColumns, 456u);
    }

    Y_UNIT_TEST(TieringRuleLimitFollowsMaxTiersOnCreateAndAlter) {
        const auto makeTable = [](ui32 ruleCount) {
            auto table = MakeTieringPolicyTable();
            auto* policy = table.MutablePartitionConfig()->MutableTieringPolicy();
            policy->ClearRules();
            for (ui32 index = 0; index < ruleCount; ++index) {
                auto* rule = policy->AddRules();
                rule->SetTierName("warm");
                auto* range = rule->AddRanges();
                range->MutableFrom()->SetAbsoluteMicros(2 * index);
                range->MutableTo()->SetAbsoluteMicros(2 * index + 1);
            }
            return table;
        };

        for (const ui32 maxTiers : {2u, 36u}) {
            TTieringPolicyTestEnv env;
            env.Limits.MaxTiers = maxTiers;
            const ui32 ruleLimit = maxTiers + 1;
            auto prepared = env.Prepare(makeTable(ruleLimit));
            UNIT_ASSERT_C(prepared, env.Error);
            UNIT_ASSERT_VALUES_EQUAL(prepared->PartitionConfigFull().GetTieringPolicy().RulesSize(), ruleLimit);
            TTableInfo::TPtr source(new TTableInfo(std::move(*prepared)));
            const auto original = source->PartitionConfig().SerializeAsString();

            auto tooMany = makeTable(ruleLimit + 1);
            const TString expectedError = TStringBuilder() << "Too many tiering rules: requested: "
                << ruleLimit + 1 << ". Limit: " << ruleLimit;
            UNIT_ASSERT(!env.Prepare(tooMany));
            UNIT_ASSERT_VALUES_EQUAL(env.Error, expectedError);

            NKikimrSchemeOp::TTableDescription alter;
            alter.SetName("Table");
            auto* policy = alter.MutablePartitionConfig()->MutableTieringPolicy();
            policy->CopyFrom(tooMany.GetPartitionConfig().GetTieringPolicy());
            // The size check must precede parsing and validating the ranges.
            policy->MutableRules(0)->MutableRanges(0)->MutableFrom()->Clear();
            UNIT_ASSERT(!env.Prepare(alter, source));
            UNIT_ASSERT_VALUES_EQUAL(env.Error, expectedError);
            UNIT_ASSERT_VALUES_EQUAL(source->PartitionConfig().SerializeAsString(), original);

            alter.ClearPartitionConfig();
            auto* column = alter.AddColumns();
            column->SetName("extra");
            column->SetType("Utf8");
            const auto changed = env.Prepare(alter, source);
            UNIT_ASSERT_C(changed, env.Error);
            UNIT_ASSERT_VALUES_EQUAL(changed->PartitionConfigFull().GetTieringPolicy().DebugString(),
                source->PartitionConfig().GetTieringPolicy().DebugString());
        }
    }

    Y_UNIT_TEST(TtlRuleLimitIncludesDeleteAction) {
        const auto makeTable = [](ui32 moveCount) {
            auto table = MakeTieringPolicyTable();
            table.MutablePartitionConfig()->ClearTieringPolicy();
            auto* ttl = table.MutableTTLSettings()->MutableEnabled();
            ttl->SetColumnName("created");
            for (ui32 index = 0; index < moveCount; ++index) {
                auto* move = ttl->AddTiers();
                move->SetApplyAfterSeconds(3600 * (index + 1));
                move->MutableMoveToTier()->SetTierName(index % 2 ? "archive" : "warm");
            }
            auto* deletion = ttl->AddTiers();
            deletion->SetApplyAfterSeconds(3600 * (moveCount + 1));
            deletion->MutableDelete();
            return table;
        };

        TTieringPolicyTestEnv env;
        env.Limits.MaxTiers = 2;
        auto prepared = env.Prepare(makeTable(2));
        UNIT_ASSERT_C(prepared, env.Error);
        UNIT_ASSERT_VALUES_EQUAL(prepared->TableDescriptionFull->GetTTLSettings().GetEnabled().TiersSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(prepared->PartitionConfigFull().GetTieringPolicy().RulesSize(), 2);
        TTableInfo::TPtr source(new TTableInfo(std::move(*prepared)));
        const auto originalPolicy = source->PartitionConfig().SerializeAsString();
        const auto originalTtl = source->TTLSettings().SerializeAsString();

        // A repeated destination is valid, but the total action count is bounded.
        const auto tooMany = makeTable(3);
        UNIT_ASSERT(!env.Prepare(tooMany));
        UNIT_ASSERT_VALUES_EQUAL(env.Error, "Too many TTL rules: requested: 4. Limit: 3");

        NKikimrSchemeOp::TTableDescription alter;
        alter.SetName("Table");
        alter.MutableTTLSettings()->CopyFrom(tooMany.GetTTLSettings());
        UNIT_ASSERT(!env.Prepare(alter, source));
        UNIT_ASSERT_VALUES_EQUAL(env.Error, "Too many TTL rules: requested: 4. Limit: 3");
        UNIT_ASSERT_VALUES_EQUAL(source->PartitionConfig().SerializeAsString(), originalPolicy);
        UNIT_ASSERT_VALUES_EQUAL(source->TTLSettings().SerializeAsString(), originalTtl);

        env.Limits.MaxTiers = 0;
        auto onlyDeletion = makeTable(0);
        onlyDeletion.MutablePartitionConfig()->ClearTiers();
        const auto deletionOnly = env.Prepare(onlyDeletion);
        UNIT_ASSERT_C(deletionOnly, env.Error);
        UNIT_ASSERT_VALUES_EQUAL(deletionOnly->TableDescriptionFull->GetTTLSettings().GetEnabled().TiersSize(), 1);
        UNIT_ASSERT(!deletionOnly->PartitionConfigFull().HasTieringPolicy());
    }

    Y_UNIT_TEST(TieringPolicyResolvesRelativeNames) {
        TTieringPolicyTestEnv env;
        const auto prepared = env.Prepare(MakeTieringPolicyTable());
        UNIT_ASSERT_C(prepared, env.Error);
        const auto& policy = prepared->PartitionConfigFull().GetTieringPolicy();
        UNIT_ASSERT_VALUES_EQUAL(policy.GetColumnTag(), 2u);
        UNIT_ASSERT(!policy.HasColumnName());
        UNIT_ASSERT_VALUES_EQUAL(policy.RulesSize(), 2);
        for (const auto& [index, tierId, seconds] : {
                std::tuple{0u, 7u, 604800u}, std::tuple{1u, 42u, 86400u}}) {
            const auto& rule = policy.GetRules(index);
            UNIT_ASSERT_VALUES_EQUAL(rule.GetTierId(), tierId);
            UNIT_ASSERT(!rule.HasTierName());
            UNIT_ASSERT_VALUES_EQUAL(rule.RangesSize(), 1);
            const auto& range = rule.GetRanges(0);
            UNIT_ASSERT(!range.HasFrom());
            UNIT_ASSERT_VALUES_EQUAL(range.GetTo().GetRelativeOffsetUs(), TDuration::Seconds(seconds).MicroSeconds());
            UNIT_ASSERT(range.GetToInclusive());
        }
    }

    Y_UNIT_TEST(TieringPolicyResolvesAbsoluteNamesAndPreservesBounds) {
        TTieringPolicyTestEnv env;
        auto table = MakeTieringPolicyTable();
        auto& input = *table.MutablePartitionConfig()->MutableTieringPolicy();
        input.SetColumnName("updated");
        auto* older = input.MutableRules(0)->MutableRanges(0);
        older->MutableFrom()->SetAbsoluteMicros(-1000000);
        older->MutableTo()->SetAbsoluteMicros(0);
        older->SetToInclusive(false);
        auto* newer = input.MutableRules(1)->MutableRanges(0);
        newer->MutableFrom()->SetAbsoluteMicros(0);
        newer->MutableTo()->SetAbsoluteMicros(2000000);
        newer->SetToInclusive(true);

        const auto prepared = env.Prepare(table);
        UNIT_ASSERT_C(prepared, env.Error);
        const auto& actual = prepared->PartitionConfigFull().GetTieringPolicy();
        auto expected = input;
        expected.ClearColumnName();
        expected.SetColumnTag(3);
        expected.MutableRules(0)->ClearTierName();
        expected.MutableRules(0)->SetTierId(7);
        expected.MutableRules(1)->ClearTierName();
        expected.MutableRules(1)->SetTierId(42);
        UNIT_ASSERT_VALUES_EQUAL(actual.DebugString(), expected.DebugString());
    }

    Y_UNIT_TEST(TieringPolicyRejectsMalformedRangesAndReferences) {
        TTieringPolicyTestEnv env;
        TVector<std::pair<TString, NKikimrSchemeOp::TTableDescription>> cases;
        auto addCase = [&](const TString& name, auto change) {
            auto table = MakeTieringPolicyTable();
            change(table);
            cases.emplace_back(name, std::move(table));
        };
        addCase("missing bound value", [](auto& table) {
            table.MutablePartitionConfig()->MutableTieringPolicy()->MutableRules(0)->MutableRanges(0)->MutableFrom();
        });
        addCase("unbounded range", [](auto& table) {
            table.MutablePartitionConfig()->MutableTieringPolicy()->MutableRules(0)->MutableRanges(0)->ClearTo();
        });
        addCase("empty rule", [](auto& table) {
            table.MutablePartitionConfig()->MutableTieringPolicy()->MutableRules(0)->ClearRanges();
        });
        addCase("empty policy", [](auto& table) {
            table.MutablePartitionConfig()->MutableTieringPolicy()->ClearRules();
        });
        addCase("mixed relative and absolute ranges", [](auto& table) {
            table.MutablePartitionConfig()->MutableTieringPolicy()->MutableRules(0)->MutableRanges(0)->MutableTo()->SetAbsoluteMicros(0);
        });
        addCase("relative offsets in the wrong order", [](auto& table) {
            table.MutablePartitionConfig()->MutableTieringPolicy()->MutableRules(0)->MutableRanges(0)->MutableTo()->SetRelativeOffsetUs(1);
        });
        addCase("exclusive relative upper bound", [](auto& table) {
            table.MutablePartitionConfig()->MutableTieringPolicy()->MutableRules(0)->MutableRanges(0)->SetToInclusive(false);
        });
        addCase("overlapping absolute ranges", [](auto& table) {
            for (auto& rule : *table.MutablePartitionConfig()->MutableTieringPolicy()->MutableRules()) {
                auto* range = rule.MutableRanges(0);
                range->MutableFrom()->SetAbsoluteMicros(0);
                range->MutableTo()->SetAbsoluteMicros(1000000);
            }
        });
        addCase("unknown column name", [](auto& table) {
            table.MutablePartitionConfig()->MutableTieringPolicy()->SetColumnName("missing");
        });
        addCase("unknown column id", [](auto& table) {
            auto* policy = table.MutablePartitionConfig()->MutableTieringPolicy();
            policy->ClearColumnName();
            policy->SetColumnTag(999);
        });
        addCase("mismatched column name and id", [](auto& table) {
            table.MutablePartitionConfig()->MutableTieringPolicy()->SetColumnTag(3);
        });
        addCase("unsupported column type", [](auto& table) {
            table.MutableColumns(1)->SetType("String");
        });
        addCase("numeric column without a unit", [](auto& table) {
            table.MutableColumns(1)->SetType("Uint64");
        });
        addCase("unit on a timestamp column", [](auto& table) {
            table.MutablePartitionConfig()->MutableTieringPolicy()->SetUnit(NKikimrSchemeOp::TTTLSettings::UNIT_SECONDS);
        });
        addCase("unknown tier name", [](auto& table) {
            table.MutablePartitionConfig()->MutableTieringPolicy()->MutableRules(0)->SetTierName("missing");
        });
        addCase("mismatched tier name and id", [](auto& table) {
            table.MutablePartitionConfig()->MutableTieringPolicy()->MutableRules(0)->SetTierId(42);
        });
        addCase("default tier", [](auto& table) {
            table.MutablePartitionConfig()->MutableTieringPolicy()->MutableRules(0)->SetTierName("default");
        });
        addCase("invalid tier id", [](auto& table) {
            auto* rule = table.MutablePartitionConfig()->MutableTieringPolicy()->MutableRules(0);
            rule->ClearTierName();
            rule->SetTierId(Max<ui32>());
        });
        for (const auto& [name, table] : cases) {
            UNIT_ASSERT_C(!env.Prepare(table), name);
            UNIT_ASSERT_C(!env.Error.empty(), name);
        }
    }

    Y_UNIT_TEST(TieringPolicyAcceptsNumericUnitsAndRejectsOrdinaryFamilyTargets) {
        TTieringPolicyTestEnv env;
        auto table = MakeTieringPolicyTable();
        table.MutableColumns(1)->SetType("Uint64");
        auto* policy = table.MutablePartitionConfig()->MutableTieringPolicy();
        policy->SetUnit(NKikimrSchemeOp::TTTLSettings::UNIT_MICROSECONDS);
        const auto prepared = env.Prepare(table);
        UNIT_ASSERT_C(prepared, env.Error);
        UNIT_ASSERT_VALUES_EQUAL(prepared->PartitionConfigFull().GetTieringPolicy().GetUnit(),
            NKikimrSchemeOp::TTTLSettings::UNIT_MICROSECONDS);

        table.MutablePartitionConfig()->CopyFrom(prepared->PartitionConfigFull());
        auto* family = table.MutablePartitionConfig()->AddColumnFamilies();
        family->SetId(99);
        family->SetName("ordinary");
        AppendCompactionTierGeneration(*table.MutablePartitionConfig(), 99);
        table.MutablePartitionConfig()->MutableTieringPolicy()->MutableRules(0)->SetTierId(99);
        UNIT_ASSERT(!env.PrepareCompiled(table));
        UNIT_ASSERT(!env.Error.empty());
    }

    Y_UNIT_TEST(TieringPolicyRequiresBoundGenerations) {
        TTieringPolicyTestEnv env;
        auto table = MakeTieringPolicyTable();
        const auto prepared = env.Prepare(table);
        UNIT_ASSERT_C(prepared, env.Error);
        table.MutablePartitionConfig()->CopyFrom(prepared->PartitionConfigFull());
        auto* policy = table.MutablePartitionConfig()->MutableCompactionPolicy();
        policy->MutableGeneration()->RemoveLast();
        UNIT_ASSERT(!env.PrepareCompiled(table));
        UNIT_ASSERT(!env.Error.empty());
    }

    Y_UNIT_TEST(TieringPolicyPreservesOmittedAndRejectedPolicies) {
        TTieringPolicyTestEnv env;
        auto prepared = env.Prepare(MakeTieringPolicyTable());
        UNIT_ASSERT_C(prepared, env.Error);
        TTableInfo::TPtr source(new TTableInfo(std::move(*prepared)));
        const TString savedConfig = source->PartitionConfig().SerializeAsString();

        NKikimrSchemeOp::TTableDescription alter;
        alter.SetName("Table");
        auto* column = alter.AddColumns();
        column->SetName("extra");
        column->SetType("Uint64");
        // Disabling new cooling must still allow unrelated schema changes.
        env.Enabled = false;
        const auto unchanged = env.Prepare(alter, source);
        UNIT_ASSERT_C(unchanged, env.Error);
        UNIT_ASSERT_VALUES_EQUAL(unchanged->PartitionConfigFull().GetTieringPolicy().DebugString(),
            source->PartitionConfig().GetTieringPolicy().DebugString());

        env.Enabled = true;
        auto* invalid = alter.MutablePartitionConfig()->MutableTieringPolicy();
        invalid->CopyFrom(source->PartitionConfig().GetTieringPolicy());
        invalid->SetColumnTag(999);
        UNIT_ASSERT(!env.Prepare(alter, source));
        UNIT_ASSERT(!env.Error.empty());
        UNIT_ASSERT_VALUES_EQUAL(source->PartitionConfig().SerializeAsString(), savedConfig);
    }

    Y_UNIT_TEST(TieringPolicyRequiresFeatureFlag) {
        TTieringPolicyTestEnv env;
        auto table = MakeTieringPolicyTable();
        const auto prepared = env.Prepare(table);
        UNIT_ASSERT_C(prepared, env.Error);
        table.MutablePartitionConfig()->CopyFrom(prepared->PartitionConfigFull());
        env.Enabled = false;
        UNIT_ASSERT(!env.PrepareCompiled(table));
        UNIT_ASSERT_STRING_CONTAINS(env.Error, "not enabled");
    }

    Y_UNIT_TEST(TieringPolicyRejectsConflictingExplicitPolicyAndTtl) {
        TTieringPolicyTestEnv env;
        auto prepared = env.Prepare(MakeTieringPolicyTable());
        UNIT_ASSERT_C(prepared, env.Error);
        TTableInfo::TPtr source(new TTableInfo(std::move(*prepared)));
        const auto originalPolicy = source->PartitionConfig().GetTieringPolicy();

        NKikimrSchemeOp::TTableDescription alter;
        alter.SetName("Table");
        alter.MutablePartitionConfig()->MutableTieringPolicy()->CopyFrom(originalPolicy);
        auto* ttl = alter.MutableTTLSettings()->MutableEnabled();
        ttl->SetColumnName("created");
        for (const auto& [name, seconds] : {std::pair{"warm", 60u}, std::pair{"archive", 86400u}}) {
            auto* tier = ttl->AddTiers();
            tier->MutableMoveToTier()->SetTierName(name);
            tier->SetApplyAfterSeconds(seconds);
        }
        // Explicitly resending the old numeric policy still conflicts with the new TTL policy.
        UNIT_ASSERT(!env.Prepare(alter, source));
        UNIT_ASSERT_STRING_CONTAINS(env.Error, "different tiering policies");
        UNIT_ASSERT_VALUES_EQUAL(source->PartitionConfig().GetTieringPolicy().DebugString(), originalPolicy.DebugString());

        alter.MutablePartitionConfig()->ClearTieringPolicy();
        const auto replacement = env.Prepare(alter, source);
        UNIT_ASSERT_C(replacement, env.Error);
        const auto& policy = replacement->PartitionConfigFull().GetTieringPolicy();
        UNIT_ASSERT_VALUES_EQUAL(policy.GetRules(0).GetTierId(), 7u);
        UNIT_ASSERT_VALUES_EQUAL(policy.GetRules(0).GetRanges(0).GetTo().GetRelativeOffsetUs(), TDuration::Days(1).MicroSeconds());
        UNIT_ASSERT_VALUES_EQUAL(policy.GetRules(1).GetTierId(), 42u);
        UNIT_ASSERT_VALUES_EQUAL(policy.GetRules(1).GetRanges(0).GetTo().GetRelativeOffsetUs(), TDuration::Seconds(60).MicroSeconds());
    }

    Y_UNIT_TEST(ReplacingPolicyPreservesTierDefinitionsAndCompaction) {
        TTieringPolicyTestEnv env;
        auto prepared = env.Prepare(MakeTieringPolicyTable());
        UNIT_ASSERT_C(prepared, env.Error);
        TTableInfo::TPtr source(new TTableInfo(std::move(*prepared)));
        const auto saved = source->PartitionConfig().SerializeAsString();

        NKikimrSchemeOp::TTableDescription alter;
        alter.SetName("Table");
        auto& changes = *alter.MutablePartitionConfig();
        auto* policy = changes.MutableTieringPolicy();
        policy->CopyFrom(source->PartitionConfig().GetTieringPolicy());
        policy->MutableRules()->DeleteSubrange(0, 1);
        const auto replacement = env.Prepare(alter, source);
        UNIT_ASSERT_C(replacement, env.Error);
        const auto& result = replacement->PartitionConfigFull();
        UNIT_ASSERT_VALUES_EQUAL(result.TiersSize(), source->PartitionConfig().TiersSize());
        for (size_t i = 0; i < result.TiersSize(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(result.GetTiers(i).DebugString(),
                source->PartitionConfig().GetTiers(i).DebugString());
        }
        UNIT_ASSERT_VALUES_EQUAL(result.GetTieringPolicy().DebugString(), policy->DebugString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetCompactionPolicy().DebugString(),
            source->PartitionConfig().GetCompactionPolicy().DebugString());
        UNIT_ASSERT_VALUES_EQUAL(source->PartitionConfig().SerializeAsString(), saved);
    }

    Y_UNIT_TEST(DropTieringColumnUsesTheFinalPolicyAndPreservesTtlDeletion) {
        for (bool hasDelete : {false, true}) {
            TTieringPolicyTestEnv env;
            auto table = MakeTieringPolicyTable();
            table.MutablePartitionConfig()->ClearTieringPolicy();
            auto* ttl = table.MutableTTLSettings()->MutableEnabled();
            ttl->SetColumnName("created");
            auto* move = ttl->AddTiers();
            move->SetApplyAfterSeconds(3600);
            move->MutableMoveToTier()->SetTierName("warm");
            if (hasDelete) {
                auto* deletion = ttl->AddTiers();
                deletion->SetApplyAfterSeconds(7200);
                deletion->MutableDelete();
            }
            auto prepared = env.Prepare(table);
            UNIT_ASSERT_C(prepared, env.Error);
            TTableInfo::TPtr source(new TTableInfo(std::move(*prepared)));

            NKikimrSchemeOp::TTableDescription alter;
            alter.SetName("Table");
            alter.AddDropColumns()->SetName("created");
            auto* replacement = alter.MutablePartitionConfig()->MutableTieringPolicy();
            replacement->CopyFrom(source->PartitionConfig().GetTieringPolicy());
            replacement->ClearColumnTag();
            replacement->SetColumnName("updated");
            const auto altered = env.Prepare(alter, source);
            if (hasDelete) {
                // Moving the cooling policy still leaves DELETE bound to the old column.
                UNIT_ASSERT(!altered);
                UNIT_ASSERT(!env.Error.empty());
                UNIT_ASSERT(!source->Columns.at(2).IsDropped());
            } else {
                UNIT_ASSERT_C(altered, env.Error);
                const auto& policy = altered->PartitionConfigFull().GetTieringPolicy();
                UNIT_ASSERT_VALUES_EQUAL(policy.GetColumnTag(), 3u);
                UNIT_ASSERT_VALUES_EQUAL(policy.RulesSize(), 1);
                UNIT_ASSERT_VALUES_EQUAL(policy.GetRules(0).GetTierId(), 42u);
                UNIT_ASSERT(altered->Columns.at(2).IsDropped());
                UNIT_ASSERT(altered->TableDescriptionFull->GetTTLSettings().HasDisabled());
            }
        }
    }

    Y_UNIT_TEST(DisablingIndependentTtlPreservesTieringPolicy) {
        TTieringPolicyTestEnv env;
        auto table = MakeTieringPolicyTable();
        auto* ttl = table.MutableTTLSettings()->MutableEnabled();
        ttl->SetColumnName("created");
        auto* deletion = ttl->AddTiers();
        deletion->SetApplyAfterSeconds(3600);
        deletion->MutableDelete();
        auto prepared = env.Prepare(table);
        UNIT_ASSERT_C(prepared, env.Error);
        TTableInfo::TPtr source(new TTableInfo(std::move(*prepared)));
        const auto policy = source->PartitionConfig().GetTieringPolicy();
        UNIT_ASSERT(source->IsTTLEnabled());

        NKikimrSchemeOp::TTableDescription alter;
        alter.SetName("Table");
        alter.MutableTTLSettings()->MutableDisabled();
        env.Enabled = false;
        const auto changed = env.Prepare(alter, source);
        UNIT_ASSERT_C(changed, env.Error);
        UNIT_ASSERT(changed->TableDescriptionFull->GetTTLSettings().HasDisabled());
        UNIT_ASSERT_VALUES_EQUAL(changed->PartitionConfigFull().GetTieringPolicy().DebugString(), policy.DebugString());
        source->PrepareAlter(changed);
        source->FinishAlter();
        UNIT_ASSERT(!source->IsTTLEnabled());
        UNIT_ASSERT_VALUES_EQUAL(source->PartitionConfig().GetTieringPolicy().DebugString(), policy.DebugString());
    }

    Y_UNIT_TEST(CreateAndAlterRejectInvalidCompactionGenerationIds) {
        NKikimrSchemeOp::TPartitionConfig source;
        source.MutableCompactionPolicy()->CopyFrom(CompactionPolicyWithGenerationIds({0, 1, 2}));
        TString error;
        UNIT_ASSERT_C(TPartitionConfigMerger::VerifyCreateParams(source, nullptr, false, error), error);

        auto invalid = source;
        invalid.MutableCompactionPolicy()->MutableGeneration(1)->SetGenerationId(2);
        UNIT_ASSERT(!TPartitionConfigMerger::VerifyCreateParams(invalid, nullptr, false, error));
        UNIT_ASSERT_VALUES_EQUAL(error, "Compaction generation 1: expected GenerationId 1, got 2");
        error.clear();
        UNIT_ASSERT(!TPartitionConfigMerger::VerifyAlterParams(source, invalid, nullptr, false, error));
        UNIT_ASSERT_VALUES_EQUAL(error, "Compaction generation 1: expected GenerationId 1, got 2");
    }

    Y_UNIT_TEST_FLAG(VectorIndexMismatchedBuildDescriptionIsBroken, Hnsw) {
        NKikimrSchemeOp::TIndexCreationConfig config;
        if (Hnsw) {
            config.MutableVectorIndexKmeansTreeDescription();
        } else {
            config.MutableHnswIndexDescription();
        }
        const TVectorBuildRow row{Hnsw ? NKikimrSchemeOp::EIndexTypeGlobalHnsw
            : NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, config.SerializeAsString()};
        TIndexBuildInfo restored;
        TIndexBuildInfo::FillFromRow(row, &restored);
        UNIT_ASSERT(restored.IsBroken);
        UNIT_ASSERT_STRING_CONTAINS(restored.GetIssue(), "type and description do not match");
        // Querying diagnostics must not throw a second bad_variant_access.
        UNIT_ASSERT_VALUES_EQUAL(restored.GetVectorSettings().ByteSizeLong(), 0u);
    }

    Y_UNIT_TEST_FLAG(VectorIndexRoutingSettings, Hnsw) {
        TIndexBuildInfo build;
        build.IndexType = Hnsw
            ? NKikimrSchemeOp::EIndexTypeGlobalHnsw
            : NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree;
        if (Hnsw) {
            build.SpecializedIndexDescription.emplace<NKikimrSchemeOp::THnswIndexDescription>();
        } else {
            build.SpecializedIndexDescription.emplace<NKikimrSchemeOp::TVectorIndexKmeansTreeDescription>();
        }
        auto& settings = build.MutableVectorSettings();
        settings.set_levels(1);
        settings.set_clusters(Hnsw ? 1 : 2);
        auto* vector = settings.mutable_settings();
        vector->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        vector->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        vector->set_vector_dimension(2);
        if (Hnsw) {
            vector->set_m(8);
            vector->set_ef_construction(40);
            vector->set_min_rows(1);
            vector->set_delta_rows(256);
        }
        const auto original = settings.SerializeAsString();
        TString error;
        const auto routing = build.GetKMeansVectorSettings();
        UNIT_ASSERT_C(NKikimr::NKMeans::ValidateSettings(routing, error), error);
        UNIT_ASSERT_C(NKikimr::NKMeans::CreateClusters(routing, 2, error), error);
        UNIT_ASSERT_VALUES_EQUAL(build.GetVectorSettings().SerializeAsString(), original);
    }

    Y_UNIT_TEST_FLAG(VectorIndexDescriptionPersistence, Hnsw) {
        NKikimrSchemeOp::TIndexCreationConfig config;
        config.SetName("vidx");
        config.SetType(Hnsw
            ? NKikimrSchemeOp::EIndexTypeGlobalHnsw
            : NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree);
        config.AddKeyColumnNames("scope");
        config.AddKeyColumnNames("custom_embedding");
        config.AddDataColumnNames("payload");
        auto* settings = Hnsw
            ? config.MutableHnswIndexDescription()->MutableSettings()
            : config.MutableVectorIndexKmeansTreeDescription()->MutableSettings();
        settings->set_clusters(Hnsw ? 1 : 2);
        settings->set_levels(1);
        settings->set_autoupdate(false);
        auto* vector = settings->mutable_settings();
        vector->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        vector->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        vector->set_vector_dimension(128);
        if (Hnsw) {
            vector->set_min_rows(0);
            vector->set_m(24);
            vector->set_ef_construction(300);
            vector->set_delta_rows(1ULL << 40);
        }

        TString error;
        const auto index = TTableIndexInfo::Create(config, error);
        UNIT_ASSERT_C(index, error);
        const auto& altered = *index->AlterData;
        UNIT_ASSERT_VALUES_EQUAL(altered.IndexKeys.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(altered.IndexKeys.back(), "custom_embedding");
        UNIT_ASSERT_VALUES_EQUAL(altered.IndexDataColumns.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(altered.IndexDataColumns.front(), "payload");

        // The description is stored separately from the index type and keys.
        const auto serialized = altered.SerializeDescription();
        const TTableIndexInfo restored(altered.AlterVersion, altered.Type, altered.State, serialized);
        UNIT_ASSERT_VALUES_EQUAL(restored.SerializeDescription(), serialized);
        if (Hnsw) {
            UNIT_ASSERT(std::holds_alternative<NKikimrSchemeOp::THnswIndexDescription>(restored.SpecializedIndexDescription));
            const auto& description = std::get<NKikimrSchemeOp::THnswIndexDescription>(restored.SpecializedIndexDescription);
            UNIT_ASSERT_VALUES_EQUAL(description.GetSettings().SerializeAsString(), settings->SerializeAsString());
        } else {
            UNIT_ASSERT(std::holds_alternative<NKikimrSchemeOp::TVectorIndexKmeansTreeDescription>(restored.SpecializedIndexDescription));
            const auto& description = std::get<NKikimrSchemeOp::TVectorIndexKmeansTreeDescription>(restored.SpecializedIndexDescription);
            UNIT_ASSERT_VALUES_EQUAL(description.GetSettings().SerializeAsString(), settings->SerializeAsString());
        }
    }

    void VerifyDeduplicateColumnFamiliesById(
            const TString& srcProtoText,
            const TString& dstProtoText,
            const TString& posMapExpected)
    {
        NKikimrSchemeOp::TPartitionConfig config;
        bool parseOk = ::google::protobuf::TextFormat::ParseFromString(srcProtoText, &config);
        UNIT_ASSERT_C(parseOk, "Failed to parse TPartitionConfig:\n" << srcProtoText);

        auto posById = TPartitionConfigMerger::DeduplicateColumnFamiliesById(config);

        TString result;
        ::google::protobuf::TextFormat::PrintToString(config, &result);
        TString expected = StripStringLeft(dstProtoText, [](const auto* it) { return *it == '\n'; });

        UNIT_ASSERT_VALUES_EQUAL(result, expected);

        TVector<ui32> ids;
        for (const auto& kv : posById) {
            ids.push_back(kv.first);
        }
        std::sort(ids.begin(), ids.end());

        TStringBuilder posMapResult;
        posMapResult << '{';
        bool first = true;
        for (ui32 id : ids) {
            if (first) {
                first = false;
            } else {
                posMapResult << ',';
            }
            posMapResult << ' ';
            posMapResult << id << " -> " << posById[id];
        }
        posMapResult << " }";
        UNIT_ASSERT_VALUES_EQUAL(TString(posMapResult), posMapExpected);
    }

    Y_UNIT_TEST(EmptyFamilies) {
        VerifyDeduplicateColumnFamiliesById(
            R"(ColumnFamilies {
  StorageConfig {
    SysLog {
      PreferredPoolKind: "ssd"
    }
  }
}
ColumnFamilies {
}
)",
            R"(
ColumnFamilies {
  StorageConfig {
    SysLog {
      PreferredPoolKind: "ssd"
    }
  }
}
)",
        "{ 0 -> 0 }");
    }

    Y_UNIT_TEST(LostId) {
        VerifyDeduplicateColumnFamiliesById(
            R"(ColumnFamilies {
  Id: 0
  StorageConfig {
    SysLog {
      PreferredPoolKind: "ssd"
    }
  }
}
ColumnFamilies {
  StorageConfig {
    SysLog {
      PreferredPoolKind: "ssd"
    }
  }
}
ColumnFamilies {
  Id: 1
  StorageConfig {
    SysLog {
      PreferredPoolKind: "ssd"
    }
  }
}
)",
            R"(
ColumnFamilies {
  Id: 0
  StorageConfig {
    SysLog {
      PreferredPoolKind: "ssd"
    }
  }
}
ColumnFamilies {
  Id: 1
  StorageConfig {
    SysLog {
      PreferredPoolKind: "ssd"
    }
  }
}
)",
        "{ 0 -> 0, 1 -> 1 }");
    }

    Y_UNIT_TEST(DeduplicationOrder) {
        VerifyDeduplicateColumnFamiliesById(
            R"(ColumnFamilies {
  Id: 0
  StorageConfig {
    SysLog {
      PreferredPoolKind: "ssd"
    }
  }
}
ColumnFamilies {
  Id: 1
  StorageConfig {
    SysLog {
      PreferredPoolKind: "ssd"
    }
  }
}
ColumnFamilies {
  Id: 0
  StorageConfig {
    SysLog {
      PreferredPoolKind: "hdd"
    }
  }
}
)",
            R"(
ColumnFamilies {
  Id: 0
  StorageConfig {
    SysLog {
      PreferredPoolKind: "hdd"
    }
  }
}
ColumnFamilies {
  Id: 1
  StorageConfig {
    SysLog {
      PreferredPoolKind: "ssd"
    }
  }
}
)",
        "{ 0 -> 0, 1 -> 1 }");
    }

    Y_UNIT_TEST(MultipleDeduplications) {
        VerifyDeduplicateColumnFamiliesById(
            R"(ColumnFamilies {
  Id: 0
  StorageConfig {
    SysLog {
      PreferredPoolKind: "ssd"
    }
  }
}
ColumnFamilies {
  Id: 0
  StorageConfig {
    SysLog {
      PreferredPoolKind: "ssd"
    }
  }
}
ColumnFamilies {
  Id: 0
  StorageConfig {
    SysLog {
      PreferredPoolKind: "hdd"
    }
  }
}
ColumnFamilies {
  Id: 1
  StorageConfig {
    SysLog {
      PreferredPoolKind: "ssd"
    }
  }
}
ColumnFamilies {
  Id: 1
  StorageConfig {
    SysLog {
      PreferredPoolKind: "ssd"
    }
  }
}
ColumnFamilies {
  Id: 1
  StorageConfig {
    SysLog {
      PreferredPoolKind: "hdd"
    }
  }
}
)",
            R"(
ColumnFamilies {
  Id: 0
  StorageConfig {
    SysLog {
      PreferredPoolKind: "hdd"
    }
  }
}
ColumnFamilies {
  Id: 1
  StorageConfig {
    SysLog {
      PreferredPoolKind: "hdd"
    }
  }
}
)",
        "{ 0 -> 0, 1 -> 1 }");
    }

    // Helper: call ApplyChanges with minimal args (no appData, no columns)
    bool ApplyBloomChanges(
        NKikimrSchemeOp::TPartitionConfig& result,
        const NKikimrSchemeOp::TPartitionConfig& src,
        const NKikimrSchemeOp::TPartitionConfig& changes,
        TString& errDescr)
    {
        ::google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TColumnDescription> columns;
        return TPartitionConfigMerger::ApplyChanges(result, src, changes, columns, nullptr, false, errDescr);
    }

    void AddBloomPrefix(NKikimrSchemeOp::TPartitionConfig& config, ui32 prefixLen, double fpp = NKikimr::NTable::DefaultBloomFilterFpp) {
        auto* entry = config.AddByKeyFilterPrefixes();
        entry->SetPrefixLength(prefixLen);
        entry->SetFalsePositiveProbability(fpp);
    }

    Y_UNIT_TEST(BloomFilterPrefixMerge) {
        // Existing [3, 1], delta adds [1, 2] -> result should be [1, 2, 3] (merged, sorted, deduped)
        NKikimrSchemeOp::TPartitionConfig src;
        AddBloomPrefix(src, 3);
        AddBloomPrefix(src, 1);

        NKikimrSchemeOp::TPartitionConfig changes;
        AddBloomPrefix(changes, 1);
        AddBloomPrefix(changes, 2);

        NKikimrSchemeOp::TPartitionConfig result;
        TString errDescr;
        UNIT_ASSERT(ApplyBloomChanges(result, src, changes, errDescr));
        UNIT_ASSERT_VALUES_EQUAL(result.ByKeyFilterPrefixesSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(result.GetByKeyFilterPrefixes(0).GetPrefixLength(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result.GetByKeyFilterPrefixes(1).GetPrefixLength(), 2);
        UNIT_ASSERT_VALUES_EQUAL(result.GetByKeyFilterPrefixes(2).GetPrefixLength(), 3);
    }

    Y_UNIT_TEST(BloomFilterPrefixMergeFpp) {
        // New FPP wins on conflict: existing prefix 1 with fpp=0.01, delta adds prefix 1 with fpp=0.05
        NKikimrSchemeOp::TPartitionConfig src;
        AddBloomPrefix(src, 1, 0.01);

        NKikimrSchemeOp::TPartitionConfig changes;
        AddBloomPrefix(changes, 1, 0.05);

        NKikimrSchemeOp::TPartitionConfig result;
        TString errDescr;
        UNIT_ASSERT(ApplyBloomChanges(result, src, changes, errDescr));
        UNIT_ASSERT_VALUES_EQUAL(result.ByKeyFilterPrefixesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result.GetByKeyFilterPrefixes(0).GetPrefixLength(), 1);
        UNIT_ASSERT_DOUBLES_EQUAL(result.GetByKeyFilterPrefixes(0).GetFalsePositiveProbability(), 0.05, 1e-9);
    }

    Y_UNIT_TEST(BloomFilterDisableClearsPrefixes) {
        // Existing config has prefixes [1, 2], delta disables EnableFilterByKey -> prefixes cleared
        NKikimrSchemeOp::TPartitionConfig src;
        src.SetEnableFilterByKey(true);
        AddBloomPrefix(src, 1);
        AddBloomPrefix(src, 2);

        NKikimrSchemeOp::TPartitionConfig changes;
        changes.SetEnableFilterByKey(false);

        NKikimrSchemeOp::TPartitionConfig result;
        TString errDescr;
        UNIT_ASSERT(ApplyBloomChanges(result, src, changes, errDescr));
        UNIT_ASSERT_VALUES_EQUAL(result.GetEnableFilterByKey(), false);
        UNIT_ASSERT_VALUES_EQUAL(result.ByKeyFilterPrefixesSize(), 0);
    }

    Y_UNIT_TEST(BloomFilterDisableAndAddPrefixesConflict) {
        // Delta has both EnableFilterByKey=false and ByKeyFilterPrefixes -> must be rejected
        NKikimrSchemeOp::TPartitionConfig src;

        NKikimrSchemeOp::TPartitionConfig changes;
        changes.SetEnableFilterByKey(false);
        AddBloomPrefix(changes, 1);

        NKikimrSchemeOp::TPartitionConfig result;
        TString errDescr;
        UNIT_ASSERT(!ApplyBloomChanges(result, src, changes, errDescr));
        UNIT_ASSERT_STRING_CONTAINS(errDescr, "Cannot disable KEY_BLOOM_FILTER and add bloom filter prefixes");
    }

    Y_UNIT_TEST(IndexBuildInfoAddParent) {
        TIndexBuildInfo info;

        info.KMeans.ParentBegin = 1;
        info.KMeans.Parent = 1;
        info.KMeans.ChildBegin = 201;
        info.KMeans.Child = 201;

        auto addShard = [&](ui64 fromCluster, ui64 toCluster, ui32 shard, bool partialFrom = false) {
            TVector<TCell> from = {TCell::Make(fromCluster), TCell::Make(123)};
            if (partialFrom) {
                from.pop_back();
            }
            TVector<TCell> to = {TCell::Make(toCluster), TCell::Make(123)};
            auto range = TSerializedTableRange(from, true, to, true);
            info.AddParent(range, TShardIdx(1, shard));
        };
        auto checkShards = [&](ui64 from, ui64 to, std::vector<ui32> shards) {
            auto rng = info.Cluster2Shards.at(to);
            if (rng.From != from || rng.Shards.size() != shards.size()) {
                return false;
            }
            for (size_t i = 0; i < shards.size(); i++) {
                if (rng.Shards[i] != TShardIdx(1, shards[i])) {
                    return false;
                }
            }
            return true;
        };

        // no intersection + empty list
        addShard(1, 3, 1);
        UNIT_ASSERT_VALUES_EQUAL(info.Cluster2Shards.size(), 1);
        UNIT_ASSERT(checkShards(1, 3, {1}));

        // add an intersecting shard. it even crashed here until 02.07.2025 :)
        // intersection by start + both larger than 1
        addShard(3, 4, 2);
        UNIT_ASSERT_VALUES_EQUAL(info.Cluster2Shards.size(), 3);
        UNIT_ASSERT(checkShards(1, 2, {1}));
        UNIT_ASSERT(checkShards(3, 3, {1, 2}));
        UNIT_ASSERT(checkShards(4, 4, {2}));

        // intersection by start + both 1 (duplicate range)
        // incomplete range is "from (3, +infinity)", thus equal to "from 4"
        addShard(3, 4, 3, true);
        UNIT_ASSERT_VALUES_EQUAL(info.Cluster2Shards.size(), 3);
        UNIT_ASSERT(checkShards(4, 4, {2, 3}));

        // intersection by start + old 1 + new larger than 1
        addShard(4, 6, 4);
        UNIT_ASSERT_VALUES_EQUAL(info.Cluster2Shards.size(), 4);
        UNIT_ASSERT(checkShards(4, 4, {2, 3, 4}));
        UNIT_ASSERT(checkShards(5, 6, {4}));

        // intersection by start + old larger than 1 + new 1
        addShard(6, 6, 5);
        UNIT_ASSERT_VALUES_EQUAL(info.Cluster2Shards.size(), 5);
        UNIT_ASSERT(checkShards(5, 5, {4}));
        UNIT_ASSERT(checkShards(6, 6, {4, 5}));

        // no intersection + after non-empty list
        addShard(19, 20, 6);
        UNIT_ASSERT_VALUES_EQUAL(info.Cluster2Shards.size(), 6);
        UNIT_ASSERT(checkShards(19, 20, {6}));

        // intersection by end + both larger than 1
        addShard(18, 19, 7);
        UNIT_ASSERT_VALUES_EQUAL(info.Cluster2Shards.size(), 8);
        UNIT_ASSERT(checkShards(18, 18, {7}));
        UNIT_ASSERT(checkShards(19, 19, {6, 7}));
        UNIT_ASSERT(checkShards(20, 20, {6}));

        // intersection by end + both 1 (duplicate range)
        addShard(18, 18, 8);
        UNIT_ASSERT_VALUES_EQUAL(info.Cluster2Shards.size(), 8);
        UNIT_ASSERT(checkShards(18, 18, {7, 8}));

        // intersection by end + old 1 + new larger than 1
        addShard(16, 18, 9);
        UNIT_ASSERT_VALUES_EQUAL(info.Cluster2Shards.size(), 9);
        UNIT_ASSERT(checkShards(16, 17, {9}));
        UNIT_ASSERT(checkShards(18, 18, {7, 8, 9}));

        // intersection by end + old larger than 1 + new 1
        addShard(16, 16, 10);
        UNIT_ASSERT_VALUES_EQUAL(info.Cluster2Shards.size(), 10);
        UNIT_ASSERT(checkShards(16, 16, {9, 10}));
        UNIT_ASSERT(checkShards(17, 17, {9}));

        // intersection by both
        addShard(7, 9, 11);
        addShard(13, 15, 12);
        addShard(9, 13, 13);
        UNIT_ASSERT_VALUES_EQUAL(info.Cluster2Shards.size(), 15);
        UNIT_ASSERT(checkShards(7, 8, {11}));
        UNIT_ASSERT(checkShards(9, 9, {11, 13}));
        UNIT_ASSERT(checkShards(10, 12, {13}));
        UNIT_ASSERT(checkShards(13, 13, {12, 13}));
        UNIT_ASSERT(checkShards(14, 15, {12}));

    }

    Y_UNIT_TEST(ImportExternalDataSourceSecretPaths) {
        TImportInfo info(42, "uid", TImportInfo::EKind::S3, Ydb::Import::ImportFromS3Settings{}, TPathId{}, "localhost");
        auto& item = info.Items.emplace_back("/target/restored/renamed");
        item.Metadata.SetSourceDatabase("/origin");
        item.Metadata.SetExternalDataSourcePath("/origin/dir/source");

        NKikimrSchemeOp::TModifyScheme scheme;
        auto& source = *scheme.MutableCreateExternalDataSource();
        source.SetLocation("/target/dir/bucket");
        auto& aws = *source.MutableAuth()->MutableAws();
        aws.SetAwsAccessKeyIdSecretName("/target/dir/keys/id");
        aws.SetAwsSecretAccessKeySecretName("/target/dir_shared/key");
        TString error;
        UNIT_ASSERT_C(info.RewriteExternalObjectPaths(0, "/target", scheme, error), error);
        UNIT_ASSERT_VALUES_EQUAL(aws.GetAwsAccessKeyIdSecretName(), "/target/restored/keys/id");
        UNIT_ASSERT_VALUES_EQUAL(aws.GetAwsSecretAccessKeySecretName(), "/target/dir_shared/key");
        UNIT_ASSERT_VALUES_EQUAL(source.GetLocation(), "/target/dir/bucket");

        auto& token = *source.MutableAuth()->MutableToken();
        token.SetTokenSecretName("legacy_name");
        UNIT_ASSERT_C(info.RewriteExternalObjectPaths(0, "/target", scheme, error), error);
        UNIT_ASSERT_VALUES_EQUAL(token.GetTokenSecretName(), "legacy_name");

        auto& iam = *source.MutableAuth()->MutableIam();
        iam.SetInitialTokenSecretName("/origin/dir/token");
        UNIT_ASSERT_C(info.RewriteExternalObjectPaths(0, "/target", scheme, error), error);
        UNIT_ASSERT_VALUES_EQUAL(iam.GetInitialTokenSecretName(), "/target/restored/token");
    }

    Y_UNIT_TEST(ImportExternalTableSourcePaths) {
        TImportInfo info(42, "uid", TImportInfo::EKind::S3, Ydb::Import::ImportFromS3Settings{}, TPathId{}, "localhost");
        info.Items.emplace_back("/target/table");
        auto addSource = [&](const TString& src, const TString& dst) {
            auto& item = info.Items.emplace_back(dst);
            item.Metadata.SetExternalDataSourcePath(src);
            item.PreparedCreationQuery.ConstructInPlace();
            item.PreparedCreationQuery->MutableCreateExternalDataSource();
        };
        addSource("/origin/dir/source", "/target/renamed");
        addSource("/other/dir/source", "/target/other");
        addSource("/origin/duplicate", "/target/a");
        addSource("/origin/duplicate", "/target/b");

        NKikimrSchemeOp::TModifyScheme scheme;
        auto& table = *scheme.MutableCreateExternalTable();
        table.SetDataSourcePath("/target/dir/source");
        TString error;
        info.Items.front().Metadata.SetSourceDatabase("/origin");
        UNIT_ASSERT_C(info.RewriteExternalObjectPaths(0, "/target", scheme, error), error);
        UNIT_ASSERT_VALUES_EQUAL(table.GetDataSourcePath(), "/target/renamed");

        table.SetDataSourcePath("/target/shared/source");
        UNIT_ASSERT_C(info.RewriteExternalObjectPaths(0, "/target", scheme, error), error);
        UNIT_ASSERT_VALUES_EQUAL(table.GetDataSourcePath(), "/target/shared/source");

        table.SetDataSourcePath("/target/duplicate");
        UNIT_ASSERT(!info.RewriteExternalObjectPaths(0, "/target", scheme, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "/origin/duplicate");
    }

    Y_UNIT_TEST(ImportLegacyExternalTableSourcePaths) {
        TImportInfo info(42, "uid", TImportInfo::EKind::S3, Ydb::Import::ImportFromS3Settings{}, TPathId{}, "localhost");
        info.Items.emplace_back("/target/table");
        auto& source = info.Items.emplace_back("/target/source");
        source.PreparedCreationQuery.ConstructInPlace();
        source.PreparedCreationQuery->MutableCreateExternalDataSource();

        NKikimrSchemeOp::TModifyScheme scheme;
        auto& table = *scheme.MutableCreateExternalTable();
        table.SetDataSourcePath("/target/source");
        TString error;
        UNIT_ASSERT_C(info.RewriteExternalObjectPaths(0, "/target", scheme, error), error);
        UNIT_ASSERT_VALUES_EQUAL(table.GetDataSourcePath(), "/target/source");

        table.SetDataSourcePath("/target/original/source");
        UNIT_ASSERT(!info.RewriteExternalObjectPaths(0, "/target", scheme, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "backup lacks original source paths");
    }

    Y_UNIT_TEST(FillItemsFromSchemaMappingTest) {
        TSchemeShard* schemeshard;
        auto ssFactory = [&schemeshard](const TActorId& tablet, TTabletStorageInfo* info) {
            schemeshard = new TSchemeShard(tablet, info);
            return schemeshard;
        };
        TTestBasicRuntime runtime;
        TTestEnvOptions opts;
        TTestEnv env(runtime, opts, ssFactory);

        const TPathId domainPathId = TPath::Resolve("/MyRoot", schemeshard).Base()->PathId;

        auto getImportInfo = [&](const TString& settingsProto, const TString& schemaMapping, bool expectSuccess = true, const TString& expectedError = {}) -> TImportInfo::TPtr {
            Ydb::Import::ImportFromS3Settings settings;
            UNIT_ASSERT(NProtoBuf::TextFormat::ParseFromString(settingsProto, &settings));

            TImportInfo::TPtr importInfo = new TImportInfo(42, "uid_42", TImportInfo::EKind::S3, settings, domainPathId, "localhost");

            for (const auto& item : settings.items()) {
                auto& importInfoItem = importInfo->Items.emplace_back(item.destination_path());
                importInfoItem.SrcPath = item.source_path();
                importInfoItem.SrcPrefix = item.source_prefix();
            }

            importInfo->SchemaMapping.ConstructInPlace();
            TString error;
            UNIT_ASSERT_C(importInfo->SchemaMapping->Deserialize(schemaMapping, error), error);

            auto fillResult = runtime.RunCall(
                [&]() {
                    return importInfo->ResolveItemsFromSchemaMapping(schemeshard);
                }
            );
            if (expectSuccess) {
                UNIT_ASSERT_C(fillResult.Success, fillResult.ErrorMessage);
                importInfo->Items.swap(fillResult.Items);
            } else {
                UNIT_ASSERT(!fillResult.Success);
                UNIT_ASSERT_STRING_CONTAINS(fillResult.ErrorMessage, expectedError);
            }

            std::sort(importInfo->Items.begin(), importInfo->Items.end(), [](const TImportInfo::TItem& item1, const TImportInfo::TItem& item2) { return item1.SrcPath < item2.SrcPath; });
            return importInfo;
        };

        auto validateImportItem = [](const TImportInfo::TItem& item, const TString& dstPath, const TString& srcPrefix, const TString& srcPath, TMaybe<NBackup::TEncryptionIV> iv = Nothing(), const std::source_location location = std::source_location::current()) {
            UNIT_ASSERT_VALUES_EQUAL_C(item.DstPathName, dstPath, location.file_name() << ':' << location.line());
            UNIT_ASSERT_VALUES_EQUAL_C(item.SrcPrefix, srcPrefix, location.file_name() << ':' << location.line());
            UNIT_ASSERT_VALUES_EQUAL_C(item.SrcPath, srcPath, location.file_name() << ':' << location.line());
            UNIT_ASSERT_EQUAL_C(item.ExportItemIV, iv, location.file_name() << ':' << location.line());
        };

        const TString settingsWithoutFilter = "";

        const TString settingsWithDestinationPath = R"proto(
            destination_path: "/MyRoot/restored//"
        )proto";

        const TString settingsWithFilterByPath = R"proto(
            items {
                source_path: "dir1/Table1"
            }
        )proto";

        const TString settingsWithRecursiveFilterByPath = R"proto(
            items {
                source_path: "dir1"
            }
        )proto";

        const TString settingsWithRecursiveFilterByPathWithDestinationPath = R"proto(
            destination_path: "/MyRoot/dst"
            items {
                source_path: "dir2"
            }
        )proto";

        const TString settingsWithRecursiveFilterByPathAndDestination = R"proto(
            items {
                source_path: "dir1"
                destination_path: "/MyRoot/dir1dst"
            }
        )proto";

        const TString settingsWithExplicitParams = R"proto(
            items {
                source_prefix: "prefix1"
                destination_path: "/MyRoot/d1"
            }
            items {
                source_prefix: "prefix/prefix3"
                destination_path: "/MyRoot/d3"
            }
        )proto";

        const TString settingsWithExplicitParamsTwoDestinations = R"proto(
            destination_path: "/MyRoot/common_dest"
            items {
                source_prefix: "prefix1"
                destination_path: "d1"
            }
            items {
                source_prefix: "prefix/prefix3"
                destination_path: "/MyRoot/d3"
            }
        )proto";

        const TString settingsWithInvalidFilterByPath = R"proto(
            items {
                source_path: "invalid"
            }
            items {
                source_path: "dir1"
            }
        )proto";

        const TString settingsWithInvalidFilterByPrefix = R"proto(
            items {
                source_prefix: "invalid"
            }
            items {
                source_path: "dir1"
            }
        )proto";

        const TString emptySchemaMapping = R"json(
        {
            "exportedObjects": {}
        }
        )json";

        const TString schemaMapping = R"json(
        {
            "exportedObjects": {
                "dir1/Table1": {
                    "exportPrefix": "prefix1"
                },
                "dir2/Table2": {
                    "exportPrefix": "prefix2"
                },
                "dir1/dir2/Table3": {
                    "exportPrefix": "prefix/prefix3"
                }
            }
        }
        )json";

        const TString schemaMappingWithIVs = R"json(
        {
            "exportedObjects": {
                "dir1/Table1": {
                    "exportPrefix": "prefix1",
                    "iv": "1234567890ABCDEF98765432"
                },
                "dir2/Table2": {
                    "exportPrefix": "prefix2",
                    "iv": "1234567890ABCDEF98765432"
                },
                "dir1/dir2/Table3": {
                    "exportPrefix": "prefix/prefix3",
                    "iv": "1234567890ABCDEF98765432"
                }
            }
        }
        )json";

        const NBackup::TEncryptionIV iv = NBackup::TEncryptionIV::FromHexString("1234567890ABCDEF98765432");

        {
            auto importInfo = getImportInfo(settingsWithoutFilter, schemaMapping);
            UNIT_ASSERT_VALUES_EQUAL(importInfo->Items.size(), 3);
            validateImportItem(importInfo->Items[0], "/MyRoot/dir1/Table1", "prefix1", "dir1/Table1");
            validateImportItem(importInfo->Items[1], "/MyRoot/dir1/dir2/Table3", "prefix/prefix3", "dir1/dir2/Table3");
            validateImportItem(importInfo->Items[2], "/MyRoot/dir2/Table2", "prefix2", "dir2/Table2");
        }

        {
            auto importInfo = getImportInfo(settingsWithDestinationPath, schemaMapping);
            UNIT_ASSERT_VALUES_EQUAL(importInfo->Items.size(), 3);
            validateImportItem(importInfo->Items[0], "/MyRoot/restored/dir1/Table1", "prefix1", "dir1/Table1");
            validateImportItem(importInfo->Items[1], "/MyRoot/restored/dir1/dir2/Table3", "prefix/prefix3", "dir1/dir2/Table3");
            validateImportItem(importInfo->Items[2], "/MyRoot/restored/dir2/Table2", "prefix2", "dir2/Table2");
        }

        {
            auto importInfo = getImportInfo(settingsWithFilterByPath, schemaMapping);
            UNIT_ASSERT_VALUES_EQUAL(importInfo->Items.size(), 1);
            validateImportItem(importInfo->Items[0], "/MyRoot/dir1/Table1", "prefix1", "dir1/Table1");
        }

        {
            auto importInfo = getImportInfo(settingsWithRecursiveFilterByPath, schemaMapping);
            UNIT_ASSERT_VALUES_EQUAL(importInfo->Items.size(), 2);
            validateImportItem(importInfo->Items[0], "/MyRoot/dir1/Table1", "prefix1", "dir1/Table1");
            validateImportItem(importInfo->Items[1], "/MyRoot/dir1/dir2/Table3", "prefix/prefix3", "dir1/dir2/Table3");
        }

        {
            auto importInfo = getImportInfo(settingsWithRecursiveFilterByPathWithDestinationPath, schemaMapping);
            UNIT_ASSERT_VALUES_EQUAL(importInfo->Items.size(), 1);
            validateImportItem(importInfo->Items[0], "/MyRoot/dst/dir2/Table2", "prefix2", "dir2/Table2");
        }

        {
            auto importInfo = getImportInfo(settingsWithRecursiveFilterByPathAndDestination, schemaMapping);
            UNIT_ASSERT_VALUES_EQUAL(importInfo->Items.size(), 2);
            validateImportItem(importInfo->Items[0], "/MyRoot/dir1dst/Table1", "prefix1", "dir1/Table1");
            validateImportItem(importInfo->Items[1], "/MyRoot/dir1dst/dir2/Table3", "prefix/prefix3", "dir1/dir2/Table3");
        }

        {
            auto importInfo = getImportInfo(settingsWithExplicitParams, schemaMapping);
            UNIT_ASSERT_VALUES_EQUAL(importInfo->Items.size(), 2);
            validateImportItem(importInfo->Items[0], "/MyRoot/d1", "prefix1", "dir1/Table1");
            validateImportItem(importInfo->Items[1], "/MyRoot/d3", "prefix/prefix3", "dir1/dir2/Table3");
        }

        {
            auto importInfo = getImportInfo(settingsWithExplicitParamsTwoDestinations, schemaMapping);
            UNIT_ASSERT_VALUES_EQUAL(importInfo->Items.size(), 2);
            validateImportItem(importInfo->Items[0], "/MyRoot/common_dest/d1", "prefix1", "dir1/Table1");
            validateImportItem(importInfo->Items[1], "/MyRoot/d3", "prefix/prefix3", "dir1/dir2/Table3");
        }

        {
            auto importInfo = getImportInfo(settingsWithoutFilter, schemaMappingWithIVs);
            UNIT_ASSERT_VALUES_EQUAL(importInfo->Items.size(), 3);
            validateImportItem(importInfo->Items[0], "/MyRoot/dir1/Table1", "prefix1", "dir1/Table1", iv);
            validateImportItem(importInfo->Items[1], "/MyRoot/dir1/dir2/Table3", "prefix/prefix3", "dir1/dir2/Table3", iv);
            validateImportItem(importInfo->Items[2], "/MyRoot/dir2/Table2", "prefix2", "dir2/Table2", iv);
        }

        {
            auto importInfo = getImportInfo(settingsWithRecursiveFilterByPath, schemaMappingWithIVs);
            UNIT_ASSERT_VALUES_EQUAL(importInfo->Items.size(), 2);
            validateImportItem(importInfo->Items[0], "/MyRoot/dir1/Table1", "prefix1", "dir1/Table1", iv);
            validateImportItem(importInfo->Items[1], "/MyRoot/dir1/dir2/Table3", "prefix/prefix3", "dir1/dir2/Table3", iv);
        }

        {
            auto importInfo = getImportInfo(settingsWithInvalidFilterByPath, schemaMapping, false, "cannot find source path \"invalid\" in schema mapping");
        }

        {
            auto importInfo = getImportInfo(settingsWithInvalidFilterByPrefix, schemaMapping, false, "cannot find prefix \"invalid\" in schema mapping");
        }

        {
            auto importInfo = getImportInfo(settingsWithoutFilter, emptySchemaMapping, false, "no items to import");
        }
    }

}
