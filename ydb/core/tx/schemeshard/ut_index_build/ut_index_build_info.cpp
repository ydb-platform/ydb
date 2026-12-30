#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/tx/schemeshard/index/index_build_info.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/ydb_convert/table_description.h>

#include <google/protobuf/util/message_differencer.h>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

enum class EDescription {
    None,
    KMeans,
    Hnsw,
    Fulltext,
    Bloom,
    BloomNGram,
};

NKikimrSchemeOp::TIndexCreationConfig MakeCreationConfig(EDescription kind) {
    NKikimrSchemeOp::TIndexCreationConfig config;
    Ydb::Table::KMeansTreeSettings* settings = nullptr;
    switch (kind) {
        case EDescription::KMeans:
            settings = config.MutableVectorIndexKmeansTreeDescription()->MutableSettings();
            break;
        case EDescription::Hnsw:
            settings = config.MutableHnswIndexDescription()->MutableSettings();
            settings->mutable_settings()->set_m(16);
            break;
        case EDescription::Fulltext:
            config.MutableFulltextIndexDescription();
            break;
        case EDescription::Bloom:
            config.MutableBloomFilterDescription();
            break;
        case EDescription::BloomNGram:
            config.MutableBloomNGrammFilterDescription();
            break;
        case EDescription::None:
            break;
    }
    if (settings) {
        settings->set_clusters(2);
        settings->set_levels(1);
        settings->mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings->mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings->mutable_settings()->set_vector_dimension(2);
    }
    return config;
}

NKikimrSchemeOp::TDefaultExpressionColumnDescription MakeGeneratedExpression() {
    NKikimrSchemeOp::TDefaultExpressionColumnDescription expression;
    expression.SetExprText("key + 1");
    expression.SetExprTextVersion(1);
    expression.AddDependencyColumnNames("key");
    expression.AddDependencyColumnNames("other");
    expression.SetStored(true);
    expression.SetWritable(false);
    return expression;
}

class TTxPersistColumnBuild final : public NTabletFlatExecutor::TTransactionBase<TSchemeShard> {
public:
    TTxPersistColumnBuild(TSchemeShard* schemeShard, const TIndexBuildInfo& build, bool& committed)
        : TBase(schemeShard)
        , Build(build)
        , Committed(committed)
    {}

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        Self->PersistCreateBuildIndex(db, Build);
        Self->PersistBuildIndexState(db, Build);
        return true;
    }

    void Complete(const TActorContext&) override {
        Committed = true;
    }

private:
    const TIndexBuildInfo& Build;
    bool& Committed;
};

}

Y_UNIT_TEST_SUITE(IndexBuildInfoTest) {
    Y_UNIT_TEST_FLAG(GeneratedSettingsSurviveRestart, DropSource) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto tabletId = TTestTxConfig::SchemeShard;
        TestCreateTable(runtime, 100, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "other" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, 100);
        const auto table = DescribePath(runtime, "/MyRoot/Table");
        const auto getSchemeShard = [&] {
            auto* shard = dynamic_cast<TSchemeShard*>(runtime.FindActor(ResolveTablet(runtime, tabletId)));
            UNIT_ASSERT(shard);
            return shard;
        };
        auto* shard = getSchemeShard();
        const auto expression = MakeGeneratedExpression();
        const TString targetName = "/MyRoot/OriginalTable";
        const TString program = "private execution program";
        constexpr ui64 buildId = 101;
        constexpr ui32 columnId = 7;
        constexpr ui64 schemaVersion = 42;
        TIndexBuildInfo build;
        build.Id = TIndexBuildId(buildId);
        build.BuildKind = TIndexBuildInfo::EBuildKind::BuildColumns;
        build.TablePathId = TPathId(tabletId, table.GetPathDescription().GetSelf().GetPathId());
        build.DomainPathId = shard->RootPathId();
        // Use a terminal build to exercise storage without enabling the generated build lifecycle.
        build.State = TIndexBuildInfo::EState::Done;
        build.ExpectedTableSchemaVersion = schemaVersion;
        build.TargetName = targetName;
        Ydb::TypedValue output;
        output.mutable_type()->set_type_id(Ydb::Type::UINT32);
        auto& column = build.BuildColumns.emplace_back("generated", output, true, "default");
        column.ColumnId = columnId;
        column.DefaultFromExpression.ConstructInPlace(expression);
        column.GeneratedProgram = program;

        auto* executor = dynamic_cast<NTabletFlatExecutor::NFlatExecutorSetup::IExecutor*>(
            runtime.FindActor(shard->ExecutorID()));
        UNIT_ASSERT(executor);
        bool committed = false;
        runtime.RunCall([&] { return executor->Enqueue(new TTxPersistColumnBuild(shard, build, committed)); });
        runtime.WaitFor("column build settings commit", [&] { return committed; }, TDuration::Seconds(30));

        if (DropSource) {
            TestDropTable(runtime, 102, "/MyRoot", "Table");
            env.TestWaitNotification(runtime, 102);
            runtime.WaitFor("source path cleanup", [&] { return !shard->PathsById.contains(build.TablePathId); },
                TDuration::Seconds(30));
        }
        RebootTablet(runtime, tabletId, runtime.AllocateEdgeActor());

        const auto& restored = *getSchemeShard()->IndexBuilds.at(build.Id);
        UNIT_ASSERT(!restored.IsBroken);
        UNIT_ASSERT_VALUES_EQUAL(restored.ExpectedTableSchemaVersion, schemaVersion);
        UNIT_ASSERT_VALUES_EQUAL(restored.TargetName, targetName);
        UNIT_ASSERT_VALUES_EQUAL(restored.BuildColumns.size(), 1u);
        const auto& restoredColumn = restored.BuildColumns.front();
        UNIT_ASSERT_VALUES_EQUAL(restoredColumn.ColumnId, columnId);
        UNIT_ASSERT(restoredColumn.DefaultFromExpression);
        UNIT_ASSERT(NProtoBuf::util::MessageDifferencer::Equals(*restoredColumn.DefaultFromExpression, expression));
        UNIT_ASSERT_VALUES_EQUAL(restoredColumn.GeneratedProgram, program);

        const auto get = TestGetBuildIndex(runtime, tabletId, "/MyRoot", buildId);
        const auto list = TestListBuildIndex(runtime, tabletId, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(list.EntriesSize(), 1u);
        UNIT_ASSERT(NProtoBuf::util::MessageDifferencer::Equals(get.GetIndexBuild(), list.GetEntries(0)));
        const auto& settings = get.GetIndexBuild().GetSettings();
        UNIT_ASSERT_VALUES_EQUAL(settings.source_path(), DropSource ? targetName : TString("/MyRoot/Table"));
        const auto& operation = settings.column_build_operation();
        UNIT_ASSERT_VALUES_EQUAL(operation.GetTable(), targetName);
        UNIT_ASSERT_VALUES_EQUAL(operation.column_size(), 1);
        const auto& reportedColumn = operation.column(0);
        UNIT_ASSERT_VALUES_EQUAL(reportedColumn.GetColumnId(), columnId);
        UNIT_ASSERT(reportedColumn.has_default_from_expression());
        UNIT_ASSERT(NProtoBuf::util::MessageDifferencer::Equals(reportedColumn.default_from_expression(), expression));
        UNIT_ASSERT(!reportedColumn.HasGeneratedProgram());
    }

    Y_UNIT_TEST(GeneratedMetadataInGetAndList) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        TestCreateTable(runtime, 100, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, 100);
        const auto table = DescribePath(runtime, "/MyRoot/Table");
        auto* ss = dynamic_cast<TSchemeShard*>(runtime.FindActor(ResolveTablet(runtime, TTestTxConfig::SchemeShard)));
        UNIT_ASSERT(ss);
        auto info = std::make_shared<TIndexBuildInfo>();
        info->Id = TIndexBuildId(101);
        info->BuildKind = TIndexBuildInfo::EBuildKind::BuildColumns;
        info->TablePathId = TPathId(TTestTxConfig::SchemeShard, table.GetPathDescription().GetSelf().GetPathId());
        info->DomainPathId = ss->RootPathId();
        info->TargetName = "Table";
        info->State = TIndexBuildInfo::EState::Filling;
        Ydb::TypedValue output;
        output.mutable_type()->set_type_id(Ydb::Type::UINT32);
        info->BuildColumns.emplace_back("generated", output, true, "default");
        auto& column = info->BuildColumns.front();
        column.ColumnId = 7;
        column.GeneratedProgram = "private execution program";
        const auto expression = MakeGeneratedExpression();
        column.DefaultFromExpression.ConstructInPlace(expression);
        runtime.RunCall([&] { ss->AddIndexBuild(info); return true; });
        for (auto state : {TIndexBuildInfo::EState::Filling, TIndexBuildInfo::EState::Done,
                           TIndexBuildInfo::EState::Cancelled, TIndexBuildInfo::EState::Rejected}) {
            runtime.RunCall([&] { info->State = state; return true; });
            const auto get = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", 101);
            const auto list = TestListBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot");
            UNIT_ASSERT_VALUES_EQUAL(list.EntriesSize(), 1);
            for (const auto* build : {&get.GetIndexBuild(), &list.GetEntries(0)}) {
                const auto& operation = build->GetSettings().column_build_operation();
                UNIT_ASSERT_VALUES_EQUAL(operation.column_size(), 1);
                const auto& actual = operation.column(0);
                UNIT_ASSERT_C(actual.has_default_from_expression(), actual.DebugString());
                UNIT_ASSERT(NProtoBuf::util::MessageDifferencer::Equals(actual.default_from_expression(), expression));
                UNIT_ASSERT_VALUES_EQUAL(actual.GetColumnName(), "generated");
                UNIT_ASSERT_VALUES_EQUAL(actual.GetColumnId(), 7);
                UNIT_ASSERT(actual.GetNotNull());
                UNIT_ASSERT_VALUES_EQUAL(actual.GetFamily(), "default");
                UNIT_ASSERT_VALUES_EQUAL(int(actual.default_from_literal().type().type_id()), int(Ydb::Type::UINT32));
                UNIT_ASSERT(!actual.default_from_literal().has_value());
                UNIT_ASSERT(!actual.HasGeneratedProgram());
                UNIT_ASSERT_VALUES_EQUAL(operation.GetBuildIndexId(), 101);
                UNIT_ASSERT_VALUES_EQUAL(operation.GetTable(), "Table");
            }
        }
        runtime.RunCall([&] { column.ColumnId = 0; return true; });
        const auto unassigned = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", 101);
        UNIT_ASSERT(!unassigned.GetIndexBuild().GetSettings().column_build_operation().column(0).HasColumnId());
        const auto checkLegacy = [&] {
            const auto get = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", 101);
            const auto list = TestListBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot");
            NKikimrIndexBuilder::TColumnBuildSettings expected;
            auto* legacy = expected.add_column();
            legacy->SetColumnName(column.ColumnName);
            *legacy->mutable_default_from_literal() = column.DefaultFromLiteral;
            if (column.IsFromSequence()) {
                legacy->set_default_from_sequence(column.DefaultFromSequence);
                legacy->set_bit_reverse_sequence_value(column.BitReverseSequenceValue);
            }
            for (const auto* build : {&get.GetIndexBuild(), &list.GetEntries(0)}) {
                UNIT_ASSERT_VALUES_EQUAL(build->GetSettings().column_build_operation().SerializeAsString(),
                    expected.SerializeAsString());
            }
        };
        runtime.RunCall([&] {
            column.DefaultFromExpression.Clear();
            column.DefaultFromLiteral.mutable_value()->set_uint32_value(42);
            return true;
        });
        checkLegacy();
        runtime.RunCall([&] {
            column.DefaultFromLiteral.clear_value();
            column.DefaultFromSequence = "table_local_sequence";
            column.BitReverseSequenceValue = true;
            return true;
        });
        checkLegacy();
    }

    Y_UNIT_TEST(VectorSettingsLookupRejectsMismatchedDescriptions) {
        for (auto type : {NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree,
                          NKikimrSchemeOp::EIndexTypeGlobalHnsw,
                          NKikimrSchemeOp::EIndexTypeGlobal}) {
            TIndexBuildInfo info;
            info.IndexType = type;
            UNIT_ASSERT(!info.TryGetVectorSettings());
            info.SpecializedIndexDescription.emplace<NKikimrSchemeOp::TVectorIndexKmeansTreeDescription>();
            UNIT_ASSERT_VALUES_EQUAL(bool(info.TryGetVectorSettings()),
                type == NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree);
            info.SpecializedIndexDescription.emplace<NKikimrSchemeOp::THnswIndexDescription>();
            UNIT_ASSERT_VALUES_EQUAL(bool(info.TryGetVectorSettings()),
                type == NKikimrSchemeOp::EIndexTypeGlobalHnsw);
            info.SpecializedIndexDescription.emplace<NKikimrSchemeOp::TFulltextIndexDescription>();
            UNIT_ASSERT(!info.TryGetVectorSettings());
        }
    }

    Y_UNIT_TEST(RestoredDescriptionsRemainSerializableAfterCancellation) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        TestCreateTable(runtime, 100, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, 100);
        const auto table = DescribePath(runtime, "/MyRoot/Table");
        const TPathId tableId(TTestTxConfig::SchemeShard, table.GetPathDescription().GetSelf().GetPathId());
        auto* ss = dynamic_cast<TSchemeShard*>(runtime.FindActor(ResolveTablet(runtime, TTestTxConfig::SchemeShard)));
        UNIT_ASSERT(ss);
        struct TTypeCase {
            NKikimrSchemeOp::EIndexType Type;
            EDescription Description;
            bool Optional = false;
        };
        const TTypeCase types[] = {
            {NKikimrSchemeOp::EIndexTypeGlobal, EDescription::None},
            {NKikimrSchemeOp::EIndexTypeGlobalAsync, EDescription::None},
            {NKikimrSchemeOp::EIndexTypeGlobalUnique, EDescription::None},
            {NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, EDescription::KMeans},
            {NKikimrSchemeOp::EIndexTypeGlobalHnsw, EDescription::Hnsw},
            {NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain, EDescription::Fulltext},
            {NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance, EDescription::Fulltext},
            {NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact, EDescription::Fulltext},
            {NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance, EDescription::Fulltext},
            {NKikimrSchemeOp::EIndexTypeGlobalJson, EDescription::Fulltext, true},
            {NKikimrSchemeOp::EIndexTypeGlobalJsonCompact, EDescription::Fulltext, true},
        };
        runtime.RunCall([&] {
            for (const auto& type : types) {
                for (auto description : {EDescription::None, EDescription::KMeans, EDescription::Hnsw,
                                         EDescription::Fulltext, EDescription::Bloom, EDescription::BloomNGram}) {
                    TIndexBuildInfo info;
                    info.IndexType = type.Type;
                    info.BuildKind = type.Description == EDescription::KMeans || type.Description == EDescription::Hnsw
                        ? TIndexBuildInfo::EBuildKind::BuildVectorIndex
                        : type.Description == EDescription::Fulltext
                            ? TIndexBuildInfo::EBuildKind::BuildFulltext
                            : TIndexBuildInfo::EBuildKind::BuildSecondaryIndex;
                    info.TablePathId = tableId;
                    info.IndexName = "idx";
                    info.IndexColumns = {"embedding"};
                    const auto config = MakeCreationConfig(description);
                    info.RestoreSpecializedIndexDescription(config);
                    const bool noDescription = description == EDescription::None || description == EDescription::Bloom
                        || description == EDescription::BloomNGram;
                    const bool compatible = description == type.Description
                        || noDescription && (type.Description == EDescription::None || type.Optional);
                    UNIT_ASSERT_VALUES_EQUAL_C(info.IsBroken, !compatible,
                        TStringBuilder() << "type=" << type.Type << " description=" << int(description));
                    if (!compatible) {
                        UNIT_ASSERT_STRING_CONTAINS(info.GetIssue(), "Persisted index type and description do not match");
                    } else if (info.TryGetVectorSettings()) {
                        const auto& settings = description == EDescription::Hnsw
                            ? config.GetHnswIndexDescription().GetSettings()
                            : config.GetVectorIndexKmeansTreeDescription().GetSettings();
                        UNIT_ASSERT_VALUES_EQUAL(info.GetVectorSettings().SerializeAsString(), settings.SerializeAsString());
                        UNIT_ASSERT(info.Clusters);
                        UNIT_ASSERT_VALUES_EQUAL(info.KMeans.K, 2u);
                        UNIT_ASSERT_VALUES_EQUAL(info.KMeans.Levels, 1u);
                    }
                    // Cancellation clears the broken flag, but still needs to serialize the build.
                    info.IsBroken = false;
                    NKikimrSchemeOp::TIndexBuildConfig serialized;
                    info.SerializeToProto(ss, &serialized);
                    UNIT_ASSERT_VALUES_EQUAL(serialized.GetIndex().GetType(), type.Type);
                    if (type.Description == EDescription::KMeans) {
                        UNIT_ASSERT(serialized.GetIndex().HasVectorIndexKmeansTreeDescription());
                        UNIT_ASSERT(info.TryGetVectorSettings());
                    } else if (type.Description == EDescription::Hnsw) {
                        UNIT_ASSERT(serialized.GetIndex().HasHnswIndexDescription());
                        UNIT_ASSERT(info.TryGetVectorSettings());
                    } else if (type.Description == EDescription::Fulltext) {
                        UNIT_ASSERT_VALUES_EQUAL(serialized.GetIndex().HasFulltextIndexDescription(),
                            !type.Optional || description == EDescription::Fulltext);
                    } else {
                        UNIT_ASSERT_VALUES_EQUAL(int(serialized.GetIndex().GetSpecializedIndexDescriptionCase()),
                            int(NKikimrSchemeOp::TIndexCreationConfig::SPECIALIZEDINDEXDESCRIPTION_NOT_SET));
                    }
                }
            }
            return true;
        });
    }

    Y_UNIT_TEST(VectorMaterializationWithoutIndexColumnsIsRejected) {
        for (bool hnsw : {false, true}) {
            Ydb::Table::CreateTableRequest backup;
            auto* index = backup.add_indexes();
            index->set_name("idx");
            if (hnsw) {
                index->mutable_global_hnsw_index();
            } else {
                index->mutable_global_vector_kmeans_tree_index();
            }
            NKikimrSchemeOp::TIndexedTableCreationConfig converted;
            Ydb::StatusIds::StatusCode status;
            TString error;
            UNIT_ASSERT_C(FillIndexDescription(converted, backup, false, status, error), error);
            auto& description = *converted.MutableIndexDescription(0);
            description.AddIndexImplTableDescriptions()->SetName("indexImplLevelTable");
            description.AddIndexImplTableDescriptions()->SetName("indexImplPostingTable");
            NKikimrSchemeOp::TTableDescription table;
            table.SetName("Table");
            auto* key = table.AddColumns();
            key->SetName("key");
            key->SetType("Uint32");
            table.AddKeyColumnNames("key");
            UNIT_ASSERT(NTableIndex::CalcIndexImplTables(table, description).empty());
        }
    }
}
