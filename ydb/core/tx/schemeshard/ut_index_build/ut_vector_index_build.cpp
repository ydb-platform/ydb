#include <ydb/public/lib/deprecated/kicli/kicli.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/schemeshard_billing_helpers.h>
#include <ydb/core/tx/schemeshard/index/index_utils.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>

#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/datashard/datashard_impl.h>
#include <ydb/core/metering/metering.h>

#include <ydb/core/wrappers/ut_helpers/s3_mock.h>
#include <ydb/library/aws_init/aws.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/api/protos/ydb_import.pb.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <yql/essentials/ast/yql_ast_escaping.h>

#include <google/protobuf/text_format.h>

#include <util/stream/str.h>

#include <type_traits>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {
    // to check cpu converted to request units it should be big enough
    const ui64 CpuTimeUsMultiplier = 150;

    template<class TEvType>
    bool MakeCpuMeteringDeterministic(const TEvType& ev) {
        auto stats = ev->Get()->Record.MutableMeteringStats();
        UNIT_ASSERT(stats->HasCpuTimeUs());
        stats->SetCpuTimeUs((stats->GetReadRows() + stats->GetUploadRows()) * CpuTimeUsMultiplier);
        return false;
    }

    auto MakeCpuMeteringDeterministic(TTestBasicRuntime& runtime) {
        return std::make_tuple(
            MakeHolder<TBlockEvents<TEvDataShard::TEvSampleKResponse>>(runtime, [&](const auto& ev) {
                return MakeCpuMeteringDeterministic(ev);
            }),
            MakeHolder<TBlockEvents<TEvIndexBuilder::TEvUploadSampleKResponse>>(runtime, [&](const auto& ev) {
                // special internal Scheme Shard event, no cpu, but AddRead/AddUpload helpers will fix it
                auto stats = ev->Get()->Record.MutableMeteringStats();
                UNIT_ASSERT(!stats->HasCpuTimeUs() || stats->GetCpuTimeUs() == (stats->GetReadRows() + stats->GetUploadRows()) * CpuTimeUsMultiplier);
                stats->SetCpuTimeUs((stats->GetReadRows() + stats->GetUploadRows()) * CpuTimeUsMultiplier);
                return false;
            }),
            MakeHolder<TBlockEvents<TEvDataShard::TEvRecomputeKMeansResponse>>(runtime, [&](const auto& ev) {
                return MakeCpuMeteringDeterministic(ev);
            }),
            MakeHolder<TBlockEvents<TEvDataShard::TEvReshuffleKMeansResponse>>(runtime, [&](const auto& ev) {
                return MakeCpuMeteringDeterministic(ev);
            }),
            MakeHolder<TBlockEvents<TEvDataShard::TEvLocalKMeansResponse>>(runtime, [&](const auto& ev) {
                return MakeCpuMeteringDeterministic(ev);
            }),
            MakeHolder<TBlockEvents<TEvDataShard::TEvDeltaKMeansResponse>>(runtime, [&](const auto& ev) {
                return MakeCpuMeteringDeterministic(ev);
            })
        );
    }

    auto ZeroMeteringCpuTimeUs(TTestBasicRuntime& runtime) {
        return std::make_tuple(
            MakeHolder<TBlockEvents<TEvDataShard::TEvSampleKResponse>>(runtime, [&](const auto& ev) {
                ev->Get()->Record.MutableMeteringStats()->SetCpuTimeUs(0);
                return false;
            }),
            MakeHolder<TBlockEvents<TEvIndexBuilder::TEvUploadSampleKResponse>>(runtime, [&](const auto& ev) {
                ev->Get()->Record.MutableMeteringStats()->SetCpuTimeUs(0);
                return false;
            }),
            MakeHolder<TBlockEvents<TEvDataShard::TEvRecomputeKMeansResponse>>(runtime, [&](const auto& ev) {
                ev->Get()->Record.MutableMeteringStats()->SetCpuTimeUs(0);
                return false;
            }),
            MakeHolder<TBlockEvents<TEvDataShard::TEvReshuffleKMeansResponse>>(runtime, [&](const auto& ev) {
                ev->Get()->Record.MutableMeteringStats()->SetCpuTimeUs(0);
                return false;
            }),
            MakeHolder<TBlockEvents<TEvDataShard::TEvLocalKMeansResponse>>(runtime, [&](const auto& ev) {
                ev->Get()->Record.MutableMeteringStats()->SetCpuTimeUs(0);
                return false;
            }),
            MakeHolder<TBlockEvents<TEvDataShard::TEvDeltaKMeansResponse>>(runtime, [&](const auto& ev) {
                ev->Get()->Record.MutableMeteringStats()->SetCpuTimeUs(0);
                return false;
            })
        );
    }

    void AddRead(TMeteringStats& stats, ui64 rows, ui64 bytes) {
        stats.SetReadRows(stats.GetReadRows() + rows);
        stats.SetReadBytes(stats.GetReadBytes() + bytes);
        stats.SetCpuTimeUs(stats.GetCpuTimeUs() + rows * CpuTimeUsMultiplier); // see MakeCpuMeteringDeterministic
    }

    void AddUpload(TMeteringStats& stats, ui64 rows, ui64 bytes) {
        stats.SetUploadRows(stats.GetUploadRows() + rows);
        stats.SetUploadBytes(stats.GetUploadBytes() + bytes);
        stats.SetCpuTimeUs(stats.GetCpuTimeUs() + rows * CpuTimeUsMultiplier); // see MakeCpuMeteringDeterministic
    }
}

Y_UNIT_TEST_SUITE(VectorIndexBuildTest) {
    Y_UNIT_TEST_TWIN(HnswCreationRespectsFeatureFlag, Enabled) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableHnswIndex(Enabled);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        ui64 txId = 100;
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "HnswInline"
                Columns { Name: "id" Type: "Uint64" }
                Columns { Name: "embedding" Type: "String" }
                KeyColumnNames: ["id"]
            }
            IndexDescription {
                Name: "idx" KeyColumnNames: ["embedding"] Type: EIndexTypeGlobalHnsw
                HnswIndexDescription { Settings {
                    settings { metric: DISTANCE_COSINE vector_type: VECTOR_TYPE_FLOAT vector_dimension: 2 }
                    clusters: 2 levels: 1
                } }
            }
        )", {{Enabled ? NKikimrScheme::StatusAccepted : NKikimrScheme::StatusPreconditionFailed}});
        if (Enabled) {
            env.TestWaitNotification(runtime, txId);
            TestDescribeResult(DescribePath(runtime, "/MyRoot/HnswInline"), {NLs::PathExist, NLs::IndexesCount(1)});
        } else {
            TestDescribeResult(DescribePath(runtime, "/MyRoot/HnswInline"), {NLs::PathNotExist});
        }
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "HnswApiTable"
            Columns { Name: "id" Type: "Uint64" }
            Columns { Name: "embedding" Type: "String" }
            KeyColumnNames: ["id"]
        )");
        env.TestWaitNotification(runtime, txId);
        Ydb::Table::TableIndex index;
        index.set_name("idx");
        index.add_index_columns("embedding");
        auto* vector = index.mutable_global_hnsw_index()->mutable_vector_settings();
        vector->set_clusters(2);
        vector->set_levels(1);
        vector->mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        vector->mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        vector->mutable_settings()->set_vector_dimension(2);
        const auto sender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(TTestTxConfig::SchemeShard, sender,
            CreateBuildIndexRequest(++txId, "/MyRoot", "/MyRoot/HnswApiTable", index));
        const auto response = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(),
            Enabled ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::BAD_REQUEST, response->Get()->Record.DebugString());
        if (Enabled) {
            env.TestWaitNotification(runtime, txId);
            TestDescribeResult(DescribePath(runtime, "/MyRoot/HnswApiTable"), {NLs::IndexesCount(1)});
            const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
            UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
                build.DebugString());
        } else {
            UNIT_ASSERT_STRING_CONTAINS(response->Get()->Record.DebugString(), "EnableHnswIndex");
            TestDescribeResult(DescribePath(runtime, "/MyRoot/HnswApiTable"), {NLs::IndexesCount(0)});
        }
    }

    Y_UNIT_TEST_TWIN(HnswPostingMetadataIsPresentDuringCreation, Pending) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        // Start from KMeans metadata to exercise both current and pending HNSW
        // descriptions independently of the public creation path.
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "PostingMetadata"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "custom_embedding" Type: "String" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "idx" Type: EIndexTypeGlobalVectorKmeansTree
                KeyColumnNames: ["custom_embedding"]
                DataColumnNames: ["custom_embedding"]
                VectorIndexKmeansTreeDescription { Settings {
                    settings { metric: DISTANCE_COSINE vector_type: VECTOR_TYPE_FLOAT vector_dimension: 2 }
                    clusters: 2 levels: 1
                } }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        const auto indexPath = DescribePath(runtime, "/MyRoot/PostingMetadata/idx", true, true, true);
        const auto postingPath = DescribePath(runtime, "/MyRoot/PostingMetadata/idx/indexImplPostingTable", true, true, true);
        const auto levelPath = DescribePath(runtime, "/MyRoot/PostingMetadata/idx/indexImplLevelTable", true, true, true);
        const TPathId indexId(TTestTxConfig::SchemeShard, indexPath.GetPathDescription().GetSelf().GetPathId());
        const TPathId postingId(TTestTxConfig::SchemeShard, postingPath.GetPathDescription().GetSelf().GetPathId());
        const TPathId levelId(TTestTxConfig::SchemeShard, levelPath.GetPathDescription().GetSelf().GetPathId());
        auto* ss = dynamic_cast<TSchemeShard*>(runtime.FindActor(ResolveTablet(runtime, TTestTxConfig::SchemeShard)));
        UNIT_ASSERT(ss);
        runtime.RunCall([&] {
            NKikimrSchemeOp::TTableDescription original;
            ss->FillTableDescription(postingId, 0, 1, &original);
            UNIT_ASSERT_VALUES_EQUAL(original.TableIndexesSize(), 0);
            UNIT_ASSERT(!original.HasLocalHnswIndex());
            auto index = ss->Indexes.at(indexId);
            if (Pending) {
                index = index->CreateNextVersion();
            }
            index->Type = NKikimrSchemeOp::EIndexTypeGlobalHnsw;
            index->State = NKikimrSchemeOp::EIndexStateWriteOnly;
            auto& hnsw = index->SpecializedIndexDescription.emplace<NKikimrSchemeOp::THnswIndexDescription>();
            auto& settings = *hnsw.MutableSettings();
            settings.set_clusters(2);
            settings.set_levels(1);
            auto* vector = settings.mutable_settings();
            vector->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
            vector->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
            vector->set_vector_dimension(2);
            vector->set_m(8);
            vector->set_ef_construction(64);
            const auto table = ss->Tables.at(postingId);
            const auto embeddingId = table->GetColumnIdByNameSlow("custom_embedding");
            UNIT_ASSERT(embeddingId);
            // A copied table may carry a source graph identity. The serializer
            // must derive the local graph from the current owning index instead.
            TPathId(999, 999).ToProto(table->TableDescription.MutableLocalHnswIndex()->MutableIndexId());
            NKikimrSchemeOp::TTableDescription creation;
            ss->FillTableDescription(postingId, 0, 1, &creation);
            UNIT_ASSERT_VALUES_EQUAL(creation.TableIndexesSize(), 0);
            UNIT_ASSERT(creation.HasLocalHnswIndex());
            const auto& metadata = creation.GetLocalHnswIndex();
            UNIT_ASSERT_VALUES_EQUAL(TPathId::FromProto(metadata.GetIndexId()), indexId);
            UNIT_ASSERT_VALUES_EQUAL(metadata.GetHnswIndexDescription().GetEmbeddingColumnId(), embeddingId);
            UNIT_ASSERT_VALUES_EQUAL(metadata.GetHnswIndexDescription().GetSettings().SerializeAsString(), settings.SerializeAsString());
            NDataShard::TUserTable persisted(1, creation, 2);
            UNIT_ASSERT_VALUES_EQUAL(persisted.HnswIndexes.at(indexId).VectorColumnTag, embeddingId);
            UNIT_ASSERT(persisted.Indexes.empty());
            UNIT_ASSERT(!persisted.HasAsyncIndexes());
            table->TableDescription.ClearLocalHnswIndex();

            // Publication uses current index metadata, without settings or an
            // embedding-column name passed in the Apply/Alter request.
            vector->set_vector_dimension(4);
            table->AlterData = new TTableInfo::TAlterTableInfo();
            table->AlterData->AlterVersion = table->AlterVersion + 1;
            table->AlterData->TableDescriptionFull = NKikimrSchemeOp::TTableDescription();
            table->AlterData->PartitionConfigFull().CopyFrom(table->PartitionConfig());
            table->AlterData->PartitionConfigFull().SetShadowData(false);
            UNIT_ASSERT_VALUES_EQUAL(table->AlterData->TableDescriptionFull->TableIndexesSize(), 0);
            NKikimrTxDataShard::TFlatSchemeTransaction publication;
            UNIT_ASSERT(publication.ParseFromString(ss->FillAlterTableTxBody(postingId,
                table->GetPartitions().front()->ShardIdx, {})));
            UNIT_ASSERT_VALUES_EQUAL(publication.GetAlterTable().TableIndexesSize(), 0);
            UNIT_ASSERT(publication.GetAlterTable().HasLocalHnswIndex());
            UNIT_ASSERT_VALUES_EQUAL(publication.GetAlterTable().GetLocalHnswIndex()
                .GetHnswIndexDescription().GetSettings().SerializeAsString(), settings.SerializeAsString());
            table->AlterData = nullptr;

            NKikimrSchemeOp::TTableDescription level;
            ss->FillTableDescription(levelId, 0, 1, &level);
            UNIT_ASSERT_VALUES_EQUAL(level.TableIndexesSize(), 0);
            UNIT_ASSERT(!level.HasLocalHnswIndex());
            return true;
        });
    }

    Y_UNIT_TEST(RebuildVectorIndexRejectsMismatchedDescription) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableRebuildIndex(true));
        ui64 txId = 100;
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "RebuildMetadata"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "embedding" Type: "String" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "idx" Type: EIndexTypeGlobalVectorKmeansTree
                KeyColumnNames: ["embedding"]
                VectorIndexKmeansTreeDescription { Settings {
                    settings { metric: DISTANCE_COSINE vector_type: VECTOR_TYPE_FLOAT vector_dimension: 2 }
                    clusters: 2 levels: 1
                } }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        const auto path = DescribePath(runtime, "/MyRoot/RebuildMetadata/idx", true, true, true);
        const TPathId indexId(TTestTxConfig::SchemeShard, path.GetPathDescription().GetSelf().GetPathId());
        auto* ss = dynamic_cast<TSchemeShard*>(runtime.FindActor(ResolveTablet(runtime, TTestTxConfig::SchemeShard)));
        UNIT_ASSERT(ss);
        auto index = ss->Indexes.at(indexId);
        const auto original = index->SpecializedIndexDescription;
        for (ui32 alternative = 0; alternative < 3; ++alternative) {
            runtime.RunCall([&] {
                if (alternative == 0) {
                    index->SpecializedIndexDescription.emplace<std::monostate>();
                } else if (alternative == 1) {
                    index->SpecializedIndexDescription.emplace<NKikimrSchemeOp::THnswIndexDescription>();
                } else {
                    index->SpecializedIndexDescription.emplace<NKikimrSchemeOp::TFulltextIndexDescription>();
                }
                return true;
            });
            TestRebuildVectorIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot",
                "/MyRoot/RebuildMetadata", "idx", {"embedding"}, Ydb::StatusIds::BAD_REQUEST);
        }
        runtime.RunCall([&] {
            index->SpecializedIndexDescription = original;
            return true;
        });
        TestDescribeResult(DescribePath(runtime, "/MyRoot/RebuildMetadata/idx", true, true, true),
            {NLs::IndexState(NKikimrSchemeOp::EIndexStateReady)});
    }

    Y_UNIT_TEST_TWIN(RestartWithMismatchedDescriptionCanBeCancelled, Fulltext) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "vectors"
            Columns { Name: "id" Type: "Uint64" }
            Columns { Name: "embedding" Type: "String" }
            KeyColumnNames: ["id"]
        )");
        env.TestWaitNotification(runtime, txId);
        TBlockEvents<TEvDataShard::TEvLocalKMeansRequest> blocker(runtime);
        const ui64 buildId = ++txId;
        AsyncBuildVectorIndex(runtime, buildId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/vectors", "idx", {"embedding"});
        runtime.WaitFor("LocalKMeansRequest", [&] { return blocker.size(); });

        NKikimrSchemeOp::TIndexCreationConfig config;
        if (Fulltext) {
            config.MutableFulltextIndexDescription();
        }
        TStringStream escapedConfig;
        NYql::EscapeArbitraryAtom(config.SerializeAsString(), '"', &escapedConfig);
        LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, Sprintf(R"(
            (
                (let key '( '('Id (Uint64 '%lu)) ))
                (let value '( '('CreationConfig (String '%s)) ))
                (return (AsList (UpdateRow 'IndexBuild key value)))
            )
        )", buildId, escapedConfig.Str().c_str()));

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        blocker.Stop().Unblock();
        const auto restored = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_STRING_CONTAINS(restored.DebugString(), "Persisted index type and description do not match");
        UNIT_ASSERT_DOUBLES_EQUAL(restored.GetIndexBuild().GetProgress(), 0.0, 1e-6);
        UNIT_ASSERT_STRING_CONTAINS(TestGetBuildIndexHtml(runtime, TTestTxConfig::SchemeShard, buildId), "IsBroken: YES");
        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        env.TestWaitNotification(runtime, buildId);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        const auto cancelled = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(cancelled.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_CANCELLED,
            cancelled.DebugString());
    }

    Y_UNIT_TEST_TWIN(VectorPrimaryKeyEmbeddingClusteredBuild, SmallBatch) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "KeyVectors"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "payload" Type: "String" }
            KeyColumnNames: ["key", "embedding"]
        )");
        env.TestWaitNotification(runtime, txId);
        TVector<TString> vectors;
        TVector<TCell> cells;
        vectors.reserve(64);
        const TString largePayload(2_MB + 1, 'a');
        for (ui32 key = 0; key < 64; ++key) {
            const float vector[] = {float(key + 1), float(64 - key)};
            vectors.emplace_back(reinterpret_cast<const char*>(vector), sizeof(vector));
            vectors.back().push_back(char(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT));
            cells.push_back(TCell::Make(key));
            cells.emplace_back(vectors.back().data(), vectors.back().size());
            const TStringBuf payload = key == 0 ? TStringBuf(largePayload) : TStringBuf("payload");
            cells.emplace_back(payload.data(), payload.size());
        }
        WriteOp(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot/KeyVectors", 0,
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
            {1, 2, 3}, TSerializedCellMatrix(cells, 64, 3), true);
        Ydb::Table::TableIndex index;
        index.set_name("idx");
        index.add_index_columns("embedding");
        index.add_data_columns("payload");
        auto* tree = index.mutable_global_vector_kmeans_tree_index()->mutable_vector_settings();
        // Exercise both MAIN_TO_BUILD and BUILD_TO_BUILD before posting upload.
        tree->set_clusters(2);
        tree->set_levels(3);
        auto* settings = tree->mutable_settings();
        settings->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings->set_vector_dimension(2);
        bool sawLocalScan = false;
        auto scanObserver = runtime.AddObserver<TEvDataShard::TEvLocalKMeansRequest>([&](const auto& ev) {
            const auto& scanSettings = ev->Get()->Record.GetScanSettings();
            UNIT_ASSERT_VALUES_EQUAL(scanSettings.GetMaxBatchBytes(), SmallBatch ? 1_MB : 2_MB);
            UNIT_ASSERT_VALUES_EQUAL(scanSettings.GetMaxPrefixCacheBytes(), SmallBatch ? 1_MB : 8_MB);
            sawLocalScan = true;
        });
        bool sawOversizedUpload = false;
        auto uploads = runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            for (const auto& row : record.GetRows()) {
                if (row.GetValueColumns().size() > 2_MB) {
                    UNIT_ASSERT_VALUES_EQUAL(record.RowsSize(), 1);
                    sawOversizedUpload = true;
                }
            }
        });
        auto* request = CreateBuildIndexRequest(++txId, "/MyRoot", "/MyRoot/KeyVectors", index);
        auto* scanSettings = request->Record.MutableSettings()->MutableScanSettings();
        scanSettings->Clear();
        if (SmallBatch) {
            scanSettings->SetMaxBatchBytes(1_MB);
        }
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor(), request);
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT(sawLocalScan);
        UNIT_ASSERT(sawOversizedUpload);
        const auto status = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
        UNIT_ASSERT_VALUES_EQUAL_C(status.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
            status.DebugString());
        const TString path = "/MyRoot/KeyVectors/idx/indexImplPostingTable";
        const auto posting = DescribePath(runtime, path, true, true, true);
        const auto& keys = posting.GetPathDescription().GetTable().GetKeyColumnNames();
        TVector<bool> seen(vectors.size());
        ui32 rows = 0;
        for (ui64 tablet : GetTableShards(runtime, TTestTxConfig::SchemeShard, path)) {
            const auto result = ReadTable(runtime, tablet, "indexImplPostingTable",
                {keys.begin(), keys.end()}, {"key", "embedding", "payload"});
            const auto list = NClient::TValue::Create(result)["Result"]["List"];
            for (size_t i = 0; i < list.Size(); ++i) {
                const ui32 key = list[i]["key"];
                UNIT_ASSERT(key < vectors.size());
                UNIT_ASSERT_C(!seen[key], "Duplicate posting row for key " << key);
                seen[key] = true;
                UNIT_ASSERT_VALUES_EQUAL(TString(list[i]["embedding"]), vectors[key]);
                const TStringBuf expectedPayload = key == 0 ? TStringBuf(largePayload) : TStringBuf("payload");
                UNIT_ASSERT_C(TString(list[i]["payload"]) == expectedPayload, "Unexpected payload for key " << key);
                ++rows;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(rows, 64u);
    }

    Y_UNIT_TEST_TWIN(KMeansLevelUploadBatches, Prefixed) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Vectors"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "prefix" Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        constexpr ui32 clusters = 1024;
        constexpr ui32 dimensions = 1536;
        constexpr ui32 rows = clusters + (Prefixed ? 1 : 0);
        TVector<TString> embeddings(Reserve(rows));
        TVector<TCell> cells(Reserve(3 * rows));
        TVector<float> coordinates(dimensions);
        for (ui32 key = 0; key < rows; ++key) {
            // Distinct one-hot vectors give every sampled centroid a posting.
            coordinates[key] = 1.0f;
            auto& embedding = embeddings.emplace_back(reinterpret_cast<const char*>(coordinates.data()), dimensions * sizeof(float));
            embedding.push_back(char(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT));
            coordinates[key] = 0.0f;
            cells.push_back(TCell::Make(key));
            // The final row of the prefixed case exercises the next prefix after a split.
            cells.push_back(TCell::Make(ui32(key >= clusters)));
            cells.emplace_back(embedding.data(), embedding.size());
        }
        WriteOp(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot/Vectors", 0,
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
            {1, 2, 3}, TSerializedCellMatrix(cells, rows, 3), true);

        using TScanResponse = std::conditional_t<Prefixed, TEvDataShard::TEvPrefixKMeansResponse, TEvDataShard::TEvLocalKMeansResponse>;
        ui64 readRows = 0;
        auto scanReads = runtime.AddObserver<TScanResponse>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetStatus() == NKikimrIndexBuilder::DONE) {
                readRows += record.GetMeteringStats().GetReadRows();
            }
        });

        THashMap<ui64, TVector<ui64>> uploadBytes;
        auto uploads = runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            ui64 bytes = 0;
            for (const auto& row : record.GetRows()) {
                bytes += row.GetKeyColumns().size() + row.GetValueColumns().size();
            }
            uploadBytes[record.GetTableId()].push_back(bytes);
        });

        Ydb::Table::TableIndex index;
        index.set_name("idx");
        if (Prefixed) {
            index.add_index_columns("prefix");
        }
        index.add_index_columns("embedding");
        index.add_data_columns("embedding");
        auto* tree = index.mutable_global_vector_kmeans_tree_index()->mutable_vector_settings();
        tree->set_clusters(clusters);
        tree->set_levels(1);
        auto* settings = tree->mutable_settings();
        settings->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN);
        settings->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings->set_vector_dimension(dimensions);
        auto* request = CreateBuildIndexRequest(++txId, "/MyRoot", "/MyRoot/Vectors", index);
        request->Record.MutableSettings()->MutableScanSettings()->Clear();
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor(), request);
        env.TestWaitNotification(runtime, txId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
            build.DebugString());

        // The large prefix fits the replay cache. A seek after upload backpressure can reread the next prefix's first row.
        UNIT_ASSERT_GE(readRows, rows);
        UNIT_ASSERT_LE(readRows, rows + (Prefixed ? 1 : 0));

        const TString levelPath = "/MyRoot/Vectors/idx/indexImplLevelTable";
        const auto level = DescribePath(runtime, levelPath, true, true, true);
        TestDescribeResult(level, {NLs::PathExist});
        const auto& levelBatches = uploadBytes.at(level.GetPathDescription().GetSelf().GetPathId());
        UNIT_ASSERT_GT(levelBatches.size(), 1);
        for (const ui64 bytes : levelBatches) {
            UNIT_ASSERT_LE(bytes, 2_MB);
        }

        const TString postingPath = "/MyRoot/Vectors/idx/indexImplPostingTable";
        const auto posting = DescribePath(runtime, postingPath, true, true, true);
        TestDescribeResult(posting, {NLs::PathExist});
        const auto& postingBatches = uploadBytes.at(posting.GetPathDescription().GetSelf().GetPathId());
        UNIT_ASSERT_GT(postingBatches.size(), 1);
        for (const ui64 bytes : postingBatches) {
            UNIT_ASSERT_LE(bytes, 2_MB);
        }
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, levelPath), rows);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, postingPath), rows);
    }

    Y_UNIT_TEST_TWIN(KMeansOverlapPostingBatches, Prefixed) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableConsistentVectorIndexBuild(true);
        ui64 txId = 100;
        ui64 schemeShard = TTestTxConfig::SchemeShard;
        const TString database = Prefixed ? "/MyRoot/ServerLessDB" : "/MyRoot";
        if constexpr (Prefixed) {
            TestCreateServerLessDb(runtime, env, txId, schemeShard);
        }
        const TString tablePath = database + "/Vectors";
        TestCreateTable(runtime, schemeShard, ++txId, database, R"(
            Name: "Vectors"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "prefix" Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "payload" Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, schemeShard);

        constexpr ui32 clusters = Prefixed ? 300 : 128;
        constexpr size_t payloadBytes = 512_KB;
        static_assert(!Prefixed || clusters * payloadBytes > NActors::EventMaxByteSize);
        const TString largePayload(payloadBytes, 'a');
        const TString updatedPayload(payloadBytes, 'b');
        TVector<TString> embeddings(Reserve(clusters));
        TVector<TCell> cells(Reserve(4 * clusters));
        TVector<float> coordinates(clusters);
        for (ui32 key = 0; key < clusters; ++key) {
            coordinates[key] = 1.0f;
            auto& embedding = embeddings.emplace_back(reinterpret_cast<const char*>(coordinates.data()), clusters * sizeof(float));
            embedding.push_back(char(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT));
            coordinates[key] = 0.0f;
            cells.push_back(TCell::Make(key));
            cells.push_back(TCell::Make(ui32(0)));
            cells.emplace_back(embedding.data(), embedding.size());
            // In the prefixed build, key 0 goes through border filtering and
            // key 1 exercises a wide group handled directly by the scan.
            const TStringBuf payload = (key == 0 || (Prefixed && key == 1))
                ? TStringBuf(largePayload) : TStringBuf("small");
            cells.emplace_back(payload.data(), payload.size());
        }
        WriteOp(runtime, schemeShard, ++txId, tablePath, 0,
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
            {1, 2, 3, 4}, TSerializedCellMatrix(cells, clusters, 4), true);

        using TScanRequest = std::conditional_t<Prefixed, TEvDataShard::TEvPrefixKMeansRequest, TEvDataShard::TEvLocalKMeansRequest>;
        TBlockEvents<TScanRequest> scan(runtime, [](const auto& ev) {
            if constexpr (!Prefixed) {
                // Exercise physical reads for local K-means and cached replay for the prefixed scan.
                ev->Get()->Record.MutableScanSettings()->SetMaxPrefixCacheBytes(0);
            }
            return true;
        });

        Ydb::Table::TableIndex index;
        index.set_name("idx");
        if (Prefixed) {
            index.add_index_columns("prefix");
        }
        index.add_index_columns("embedding");
        index.add_data_columns("payload");
        auto* tree = index.mutable_global_vector_kmeans_tree_index()->mutable_vector_settings();
        tree->set_clusters(clusters);
        tree->set_levels(1);
        tree->set_overlap_clusters(clusters);
        tree->set_overlap_ratio(0); // Keep every matching centroid.
        auto* settings = tree->mutable_settings();
        settings->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN);
        settings->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings->set_vector_dimension(clusters);
        const ui64 buildId = ++txId;
        auto* request = CreateBuildIndexRequest(buildId, database, tablePath, index);
        request->Record.MutableSettings()->MutableScanSettings()->Clear();
        ForwardToTablet(runtime, schemeShard, runtime.AllocateEdgeActor(), request);
        runtime.WaitFor("K-means scan request", [&] { return !scan.empty(); });

        TMeteringStats expectedBilled = TMeteringStatsHelper::ZeroValue();
        if constexpr (Prefixed) {
            // The initial prefix-table build is complete. Use the work SchemeShard
            // accepted up to this point as the baseline for the restart check.
            const auto html = TestGetBuildIndexHtml(runtime, schemeShard, buildId);
            constexpr TStringBuf label = "Processed: ";
            const size_t labelPos = html.find(label);
            UNIT_ASSERT(labelPos != TString::npos);
            const size_t start = labelPos + label.size();
            const size_t end = html.find('\n', start);
            UNIT_ASSERT(end != TString::npos);
            UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(html.substr(start, end - start), &expectedBilled));
        }

        const auto& scanRequest = scan.front()->Get()->Record;
        const bool withForeign = scanRequest.GetOverlapOutForeign();
        const auto output = DescribePath(runtime, schemeShard, scanRequest.GetOutputName(), true, true, true);
        TestDescribeResult(output, {NLs::PathExist});
        const ui64 outputId = output.GetPathDescription().GetSelf().GetPathId();

        const TString postingPath = tablePath + "/idx/indexImplPostingTable";
        const auto posting = DescribePath(runtime, schemeShard, postingPath, true, true, true);
        TestDescribeResult(posting, {NLs::PathExist});
        const ui64 postingId = posting.GetPathDescription().GetSelf().GetPathId();

        // The build snapshot is already fixed. Catch-up must replace the payload
        // in all postings while keeping each upload within the byte limit.
        const TVector<TCell> updatedCells{TCell::Make(ui32(0)), TCell(updatedPayload)};
        WriteOp(runtime, schemeShard, ++txId, tablePath, 0,
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
            {1, 4}, TSerializedCellMatrix(updatedCells, 1, 2), true);

        bool sawFinalFilter = false;
        bool restarted = false;
        auto filterRequests = runtime.AddObserver<TEvDataShard::TEvFilterKMeansRequest>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetOutputName() == postingPath) {
                UNIT_ASSERT(!restarted);
                sawFinalFilter = true;
            }
        });
        auto countWork = [&](const auto& ev) {
            auto* stats = ev->Get()->Record.MutableMeteringStats();
            stats->SetCpuTimeUs(0);
            expectedBilled += *stats;
        };
        auto prefixReplies = runtime.AddObserver<TEvDataShard::TEvPrefixKMeansResponse>(countWork);
        bool sawCompactWideBorder = false;
        auto filterReplies = runtime.AddObserver<TEvDataShard::TEvFilterKMeansResponse>([&](const auto& ev) {
            countWork(ev);
            const auto& record = ev->Get()->Record;
            for (const auto& border : record.GetCompactBorders()) {
                const TSerializedCellVec key(border.GetSourceKey());
                if (key.GetCells().front().AsValue<ui32>() == 0) {
                    UNIT_ASSERT(!restarted);
                    UNIT_ASSERT(record.GetFirstKeyRows().empty() && record.GetLastKeyRows().empty());
                    UNIT_ASSERT_VALUES_EQUAL(border.CandidatesSize(), clusters);
                    UNIT_ASSERT_VALUES_EQUAL(border.PayloadsSize(), 1);
                    UNIT_ASSERT_LT(ev->Get()->CalculateSerializedSize(), payloadBytes + 64_KB);
                    sawCompactWideBorder = true;
                }
            }
        });
        auto borderReplies = runtime.AddObserver<TEvIndexBuilder::TEvUploadSampleKResponse>([&](const auto& ev) {
            if (ev->Get()->Record.GetUploadStatus() == Ydb::StatusIds::SUCCESS) {
                countWork(ev);
            }
        });
        ui64 firstBorderGeneration = 0;
        TActorId firstBorderUpload;
        TBlockEvents<TEvTxUserProxy::TEvUploadRowsResponse> firstBorderAck(runtime, [&](const auto& ev) {
            return firstBorderUpload && ev->Sender == firstBorderUpload;
        });
        TActorId staleBorderUpload;
        THashSet<TActorId> legacyReplayUploaders;
        size_t legacyReplayBatches = 0;
        ui64 staleParent = 0;
        bool staleUploadRejected = false;
        auto uploadReplies = runtime.AddObserver<TEvDataShard::TEvUploadRowsResponse>([&](const auto& ev) {
            auto& record = ev->Get()->Record;
            if (staleBorderUpload && ev->GetRecipientRewrite() == staleBorderUpload) {
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), ui32(NKikimrTxDataShard::TError::BAD_ARGUMENT));
                UNIT_ASSERT_VALUES_EQUAL(record.GetErrorDescription(), "Stale index build upload");
                staleUploadRejected = true;
            } else if (legacyReplayUploaders.erase(ev->GetRecipientRewrite())) {
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), ui32(NKikimrTxDataShard::TError::OK));
                UNIT_ASSERT(!record.GetFencedRowsApplied());
                // Allow the test's replacement uploader to continue after its legacy write.
                record.SetFencedRowsApplied(true);
                ++legacyReplayBatches;
            }
        });
        bool sawDelta = false;
        auto deltaRequests = runtime.AddObserver<TEvDataShard::TEvDeltaKMeansRequest>([&](const auto& ev) {
            ev->Get()->Record.MutableScanSettings()->SetMaxCheckpointBytes(1);
            sawDelta = true;
        });
        THashSet<ui64> largeRowParents;
        THashSet<ui64> domesticParents;
        THashSet<ui64> finalParents;
        THashSet<ui64> otherWideRowParents;
        THashSet<ui64> updatedParents;
        auto uploads = runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([&](const auto& ev) {
            auto& record = ev->Get()->Record;
            const bool finalPosting = record.GetTableId() == postingId;
            if (record.GetTableId() != outputId && !finalPosting) {
                return;
            }
            if (finalPosting && record.HasFencedRows()) {
                UNIT_ASSERT(record.GetRows().empty());
                const auto& fenced = record.GetFencedRows();
                const auto generation = fenced.GetFence().GetGeneration();
                if (!restarted && !firstBorderUpload) {
                    firstBorderUpload = ev->Sender;
                    firstBorderGeneration = generation;
                }
                if (restarted && generation == firstBorderGeneration) {
                    UNIT_ASSERT(sawDelta);
                    const TSerializedCellVec key(fenced.GetRows(0).GetKeyColumns());
                    UNIT_ASSERT_VALUES_EQUAL(key.GetCells().at(1).AsValue<ui32>(), 0);
                    staleParent = key.GetCells().front().AsValue<ui64>();
                    staleBorderUpload = ev->Sender;
                    return;
                }
                if (restarted) {
                    // A legacy SchemeShard replays the borders without advancing the fence.
                    legacyReplayUploaders.insert(ev->Sender);
                    record.MutableRows()->Swap(record.MutableFencedRows()->MutableRows());
                    record.ClearFencedRows();
                }
            }
            const bool foreignLayout = withForeign && !finalPosting;
            ui64 bytes = 0;
            const auto& rows = record.HasFencedRows() ? record.GetFencedRows().GetRows() : record.GetRows();
            for (const auto& row : rows) {
                bytes += row.GetKeyColumns().size() + row.GetValueColumns().size();
                const TSerializedCellVec key(row.GetKeyColumns());
                const auto sourceKey = key.GetCells().at(foreignLayout ? 0 : 1).AsValue<ui32>();
                if (Prefixed && finalPosting && sourceKey == 1) {
                    UNIT_ASSERT(!sawDelta);
                    const TSerializedCellVec value(row.GetValueColumns());
                    UNIT_ASSERT(value.GetCells().back().AsBuf() == largePayload);
                    otherWideRowParents.insert(key.GetCells().front().AsValue<ui64>());
                } else if (sourceKey == 0) {
                    const TSerializedCellVec value(row.GetValueColumns());
                    const ui64 parent = key.GetCells().at(foreignLayout ? 1 : 0).AsValue<ui64>();
                    if (finalPosting && sawDelta) {
                        UNIT_ASSERT(value.GetCells().back().AsBuf() == updatedPayload);
                        updatedParents.insert(parent);
                        continue;
                    }
                    UNIT_ASSERT(value.GetCells().back().AsBuf() == largePayload);
                    if (record.GetTableId() == outputId) {
                        largeRowParents.insert(parent);
                    }
                    if (finalPosting) {
                        finalParents.insert(parent);
                    }
                    if (foreignLayout && !value.GetCells().at(0).AsValue<bool>()) {
                        domesticParents.insert(parent);
                    }
                }
            }
            UNIT_ASSERT_LE_C(bytes, 2_MB, "table " << record.GetTableId() << " delta " << sawDelta);
        });
        bool sawDeltaCheckpoint = false;
        auto deltaReplies = runtime.AddObserver<TEvDataShard::TEvDeltaKMeansResponse>([&](const auto& ev) {
            countWork(ev);
            const auto& record = ev->Get()->Record;
            if (record.GetLastKeyAck().empty()) {
                return;
            }
            const TSerializedCellVec key(record.GetLastKeyAck());
            UNIT_ASSERT_VALUES_EQUAL(key.GetCells().front().AsValue<ui32>(), 0);
            UNIT_ASSERT_VALUES_EQUAL(updatedParents.size(), clusters);
            sawDeltaCheckpoint = true;
        });
        scan.Stop().Unblock();
        if constexpr (Prefixed) {
            runtime.WaitFor("first border batch acknowledged", [&] { return !firstBorderAck.empty(); });
            UNIT_ASSERT_VALUES_EQUAL(firstBorderAck.front()->Get()->Status, Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_LT(finalParents.size(), clusters);
            restarted = true;
            RebootTablet(runtime, schemeShard, runtime.AllocateEdgeActor());
        }
        env.TestWaitNotification(runtime, buildId, schemeShard);

        if constexpr (Prefixed) {
            UNIT_ASSERT_GT(legacyReplayBatches, 0);
            const auto html = TestGetBuildIndexHtml(runtime, schemeShard, buildId);
            UNIT_ASSERT_STRING_CONTAINS(html, "Billed: " + expectedBilled.ShortDebugString());

            firstBorderAck.Stop().Unblock();
            runtime.WaitFor("stale border upload rejected", [&] { return staleUploadRejected; });
            const auto postingShards = GetTableShards(runtime, schemeShard, postingPath);
            UNIT_ASSERT_VALUES_EQUAL(postingShards.size(), 1);
            const auto result = LocalMiniKQL(runtime, postingShards.front(), TStringBuilder() << R"((
                (let key '('('__ydb_parent (Uint64 ')" << staleParent << R"()) '('key (Uint32 '0))))
                (return (AsList (SetResult 'Result (SelectRow '__user__indexImplPostingTable key '('payload)))))
            ))");
            const auto& row = result.GetValue().GetStruct(0).GetOptional().GetOptional();
            UNIT_ASSERT_VALUES_EQUAL(row.StructSize(), 1);
            UNIT_ASSERT(row.GetStruct(0).GetOptional().GetBytes() == updatedPayload);
        }

        const auto build = TestGetBuildIndex(runtime, schemeShard, database, buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
            build.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(largeRowParents.size(), clusters);
        UNIT_ASSERT_VALUES_EQUAL(domesticParents.size(), withForeign ? 1 : 0);
        UNIT_ASSERT_VALUES_EQUAL(sawFinalFilter, Prefixed);
        UNIT_ASSERT_VALUES_EQUAL(sawCompactWideBorder, Prefixed);
        UNIT_ASSERT(sawDelta);
        UNIT_ASSERT(sawDeltaCheckpoint);
        UNIT_ASSERT_VALUES_EQUAL(finalParents.size(), clusters);
        UNIT_ASSERT_VALUES_EQUAL(otherWideRowParents.size(), Prefixed ? clusters : 0);
        UNIT_ASSERT(updatedParents == finalParents);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, schemeShard, postingPath), clusters * clusters);
    }

    Y_UNIT_TEST_TWIN(KMeansBorderUploadPinsPostingTable, RollingUpgrade) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const ui64 schemeShard = TTestTxConfig::SchemeShard;
        const TString tablePath = "/MyRoot/Vectors";
        const TString postingPath = tablePath + "/idx/indexImplPostingTable";
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Vectors"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "prefix" Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "payload" Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        constexpr ui32 clusters = 4;
        TVector<TString> embeddings(clusters, TString(clusters + 1, '\0'));
        TVector<TCell> cells;
        for (ui32 key = 0; key < clusters; ++key) {
            auto& embedding = embeddings[key];
            embedding[key] = 1;
            embedding.back() = char(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT8);
            cells.push_back(TCell::Make(key));
            cells.push_back(TCell::Make(ui32(0)));
            cells.emplace_back(embedding);
            cells.emplace_back(TStringBuf("old"));
        }
        WriteOp(runtime, schemeShard, ++txId, tablePath, 0,
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
            {1, 2, 3, 4}, TSerializedCellMatrix(cells, clusters, 4), true);

        Ydb::Table::TableIndex index;
        index.set_name("idx");
        index.add_index_columns("prefix");
        index.add_index_columns("embedding");
        index.add_data_columns("payload");
        auto* tree = index.mutable_global_vector_kmeans_tree_index()->mutable_vector_settings();
        tree->set_clusters(clusters);
        tree->set_levels(1);
        tree->set_overlap_clusters(clusters);
        tree->set_overlap_ratio(0);
        auto* settings = tree->mutable_settings();
        settings->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN);
        settings->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT8);
        settings->set_vector_dimension(clusters);

        constexpr ui32 maxBatchRetries = 1;
        constexpr ui32 legacyRepliesBeforeUpgrade = 3;
        auto startBuild = [&](ui64 buildId) {
            auto* request = CreateBuildIndexRequest(buildId, "/MyRoot", tablePath, index);
            auto* settings = request->Record.MutableSettings()->MutableScanSettings();
            settings->SetMaxBatchBytes(1);
            settings->SetMaxBatchRetries(maxBatchRetries);
            ForwardToTablet(runtime, schemeShard, runtime.AllocateEdgeActor(), request);
        };
        TActorId firstBorderUpload;
        TPathId originalPosting;
        ui64 originalGeneration = 0;
        ui64 replacementGeneration = 0;
        std::optional<TString> firstReplacementKey;
        std::optional<TString> waitingKey;
        TActorId legacyReceiverUpload;
        ui32 legacyReplies = 0;
        auto uploadReplies = runtime.AddObserver<TEvDataShard::TEvUploadRowsResponse>([&](const auto& ev) {
            if (legacyReceiverUpload && ev->GetRecipientRewrite() == legacyReceiverUpload) {
                const auto& record = ev->Get()->Record;
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), ui32(NKikimrTxDataShard::TError::OK));
                UNIT_ASSERT(!record.GetFencedRowsApplied());
                ++legacyReplies;
            }
        });
        auto uploads = runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([&](const auto& ev) {
            auto& record = ev->Get()->Record;
            if (!record.HasFencedRows()) {
                return;
            }
            const auto& fenced = record.GetFencedRows();
            const auto& fence = fenced.GetFence();
            const auto posting = TPathId::FromProto(fence.GetTargetTableId());
            UNIT_ASSERT_VALUES_EQUAL(record.GetTableId(), posting.LocalPathId);
            UNIT_ASSERT_VALUES_EQUAL(fenced.RowsSize(), 1);
            if (!firstBorderUpload) {
                firstBorderUpload = ev->Sender;
                originalPosting = posting;
                originalGeneration = fence.GetGeneration();
            } else if (posting != originalPosting) {
                replacementGeneration = fence.GetGeneration();
                if constexpr (RollingUpgrade) {
                    UNIT_ASSERT(record.GetRows().empty());
                    const auto& key = fenced.GetRows(0).GetKeyColumns();
                    if (!firstReplacementKey) {
                        firstReplacementKey = key;
                    } else if (legacyReplies < legacyRepliesBeforeUpgrade) {
                        UNIT_ASSERT_UNEQUAL(key, *firstReplacementKey);
                        if (!waitingKey) {
                            waitingKey = key;
                        }
                        UNIT_ASSERT_VALUES_EQUAL(key, *waitingKey);
                        legacyReceiverUpload = ev->Sender;
                        // An older DataShard sees the original empty Rows field.
                        record.ClearFencedRows();
                    } else if (waitingKey) {
                        UNIT_ASSERT_VALUES_EQUAL(key, *waitingKey);
                        waitingKey.reset();
                    }
                }
            }
        });
        TBlockEvents<TEvTxUserProxy::TEvUploadRowsResponse> firstBorderAck(runtime, [&](const auto& ev) {
            return firstBorderUpload && ev->Sender == firstBorderUpload;
        });
        const ui64 firstBuild = ++txId;
        startBuild(firstBuild);
        runtime.WaitFor("first border batch acknowledged", [&] { return !firstBorderAck.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(firstBorderAck.front()->Get()->Status, Ydb::StatusIds::SUCCESS);
        TestCancelBuildIndex(runtime, ++txId, schemeShard, "/MyRoot", firstBuild);
        env.TestWaitNotification(runtime, firstBuild);
        const auto cancelled = TestGetBuildIndex(runtime, schemeShard, "/MyRoot", firstBuild);
        UNIT_ASSERT_VALUES_EQUAL(cancelled.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_CANCELLED);

        cells.clear();
        for (ui32 key = 0; key < clusters; ++key) {
            cells.push_back(TCell::Make(key));
            cells.emplace_back(TStringBuf("new"));
        }
        WriteOp(runtime, schemeShard, ++txId, tablePath, 0,
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
            {1, 4}, TSerializedCellMatrix(cells, clusters, 2), true);

        const ui64 replacementBuild = ++txId;
        startBuild(replacementBuild);
        env.TestWaitNotification(runtime, replacementBuild);
        const auto replacement = TestGetBuildIndex(runtime, schemeShard, "/MyRoot", replacementBuild);
        UNIT_ASSERT_VALUES_EQUAL(replacement.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        UNIT_ASSERT_VALUES_EQUAL(replacementGeneration, originalGeneration);
        if constexpr (RollingUpgrade) {
            UNIT_ASSERT_VALUES_EQUAL(legacyReplies, legacyRepliesBeforeUpgrade);
            UNIT_ASSERT(!waitingKey);
        }
        const auto posting = DescribePath(runtime, schemeShard, postingPath, true, true, true);
        const auto& postingDesc = posting.GetPathDescription();
        UNIT_ASSERT_UNEQUAL(postingDesc.GetSelf().GetPathId(), originalPosting.LocalPathId);

        TBlockEvents<TEvIndexBuilder::TEvUploadSampleKResponse> cancelledUpload(runtime, [&](const auto& ev) {
            return ev->Get()->Record.GetId() == firstBuild;
        });
        firstBorderAck.Stop().Unblock();
        runtime.WaitFor("cancelled upload rejected", [&] { return !cancelledUpload.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(cancelledUpload.front()->Get()->Record.GetUploadStatus(), Ydb::StatusIds::PRECONDITION_FAILED);
        const auto& keys = postingDesc.GetTable().GetKeyColumnNames();
        ui32 rows = 0;
        for (ui64 tablet : GetTableShards(runtime, schemeShard, postingPath)) {
            const auto result = ReadTable(runtime, tablet, "indexImplPostingTable", {keys.begin(), keys.end()}, {"payload"});
            const auto list = NClient::TValue::Create(result)["Result"]["List"];
            for (size_t i = 0; i < list.Size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(TString(list[i]["payload"]), "new");
                ++rows;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(rows, clusters * clusters);
    }

    Y_UNIT_TEST_TWIN(CreateAndDrop, Consistent) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableConsistentVectorIndexBuild(Consistent);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        // Write data directly into shards
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 200);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
            {NLs::PathExist, NLs::IndexesCount(0), NLs::PathVersionEqual(3)});

        ui64 buildIndexTx = ++txId;
        TestBuildVectorIndex(runtime, buildIndexTx, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", "index1", {"embedding"});
        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);

        auto buildIndexOperations = TestListBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB");
        UNIT_ASSERT_VALUES_EQUAL(buildIndexOperations.EntriesSize(), 1);

        auto buildIndexOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL(buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
            {NLs::PathExist, NLs::IndexesCount(1), NLs::PathVersionEqual(Consistent ? 7 : 6)});

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true),
            {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});

        TestForgetBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
        buildIndexOperations = TestListBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB");
        UNIT_ASSERT_VALUES_EQUAL(buildIndexOperations.EntriesSize(), 0);

        TestDropTableIndex(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            TableName: "Table"
            IndexName: "index1"
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        Cerr << "... rebooting scheme shard" << Endl;
        RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
            {NLs::PathExist, NLs::IndexesCount(0), NLs::PathVersionEqual(Consistent ? 9 : 8)});
    }

    Y_UNIT_TEST(DeltaScanAppliesWritesDuringBuild) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableConsistentVectorIndexBuild(true);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 200);

        // Block the final posting level, so the new write below happens after the
        // build snapshot but before the index is switched to WriteOnly.
        TBlockEvents<TEvDataShard::TEvLocalKMeansResponse> localKBlocker(runtime, [&](const auto&) {
            return true;
        });

        ui64 buildIndexTx = ++txId;
        TestBuildVectorIndex(runtime, buildIndexTx, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", "index1", {"embedding"});

        runtime.WaitFor("localK", [&]{ return localKBlocker.size(); });

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true), {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateNotReady)});

        // This row is not covered by the build snapshot and must be applied by the delta scan.
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 200, 201);

        localKBlocker.Stop().Unblock();

        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);

        auto buildIndexOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL(buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true), {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});

        const auto postingRows = CountRows(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1/indexImplPostingTable");
        UNIT_ASSERT_VALUES_EQUAL(postingRows, 201);

        TestForgetBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
    }

    Y_UNIT_TEST(HnswDeltaScanAppliesWritesDuringBuild) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableHnswIndex(true);
        runtime.GetAppData().FeatureFlags.SetEnableConsistentVectorIndexBuild(true);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 200);

        // Hold the build before the delta scan, so the write below happens after the
        // build snapshot but before the index is switched to WriteOnly.
        TBlockEvents<TEvDataShard::TEvLocalKMeansResponse> localKBlocker(runtime, [&](const auto&) {
            return true;
        });
        bool sawDeltaScan = false;
        auto scanObserver = runtime.AddObserver<TEvDataShard::TEvDeltaKMeansRequest>([&](const auto& ev) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetScanSettings().GetMaxBatchBytes(), 8_MB);
            sawDeltaScan = true;
        });

        ui64 buildIndexTx = ++txId;
        Ydb::Table::TableIndex index;
        index.set_name("index1");
        index.add_index_columns("embedding");
        auto* vector = index.mutable_global_hnsw_index()->mutable_vector_settings();
        vector->set_clusters(4);
        vector->set_levels(1);
        vector->mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        vector->mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT8);
        vector->mutable_settings()->set_vector_dimension(4);
        TestBuildIndex(runtime, buildIndexTx, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", index);

        runtime.WaitFor("localK", [&]{ return localKBlocker.size(); });

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true), {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateNotReady)});

        // This row is not covered by the build snapshot and must be applied by the delta scan.
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 200, 201);

        localKBlocker.Stop().Unblock();

        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);
        UNIT_ASSERT(sawDeltaScan);

        auto buildIndexOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL_C(buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
            buildIndexOperation.DebugString());

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true), {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});

        const auto makeVector = [](ui32 key) {
            TVector<ui8> vec(5);
            for (ui32 i = 0; i < 4; ++i) {
                vec[i] = ((key + 106) * (10 * i + 7)) % 256;
                if (i == 2) {
                    vec[2] = ((key + 106) * 37) % 256;
                }
                if (i == 3) {
                    vec[3] = ((key + 106) * 47) % 256;
                }
            }
            vec[4] = (ui8)Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT8;
            return TString((const char*)vec.data(), vec.size());
        };

        // HNSW builds its graph from posting-table vectors, so every posting row,
        // including the one applied by the delta scan, must carry the embedding.
        const TString path = "/MyRoot/ServerLessDB/Table/index1/indexImplPostingTable";
        const auto posting = DescribePath(runtime, tenantSchemeShard, path, true, true, true);
        const auto& keys = posting.GetPathDescription().GetTable().GetKeyColumnNames();
        ui32 rows = 0;
        bool foundDeltaRow = false;
        for (ui64 tablet : GetTableShards(runtime, tenantSchemeShard, path)) {
            const auto result = ReadTable(runtime, tablet, "indexImplPostingTable",
                {keys.begin(), keys.end()}, {"key", "embedding"});
            const auto list = NClient::TValue::Create(result)["Result"]["List"];
            for (size_t i = 0; i < list.Size(); ++i) {
                const ui32 key = list[i]["key"];
                const TString embedding = TString(list[i]["embedding"]);
                UNIT_ASSERT_C(!embedding.empty(), "posting row for key " << key << " has no embedding");
                if (key == 200) {
                    UNIT_ASSERT_VALUES_EQUAL(embedding, makeVector(200));
                    foundDeltaRow = true;
                }
                ++rows;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(rows, 201u);
        UNIT_ASSERT_C(foundDeltaRow, "the row written during the build was not applied by the delta scan");

        TestForgetBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
    }

    Y_UNIT_TEST(PrefixedDeltaScanAppliesWritesDuringBuild) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableConsistentVectorIndexBuild(true);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        // WriteVectorTableRows sets prefix = key % 17, so keys [0, 16) cover prefixes [0, 15).
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 16);

        // Block the final posting level, so the write below happens after the build
        // snapshot but before the index is switched to WriteOnly.
        TBlockEvents<TEvDataShard::TEvLocalKMeansResponse> localKBlocker(runtime, [&](const auto&) {
            return true;
        });

        ui64 buildIndexTx = ++txId;
        TestBuildVectorIndex(runtime, buildIndexTx, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", "index1", {"prefix", "embedding"});

        runtime.WaitFor("localK", [&]{ return localKBlocker.size(); });

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true), {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateNotReady)});

        // Key 33 has prefix 16 (33 % 17), which is not present in the build snapshot.
        // The prefix differs from the key, so the delta scan must read the prefix column
        // instead of taking the leading key columns. It must insert both a new posting
        // row and a new prefix row.
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 33, 34);

        localKBlocker.Stop().Unblock();

        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);

        auto buildIndexOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL(buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true), {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady),
            NLs::IndexKeys({"prefix", "embedding"})});

        const auto postingRows = CountRows(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1/indexImplPostingTable");
        UNIT_ASSERT_VALUES_EQUAL(postingRows, 17);

        const auto prefixRows = CountRows(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1/indexImplPrefixTable");
        UNIT_ASSERT_VALUES_EQUAL(prefixRows, 17);

        TestForgetBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
    }

    Y_UNIT_TEST(RebuildVectorIndexFeatureFlag) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const ui64 schemeShard = TTestTxConfig::SchemeShard;
        ui64 txId = 100;

        auto setFlag = [&](bool enabled) {
            auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
            request->Record.MutableConfig()->MutableFeatureFlags()->SetEnableRebuildIndex(enabled);
            SetConfig(runtime, schemeShard, std::move(request));
        };

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        WriteVectorTableRows(runtime, schemeShard, ++txId, "/MyRoot/Table", 0, 0, 200);

        const ui64 buildTx = ++txId;
        TestBuildVectorIndex(runtime, buildTx, schemeShard, "/MyRoot", "/MyRoot/Table", "index1", {"embedding"});
        env.TestWaitNotification(runtime, buildTx);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, schemeShard, "/MyRoot", buildTx).GetIndexBuild().GetState(),
            Ydb::Table::IndexBuildState::STATE_DONE);

        TestRebuildVectorIndex(runtime, ++txId, schemeShard, "/MyRoot", "/MyRoot/Table", "index1", {"embedding"},
            Ydb::StatusIds::PRECONDITION_FAILED);

        setFlag(true);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> initiateBlocker(runtime, [](const auto& ev) {
            const auto& tx = ev->Get()->Record.GetTransaction(0);
            return tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateIndexBuild
                && tx.GetInitiateIndexBuild().GetIsRebuild();
        });
        const ui64 rebuildTx = ++txId;
        TestRebuildVectorIndex(runtime, rebuildTx, schemeShard, "/MyRoot", "/MyRoot/Table", "index1", {"embedding"});
        runtime.WaitFor("rebuild initiation", [&] { return !initiateBlocker.empty(); });

        setFlag(false);
        initiateBlocker.Stop().Unblock();
        env.TestWaitNotification(runtime, rebuildTx);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, schemeShard, "/MyRoot", rebuildTx).GetIndexBuild().GetState(),
            Ydb::Table::IndexBuildState::STATE_DONE);
    }

    void DoRebuildVectorIndex(bool cancel, bool reboot, bool rejectReplacement = false) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableRebuildIndex(true));
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "data"      Type: "String" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 200);

        // Build initial vector index
        ui64 buildIndexTx = ++txId;
        TestBuildVectorIndex(runtime, buildIndexTx, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", "index1", {"embedding"});
        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);

        auto buildIndexOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL(buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true),
            {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});

        TestForgetBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);

        // Write more data
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 200, 400);

        const auto liveIndex = DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true);
        const auto livePosting = DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1/indexImplPostingTable", true, true, true);
        auto checkLiveIndex = [&] {
            const auto index = DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true);
            TestDescribeResult(index, {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexStateReady)});
            UNIT_ASSERT_VALUES_EQUAL(index.GetPathDescription().GetSelf().GetPathId(),
                liveIndex.GetPathDescription().GetSelf().GetPathId());
            const auto posting = DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1/indexImplPostingTable", true, true, true);
            UNIT_ASSERT_VALUES_EQUAL(posting.GetPathDescription().GetSelf().GetPathId(),
                livePosting.GetPathDescription().GetSelf().GetPathId());
        };

        TBlockEvents<TEvDataShard::TEvLocalKMeansRequest> kmeansBlocker(runtime);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> moveBlocker(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpMoveIndex;
        });
        ui64 rebuildIndexTx = ++txId;
        TestRebuildVectorIndex(runtime, rebuildIndexTx, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", "index1", {"embedding"});
        runtime.WaitFor("rebuild clustering", [&] { return !kmeansBlocker.empty(); });
        checkLiveIndex();
        if (reboot) {
            RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());
            checkLiveIndex();
        }
        if (cancel) {
            TestCancelBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", rebuildIndexTx);
        }
        kmeansBlocker.Stop().Unblock();
        if (!cancel) {
            runtime.WaitFor("rebuild replacement", [&] { return !moveBlocker.empty(); });
            checkLiveIndex();
            if (reboot) {
                RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());
                checkLiveIndex();
            }
        }
        auto rejectMove = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            auto* tx = ev->Get()->Record.MutableTransaction(0);
            if (rejectReplacement && tx->GetOperationType() == NKikimrSchemeOp::ESchemeOpMoveIndex) {
                tx->MutableMoveIndex()->SetAllowOverwrite(false);
            }
        });
        moveBlocker.Stop().Unblock();
        env.TestWaitNotification(runtime, rebuildIndexTx, tenantSchemeShard);

        auto rebuildOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", rebuildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL(rebuildOperation.GetIndexBuild().GetState(),
            cancel ? Ydb::Table::IndexBuildState::STATE_CANCELLED :
                rejectReplacement ? Ydb::Table::IndexBuildState::STATE_REJECTED : Ydb::Table::IndexBuildState::STATE_DONE);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true),
            {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
            {NLs::PathExist, NLs::IndexesCount(1)});
        if (cancel || rejectReplacement) {
            checkLiveIndex();
        } else {
            const auto rebuilt = DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true);
            UNIT_ASSERT(rebuilt.GetPathDescription().GetSelf().GetPathId() != liveIndex.GetPathDescription().GetSelf().GetPathId());
        }
    }

    Y_UNIT_TEST_QUAD(RebuildVectorIndex, Cancel, Reboot) {
        DoRebuildVectorIndex(Cancel, Reboot);
    }

    Y_UNIT_TEST_TWIN(RebuildVectorIndexRejectReplacement, Reboot) {
        DoRebuildVectorIndex(false, Reboot, true);
    }

    Y_UNIT_TEST(RebuildVectorIndexPreservesDataColumns) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableRebuildIndex(true));
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "data"      Type: "String" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 200);

        // Build initial vector index with a covered data column
        ui64 buildIndexTx = ++txId;
        TestBuildIndex(runtime, buildIndexTx, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table",
            TBuildIndexConfig{
                "index1", NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, {"embedding"}, {"value"}, {}
            });
        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);

        auto buildIndexOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL(buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        // The freshly built index must expose the covered data column
        {
            auto describe = DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true);
            const auto& dataColumns = describe.GetPathDescription().GetTableIndex().GetDataColumnNames();
            UNIT_ASSERT_VALUES_EQUAL(dataColumns.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(dataColumns[0], "value");
        }

        TestForgetBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);

        // Write more data
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 200, 400);

        // Rebuild the index specifying only index columns (no data columns).
        // The existing covered data column must be inherited, not silently dropped.
        ui64 rebuildIndexTx = ++txId;
        TestRebuildVectorIndex(runtime, rebuildIndexTx, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", "index1", {"embedding"});
        env.TestWaitNotification(runtime, rebuildIndexTx, tenantSchemeShard);

        auto rebuildOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", rebuildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL(rebuildOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        // The rebuilt index must still expose the covered data column
        {
            auto describe = DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true);
            TestDescribeResult(describe,
                {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});
            const auto& dataColumns = describe.GetPathDescription().GetTableIndex().GetDataColumnNames();
            UNIT_ASSERT_VALUES_EQUAL(dataColumns.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(dataColumns[0], "value");
        }
    }

    Y_UNIT_TEST(RebuildVectorIndexOverrideSettings) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableRebuildIndex(true));
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "data"      Type: "String" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 200);

        // Build initial vector index
        ui64 buildIndexTx = ++txId;
        TestBuildVectorIndex(runtime, buildIndexTx, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", "index1", {"embedding"});
        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);

        auto buildIndexOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL(buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        // Remember auto-detected settings from describe
        auto describeResult = DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true);
        const auto& origSettings = describeResult.GetPathDescription().GetTableIndex().GetVectorIndexKmeansTreeDescription().GetSettings();
        const auto origMetric = origSettings.settings().metric();
        const auto origVectorType = origSettings.settings().vector_type();
        const auto origVectorDimension = origSettings.settings().vector_dimension();

        TestForgetBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);

        // Rebuild with overridden clusters and levels
        {
            ui64 rebuildTx = ++txId;

            Ydb::Table::TableIndex index;
            index.set_name("index1");
            auto* vectorSettings = index.mutable_global_vector_kmeans_tree_index()->mutable_vector_settings();
            vectorSettings->set_clusters(100);
            vectorSettings->set_levels(1);

            NKikimrIndexBuilder::TIndexBuildSettings settings;
            settings.set_source_path("/MyRoot/ServerLessDB/Table");
            settings.MutableScanSettings()->SetMaxBatchRows(1);
            settings.set_max_shards_in_flight(2);
            settings.set_is_rebuild(true);
            *settings.mutable_index() = index;

            auto sender = runtime.AllocateEdgeActor();
            ForwardToTablet(runtime, tenantSchemeShard, sender, new TEvIndexBuilder::TEvCreateRequest(rebuildTx, "/MyRoot/ServerLessDB", std::move(settings)));

            TAutoPtr<IEventHandle> handle;
            auto* event = runtime.GrabEdgeEvent<TEvIndexBuilder::TEvCreateResponse>(handle);
            UNIT_ASSERT(event);
            UNIT_ASSERT_VALUES_EQUAL_C(event->Record.GetStatus(), Ydb::StatusIds::SUCCESS,
                "rebuild with overridden settings failed: " << event->Record.GetIssues());

            env.TestWaitNotification(runtime, rebuildTx, tenantSchemeShard);

            auto rebuildOp = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", rebuildTx);
            UNIT_ASSERT_VALUES_EQUAL(rebuildOp.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

            // Verify clusters and levels changed, but metric/vector_type/dimension preserved
            TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true),
                {NLs::PathExist,
                 NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady),
                 NLs::KMeansTreeDescription(origMetric, origVectorType, origVectorDimension, 100, 1)});

            TestForgetBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", rebuildTx);
        }
    }

    Y_UNIT_TEST(RebuildPrefixedVectorIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableRebuildIndex(true));
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "data"      Type: "String" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 200);

        // Build initial prefixed vector index on (data, embedding)
        ui64 buildIndexTx = ++txId;
        TestBuildVectorIndex(runtime, buildIndexTx, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", "index1", {"data", "embedding"});
        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);

        auto buildIndexOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL(buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        // Remember auto-detected settings
        auto describeResult = DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true);
        const auto& origSettings = describeResult.GetPathDescription().GetTableIndex().GetVectorIndexKmeansTreeDescription().GetSettings();
        const auto origMetric = origSettings.settings().metric();
        const auto origVectorType = origSettings.settings().vector_type();
        const auto origVectorDimension = origSettings.settings().vector_dimension();

        // Verify prefixed: should have 3 impl tables (level + posting + prefix)
        TestDescribeResult(describeResult,
            {NLs::PathExist,
             NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady),
             NLs::IndexKeys({"data", "embedding"})});

        TestForgetBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);

        // Write more data
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 200, 400);

        // Rebuild the prefixed index with overridden clusters and levels
        {
            ui64 rebuildTx = ++txId;

            Ydb::Table::TableIndex index;
            index.set_name("index1");
            index.add_index_columns("data");
            index.add_index_columns("embedding");
            auto* vectorSettings = index.mutable_global_vector_kmeans_tree_index()->mutable_vector_settings();
            vectorSettings->set_clusters(100);
            vectorSettings->set_levels(1);

            NKikimrIndexBuilder::TIndexBuildSettings settings;
            settings.set_source_path("/MyRoot/ServerLessDB/Table");
            settings.MutableScanSettings()->SetMaxBatchRows(1);
            settings.set_max_shards_in_flight(2);
            settings.set_is_rebuild(true);
            *settings.mutable_index() = index;

            auto sender = runtime.AllocateEdgeActor();
            ForwardToTablet(runtime, tenantSchemeShard, sender, new TEvIndexBuilder::TEvCreateRequest(rebuildTx, "/MyRoot/ServerLessDB", std::move(settings)));

            TAutoPtr<IEventHandle> handle;
            auto* event = runtime.GrabEdgeEvent<TEvIndexBuilder::TEvCreateResponse>(handle);
            UNIT_ASSERT(event);
            UNIT_ASSERT_VALUES_EQUAL_C(event->Record.GetStatus(), Ydb::StatusIds::SUCCESS,
                "rebuild prefixed index failed: " << event->Record.GetIssues());

            env.TestWaitNotification(runtime, rebuildTx, tenantSchemeShard);

            auto rebuildOp = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", rebuildTx);
            UNIT_ASSERT_VALUES_EQUAL(rebuildOp.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

            // Verify settings changed, vector settings preserved
            TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true),
                {NLs::PathExist,
                 NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady),
                 NLs::IndexKeys({"data", "embedding"}),
                 NLs::KMeansTreeDescription(origMetric, origVectorType, origVectorDimension, 100, 1)});

            TestForgetBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", rebuildTx);
        }
    }

    Y_UNIT_TEST(RebuildVectorIndexRejectVectorSettingsChange) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableRebuildIndex(true));
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "data"      Type: "String" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 200);

        // Build initial vector index (will auto-detect as DISTANCE_COSINE, VECTOR_TYPE_UINT8, dim=4)
        ui64 buildIndexTx = ++txId;
        TestBuildVectorIndex(runtime, buildIndexTx, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", "index1", {"embedding"});
        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);

        auto buildIndexOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL(buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        TestForgetBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);

        auto sendRebuild = [&](std::function<void(Ydb::Table::KMeansTreeSettings&)> configure) {
            ui64 rebuildTx = ++txId;

            Ydb::Table::TableIndex index;
            index.set_name("index1");
            auto* vectorSettings = index.mutable_global_vector_kmeans_tree_index()->mutable_vector_settings();
            configure(*vectorSettings);

            NKikimrIndexBuilder::TIndexBuildSettings settings;
            settings.set_source_path("/MyRoot/ServerLessDB/Table");
            settings.MutableScanSettings()->SetMaxBatchRows(1);
            settings.set_max_shards_in_flight(2);
            settings.set_is_rebuild(true);
            *settings.mutable_index() = index;

            auto sender = runtime.AllocateEdgeActor();
            ForwardToTablet(runtime, tenantSchemeShard, sender, new TEvIndexBuilder::TEvCreateRequest(rebuildTx, "/MyRoot/ServerLessDB", std::move(settings)));

            TAutoPtr<IEventHandle> handle;
            auto* event = runtime.GrabEdgeEvent<TEvIndexBuilder::TEvCreateResponse>(handle);
            UNIT_ASSERT(event);
            return event->Record.GetStatus();
        };

        // Reject: change metric
        UNIT_ASSERT_VALUES_EQUAL(sendRebuild([](auto& s) {
            s.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_MANHATTAN);
        }), Ydb::StatusIds::BAD_REQUEST);

        // Reject: change vector_type
        UNIT_ASSERT_VALUES_EQUAL(sendRebuild([](auto& s) {
            s.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        }), Ydb::StatusIds::BAD_REQUEST);

        // Reject: change vector_dimension
        UNIT_ASSERT_VALUES_EQUAL(sendRebuild([](auto& s) {
            s.mutable_settings()->set_vector_dimension(128);
        }), Ydb::StatusIds::BAD_REQUEST);

        // Accept: same metric is fine
        UNIT_ASSERT_VALUES_EQUAL(sendRebuild([](auto& s) {
            s.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        }), Ydb::StatusIds::SUCCESS);

        // Wait for the accepted rebuild to complete before test ends
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true),
            {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});
    }

    Y_UNIT_TEST(RebuildVectorIndexWithStreamOnImplTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableRebuildIndex(true).EnableChangefeedsOnIndexTables(true));
        ui64 txId = 100;

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "data"      Type: "String" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 200);

        ui64 buildIndexTx = ++txId;
        TestBuildVectorIndex(runtime, buildIndexTx, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", "index1", {"embedding"});
        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);

        TestCreateCdcStream(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table/index1", R"(
            TableName: "indexImplPostingTable"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        TestRebuildVectorIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", "index1", {"embedding"},
            Ydb::StatusIds::PRECONDITION_FAILED);
        TestDescribeResult(DescribePrivatePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1/indexImplPostingTable/Stream"), {NLs::PathExist});
    }

    Y_UNIT_TEST(RebuildVectorIndexWithStreamCreatedBeforeLock) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableRebuildIndex(true).EnableChangefeedsOnIndexTables(true));
        ui64 txId = 100;

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "data"      Type: "String" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 200);

        ui64 buildIndexTx = ++txId;
        TestBuildVectorIndex(runtime, buildIndexTx, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", "index1", {"embedding"});
        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);

        // Hold the build lock so the stream lands between accept and lock.
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> blockLock(runtime, [](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.TransactionSize() > 0
                && record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateLock;
        });

        const ui64 rebuildTx = ++txId;
        {
            Ydb::Table::TableIndex index;
            index.set_name("index1");
            index.add_index_columns("embedding");
            index.mutable_global_vector_kmeans_tree_index();

            NKikimrIndexBuilder::TIndexBuildSettings settings;
            settings.set_source_path("/MyRoot/ServerLessDB/Table");
            settings.MutableScanSettings()->SetMaxBatchRows(1);
            settings.set_max_shards_in_flight(2);
            settings.set_is_rebuild(true);
            *settings.mutable_index() = index;

            ForwardToTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor(),
                new TEvIndexBuilder::TEvCreateRequest(rebuildTx, "/MyRoot/ServerLessDB", std::move(settings)));
        }
        runtime.WaitFor("build lock propose", [&] { return !blockLock.empty(); });

        TestCreateCdcStream(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table/index1", R"(
            TableName: "indexImplPostingTable"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        blockLock.Stop().Unblock();
        env.TestWaitNotification(runtime, rebuildTx, tenantSchemeShard);

        const auto build = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", rebuildTx);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED,
            build.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(build.DebugString(), "Cannot rebuild index with cdc streams");
        TestDescribeResult(DescribePrivatePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1/indexImplPostingTable/Stream"), {NLs::PathExist});
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true),
            {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});
    }

    Y_UNIT_TEST(RebuildVectorIndexRefusesBackupStreamWhileLocked) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableRebuildIndex(true).EnableChangefeedsOnIndexTables(true)
            .EnableBackupService(true).EnableAccessToIndexImplTables(true));
        ui64 txId = 100;

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "data"      Type: "String" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 200);

        ui64 buildIndexTx = ++txId;
        TestBuildVectorIndex(runtime, buildIndexTx, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", "index1", {"embedding"});
        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);

        // Hold the replacing move while the replacement index is already Ready.
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> blockApply(runtime, [](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.TransactionSize() > 0
                && record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpMoveIndex;
        });

        const ui64 rebuildTx = ++txId;
        {
            Ydb::Table::TableIndex index;
            index.set_name("index1");
            index.add_index_columns("embedding");
            index.mutable_global_vector_kmeans_tree_index();

            NKikimrIndexBuilder::TIndexBuildSettings settings;
            settings.set_source_path("/MyRoot/ServerLessDB/Table");
            settings.MutableScanSettings()->SetMaxBatchRows(1);
            settings.set_max_shards_in_flight(2);
            settings.set_is_rebuild(true);
            *settings.mutable_index() = index;

            ForwardToTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor(),
                new TEvIndexBuilder::TEvCreateRequest(rebuildTx, "/MyRoot/ServerLessDB", std::move(settings)));
        }
        runtime.WaitFor("replacing move propose", [&] { return !blockApply.empty(); });

        TString replacement;
        const auto table = DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table", true, true);
        for (const auto& index : table.GetPathDescription().GetTable().GetTableIndexes()) {
            if (index.GetName() != "index1") {
                replacement = index.GetName();
            }
        }
        UNIT_ASSERT(!replacement.empty());

        // The rebuild holds the base table lock, so neither the old nor the replacement index takes a stream.
        for (const auto& index : {TString("index1"), replacement}) {
            TestCreateCdcStream(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table/" + index, R"(
                TableName: "indexImplPostingTable"
                StreamDescription {
                  Name: "Stream_continuousBackupImpl"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormatProto
                }
            )", {NKikimrScheme::StatusMultipleModifications});
            TestCreateContinuousBackup(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table/" + index, R"(
                TableName: "indexImplPostingTable"
                ContinuousBackupDescription {
                  StreamName: "Backup_continuousBackupImpl"
                }
            )", {NKikimrScheme::StatusMultipleModifications});
        }

        // An incremental backup collection listing the replacement impl table explicitly.
        TestMkDir(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", ".backups");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);
        TestMkDir(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/.backups", "collections");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);
        TestCreateBackupCollection(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/.backups/collections/", Sprintf(R"(
            Name: "Collection"
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/ServerLessDB/Table/%s/indexImplPostingTable"
                }
            }
            Cluster {}
            IncrementalBackupConfig {}
        )", replacement.c_str()));
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);
        TestBackupBackupCollection(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB",
            R"(Name: ".backups/collections/Collection")", {NKikimrScheme::StatusMultipleModifications});

        blockApply.Stop().Unblock();
        env.TestWaitNotification(runtime, rebuildTx, tenantSchemeShard);

        const auto build = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", rebuildTx);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
            build.DebugString());
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true),
            {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});
    }

    Y_UNIT_TEST(RebuildNonExistentVectorIndex) {
        // Rebuilding an index that does not exist must be rejected at request creation time.
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableRebuildIndex(true));
        ui64 txId = 100;

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "data"      Type: "String" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        ui64 rebuildTx = ++txId;

        Ydb::Table::TableIndex index;
        index.set_name("no_such_index");
        index.add_index_columns("embedding");
        index.mutable_global_vector_kmeans_tree_index();

        NKikimrIndexBuilder::TIndexBuildSettings settings;
        settings.set_source_path("/MyRoot/ServerLessDB/Table");
        settings.MutableScanSettings()->SetMaxBatchRows(1);
        settings.set_max_shards_in_flight(2);
        settings.set_is_rebuild(true);
        *settings.mutable_index() = index;

        auto sender = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, tenantSchemeShard, sender, new TEvIndexBuilder::TEvCreateRequest(rebuildTx, "/MyRoot/ServerLessDB", std::move(settings)));

        TAutoPtr<IEventHandle> handle;
        auto* event = runtime.GrabEdgeEvent<TEvIndexBuilder::TEvCreateResponse>(handle);
        UNIT_ASSERT(event);
        UNIT_ASSERT_VALUES_UNEQUAL_C(event->Record.GetStatus(), Ydb::StatusIds::SUCCESS,
            "rebuild of a non-existent index must fail");
        UNIT_ASSERT_STRING_CONTAINS((TStringBuilder() << event->Record.GetIssues()), "no_such_index");
    }

    Y_UNIT_TEST(RebuildNonVectorIndex) {
        // REBUILD INDEX is only supported for vector indexes; rebuilding a
        // plain secondary index must be rejected on the schemeshard side too.
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableRebuildIndex(true));
        ui64 txId = 100;

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "data"      Type: "String" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 200);

        // Build a plain secondary index (not a vector index)
        ui64 buildIndexTx = ++txId;
        TestBuildIndex(runtime, buildIndexTx, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", "secondary_idx", {"data"});
        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);

        auto buildIndexOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL(buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        TestForgetBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);

        // Attempt to rebuild the secondary index as a vector index
        ui64 rebuildTx = ++txId;

        Ydb::Table::TableIndex index;
        index.set_name("secondary_idx");
        index.add_index_columns("data");
        index.mutable_global_vector_kmeans_tree_index();

        NKikimrIndexBuilder::TIndexBuildSettings settings;
        settings.set_source_path("/MyRoot/ServerLessDB/Table");
        settings.MutableScanSettings()->SetMaxBatchRows(1);
        settings.set_max_shards_in_flight(2);
        settings.set_is_rebuild(true);
        *settings.mutable_index() = index;

        auto sender = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, tenantSchemeShard, sender, new TEvIndexBuilder::TEvCreateRequest(rebuildTx, "/MyRoot/ServerLessDB", std::move(settings)));

        TAutoPtr<IEventHandle> handle;
        auto* event = runtime.GrabEdgeEvent<TEvIndexBuilder::TEvCreateResponse>(handle);
        UNIT_ASSERT(event);
        UNIT_ASSERT_VALUES_UNEQUAL_C(event->Record.GetStatus(), Ydb::StatusIds::SUCCESS,
            "rebuild of a non-vector index must fail");
        UNIT_ASSERT_STRING_CONTAINS((TStringBuilder() << event->Record.GetIssues()),
            "only supported for vector indexes");
    }

    Y_UNIT_TEST(VectorIndexAutodetect) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableConsistentVectorIndexBuild(true);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        // Write data directly into shards
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 200);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
            {NLs::PathExist, NLs::IndexesCount(0), NLs::PathVersionEqual(3)});

        ui64 buildIndexTx = ++txId;
        {
            auto sender = runtime.AllocateEdgeActor();
            // Use TBuildIndexConfig for the boilerplate, then clear vector_type/vector_dimension
            // to test the autodetection code path
            auto request = CreateBuildIndexRequest(buildIndexTx, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", TBuildIndexConfig{
                "index1", NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, {"embedding"}, {}, {}
            });
            auto kmeansSettings = request->Record.MutableSettings()->mutable_index()->Mutableglobal_vector_kmeans_tree_index();
            kmeansSettings->mutable_vector_settings()->mutable_settings()->clear_vector_type();
            kmeansSettings->mutable_vector_settings()->mutable_settings()->clear_vector_dimension();
            ForwardToTablet(runtime, tenantSchemeShard, sender, request);
        }

        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);

        auto buildIndexOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL(buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
            {NLs::PathExist, NLs::IndexesCount(1), NLs::PathVersionEqual(7)});

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true),
            {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady),
             NLs::KMeansTreeDescription(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE,
                                        Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT8,
                                        4, 4, 2)});

        // Verify data was indexed: check row count in the posting table
        {
            auto rows = CountRows(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1/indexImplPostingTable");
            Cerr << "... posting table contains " << rows << " rows" << Endl;
            UNIT_ASSERT_VALUES_EQUAL(rows, 200);
        }

        TestForgetBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
    }

    Y_UNIT_TEST(PrefixedBuildTableFiltersDomainTierIds) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto schemeShard = TTestTxConfig::SchemeShard;
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Vectors"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix" Type: "Uint32" }
            Columns { Name: "value" Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        WriteVectorTableRows(runtime, schemeShard, ++txId, "/MyRoot/Vectors", 0, 0, 200);

        // The temporary first-level posting table uses the domain default in effect at build time.
        auto policy = NLocalDb::CreateDefaultUserTablePolicy();
        policy->DefaultTaskPriority = 37;
        policy->Generations.front().TierId = 0;
        policy->Generations.back().TierId = 42;
        runtime.GetAppData().DomainsInfo->AddCompactionPolicy(TDomainsInfo::UserTableDefaultPoicyName(), policy);

        NKikimrCompaction::TCompactionPolicy expected;
        policy->Serialize(expected);
        expected.MutableGeneration(expected.GenerationSize() - 1)->ClearTierId();
        bool sawFirstLevel = false;
        auto observer = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                const auto& table = tx.GetCreateTable();
                if (tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpInitiateBuildIndexImplTable
                    && table.GetName() == "indexImplPostingTable0build"
                    && table.KeyColumnNamesSize() && table.GetKeyColumnNames(0) == "prefix") {
                    UNIT_ASSERT_VALUES_EQUAL(table.GetPartitionConfig().GetCompactionPolicy().DebugString(), expected.DebugString());
                    sawFirstLevel = true;
                }
            }
        });

        const ui64 buildId = ++txId;
        TestBuildVectorIndex(runtime, buildId, schemeShard, "/MyRoot", "/MyRoot/Vectors", "ByPrefix", {"prefix", "embedding"});
        env.TestWaitNotification(runtime, buildId);
        const auto result = TestGetBuildIndex(runtime, schemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, result.DebugString());
        UNIT_ASSERT(sawFirstLevel);
    }

    Y_UNIT_TEST(VectorIndexAutodetectPublishesSettingsOnWriteOnly) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableConsistentVectorIndexBuild(true);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 200);

        // Hold the build in the delta scan, i.e. right after the index is switched to
        // WriteOnly. This is the window where KQP starts maintaining the index.
        TBlockEvents<TEvDataShard::TEvDeltaKMeansResponse> deltaBlocker(runtime);

        ui64 buildIndexTx = ++txId;
        {
            auto sender = runtime.AllocateEdgeActor();
            // Use TBuildIndexConfig for the boilerplate, then clear vector_type/vector_dimension
            // to test the autodetection code path
            auto request = CreateBuildIndexRequest(buildIndexTx, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", TBuildIndexConfig{
                "index1", NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, {"embedding"}, {}, {}
            });
            auto kmeansSettings = request->Record.MutableSettings()->mutable_index()->Mutableglobal_vector_kmeans_tree_index();
            kmeansSettings->mutable_vector_settings()->mutable_settings()->clear_vector_type();
            kmeansSettings->mutable_vector_settings()->mutable_settings()->clear_vector_dimension();
            ForwardToTablet(runtime, tenantSchemeShard, sender, request);
        }

        runtime.WaitFor("delta", [&]{ return deltaBlocker.size(); });

        // The detected settings must be published together with the WriteOnly state,
        // otherwise writes compiled in this window fail in the vector resolver.
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true), {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateWriteOnly),
            NLs::KMeansTreeDescription(
                Ydb::Table::VectorIndexSettings::DISTANCE_COSINE,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT8,
                4, 4, 2)});

        deltaBlocker.Stop().Unblock();

        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);

        auto buildIndexOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL(buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true), {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady),
            NLs::KMeansTreeDescription(
                Ydb::Table::VectorIndexSettings::DISTANCE_COSINE,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT8,
                4, 4, 2)});

        TestForgetBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
    }

    Y_UNIT_TEST(PrefixedVectorIndexAutodetect) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableConsistentVectorIndexBuild(true);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        // Write data with a fixed prefix value (0)
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 200);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
            {NLs::PathExist, NLs::IndexesCount(0), NLs::PathVersionEqual(3)});

        ui64 buildIndexTx = ++txId;
        {
            auto sender = runtime.AllocateEdgeActor();
            // Use TBuildIndexConfig for the boilerplate with prefix column, then clear vector_type/vector_dimension
            // to test the autodetection code path for prefixed vector indexes
            auto request = CreateBuildIndexRequest(buildIndexTx, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", TBuildIndexConfig{
                "index1", NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, {"prefix", "embedding"}, {}, {}
            });
            auto kmeansSettings = request->Record.MutableSettings()->mutable_index()->Mutableglobal_vector_kmeans_tree_index();
            kmeansSettings->mutable_vector_settings()->mutable_settings()->clear_vector_type();
            kmeansSettings->mutable_vector_settings()->mutable_settings()->clear_vector_dimension();
            ForwardToTablet(runtime, tenantSchemeShard, sender, request);
        }

        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);

        auto buildIndexOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL(buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
            {NLs::PathExist, NLs::IndexesCount(1)});

        // Verify that vector_type and vector_dimension were auto-detected and stored in the index description
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true),
            {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady),
             NLs::KMeansTreeDescription(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE,
                                        Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT8,
                                        4, 4, 2)});

        TestForgetBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
    }

    Y_UNIT_TEST(RecreatedColumns) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        // Test that index build succeeds on recreated columns
        TestAlterTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            DropColumns { Name: "embedding" }
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        TestAlterTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "embedding"   Type: "String" }
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 200, {1, 5, 3, 4});

        TestBuildVectorIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", "index2", {"embedding"});
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
            {NLs::PathExist, NLs::IndexesCount(1), NLs::PathVersionEqual(9)});
    }

    std::unique_ptr<TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction>> DoCreateIndexWithShardedLevel1(
        TTestBasicRuntime& runtime, TTestEnv& env, ui64& txId, ui64& buildIndexTx, ui64 tenantSchemeShard, bool overlap) {
        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 50 } } } }
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 150 } } } }
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        // Write data directly into shards
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 50);
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 1, 50, 150);
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 2, 150, 200);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
            {NLs::PathExist, NLs::IndexesCount(0), NLs::PathVersionEqual(3)});

        std::unique_ptr<TBlockEvents<TEvDataShard::TEvReshuffleKMeansRequest>> reshuffleBlocker;
        std::unique_ptr<TBlockEvents<TEvDataShard::TEvFilterKMeansRequest>> filterBlocker;
        if (overlap) {
            filterBlocker = std::make_unique<TBlockEvents<TEvDataShard::TEvFilterKMeansRequest>>(runtime, [&](const auto& ) {
                return true;
            });
        } else {
            reshuffleBlocker = std::make_unique<TBlockEvents<TEvDataShard::TEvReshuffleKMeansRequest>>(runtime, [&](const auto& ) {
                return true;
            });
        }

        buildIndexTx = ++txId;
        auto sender = runtime.AllocateEdgeActor();
        auto request = CreateBuildIndexRequest(buildIndexTx, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", TBuildIndexConfig{
            "index1", NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, {"embedding"}, {}, {}
        });
        if (overlap) {
            auto kmeansSettings = request->Record.MutableSettings()->mutable_index()->mutable_global_vector_kmeans_tree_index();
            kmeansSettings->mutable_vector_settings()->set_overlap_clusters(2);
        }
        ForwardToTablet(runtime, tenantSchemeShard, sender, request);

        if (overlap) {
            runtime.WaitFor("FilterKMeansRequest", [&]{ return filterBlocker->size(); });
        } else {
            // Wait for the first "reshuffle" request (samples will be already collected on the first level)
            // and reboot the scheme shard to verify that its intermediate state is persisted correctly.
            // The bug checked here: Sample.Probability was not persisted (#18236).
            runtime.WaitFor("ReshuffleKMeansRequest", [&]{ return reshuffleBlocker->size(); });
            Cerr << "... rebooting scheme shard" << Endl;
            RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());
        }

        // Now wait for the 1st level to be finalized
        auto level1Blocker = std::make_unique<TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction>>(runtime, [&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpInitiateBuildIndexImplTable) {
                return true;
            }
            return false;
        });
        if (overlap) {
            filterBlocker->Stop().Unblock();
        } else {
            reshuffleBlocker->Stop().Unblock();
        }

        // Reshard the first level table (0build)
        {
            const char *buildTable = overlap
                ? "/MyRoot/ServerLessDB/Table/index1/indexImplPostingTable1build"
                : "/MyRoot/ServerLessDB/Table/index1/indexImplPostingTable0build";
            auto indexDesc = DescribePath(runtime, tenantSchemeShard, buildTable, true, true, true);
            auto parts = indexDesc.GetPathDescription().GetTablePartitions();
            UNIT_ASSERT_EQUAL(parts.size(), 4);
            ui64 cluster = 1;
            for (const auto & x: parts) {
                TestSplitTable(runtime, tenantSchemeShard, ++txId, buildTable, Sprintf(R"(
                    SourceTabletId: %lu
                    SplitBoundary { KeyPrefix { Tuple { Optional { Uint64: %lu } } Tuple { Optional { Uint32: 50 } } } }
                    SplitBoundary { KeyPrefix { Tuple { Optional { Uint64: %lu } } Tuple { Optional { Uint32: 150 } } } }
                )", x.GetDatashardId(), cluster, cluster));
                env.TestWaitNotification(runtime, txId);
                cluster++;
            }
        }

        return level1Blocker;
    }

    Y_UNIT_TEST_FLAG(SimpleDuplicates, Overlap) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableConsistentVectorIndexBuild(true);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        // First bug checked here: after restarting the schemeshard during reshuffle it
        //   generates more clusters than requested and dies with VERIFY on shard boundaries (#18278).
        // Second bug checked here: posting table doesn't contain all rows from the main table
        //   if the build table was resharded during build (#18355).
        // Third bug checked here: build with overlap was skipping sample collection on levels > 1
        //   and 0 clusters were generated if the build table was resharded.
        ui64 buildIndexTx = 0;
        auto level1Blocker = DoCreateIndexWithShardedLevel1(runtime, env, txId, buildIndexTx, tenantSchemeShard, Overlap);
        level1Blocker->Stop().Unblock();

        // Now wait for the index build
        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
            {NLs::PathExist, NLs::IndexesCount(1), NLs::PathVersionEqual(7)});

        // Check row count in the posting table
        {
            auto rows = CountRows(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1/indexImplPostingTable");
            Cerr << "... posting table contains " << rows << " rows" << Endl;
            UNIT_ASSERT_VALUES_EQUAL(rows, (Overlap ? 400 : 200));
        }
    }

    Y_UNIT_TEST(ForgetOverlapBorders) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        ui64 buildIndexTx = 0;
        auto level1Blocker = DoCreateIndexWithShardedLevel1(runtime, env, txId, buildIndexTx, tenantSchemeShard, true);

        TBlockEvents<TEvDataShard::TEvFilterKMeansRequest> filterBlocker(runtime, [&](const auto& ) {
            return true;
        });
        level1Blocker->Stop().Unblock();
        runtime.WaitFor("FilterKMeansRequest level 2", [&]{ return filterBlocker.size(); });

        TBlockEvents<TEvIndexBuilder::TEvUploadSampleKResponse> uploadBorderBlocker(runtime, [&](const auto& ev) {
            ev->Get()->Record.SetUploadStatus(Ydb::StatusIds::PRECONDITION_FAILED);
            auto issue = ev->Get()->Record.AddIssues();
            issue->set_severity(NYql::TSeverityIds::S_ERROR);
            issue->set_message("Datashard test fail");
            return true;
        });
        filterBlocker.Stop().Unblock();
        runtime.WaitFor("UploadBorders", [&]{ return uploadBorderBlocker.size() > 0; });

        // Cancel and forget the index build
        TestCancelBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);
        TestForgetBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);

        // Reboot once more - it crashed here because some KMeansTreeSamples (border rows) were not removed
        RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
            {NLs::PathExist, NLs::IndexesCount(0)});
    }

    Y_UNIT_TEST(PrefixedDuplicates) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableConsistentVectorIndexBuild(true);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        // Just create main table
        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 50 } } } }
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 150 } } } }
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        // Write data directly into shards
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 50);
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 1, 50, 150);
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 2, 150, 200);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
            {NLs::PathExist, NLs::IndexesCount(0), NLs::PathVersionEqual(3)});

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> lockBlocker(runtime, [&](const auto& ev) {
            const auto& tx = ev->Get()->Record.GetTransaction(0);
            if (tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateLock &&
                tx.GetLockConfig().GetName() == "indexImplPostingTable0build") {
                return true;
            }
            return false;
        });

        // Build vector index with max_shards_in_flight > 1 to guarantee double upload of the same shard
        const ui64 buildIndexId = ++txId;
        AsyncBuildVectorIndex(runtime, buildIndexId, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", "index1", {"prefix", "embedding"});

        // Wait for the "lock" request
        runtime.WaitFor("LockBuildRequest", [&]{ return lockBlocker.size(); });
        lockBlocker.Stop();

        // Reshard the first level secondary-index-like prefix table (0build)
        // Force out-of-order shard indexes (1, 3, 2)
        {
            auto indexDesc = DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1/indexImplPostingTable0build", true, true, true);
            auto parts = indexDesc.GetPathDescription().GetTablePartitions();
            UNIT_ASSERT_EQUAL(parts.size(), 1);
            TestSplitTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table/index1/indexImplPostingTable0build", Sprintf(R"(
                SourceTabletId: %lu
                SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 10 } } Tuple { Optional { Uint32: 100 } } } }
            )", parts[0].GetDatashardId()));
            env.TestWaitNotification(runtime, txId, tenantSchemeShard);
        }
        {
            auto indexDesc = DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1/indexImplPostingTable0build", true, true, true);
            auto parts = indexDesc.GetPathDescription().GetTablePartitions();
            UNIT_ASSERT_EQUAL(parts.size(), 2);
            TestSplitTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table/index1/indexImplPostingTable0build", Sprintf(R"(
                SourceTabletId: %lu
                SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 5 } } Tuple { Optional { Uint32: 100 } } } }
            )", parts[0].GetDatashardId()));
            env.TestWaitNotification(runtime, txId, tenantSchemeShard);
        }

        int prefixSeen = 0;
        TBlockEvents<TEvDataShard::TEvPrefixKMeansRequest> prefixBlocker(runtime, [&](const auto& ) {
            return (++prefixSeen) == 2;
        });
        TBlockEvents<TEvDataShard::TEvPrefixKMeansResponse> prefixResponseBlocker(runtime, [&](const auto& ) {
            return true;
        });

        lockBlocker.Unblock(lockBlocker.size());

        // Wait for the first scan to finish to prevent it from aborting on split
        // Wait for the second PrefixKMeansRequest and reboot the scheme shard
        runtime.WaitFor("Second PrefixKMeansRequest", [&]{ return prefixBlocker.size() && prefixResponseBlocker.size(); });
        Cerr << "... rebooting scheme shard" << Endl;
        RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());

        prefixResponseBlocker.Stop();
        prefixResponseBlocker.Unblock(prefixResponseBlocker.size());
        prefixBlocker.Stop();
        prefixBlocker.Unblock(prefixBlocker.size());

        // Now wait for the index build
        env.TestWaitNotification(runtime, buildIndexId, tenantSchemeShard);
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
            {NLs::PathExist, NLs::IndexesCount(1), NLs::PathVersionEqual(7)});

        // Check row count in the posting table
        {
            auto rows = CountRows(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1/indexImplPostingTable");
            Cerr << "... posting table contains " << rows << " rows" << Endl;
            UNIT_ASSERT_VALUES_EQUAL(rows, 200);
        }
    }

    Y_UNIT_TEST(Metering_Documentation_Formula) {
        for (ui32 levels : xrange(1, 10)) {
            for (ui64 dataSizeMB : {1500, 500, 100, 0}) {
                const ui64 rowCount = 500'000;

                TMeteringStats stats;
                stats.SetReadRows(5 * levels * rowCount);
                stats.SetReadBytes(5 * levels * dataSizeMB * 1_MB);
                stats.SetUploadRows(levels * rowCount);
                stats.SetUploadBytes(levels * dataSizeMB * 1_MB);

                TString explain;
                const ui64 result = TRUCalculator::Calculate(stats, explain);

                // Note: in case of any cost changes, documentation is needed to be updated correspondingly.
                // https://yandex.cloud/ru/docs/ydb/pricing/ru-special#vector-index
                UNIT_ASSERT_VALUES_EQUAL_C(result, levels * Max<ui64>(dataSizeMB * 1152, dataSizeMB * 640 + rowCount * 0.5), explain);
            }
        }
    }

    Y_UNIT_TEST_FLAG(Metering_Documentation_Formula_Build, smallRows) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        // runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);
        auto zeroMeteringCpuTimeUs = ZeroMeteringCpuTimeUs(runtime);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        // Write data directly into shards
        const ui32 levels = 3;
        const ui32 tableRows = 1500;
        const ui32 tableRowDimension = smallRows ? 500 : 5000;
        const ui64 tableRowBytes = 4 + (tableRowDimension + 1); // key:Uint32 (4 bytes), embedding:String (vector_dimension + 1 bytes)
        const ui64 tableBytes = tableRows * tableRowBytes;
        for (ui32 rowId = 0; rowId < tableRows; rowId += 100) { // batching
            WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, rowId, rowId + 100, {}, tableRowDimension);
        }

        // Build vector index with max_shards_in_flight(1) to guarantee deterministic metering data
        ui64 buildIndexTx = ++txId;
        {
            auto sender = runtime.AllocateEdgeActor();
            auto request = CreateBuildIndexRequest(buildIndexTx, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", TBuildIndexConfig{
                "index1", NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, {"embedding"}, {}, {}
            });
            auto settings = request->Record.MutableSettings();
            settings->set_max_shards_in_flight(1);
            settings->MutableScanSettings()->SetMaxBatchRows(1); // the worst case with small buffer size
            auto kmeansSettings = request->Record.MutableSettings()->mutable_index()->Mutableglobal_vector_kmeans_tree_index();
            kmeansSettings->Mutablevector_settings()->Setlevels(levels);
            kmeansSettings->Mutablevector_settings()->mutable_settings()->set_vector_dimension(tableRowDimension);
            ForwardToTablet(runtime, tenantSchemeShard, sender, request);
        }

        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);

        {
            ui64 dataSizeMB = (tableBytes + 1_MB - 1) / 1_MB;
            ui32 rowCount = tableRows; // alias
            ui64 formulaRequestUnitsApproximation = levels * Max<ui64>(dataSizeMB * 1152, dataSizeMB * 640 + rowCount * 0.5);

            ui64 actualRequestUnits = smallRows ? 3415 : 18552; // TODO: cut from html
            auto buildIndexHtml = TestGetBuildIndexHtml(runtime, tenantSchemeShard, buildIndexTx);
            Cout << "BuildIndex " << buildIndexHtml << Endl;
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml, TStringBuilder() << "Request Units: " << actualRequestUnits << " ");

            Cerr
                << "dataSizeMB = " << dataSizeMB
                << " rowCount = " << rowCount
                << " expectedRequestUnits = " << formulaRequestUnitsApproximation
                << " actualRequestUnits = " << actualRequestUnits
                << Endl;

            // Note: in case of any cost changes, documentation is needed to be updated correspondingly.
            // https://yandex.cloud/ru/docs/ydb/pricing/ru-special#vector-index
            // or ensure manually that the difference is not really big
            UNIT_ASSERT_LE(actualRequestUnits, formulaRequestUnitsApproximation);
            if (smallRows) {
                // here `formulaRequestUnitsApproximation` may be even a bit less than `actualRequestUnits`
                // because we do not count `__ydb_parent` and `id` columns
                UNIT_ASSERT_VALUES_EQUAL(actualRequestUnits, 3415);
                UNIT_ASSERT_VALUES_EQUAL(formulaRequestUnitsApproximation, 4170);
            } else {
                // here `formulaRequestUnitsApproximation` much less than `actualRequestUnits`
                // because we do less than 5 kmeans iterations or buffer some rows
                UNIT_ASSERT_VALUES_EQUAL(actualRequestUnits, 18552);
                UNIT_ASSERT_VALUES_EQUAL(formulaRequestUnitsApproximation, 27648);
            }
        }
    }

    Y_UNIT_TEST_TWIN(Metering_CommonDB, Consistent) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableConsistentVectorIndexBuild(Consistent);
        ui64 txId = 100;

        // runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);
        auto deterministicMetering = MakeCpuMeteringDeterministic(runtime);

        TestCreateExtSubDomain(runtime, ++txId, "/MyRoot", "Name: \"CommonDB\"");
        env.TestWaitNotification(runtime, txId);

        TestAlterExtSubDomain(runtime, ++txId, "/MyRoot",
            "StoragePools { "
            "  Name: \"pool-3\" "
            "  Kind: \"pool-kind-3\" "
            "} "
            "PlanResolution: 50 "
            "Coordinators: 1 "
            "Mediators: 1 "
            "TimeCastBucketsPerMediator: 2 "
            "ExternalSchemeShard: true "
            "Name: \"CommonDB\"");
        env.TestWaitNotification(runtime, txId);

        ui64 tenantSchemeShard = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/CommonDB"), {
            NLs::PathExist,
            NLs::IsExternalSubDomain("CommonDB"),
            NLs::ExtractTenantSchemeshard(&tenantSchemeShard)});

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/CommonDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/CommonDB/Table", 0, 100, 300);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/CommonDB/Table"), {
            NLs::PathExist,
            NLs::IndexesCount(0),
            NLs::PathVersionEqual(3)});

        TBlockEvents<NMetering::TEvMetering::TEvWriteMeteringJson> meteringBlocker(runtime, [&](const auto& ev) {
            Cerr << "TEvWriteMeteringJson " << ev->Get()->MeteringJson << Endl;
            return true;
        });

        // Initiate index build:
        ui64 buildIndexTx = ++txId;
        TestBuildVectorIndex(runtime, buildIndexTx, tenantSchemeShard, "/MyRoot/CommonDB", "/MyRoot/CommonDB/Table", "index1", {"embedding"});
        {
            auto buildIndexOperations = TestListBuildIndex(runtime, tenantSchemeShard, "/MyRoot/CommonDB");
            UNIT_ASSERT_VALUES_EQUAL(buildIndexOperations.EntriesSize(), 1);
            auto buildIndexOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/CommonDB", buildIndexTx);
            UNIT_ASSERT_VALUES_EQUAL(buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_PREPARING);

            TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/CommonDB/Table"), {
                NLs::PathExist,
                NLs::IndexesCount(0),
                NLs::PathVersionEqual(3)});
        }

        // Wait and check Filling state:
        TBlockEvents<TEvDataShard::TEvLocalKMeansResponse> localKBlocker(runtime, [&](const auto&) {
            return true;
        });
        runtime.WaitFor("localK", [&]{ return localKBlocker.size(); });
        {
            auto buildIndexOperations = TestListBuildIndex(runtime, tenantSchemeShard, "/MyRoot/CommonDB");
            UNIT_ASSERT_VALUES_EQUAL(buildIndexOperations.EntriesSize(), 1);
            auto buildIndexOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/CommonDB", buildIndexTx);
            UNIT_ASSERT_VALUES_EQUAL(buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_TRANSFERING_DATA);

            TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/CommonDB/Table"), {
                NLs::PathExist,
                NLs::IndexesCount(1),
                NLs::PathVersionEqual(4)});
            TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/CommonDB/Table/index1", true, true, true), {
                NLs::PathExist,
                NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateNotReady)});
        }
        localKBlocker.Stop().Unblock();

        // Wait Done state:
        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);
        {
            auto buildIndexOperations = TestListBuildIndex(runtime, tenantSchemeShard, "/MyRoot/CommonDB");
            UNIT_ASSERT_VALUES_EQUAL(buildIndexOperations.EntriesSize(), 1);
            auto buildIndexOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/CommonDB", buildIndexTx);
            UNIT_ASSERT_VALUES_EQUAL(buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

            TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/CommonDB/Table"), {
                NLs::PathExist,
                NLs::IndexesCount(1),
                NLs::PathVersionEqual(Consistent ? 7 : 6)});
            TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/CommonDB/Table/index1", true, true, true), {
                NLs::PathExist,
                NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});
        }

        UNIT_ASSERT_VALUES_EQUAL(meteringBlocker.size(), 0);
    }

    Y_UNIT_TEST_FLAG(Metering_ServerLessDB, smallScanBuffer) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        // Metering without actual updates doesn't depend on whether the build is consistent or not,
        // however the final PathVersion check differs by 1
        const bool consistent = runtime.GetAppData().FeatureFlags.GetEnableConsistentVectorIndexBuild();
        ui64 txId = 100;

        // runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);
        auto deterministicMetering = MakeCpuMeteringDeterministic(runtime);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 50 } } } }
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 150 } } } }
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        // Write data directly into shards
        const ui32 K = 4;
        const ui32 tableRows = 200;
        const ui64 tableRowBytes = 9; // key:Uint32 (4 bytes), embedding:String (5 bytes)
        const ui64 tableBytes = tableRows * tableRowBytes;
        const ui64 buildRowBytes = 17; // parent:Uint64 (8 bytes), key:Uint32 (4 bytes), embedding:String (5 bytes)
        const ui64 buildBytes = tableRows * buildRowBytes;
        const ui64 postingRowBytes = 12; // parent:Uint64 (8 bytes), key:Uint32 (4 bytes)
        const ui64 postingBytes = tableRows * postingRowBytes;
        const ui64 levelRowBytes = 21; // parent:Uint64 (8 bytes), id:Uint64 (8 bytes), embedding:String (5 bytes)
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 50);
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 1, 50, 150);
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 2, 150, 200);

        TBlockEvents<NMetering::TEvMetering::TEvWriteMeteringJson> meteringBlocker(runtime, [&](const auto& ev) {
            Cerr << "TEvWriteMeteringJson " << ev->Get()->MeteringJson << Endl;
            return true;
        });
        TString previousBillId = "0-0-0-0";

        TMeteringStats billingStats = TMeteringStatsHelper::ZeroValue();
        TMeteringStats expectedBillingStats = TMeteringStatsHelper::ZeroValue();
        auto logBillingStats = [&]() {
            Cerr << "BillingStats: " << billingStats << Endl;
        };

        TBlockEvents<TEvDataShard::TEvSampleKResponse> sampleKBlocker(runtime, [&](const auto& ev) {
            auto response = ev->Get()->Record;
            billingStats += response.GetMeteringStats();
            return true;
        });

        TBlockEvents<TEvDataShard::TEvRecomputeKMeansResponse> recomputeKBlocker(runtime, [&](const auto& ev) {
            auto response = ev->Get()->Record;
            billingStats += response.GetMeteringStats();
            return true;
        });

        TBlockEvents<TEvIndexBuilder::TEvUploadSampleKResponse> uploadSampleKBlocker(runtime, [&](const auto& ev) {
            auto response = ev->Get()->Record;
            billingStats += response.GetMeteringStats();
            return true;
        });

        TBlockEvents<TEvDataShard::TEvReshuffleKMeansResponse> reshuffleBlocker(runtime, [&](const auto& ev) {
            auto response = ev->Get()->Record;
            billingStats += response.GetMeteringStats();
            return true;
        });

        TBlockEvents<TEvDataShard::TEvLocalKMeansResponse> localKMeansBlocker(runtime, [&](const auto& ev) {
            auto response = ev->Get()->Record;
            billingStats += response.GetMeteringStats();
            return true;
        });

        // Build vector index with max_shards_in_flight(1) to guarantee deterministic metering data
        ui64 buildIndexTx = ++txId;
        {
            auto sender = runtime.AllocateEdgeActor();
            auto request = CreateBuildIndexRequest(buildIndexTx, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", TBuildIndexConfig{
                "index1", NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, {"embedding"}, {}, {}
            });
            auto settings = request->Record.MutableSettings();
            settings->set_max_shards_in_flight(1);
            if (smallScanBuffer) {
                settings->MutableScanSettings()->SetMaxBatchRows(1);
            } else {
                settings->MutableScanSettings()->ClearMaxBatchRows();
            }
            auto kmeansSettings = request->Record.MutableSettings()->mutable_index()->Mutableglobal_vector_kmeans_tree_index();
            kmeansSettings->Mutablevector_settings()->Setlevels(2);
            kmeansSettings->Mutablevector_settings()->Setclusters(K);
            ForwardToTablet(runtime, tenantSchemeShard, sender, request);
        }

        for (ui32 shard = 0; shard < 3; shard++) {
            runtime.WaitFor("sampleK", [&]{ return sampleKBlocker.size(); });
            sampleKBlocker.Unblock();
        }
        // SAMPLE reads table once, no writes:
        AddRead(expectedBillingStats, tableRows, tableBytes);
        logBillingStats();
        UNIT_ASSERT_VALUES_EQUAL(billingStats.ShortDebugString(), expectedBillingStats.ShortDebugString());

        // every RECOMPUTE round reads table once, no writes; there are 3 recompute rounds:
        for (ui32 round = 0; round < 3; round++) {
            for (ui32 shard = 0; shard < 3; shard++) {
                runtime.WaitFor("recomputeK", [&]{ return recomputeKBlocker.size(); });
                recomputeKBlocker.Unblock();
            }
            AddRead(expectedBillingStats, tableRows, tableBytes);
            logBillingStats();
            UNIT_ASSERT_VALUES_EQUAL(billingStats.ShortDebugString(), expectedBillingStats.ShortDebugString());
        }

        runtime.WaitFor("metering", [&]{ return meteringBlocker.size(); });
        {
            auto newBillId = TStringBuilder()
                << expectedBillingStats.GetUploadRows() << "-" << expectedBillingStats.GetReadRows() << "-"
                << expectedBillingStats.GetUploadBytes() << "-" << expectedBillingStats.GetReadBytes();
            auto expectedId = TStringBuilder()
                << "109-72075186233409549-2-" << previousBillId << "-" << newBillId;
            // Note: in case of any cost changes, documentation is needed to be updated correspondingly.
            // https://yandex.cloud/ru/docs/ydb/pricing/ru-special#vector-index
            auto expectedBill = TBillRecord()
                .Id(expectedId)
                .CloudId("CLOUD_ID_VAL").FolderId("FOLDER_ID_VAL").ResourceId("DATABASE_ID_VAL")
                .SourceWt(TInstant::Seconds(10))
                .Usage(TBillRecord::RequestUnits(128, TInstant::Seconds(0), TInstant::Seconds(10)));
            UNIT_ASSERT_VALUES_EQUAL(meteringBlocker.size(), 1);
            MeteringDataEqual(meteringBlocker[0]->Get()->MeteringJson, expectedBill.ToString());
            previousBillId = newBillId;
            meteringBlocker.Unblock();
        }

        for (ui32 shard = 0; shard < 3; shard++) {
            runtime.WaitFor("reshuffle", [&]{ return reshuffleBlocker.size(); });
            reshuffleBlocker.Unblock();
        }
        // RESHUFFLE reads and writes table once:
        AddUpload(expectedBillingStats, tableRows, buildBytes);
        AddRead(expectedBillingStats, tableRows, tableBytes);
        logBillingStats();
        UNIT_ASSERT_VALUES_EQUAL(billingStats.ShortDebugString(), expectedBillingStats.ShortDebugString());

        runtime.WaitFor("uploadSampleK", [&]{ return uploadSampleKBlocker.size(); });
        // upload SAMPLE writes K level rows, no reads:
        AddUpload(expectedBillingStats, K, K * levelRowBytes);
        logBillingStats();
        UNIT_ASSERT_VALUES_EQUAL(billingStats.ShortDebugString(), expectedBillingStats.ShortDebugString());
        uploadSampleKBlocker.Unblock();

        for (ui32 shard = 0; shard < 4; shard++) {
            runtime.WaitFor("localKMeans", [&]{ return localKMeansBlocker.size(); });
            localKMeansBlocker.Unblock();
        }
        // KMEANS writes build table once and forms at least K, at most K * K level rows
        // (depending on clustering uniformity; it's not so good on test data)
        AddUpload(expectedBillingStats, tableRows, postingBytes);
        UNIT_ASSERT(billingStats.GetUploadRows() >= expectedBillingStats.GetUploadRows() + K);
        const ui64 level2clusters = billingStats.GetUploadRows() - expectedBillingStats.GetUploadRows();
        AddUpload(expectedBillingStats, level2clusters, level2clusters * levelRowBytes);
        if (smallScanBuffer) {
            // KMEANS reads build table 5 times (SAMPLE + KMEANS * 3 + UPLOAD):
            AddRead(expectedBillingStats, tableRows * 5, buildBytes * 5);
        } else {
            // KMEANS reads build table once:
            AddRead(expectedBillingStats, tableRows, buildBytes);
        }
        logBillingStats();
        UNIT_ASSERT_VALUES_EQUAL(billingStats.ShortDebugString(), expectedBillingStats.ShortDebugString());

        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);
        {
            auto buildIndexOperations = TestListBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB");
            UNIT_ASSERT_VALUES_EQUAL(buildIndexOperations.EntriesSize(), 1);
            auto buildIndexOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
            UNIT_ASSERT_VALUES_EQUAL(buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

            TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"), {
                NLs::PathExist,
                NLs::IndexesCount(1),
                NLs::PathVersionEqual(consistent ? 7 : 6)});
            TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true), {
                NLs::PathExist,
                NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});
        }

        runtime.WaitFor("metering", [&]{ return meteringBlocker.size(); });
        {
            auto newBillId = TStringBuilder()
                << expectedBillingStats.GetUploadRows() << "-" << expectedBillingStats.GetReadRows() << "-"
                << expectedBillingStats.GetUploadBytes() << "-" << expectedBillingStats.GetReadBytes();
            auto expectedId = TStringBuilder()
                << "109-72075186233409549-2-" << previousBillId << "-" << newBillId;
            // Note: in case of any cost changes, documentation is needed to be updated correspondingly.
            // https://yandex.cloud/ru/docs/ydb/pricing/ru-special#vector-index
            auto expectedBill = TBillRecord()
                .Id(expectedId)
                .CloudId("CLOUD_ID_VAL").FolderId("FOLDER_ID_VAL").ResourceId("DATABASE_ID_VAL")
                .SourceWt(TInstant::Seconds(10))
                .Usage(TBillRecord::RequestUnits(338, TInstant::Seconds(10), TInstant::Seconds(10)));
            UNIT_ASSERT_VALUES_EQUAL(meteringBlocker.size(), 1);
            MeteringDataEqual(meteringBlocker[0]->Get()->MeteringJson, expectedBill.ToString());
            previousBillId = newBillId;
            meteringBlocker.Stop().Unblock();
        }
    }

    Y_UNIT_TEST_FLAG(Metering_ServerLessDB_Restarts, doRestarts) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        // runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);
        auto deterministicMetering = MakeCpuMeteringDeterministic(runtime);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 50 } } } }
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 150 } } } }
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        // Write data directly into shards
        const ui32 K = 4;
        const ui32 tableRows = 200;
        const ui64 tableRowBytes = 9; // key:Uint32 (4 bytes), embedding:String (5 bytes)
        const ui64 tableBytes = tableRows * tableRowBytes;
        const ui64 shardRows = 50;
        const ui64 tableShardBytes = shardRows * tableRowBytes;
        const ui64 buildRowBytes = 17; // parent:Uint64 (8 bytes), key:Uint32 (4 bytes), embedding:String (5 bytes)
        const ui64 buildBytes = tableRows * buildRowBytes;
        const ui64 buildShardBytes = shardRows * buildRowBytes;
        const ui64 postingRowBytes = 12; // parent:Uint64 (8 bytes), key:Uint32 (4 bytes)
        const ui64 postingBytes = tableRows * postingRowBytes;
        const ui64 levelRowBytes = 21; // parent:Uint64 (8 bytes), id:Uint64 (8 bytes), embedding:String (5 bytes)
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 50);
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 1, 50, 150);
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 2, 150, 200);

        TBlockEvents<NMetering::TEvMetering::TEvWriteMeteringJson> meteringBlocker(runtime, [&](const auto& ev) {
            Cerr << "TEvWriteMeteringJson " << ev->Get()->MeteringJson << Endl;
            return true;
        });
        TString previousBillId = "0-0-0-0";
        TMeteringStats billedStats = TMeteringStatsHelper::ZeroValue();
        TMeteringStats expectedBillingStats = TMeteringStatsHelper::ZeroValue();

        TBlockEvents<TEvDataShard::TEvReshuffleKMeansResponse> reshuffleBlocker(runtime, [&](const auto&) {
            return true;
        });

        TBlockEvents<TEvIndexBuilder::TEvUploadSampleKResponse> uploadClusterBlocker(runtime, [&](const auto&) {
            return true;
        });

        TBlockEvents<TEvDataShard::TEvLocalKMeansRequest> localKMeansBlocker(runtime, [&](const auto&) {
            return true;
        });

        TBlockEvents<TEvDataShard::TEvLocalKMeansResponse> localKMeansResponseBlocker(runtime, [&](const auto&) {
            return doRestarts;
        });

        // Build vector index with max_shards_in_flight(1) to guarantee deterministic metering data
        ui64 buildIndexTx = ++txId;
        {
            auto sender = runtime.AllocateEdgeActor();
            auto request = CreateBuildIndexRequest(buildIndexTx, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", TBuildIndexConfig{
                "index1", NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, {"embedding"}, {}, {}
            });
            auto settings = request->Record.MutableSettings();
            settings->set_max_shards_in_flight(1);
            settings->MutableScanSettings()->SetMaxBatchRows(1);
            auto kmeansSettings = request->Record.MutableSettings()->mutable_index()->Mutableglobal_vector_kmeans_tree_index();
            kmeansSettings->Mutablevector_settings()->Setlevels(2);
            kmeansSettings->Mutablevector_settings()->Setclusters(K);
            ForwardToTablet(runtime, tenantSchemeShard, sender, request);
        }

        runtime.WaitFor("reshuffle", [&]{ return reshuffleBlocker.size(); });
        // SAMPLE reads table once, no writes:
        AddRead(expectedBillingStats, tableRows, tableBytes);
        // every RECOMPUTE round reads table once, no writes; there are 3 recompute rounds:
        AddRead(expectedBillingStats, tableRows * 3, tableBytes * 3);
        {
            auto buildIndexHtml = TestGetBuildIndexHtml(runtime, tenantSchemeShard, buildIndexTx);
            Cout << "BuildIndex 1 " << buildIndexHtml << Endl;
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml,  "Processed: " + expectedBillingStats.ShortDebugString());
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml, TStringBuilder() << "Request Units: 128 (ReadTable: 128, BulkUpsert: 0, "
                << "CPU: " << expectedBillingStats.GetCpuTimeUs() / 1500 << ")");
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml,  "Billed: " + billedStats.ShortDebugString());
        }
        runtime.WaitFor("metering", [&]{ return meteringBlocker.size(); });
        {
            auto newBillId = TStringBuilder()
                << expectedBillingStats.GetUploadRows() << "-" << expectedBillingStats.GetReadRows() << "-"
                << expectedBillingStats.GetUploadBytes() << "-" << expectedBillingStats.GetReadBytes();
            auto expectedId = TStringBuilder()
                << "109-72075186233409549-2-" << previousBillId << "-" << newBillId;
            // Note: in case of any cost changes, documentation is needed to be updated correspondingly.
            // https://yandex.cloud/ru/docs/ydb/pricing/ru-special#vector-index
            auto expectedBill = TBillRecord()
                .Id(expectedId)
                .CloudId("CLOUD_ID_VAL").FolderId("FOLDER_ID_VAL").ResourceId("DATABASE_ID_VAL")
                .SourceWt(TInstant::Seconds(10))
                .Usage(TBillRecord::RequestUnits(128, TInstant::Seconds(0), TInstant::Seconds(10)));
            UNIT_ASSERT_VALUES_EQUAL(meteringBlocker.size(), 1);
            MeteringDataEqual(meteringBlocker[0]->Get()->MeteringJson, expectedBill.ToString());
            previousBillId = newBillId;
            billedStats = expectedBillingStats;
            meteringBlocker.Unblock();
        }
        if (doRestarts) {
            RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());
        }
        {
            auto buildIndexHtml = TestGetBuildIndexHtml(runtime, tenantSchemeShard, buildIndexTx);
            Cout << "BuildIndex 2 " << buildIndexHtml << Endl;
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml,  "Processed: " + expectedBillingStats.ShortDebugString());
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml, TStringBuilder() << "Request Units: 128 (ReadTable: 128, BulkUpsert: 0, "
                << "CPU: " << expectedBillingStats.GetCpuTimeUs() / 1500 << ")");
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml,  "Billed: " + billedStats.ShortDebugString());
        }

        reshuffleBlocker.Unblock();
        runtime.WaitFor("reshuffle", [&]{ return reshuffleBlocker.size(); });
        // shard RESHUFFLE reads and writes once:
        TMeteringStats shardReshuffleBillingStats = TMeteringStatsHelper::ZeroValue();
        AddUpload(shardReshuffleBillingStats, shardRows, buildShardBytes);
        AddRead(shardReshuffleBillingStats, shardRows, tableShardBytes);
        expectedBillingStats += shardReshuffleBillingStats;
        {
            auto buildIndexHtml = TestGetBuildIndexHtml(runtime, tenantSchemeShard, buildIndexTx);
            Cout << "BuildIndex 3 " << buildIndexHtml << Endl;
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml,  "Processed: " + expectedBillingStats.ShortDebugString());
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml, TStringBuilder() << "Request Units: 153 (ReadTable: 128, BulkUpsert: 25, "
                << "CPU: " << expectedBillingStats.GetCpuTimeUs() / 1500 << ")");
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml,  "Billed: " + billedStats.ShortDebugString());
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml, "<td>" + shardReshuffleBillingStats.ShortDebugString());
        }
        runtime.WaitFor("metering", [&]{ return meteringBlocker.size(); });
        {
            auto newBillId = TStringBuilder()
                << expectedBillingStats.GetUploadRows() << "-" << expectedBillingStats.GetReadRows() << "-"
                << expectedBillingStats.GetUploadBytes() << "-" << expectedBillingStats.GetReadBytes();
            auto expectedId = TStringBuilder()
                << "109-72075186233409549-2-" << previousBillId << "-" << newBillId;
            // Note: in case of any cost changes, documentation is needed to be updated correspondingly.
            // https://yandex.cloud/ru/docs/ydb/pricing/ru-special#vector-index
            auto expectedBill = TBillRecord()
                .Id(expectedId)
                .CloudId("CLOUD_ID_VAL").FolderId("FOLDER_ID_VAL").ResourceId("DATABASE_ID_VAL")
                .SourceWt(TInstant::Seconds(20))
                .Usage(TBillRecord::RequestUnits(153, TInstant::Seconds(10), TInstant::Seconds(20)));
            UNIT_ASSERT_VALUES_EQUAL(meteringBlocker.size(), 1);
            MeteringDataEqual(meteringBlocker[0]->Get()->MeteringJson, expectedBill.ToString());
            previousBillId = newBillId;
            billedStats = expectedBillingStats;
            meteringBlocker.Unblock();
        }
        if (doRestarts) {
            RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());
        }
        {
            auto buildIndexHtml = TestGetBuildIndexHtml(runtime, tenantSchemeShard, buildIndexTx);
            Cout << "BuildIndex 4 " << buildIndexHtml << Endl;
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml,  "Processed: " + expectedBillingStats.ShortDebugString());
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml, TStringBuilder() << "Request Units: 153 (ReadTable: 128, BulkUpsert: 25, "
                << "CPU: " << expectedBillingStats.GetCpuTimeUs() / 1500 << ")");
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml,  "Billed: " + billedStats.ShortDebugString());
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml, "<td>" + shardReshuffleBillingStats.ShortDebugString());
        }

        reshuffleBlocker.Stop().Unblock();
        // RESHUFFLE reads and writes table once:
        expectedBillingStats -= shardReshuffleBillingStats; // already added
        AddUpload(expectedBillingStats, tableRows, buildBytes);
        AddRead(expectedBillingStats, tableRows, tableBytes);

        runtime.WaitFor("upload", [&]{ return uploadClusterBlocker.size(); });
        uploadClusterBlocker.Stop().Unblock();
        runtime.WaitFor("localKMeans", [&]{ return localKMeansBlocker.size(); });
        // upload SAMPLE writes K level rows, no reads:
        AddUpload(expectedBillingStats, K, K * levelRowBytes);
        {
            auto buildIndexHtml = TestGetBuildIndexHtml(runtime, tenantSchemeShard, buildIndexTx);
            Cout << "BuildIndex 1 " << buildIndexHtml << Endl;
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml,  "Processed: " + expectedBillingStats.ShortDebugString());

            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml, TStringBuilder() << "Request Units: 230 (ReadTable: 128, BulkUpsert: 102, "
                << "CPU: " << expectedBillingStats.GetCpuTimeUs() / 1500 << ")");
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml,  "Billed: " + billedStats.ShortDebugString());
        }
        localKMeansBlocker.Stop().Unblock();

        if (doRestarts) {
            runtime.WaitFor("localKMeansResponse", [&]{ return localKMeansResponseBlocker.size(); });
            RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());
            localKMeansResponseBlocker.Stop().Unblock();
        }

        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);
        // KMEANS writes build table once and forms K * K level rows:
        AddUpload(expectedBillingStats, tableRows + K * K, postingBytes + K * K * levelRowBytes);
        // KMEANS reads build table 5 times (SAMPLE + KMEANS * 3 + UPLOAD):
        AddRead(expectedBillingStats, tableRows * 5, buildBytes * 5);
        {
            auto buildIndexHtml = TestGetBuildIndexHtml(runtime, tenantSchemeShard, buildIndexTx);
            Cout << "BuildIndex 5 " << buildIndexHtml << Endl;
            Cout << expectedBillingStats.ShortDebugString() << Endl;
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml,  "Processed: " + expectedBillingStats.ShortDebugString());
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml, TStringBuilder() << "Request Units: 338 (ReadTable: 128, BulkUpsert: 210, "
                << "CPU: " << expectedBillingStats.GetCpuTimeUs() / 1500 << ")");
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml,  "Billed: " + expectedBillingStats.ShortDebugString());
        }
        runtime.WaitFor("metering", [&]{ return meteringBlocker.size(); });
        {
            auto newBillId = TStringBuilder()
                << expectedBillingStats.GetUploadRows() << "-" << expectedBillingStats.GetReadRows() << "-"
                << expectedBillingStats.GetUploadBytes() << "-" << expectedBillingStats.GetReadBytes();
            auto expectedId = TStringBuilder()
                << "109-72075186233409549-2-" << previousBillId << "-" << newBillId;
            // Note: in case of any cost changes, documentation is needed to be updated correspondingly.
            // https://yandex.cloud/ru/docs/ydb/pricing/ru-special#vector-index
            auto expectedBill = TBillRecord()
                .Id(expectedId)
                .CloudId("CLOUD_ID_VAL").FolderId("FOLDER_ID_VAL").ResourceId("DATABASE_ID_VAL")
                .SourceWt(TInstant::Seconds(20))
                .Usage(TBillRecord::RequestUnits(313, TInstant::Seconds(20), TInstant::Seconds(20)));
            UNIT_ASSERT_VALUES_EQUAL(meteringBlocker.size(), 1);
            MeteringDataEqual(meteringBlocker[0]->Get()->MeteringJson, expectedBill.ToString());
            previousBillId = newBillId;
            billedStats = expectedBillingStats;
            meteringBlocker.Unblock();
        }
        if (doRestarts) {
            RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());
        }
        {
            auto buildIndexHtml = TestGetBuildIndexHtml(runtime, tenantSchemeShard, buildIndexTx);
            Cout << "BuildIndex 6 " << buildIndexHtml << Endl;
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml,  "Processed: " + expectedBillingStats.ShortDebugString());
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml, TStringBuilder() << "Request Units: 338 (ReadTable: 128, BulkUpsert: 210, "
                << "CPU: " << expectedBillingStats.GetCpuTimeUs() / 1500 << ")");
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml,  "Billed: " + expectedBillingStats.ShortDebugString());
        }
    }

    Y_UNIT_TEST_FLAG(DescriptionIsPersisted, prefixed) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "vectors"
            Columns { Name: "id" Type: "Uint64" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix" Type: "Uint64" }
            Columns { Name: "covered" Type: "String" }
            KeyColumnNames: [ "id" ]
        )");
        env.TestWaitNotification(runtime, txId);

        NYdb::NTable::TGlobalIndexSettings globalIndexSettings;
        {
            Ydb::Table::GlobalIndexSettings proto;
            UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(R"(
                partition_at_keys {
                    split_points {
                        type { tuple_type { elements { optional_type { item { type_id: UINT64 } } } } }
                        value { items { uint64_value: 12345 } }
                    }
                    split_points {
                        type { tuple_type { elements { optional_type { item { type_id: UINT64 } } } } }
                        value { items { uint64_value: 54321 } }
                    }
                }
                partitioning_settings {
                    min_partitions_count: 3
                    max_partitions_count: 3
                }
            )", &proto));
            globalIndexSettings = NYdb::NTable::TGlobalIndexSettings::FromProto(proto);
        }

        std::unique_ptr<NYdb::NTable::TKMeansTreeSettings> kmeansTreeSettings;
        {
            Ydb::Table::KMeansTreeSettings proto;
            UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(R"(
                settings {
                    metric: DISTANCE_COSINE
                    vector_type: VECTOR_TYPE_FLOAT
                    vector_dimension: 1024
                }
                levels: 5
                clusters: 4
                overlap_clusters: 3
                overlap_ratio: 1.2
            )", &proto));
            using T = NYdb::NTable::TKMeansTreeSettings;
            kmeansTreeSettings = std::make_unique<T>(T::FromProto(proto));
        }

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> indexCreationBlocker(runtime, [](const auto& ev) {
            const auto& modifyScheme = ev->Get()->Record.GetTransaction(0);
            return modifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateIndexBuild;
        });

        const ui64 buildIndexTx = ++txId;
        const TVector<TString> indexColumns = prefixed
            ? TVector<TString>{"prefix", "embedding"}
            : TVector<TString>{"embedding"};
        const TVector<TString> dataColumns = { "covered" };
        const TVector<NYdb::NTable::TGlobalIndexSettings> partitionSettings = prefixed
            ? TVector<NYdb::NTable::TGlobalIndexSettings>{ globalIndexSettings, globalIndexSettings, globalIndexSettings }
            : TVector<NYdb::NTable::TGlobalIndexSettings>{ globalIndexSettings, globalIndexSettings };
        TestBuildIndex(runtime, buildIndexTx, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/vectors", TBuildIndexConfig{
            "by_embedding", NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, indexColumns, dataColumns,
            partitionSettings, std::move(kmeansTreeSettings)
        });

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        indexCreationBlocker.Stop().Unblock();
        env.TestWaitNotification(runtime, buildIndexTx);

        auto buildIndexOperation = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL_C(
            buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
            buildIndexOperation.DebugString()
        );

        using namespace NKikimr::NTableIndex::NKMeans;
        TestDescribeResult(DescribePrivatePath(runtime, JoinFsPaths("/MyRoot/vectors/by_embedding", LevelTable), true, true), {
            NLs::IsTable,
            NLs::PartitionCount(3),
            NLs::MinPartitionsCountEqual(3),
            NLs::MaxPartitionsCountEqual(3),
            NLs::SplitBoundaries<ui64>({12345, 54321})
        });
        TestDescribeResult(DescribePrivatePath(runtime, JoinFsPaths("/MyRoot/vectors/by_embedding", PostingTable), true, true), {
            NLs::IsTable,
            NLs::PartitionCount(3),
            NLs::MinPartitionsCountEqual(3),
            NLs::MaxPartitionsCountEqual(3),
            NLs::SplitBoundaries<ui64>({12345, 54321})
        });
        if (prefixed) {
            TestDescribeResult(DescribePrivatePath(runtime, JoinFsPaths("/MyRoot/vectors/by_embedding", PrefixTable), true, true), {
                NLs::IsTable,
                NLs::PartitionCount(3),
                NLs::MinPartitionsCountEqual(3),
                NLs::MaxPartitionsCountEqual(3),
                NLs::SplitBoundaries<ui64>({12345, 54321})
            });
        }

        for (size_t i = 0; i != 3; ++i) {
            if (i != 0) {
                // check that specialized index description persisted even after reboot
                RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
            }
            TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/vectors/by_embedding"), {
                NLs::PathExist,
                NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
                NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree),
                NLs::IndexKeys(indexColumns),
                NLs::IndexDataColumns(dataColumns),
                NLs::KMeansTreeDescription(
                    Ydb::Table::VectorIndexSettings::DISTANCE_COSINE,
                    Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT,
                    1024,
                    4,
                    5
                )
            });
        }
    }

    Y_UNIT_TEST(TTxReply_DoExecute_Throws) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "vectors"
            Columns { Name: "id" Type: "Uint64" }
            Columns { Name: "embedding" Type: "String" }
            KeyColumnNames: [ "id" ]
        )");
        env.TestWaitNotification(runtime, txId);

        NYdb::NTable::TGlobalIndexSettings globalIndexSettings;

        std::unique_ptr<NYdb::NTable::TKMeansTreeSettings> kmeansTreeSettings;
        {
            Ydb::Table::KMeansTreeSettings proto;
            UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(R"(
                settings {
                    metric: DISTANCE_COSINE
                    vector_type: VECTOR_TYPE_FLOAT
                    vector_dimension: 1024
                }
                levels: 5
                clusters: 4
            )", &proto));
            using T = NYdb::NTable::TKMeansTreeSettings;
            kmeansTreeSettings = std::make_unique<T>(T::FromProto(proto));
        }

        TBlockEvents<TEvDataShard::TEvLocalKMeansResponse> blocked(runtime, [&](auto& ev) {
            ev->Get()->Record.SetRequestSeqNoRound(999);
            return true;
        });

        const ui64 buildIndexTx = ++txId;
        AsyncBuildVectorIndex(runtime, buildIndexTx, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/vectors", "index1", {"embedding"});

        runtime.WaitFor("block", [&]{ return blocked.size(); });
        blocked.Stop().Unblock();

        env.TestWaitNotification(runtime, buildIndexTx);

        {
            auto buildIndexOperation = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
            UNIT_ASSERT_VALUES_EQUAL_C(
                buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED,
                buildIndexOperation.DebugString()
            );
            UNIT_ASSERT_STRING_CONTAINS(buildIndexOperation.DebugString(), "Condition violated: `actualSeqNo > recordSeqNo");
        }

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        {
            auto buildIndexOperation = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
            UNIT_ASSERT_VALUES_EQUAL_C(
                buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED,
                buildIndexOperation.DebugString()
            );
            UNIT_ASSERT_STRING_CONTAINS(buildIndexOperation.DebugString(), "Unhandled exception");
            UNIT_ASSERT_STRING_CONTAINS(buildIndexOperation.DebugString(), "Condition violated: `actualSeqNo > recordSeqNo");
        }
    }

    Y_UNIT_TEST(TTxProgress_Throws) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "vectors"
            Columns { Name: "id" Type: "Uint64" }
            Columns { Name: "embedding" Type: "String" }
            KeyColumnNames: [ "id" ]
        )");
        env.TestWaitNotification(runtime, txId);

        NYdb::NTable::TGlobalIndexSettings globalIndexSettings;

        std::unique_ptr<NYdb::NTable::TKMeansTreeSettings> kmeansTreeSettings;
        {
            Ydb::Table::KMeansTreeSettings proto;
            UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(R"(
                settings {
                    metric: DISTANCE_COSINE
                    vector_type: VECTOR_TYPE_FLOAT
                    vector_dimension: 1024
                }
                levels: 5
                clusters: 4
            )", &proto));
            using T = NYdb::NTable::TKMeansTreeSettings;
            kmeansTreeSettings = std::make_unique<T>(T::FromProto(proto));
        }

        const ui64 buildIndexTx = ++txId;
        AsyncBuildVectorIndex(runtime, buildIndexTx, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/vectors", "index1", {"embedding"});

        env.TestWaitNotification(runtime, buildIndexTx);

        {
            auto buildIndexOperation = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
            UNIT_ASSERT_VALUES_EQUAL_C(
                buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
                buildIndexOperation.DebugString()
            );
        }

        { // set 'Invalid' state
            TString writeQuery = Sprintf(R"(
                (
                    (let key '( '('Id (Uint64 '%lu)) ) )
                    (let value '('('State (Uint32 '0)) ) )
                    (return (AsList (UpdateRow 'IndexBuild key value) ))
                )
            )", buildIndexTx);
            NKikimrMiniKQL::TResult result;
            TString err;
            NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, writeQuery, result, err);
            UNIT_ASSERT_VALUES_EQUAL_C(status, NKikimrProto::EReplyStatus::OK, err);
        }

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        {
            auto buildIndexOperation = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
            UNIT_ASSERT_VALUES_EQUAL_C(
                buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_UNSPECIFIED,
                buildIndexOperation.DebugString()
            );
            UNIT_ASSERT_STRING_CONTAINS(buildIndexOperation.DebugString(), "Unhandled exception");
            UNIT_ASSERT_STRING_CONTAINS(buildIndexOperation.DebugString(), "Unreachable");
        }
    }

    Y_UNIT_TEST(TTxInit_Throws) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "vectors"
            Columns { Name: "id" Type: "Uint64" }
            Columns { Name: "embedding" Type: "String" }
            KeyColumnNames: [ "id" ]
        )");
        env.TestWaitNotification(runtime, txId);

        NYdb::NTable::TGlobalIndexSettings globalIndexSettings;

        std::unique_ptr<NYdb::NTable::TKMeansTreeSettings> kmeansTreeSettings;
        {
            Ydb::Table::KMeansTreeSettings proto;
            UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(R"(
                settings {
                    metric: DISTANCE_COSINE
                    vector_type: VECTOR_TYPE_FLOAT
                    vector_dimension: 1024
                }
                levels: 5
                clusters: 4
            )", &proto));
            using T = NYdb::NTable::TKMeansTreeSettings;
            kmeansTreeSettings = std::make_unique<T>(T::FromProto(proto));
        }

        const ui64 buildIndexTx = ++txId;
        const TVector<TString> dataColumns;
        const TVector<TString> indexColumns{"embedding"};
        TestBuildIndex(runtime, buildIndexTx, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/vectors", TBuildIndexConfig{
            "by_embedding", NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, indexColumns, dataColumns,
            { globalIndexSettings, globalIndexSettings, globalIndexSettings }, std::move(kmeansTreeSettings)
        });

        env.TestWaitNotification(runtime, buildIndexTx);

        {
            auto buildIndexOperation = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
            UNIT_ASSERT_VALUES_EQUAL_C(
                buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
                buildIndexOperation.DebugString()
            );
        }

        {
            TString writeQuery = Sprintf(R"(
                (
                    (let key '( '('Id (Uint64 '%lu)) ) )
                    (let value '('('CreationConfig (String 'aaaaaaaa)) ) )
                    (return (AsList (UpdateRow 'IndexBuild key value) ))
                )
            )", buildIndexTx);
            NKikimrMiniKQL::TResult result;
            TString err;
            NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, writeQuery, result, err);
            UNIT_ASSERT_VALUES_EQUAL_C(status, NKikimrProto::EReplyStatus::OK, err);
        }

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        {
            auto buildIndexOperation = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
            UNIT_ASSERT_VALUES_EQUAL_C(
                buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
                buildIndexOperation.DebugString()
            );
            UNIT_ASSERT_STRING_CONTAINS(buildIndexOperation.DebugString(), "Init IndexBuild unhandled exception");
            UNIT_ASSERT_STRING_CONTAINS(buildIndexOperation.DebugString(), "Condition violated: `creationConfig.ParseFromString");
        }
    }

    Y_UNIT_TEST(Shard_Build_Error) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "vectors"
            Columns { Name: "id" Type: "Uint64" }
            Columns { Name: "embedding" Type: "String" }
            KeyColumnNames: [ "id" ]
        )");
        env.TestWaitNotification(runtime, txId);

        NYdb::NTable::TGlobalIndexSettings globalIndexSettings;

        std::unique_ptr<NYdb::NTable::TKMeansTreeSettings> kmeansTreeSettings;
        {
            Ydb::Table::KMeansTreeSettings proto;
            UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(R"(
                settings {
                    metric: DISTANCE_COSINE
                    vector_type: VECTOR_TYPE_FLOAT
                    vector_dimension: 1024
                }
                levels: 5
                clusters: 4
            )", &proto));
            using T = NYdb::NTable::TKMeansTreeSettings;
            kmeansTreeSettings = std::make_unique<T>(T::FromProto(proto));
        }

        TBlockEvents<TEvDataShard::TEvLocalKMeansResponse> blocked(runtime, [&](auto& ev) {
            ev->Get()->Record.SetStatus(NKikimrIndexBuilder::EBuildStatus::BUILD_ERROR);
            auto issue = ev->Get()->Record.AddIssues();
            issue->set_severity(NYql::TSeverityIds::S_ERROR);
            issue->set_message("Datashard test fail");
            return true;
        });

        const ui64 buildIndexTx = ++txId;
        AsyncBuildVectorIndex(runtime, buildIndexTx, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/vectors", "index1", {"embedding"});

        runtime.WaitFor("block", [&]{ return blocked.size(); });
        blocked.Stop().Unblock();

        env.TestWaitNotification(runtime, buildIndexTx);

        {
            auto buildIndexOperation = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
            Cout << "BuildIndex 1 " << buildIndexOperation.DebugString() << Endl;
            UNIT_ASSERT_VALUES_EQUAL_C(
                buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED,
                buildIndexOperation.DebugString()
            );
            UNIT_ASSERT_STRING_CONTAINS(buildIndexOperation.DebugString(), "One of the shards report BUILD_ERROR");
            UNIT_ASSERT_STRING_CONTAINS(buildIndexOperation.DebugString(), "Error: Datashard test fail");
            UNIT_ASSERT_STRING_CONTAINS(buildIndexOperation.DebugString(), "Processed: UploadRows: 0 UploadBytes: 0 ReadRows: 0 ReadBytes: 0");
        }

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        {
            auto buildIndexOperation = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
            Cout << "BuildIndex 2 " << buildIndexOperation.DebugString() << Endl;
            UNIT_ASSERT_VALUES_EQUAL_C(
                buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED,
                buildIndexOperation.DebugString()
            );
            UNIT_ASSERT_STRING_CONTAINS(buildIndexOperation.DebugString(), "One of the shards report BUILD_ERROR");
            UNIT_ASSERT_STRING_CONTAINS(buildIndexOperation.DebugString(), "Error: Datashard test fail");
            UNIT_ASSERT_STRING_CONTAINS(buildIndexOperation.DebugString(), "Processed: UploadRows: 0 UploadBytes: 0 ReadRows: 0 ReadBytes: 0");
        }
    }

    ui64 DoCreateBrokenIndex(TTestBasicRuntime& runtime, TTestEnv& env, ui64& txId) {
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "vectors"
            Columns { Name: "id" Type: "Uint64" }
            Columns { Name: "embedding" Type: "String" }
            KeyColumnNames: [ "id" ]
        )");
        env.TestWaitNotification(runtime, txId);

        NYdb::NTable::TGlobalIndexSettings globalIndexSettings;

        std::unique_ptr<NYdb::NTable::TKMeansTreeSettings> kmeansTreeSettings;
        {
            Ydb::Table::KMeansTreeSettings proto;
            UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(R"(
                settings {
                    metric: DISTANCE_COSINE
                    vector_type: VECTOR_TYPE_FLOAT
                    vector_dimension: 1024
                }
                levels: 5
                clusters: 4
            )", &proto));
            using T = NYdb::NTable::TKMeansTreeSettings;
            kmeansTreeSettings = std::make_unique<T>(T::FromProto(proto));
        }

        TBlockEvents<TEvDataShard::TEvLocalKMeansRequest> kmeansBlocker(runtime, [&](const auto& ) {
            return true;
        });

        const ui64 buildIndexTx = ++txId;
        AsyncBuildVectorIndex(runtime, buildIndexTx, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/vectors", "index1", {"embedding"});

        runtime.WaitFor("LocalKMeansRequest", [&]{ return kmeansBlocker.size(); });

        {
            // set unknown State value
            TString writeQuery = Sprintf(R"(
                (
                    (let key '( '('Id (Uint64 '%lu)) ) )
                    (let value '('('State (Uint32 '999999)) ) )
                    (return (AsList (UpdateRow 'IndexBuild key value) ))
                )
            )", buildIndexTx);
            NKikimrMiniKQL::TResult result;
            TString err;
            NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, writeQuery, result, err);
            UNIT_ASSERT_VALUES_EQUAL_C(status, NKikimrProto::EReplyStatus::OK, err);
        }

        Cerr << "... rebooting scheme shard" << Endl;
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        kmeansBlocker.Stop().Unblock();

        {
            auto buildIndexOperation = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
            auto buildIndexHtml = TestGetBuildIndexHtml(runtime, TTestTxConfig::SchemeShard, buildIndexTx);
            UNIT_ASSERT_VALUES_EQUAL_C(
                buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_UNSPECIFIED,
                buildIndexOperation.DebugString()
            );
            UNIT_ASSERT_STRING_CONTAINS(buildIndexOperation.DebugString(), "Unknown build state");
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml, "IsBroken: YES");
        }

        return buildIndexTx;
    }

    Y_UNIT_TEST(UnknownState) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        const ui64 buildIndexTx = DoCreateBrokenIndex(runtime, env, txId);

        {
            // set a known State but unknown SubState
            TString writeQuery = Sprintf(R"(
                (
                    (let key '( '('Id (Uint64 '%lu)) ) )
                    (let value '('('State (Uint32 '40)) '('SubState (Uint32 '999999)) ) )
                    (return (AsList (UpdateRow 'IndexBuild key value) ))
                )
            )", buildIndexTx);
            NKikimrMiniKQL::TResult result;
            TString err;
            NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, writeQuery, result, err);
            UNIT_ASSERT_VALUES_EQUAL_C(status, NKikimrProto::EReplyStatus::OK, err);
        }

        Cerr << "... rebooting scheme shard" << Endl;
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        {
            auto buildIndexOperation = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
            auto buildIndexHtml = TestGetBuildIndexHtml(runtime, TTestTxConfig::SchemeShard, buildIndexTx);
            UNIT_ASSERT_VALUES_EQUAL_C(
                buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_TRANSFERING_DATA,
                buildIndexOperation.DebugString()
            );
            UNIT_ASSERT_STRING_CONTAINS(buildIndexOperation.DebugString(), "Unknown build sub-state");
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml, "IsBroken: YES");
        }

        {
            // set a known SubState but unknown BuildKind
            TString writeQuery = Sprintf(R"(
                (
                    (let key '( '('Id (Uint64 '%lu)) ) )
                    (let value '('('SubState (Uint32 '0)) '('BuildKind (Uint32 '999999)) ) )
                    (return (AsList (UpdateRow 'IndexBuild key value) ))
                )
            )", buildIndexTx);
            NKikimrMiniKQL::TResult result;
            TString err;
            NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, writeQuery, result, err);
            UNIT_ASSERT_VALUES_EQUAL_C(status, NKikimrProto::EReplyStatus::OK, err);
        }

        Cerr << "... rebooting scheme shard" << Endl;
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        {
            auto buildIndexOperation = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
            auto buildIndexHtml = TestGetBuildIndexHtml(runtime, TTestTxConfig::SchemeShard, buildIndexTx);
            UNIT_ASSERT_VALUES_EQUAL_C(
                buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_TRANSFERING_DATA,
                buildIndexOperation.DebugString()
            );
            UNIT_ASSERT_STRING_CONTAINS(buildIndexOperation.DebugString(), "Unknown build kind");
            UNIT_ASSERT_STRING_CONTAINS(buildIndexHtml, "IsBroken: YES");
        }
    }

    Y_UNIT_TEST(CancelBroken) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        const ui64 buildIndexTx = DoCreateBrokenIndex(runtime, env, txId);

        const ui64 cancelTxId = ++txId;
        TestCancelBuildIndex(runtime, cancelTxId, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
        env.TestWaitNotification(runtime, buildIndexTx);

        auto descr = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
        Y_ASSERT(descr.GetIndexBuild().GetState() == Ydb::Table::IndexBuildState::STATE_CANCELLED);

        // Check that another index is built successfully (i.e. the table is not left in a locked state)
        const ui64 buildIndex2Tx = ++txId;
        AsyncBuildVectorIndex(runtime, buildIndex2Tx, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/vectors", "index1", {"embedding"});
        env.TestWaitNotification(runtime, buildIndex2Tx);
    }

    Y_UNIT_TEST(CreateBuildProposeReject) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "vectors"
            Columns { Name: "id" Type: "Uint64" }
            Columns { Name: "embedding" Type: "String" }
            KeyColumnNames: [ "id" ]
        )");
        env.TestWaitNotification(runtime, txId);

        NYdb::NTable::TGlobalIndexSettings globalIndexSettings;

        std::unique_ptr<NYdb::NTable::TKMeansTreeSettings> kmeansTreeSettings;
        {
            Ydb::Table::KMeansTreeSettings proto;
            UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(R"(
                settings {
                    metric: DISTANCE_COSINE
                    vector_type: VECTOR_TYPE_FLOAT
                    vector_dimension: 1024
                }
                levels: 5
                clusters: 4
            )", &proto));
            using T = NYdb::NTable::TKMeansTreeSettings;
            kmeansTreeSettings = std::make_unique<T>(T::FromProto(proto));
        }

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> blocker(runtime, [&](auto& ev) {
            auto& modifyScheme = *ev->Get()->Record.MutableTransaction(0);
            if (modifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpInitiateBuildIndexImplTable) {
                auto& op = *modifyScheme.MutableCreateTable();
                // specify invalid shard count to fail the operation
                op.SetUniformPartitionsCount(0);
            }
            return false;
        });

        const ui64 buildIndexTx = ++txId;
        AsyncBuildVectorIndex(runtime, buildIndexTx, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/vectors", "index1", {"embedding"});

        env.TestWaitNotification(runtime, buildIndexTx);

        {
            auto buildIndexOperation = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
            Cout << "BuildIndex 1 " << buildIndexOperation.DebugString() << Endl;
            UNIT_ASSERT_VALUES_EQUAL_C(
                buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED,
                buildIndexOperation.DebugString()
            );
            UNIT_ASSERT_STRING_CONTAINS(buildIndexOperation.DebugString(), "Invalid table partition count specified");
        }

        blocker.Stop().Unblock();

        {
            auto result = ReadSystemTable(runtime, TTestTxConfig::SchemeShard, "SnapshotTables", {"Id", "TableOwnerId", "TableLocalId"}, {"Id"});
            auto value = NClient::TValue::Create(result);
            auto rowCount = value["Result"]["List"].Size();
            UNIT_ASSERT_VALUES_EQUAL_C(rowCount, 0, "Snapshot is not removed after rejecting index build");
        }

        // The next index build should succeed

        const ui64 buildIndexTx2 = ++txId;
        AsyncBuildVectorIndex(runtime, buildIndexTx2, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/vectors", "index1", {"embedding"});
        env.TestWaitNotification(runtime, buildIndexTx2);

        {
            auto buildIndexOperation = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx2);
            Cout << "BuildIndex 2 " << buildIndexOperation.DebugString() << Endl;
            UNIT_ASSERT_VALUES_EQUAL_C(
                buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
                buildIndexOperation.DebugString()
            );
        }

    }

    Y_UNIT_TEST_FLAG(BuildTableWithEmptyShard, AlwaysSetSystemOwner) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableConsistentVectorIndexBuild(true);
        ui64 txId = 100;

        runtime.GetAppData().AlwaysSetSystemOwner = AlwaysSetSystemOwner;
        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        // Write only 10 rows
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 10);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
            {NLs::PathExist, NLs::IndexesCount(0), NLs::PathVersionEqual(3)});

        TBlockEvents<TEvDataShard::TEvFilterKMeansRequest> filterBlocker(runtime, [&](const auto& ) {
            return true;
        });

        ui64 buildIndexTx = ++txId;
        auto sender = runtime.AllocateEdgeActor();
        auto request = CreateBuildIndexRequest(buildIndexTx, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", TBuildIndexConfig{
            "index1", NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, {"embedding"}, {}, {}
        });
        auto kmeansSettings = request->Record.MutableSettings()->mutable_index()->mutable_global_vector_kmeans_tree_index();
        // 20 clusters with 10 rows will be merged into 1 cluster
        kmeansSettings->mutable_vector_settings()->set_clusters(20);
        kmeansSettings->mutable_vector_settings()->set_levels(2);
        kmeansSettings->mutable_vector_settings()->set_overlap_clusters(2);
        ForwardToTablet(runtime, tenantSchemeShard, sender, request);

        runtime.WaitFor("FilterKMeansRequest", [&]{ return filterBlocker.size(); });

        // Now wait for the 1st level to be finalized
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> level1Blocker(runtime, [&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpInitiateBuildIndexImplTable) {
                return true;
            }
            return false;
        });
        filterBlocker.Stop().Unblock();

        // Reshard the first level table (1build) so that one of the shards becomes empty.
        // (pretend that it's really luckily presharded to contain the empty child cluster range)
        {
            const char* buildTable = "/MyRoot/ServerLessDB/Table/index1/indexImplPostingTable1build";
            auto indexDesc = DescribePath(runtime, tenantSchemeShard, buildTable, true, true, true);
            // When AlwaysSetSystemOwner is enabled the owner of the transient index build
            // impl tables is the system user.
            if (AlwaysSetSystemOwner) {
                UNIT_ASSERT_VALUES_EQUAL(
                    indexDesc.GetPathDescription().GetSelf().GetOwner(), BUILTIN_ACL_BASIC_OWNER);
            }
            auto parts = indexDesc.GetPathDescription().GetTablePartitions();
            UNIT_ASSERT_EQUAL(parts.size(), 1);
            // There should be only 1 cluster because there are too little rows. So no clusters with ID > 1.
            TestSplitTable(runtime, tenantSchemeShard, ++txId, buildTable, Sprintf(R"(
                SourceTabletId: %lu
                SplitBoundary { KeyPrefix { Tuple { Optional { Uint64: 2 } } } }
            )", parts[0].GetDatashardId()));
            env.TestWaitNotification(runtime, txId);
        }
        level1Blocker.Stop().Unblock();

        // Now wait for the index build
        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
            {NLs::PathExist, NLs::IndexesCount(1), NLs::PathVersionEqual(7)});

        // Check row count in the posting table
        {
            auto rows = CountRows(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1/indexImplPostingTable");
            Cerr << "... posting table contains " << rows << " rows" << Endl;
            UNIT_ASSERT_VALUES_EQUAL(rows, 10);
        }
    }

    Y_UNIT_TEST(GlobalLimit) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        auto describe = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), NKikimrScheme::StatusSuccess, "Unexpected status: " << describe.GetStatus());
        auto curShards = describe.GetPathDescription().GetDomainDescription().GetShardsInside();

        TSchemeLimits lowLimits;

        lowLimits.MaxPaths = 3;
        lowLimits.MaxShards = curShards + 2;
        SetSchemeshardSchemaLimits(runtime, lowLimits);
        TestBuildVectorIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", "idx_global", {"embedding"}, Ydb::StatusIds::PRECONDITION_FAILED);
        env.TestWaitNotification(runtime, txId);

        lowLimits.MaxPaths = 4;
        lowLimits.MaxShards = curShards + 1;
        SetSchemeshardSchemaLimits(runtime, lowLimits);
        TestBuildVectorIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", "idx_global", {"embedding"}, Ydb::StatusIds::PRECONDITION_FAILED);
        env.TestWaitNotification(runtime, txId);

        Ydb::Table::GlobalIndexSettings shardingProto;
        shardingProto.set_uniform_partitions(2);
        auto sharding = NYdb::NTable::TGlobalIndexSettings::FromProto(shardingProto);
        lowLimits.MaxPaths = 4;
        lowLimits.MaxShards = curShards + 4;
        lowLimits.MaxShardsInPath = 1;
        SetSchemeshardSchemaLimits(runtime, lowLimits);
        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{
            "idx_global", NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, {"embedding"}, {}, {sharding, sharding}
        }, Ydb::StatusIds::PRECONDITION_FAILED);
        env.TestWaitNotification(runtime, txId);

        lowLimits.MaxShardsInPath = 2;
        SetSchemeshardSchemaLimits(runtime, lowLimits);
        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{
            "idx_global", NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, {"embedding"}, {}, {sharding, sharding}
        });
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(PrefixedLimit) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        auto describe = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), NKikimrScheme::StatusSuccess, "Unexpected status: " << describe.GetStatus());
        auto curShards = describe.GetPathDescription().GetDomainDescription().GetShardsInside();

        TSchemeLimits lowLimits;

        lowLimits.MaxPaths = 5;
        lowLimits.MaxShards = curShards + 4;
        SetSchemeshardSchemaLimits(runtime, lowLimits);
        TestBuildVectorIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", "idx_global", {"prefix", "embedding"}, Ydb::StatusIds::PRECONDITION_FAILED);
        env.TestWaitNotification(runtime, txId);

        lowLimits.MaxPaths = 6;
        lowLimits.MaxShards = curShards + 3;
        SetSchemeshardSchemaLimits(runtime, lowLimits);
        TestBuildVectorIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", "idx_global", {"prefix", "embedding"}, Ydb::StatusIds::PRECONDITION_FAILED);
        env.TestWaitNotification(runtime, txId);

        lowLimits.MaxPaths = 6;
        lowLimits.MaxShards = curShards + 4;
        SetSchemeshardSchemaLimits(runtime, lowLimits);
        TestBuildVectorIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", "idx_global", {"prefix", "embedding"});
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(ParallelOne) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 50 } } } }
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 150 } } } }
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 50);
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 1, 50, 150);
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 2, 150, 200);

        // Count SampleK requests dispatched to datashards without blocking them
        int requestsSeen = 0;
        TBlockEvents<TEvDataShard::TEvSampleKRequest> requestCounter(runtime, [&](const auto&) {
            ++requestsSeen;
            return false;
        });
        TBlockEvents<TEvDataShard::TEvSampleKResponse> responseBlocker(runtime, [](const auto&) {
            return true;
        });

        const ui64 buildIndexTx = ++txId;
        {
            auto sender = runtime.AllocateEdgeActor();
            auto request = CreateBuildIndexRequest(buildIndexTx, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table",
                TBuildIndexConfig{"index1", NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, {"embedding"}, {}, {}});
            request->Record.MutableSettings()->set_max_shards_in_flight(1);
            ForwardToTablet(runtime, tenantSchemeShard, sender, request);
        }

        // Check that only 1 request is in flight
        for (int i = 0; i < 3; ++i) {
            runtime.WaitFor("SampleKResponse", [&]{ return responseBlocker.size() >= 1; });
            UNIT_ASSERT_VALUES_EQUAL_C(requestsSeen, i + 1,
                "Expected " << i + 1 << " total requests, got " << requestsSeen << " at shard " << i + 1);
            responseBlocker.Unblock(1);
        }
        responseBlocker.Stop().Unblock();

        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
            {NLs::PathExist, NLs::IndexesCount(1)});
    }

    Y_UNIT_TEST_FLAG(ImportExport, Materialized) {
        NKikimr::InitAwsAPI();

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        NWrappers::NTestHelpers::TS3Mock s3Mock({}, NWrappers::NTestHelpers::TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableIndexMaterialization(Materialized));
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        WriteVectorTableRows(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot/Table", 0, 0, 200);

        const ui64 buildIndexTx = ++txId;
        TestBuildVectorIndex(runtime, buildIndexTx, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", "index1", {"embedding"});
        env.TestWaitNotification(runtime, buildIndexTx);

        {
            auto buildIndexOperation = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
            UNIT_ASSERT_VALUES_EQUAL_C(
                buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
                buildIndexOperation.DebugString()
            );
        }

        auto checkIndex = [&](const TString& tablePath) {
            const auto d = DescribePath(runtime, tablePath, true, true);
            bool found = false;
            for (const auto& idx : d.GetPathDescription().GetTable().GetTableIndexes()) {
                if (idx.GetName() == "index1") {
                    UNIT_ASSERT_VALUES_EQUAL(idx.GetType(), NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree);
                    found = true;
                }
            }
            UNIT_ASSERT_C(found, "missing index1 on " << tablePath);
        };

        checkIndex("/MyRoot/Table");

        const ui64 exportTxId = ++txId;
        TestExport(runtime, exportTxId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items {
                    source_path: "/MyRoot/Table"
                    destination_prefix: "test"
                }
                %s
            }
        )", port, Materialized ? "include_index_data: true" : ""));
        env.TestWaitNotification(runtime, exportTxId);
        TestGetExport(runtime, exportTxId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        const ui64 importId = ++txId;
        const TString popMode = Materialized
            ? "index_population_mode: " + Ydb::Import::ImportFromS3Settings::IndexPopulationMode_Name(Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT)
            : "";
        TestImport(runtime, importId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items {
                    source_prefix: "test"
                    destination_path: "/MyRoot/TableImported"
                }
                %s
            }
        )", port, popMode.c_str()));
        env.TestWaitNotification(runtime, importId);
        TestGetImport(runtime, importId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        checkIndex("/MyRoot/TableImported");

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/TableImported/index1", true, true), {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady),
        });

        NKikimr::ShutdownAwsAPI();
    }

    Y_UNIT_TEST(AdaptivePrefixedVectorIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        // Write 200 rows: prefix = key % 17, giving 17 prefixes with ~12 rows each
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 200);

        // Build non-adaptive index first (K=4, each prefix gets 4 clusters)
        ui64 buildIndexTx = ++txId;
        TestBuildVectorIndex(runtime, buildIndexTx, tenantSchemeShard, "/MyRoot/ServerLessDB",
            "/MyRoot/ServerLessDB/Table", "index_fixed", {"prefix", "embedding"});
        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);

        auto fixedLevelRows = CountRows(runtime, tenantSchemeShard,
            "/MyRoot/ServerLessDB/Table/index_fixed/indexImplLevelTable");
        Cerr << "... fixed level table contains " << fixedLevelRows << " rows" << Endl;

        // Build adaptive index (K=4 as max, but small prefixes get K=2)
        buildIndexTx = ++txId;
        {
            auto sender = runtime.AllocateEdgeActor();
            auto request = CreateBuildIndexRequest(buildIndexTx, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", TBuildIndexConfig{
                "index_adaptive", NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, {"prefix", "embedding"}, {}, {}
            });
            auto kmeansSettings = request->Record.MutableSettings()->mutable_index()->Mutableglobal_vector_kmeans_tree_index();
            kmeansSettings->mutable_vector_settings()->set_adaptive_clusters(true);
            ForwardToTablet(runtime, tenantSchemeShard, sender, request);
        }
        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);

        auto buildIndexOperation = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL(buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        auto adaptiveLevelRows = CountRows(runtime, tenantSchemeShard,
            "/MyRoot/ServerLessDB/Table/index_adaptive/indexImplLevelTable");
        Cerr << "... adaptive level table contains " << adaptiveLevelRows << " rows" << Endl;

        // Verify posting tables have all rows
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, tenantSchemeShard,
            "/MyRoot/ServerLessDB/Table/index_fixed/indexImplPostingTable"), 200);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, tenantSchemeShard,
            "/MyRoot/ServerLessDB/Table/index_adaptive/indexImplPostingTable"), 200);

        // With adaptive mode, small prefixes (~12 rows < 100) get K=2 instead of K=4,
        // so the adaptive level table should have fewer cluster rows
        Cerr << "... fixed clusters: " << fixedLevelRows << ", adaptive clusters: " << adaptiveLevelRows << Endl;
        UNIT_ASSERT_C(adaptiveLevelRows < fixedLevelRows,
            "Adaptive index should have fewer clusters than fixed: "
            << adaptiveLevelRows << " >= " << fixedLevelRows);

        // Read the adaptive level table and count clusters per parent to verify
        // that some prefixes got K=2 (adaptive minimum for small prefixes)
        {
            const TString levelTable = "/MyRoot/ServerLessDB/Table/index_adaptive/indexImplLevelTable";
            auto tableDesc = DescribePath(runtime, tenantSchemeShard, levelTable, true, false, true);
            const auto& pathDesc = tableDesc.GetPathDescription();

            THashMap<ui64, ui32> clustersPerParent;
            for (const auto& part : pathDesc.GetTablePartitions()) {
                auto result = ReadTable(runtime, part.GetDatashardId(), pathDesc.GetSelf().GetName(),
                    {"__ydb_parent", "__ydb_id"}, {"__ydb_parent"});
                auto value = NClient::TValue::Create(result);
                auto list = value["Result"]["List"];
                for (size_t i = 0; i < list.Size(); ++i) {
                    ui64 parent = list[i]["__ydb_parent"];
                    clustersPerParent[parent]++;
                }
            }

            ui32 prefixesWithK2 = 0;
            for (const auto& [parent, count] : clustersPerParent) {
                Cerr << "... parent " << parent << " has " << count << " clusters" << Endl;
                if (count == 2) {
                    prefixesWithK2++;
                }
            }
            Cerr << "... prefixes with K=2: " << prefixesWithK2 << Endl;
            UNIT_ASSERT_C(prefixesWithK2 > 0,
                "At least some prefixes should have K=2 clusters in adaptive mode");
        }

        TestForgetBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexTx);
    }

    Y_UNIT_TEST(LocalKMeansInProgressLog) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 50 } } } }
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 150 } } } }
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 0, 0, 50);
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 1, 50, 150);
        WriteVectorTableRows(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB/Table", 2, 150, 200);

        // Build vector index with max_shards_in_flight(1) and wait for level 2
        TBlockEvents<TEvDataShard::TEvReshuffleKMeansRequest> reshuffleBlocker(runtime, [&](const auto& ) {
            return true;
        });
        const ui64 buildIndexTx = ++txId;
        auto sender = runtime.AllocateEdgeActor();
        {
            auto request = CreateBuildIndexRequest(buildIndexTx, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", TBuildIndexConfig{
                "index1", NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, {"embedding"}, {}, {}
            });
            auto settings = request->Record.MutableSettings();
            settings->set_max_shards_in_flight(1);
            settings->MutableScanSettings()->SetMaxBatchRows(1);
            ForwardToTablet(runtime, tenantSchemeShard, sender, request);
        }
        runtime.WaitFor("ReshuffleKMeansRequest", [&]{ return reshuffleBlocker.size(); });

        // Capture LocalKMeans requests (probably only 1 request)
        bool seenLocal = false;
        NKikimrTxDataShard::TEvLocalKMeansRequest req;
        TBlockEvents<TEvDataShard::TEvLocalKMeansRequest> localBlocker(runtime, [&](const auto& ev) {
            req = ev->Get()->Record;
            seenLocal = true;
            return false;
        });
        reshuffleBlocker.Stop().Unblock();
        runtime.WaitFor("LocalKMeansRequest", [&] { return seenLocal; });

        // Forcibly send IN_PROGRESS to schemeshard on uploadrows
        // It was crashing index build because of incorrect types
        auto ackKey = TSerializedCellVec::Serialize({TCell::Make(ui64(0)), TCell::Make(ui32(0))});
        TBlockEvents<TEvTxUserProxy::TEvUploadRowsResponse> uploadBlocker(runtime, [&](const auto&) {
            auto progress = MakeHolder<TEvDataShard::TEvLocalKMeansResponse>();
            auto& rec = progress->Record;
            rec.SetId(buildIndexTx);
            rec.SetTabletId(req.GetTabletId());
            rec.SetRequestSeqNoGeneration(req.GetSeqNoGeneration());
            rec.SetRequestSeqNoRound(req.GetSeqNoRound());
            rec.SetStatus(NKikimrIndexBuilder::EBuildStatus::IN_PROGRESS);
            rec.SetLastKeyAck(ackKey);
            ForwardToTablet(runtime, tenantSchemeShard, sender, progress.Release());
            return false;
        });

        env.TestWaitNotification(runtime, buildIndexTx, tenantSchemeShard);
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
            {NLs::PathExist, NLs::IndexesCount(1)});

        localBlocker.Stop();
        uploadBlocker.Stop();
    }

}
