#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/base/hnsw_follower_settings.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/base/tablet.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/executer_actor/kqp_executer.h>
#include <ydb/core/kqp/node_service/kqp_node_service.h>
#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>
#include <ydb/core/kqp/rm_service/kqp_rm_service.h>
#include <ydb/core/kqp/rm_service/kqp_snapshot_manager.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/datashard/datashard_impl.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include <ydb/core/tx/long_tx_service/public/events.h>
#include <ydb/core/tx/schemeshard/index/build_index.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <util/string/subst.h>

#include <cstring>
#include <format>

namespace NKikimr::NKqp {
using namespace NYdb;
using namespace NYdb::NTable;

namespace {
TDataQueryResult ExecuteDataQuery(TSession& session, const TString& query) {
    return session.ExecuteDataQuery(query,
        TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx(),
        TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic)).ExtractValueSync();
}
} // namespace

Y_UNIT_TEST_SUITE(KqpHnswIndexes) {
    Y_UNIT_TEST_TWIN(HnswStaleReadRouting, RetryAcrossShards) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableVectorSearchActor(true);
        config.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        config.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        auto settings = TKikimrSettings(config).SetEnableHnswIndex(true)
            .SetNeedsStatsCollectors(true).SetUseRealThreads(false);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        auto scheme = [&](const TString& query) {
            const auto result = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(query).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme(R"(
            CREATE TABLE `/Root/HnswRouting` (pk Uint64 NOT NULL, emb String, PRIMARY KEY (pk),
                INDEX idx GLOBAL USING hnsw ON (emb)
                WITH (distance=euclidean, vector_type=float, vector_dimension=2,
                      levels=1, clusters=1, min_rows=1));
        )");
        const auto write = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswRouting` (pk, emb) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2u, Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        TVector<ui64> postingShards;
        if (RetryAcrossShards) {
            // The test splits a freshly created tablet before its first periodic stats.
            SetSplitMergePartCountLimit(&runtime, -1);
            const TString posting = "/Root/HnswRouting/idx/indexImplPostingTable";
            Tests::TServer::TPtr server(&kikimr.GetTestServer());
            const auto sender = runtime.AllocateEdgeActor();
            const auto shards = GetTableShards(server, sender, posting);
            UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);
            TVector<NKikimrMiniKQL::TValue> boundary(2);
            boundary[0].SetUint64(NTableIndex::NKMeans::SetPostingParentFlag(1));
            boundary[1].SetUint64(2);
            WaitTxNotification(server, sender, AsyncSplitTable(server, sender, posting, shards.front(), std::move(boundary)));
            postingShards = GetTableShards(server, sender, posting);
            UNIT_ASSERT_VALUES_EQUAL(postingShards.size(), 2u);
        }
        scheme(TStringBuilder() << "ALTER TABLE `/Root/HnswRouting/idx/indexImplPostingTable` "
            << "SET (READ_REPLICAS_SETTINGS='PER_AZ:3', AUTO_PARTITIONING_MIN_PARTITIONS_COUNT="
            << (RetryAcrossShards ? 2 : 1) << ");");
        runtime.SimulateSleep(TDuration::Seconds(2));

        const auto followerCache = runtime.GetLocalServiceId(MakePipePerNodeCacheID(true), 0);
        const auto leaderCache = runtime.GetLocalServiceId(MakePipePerNodeCacheID(false), 0);
        UNIT_ASSERT(followerCache && leaderCache);
        THashMap<TActorId, TActorId> selectedCaches;
        THashSet<ui32> followers;
        TActorId reader;
        std::optional<ui64> firstReadId;
        bool firstResult = false;
        bool secondDropped = false;
        bool retried = false;
        bool stale = true;
        bool checkedExecuterSnapshot = false;
        std::optional<TRowVersion> postingSnapshot;
        const auto expectFollower = [&] { return stale && !RetryAcrossShards; };
        auto retrySecondShard = [&] {
            if (firstResult && secondDropped) {
                // Deliver the failure after the reader has processed the observed result.
                runtime.SendAsync(new IEventHandle(reader, selectedCaches.at(reader),
                    new TEvPipeCache::TEvDeliveryProblem(postingShards.back(), true)));
            }
        };
        auto observer = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvPipeCache::TEvForward::EventType) {
                const auto& forward = *ev->Get<TEvPipeCache::TEvForward>();
                const auto* read = dynamic_cast<const TEvDataShard::TEvRead*>(forward.Ev.Get());
                if (read && read->Record.HasVectorTopK() && read->Record.GetVectorTopK().HasHnswIndexId()) {
                    const auto cache = ev->GetRecipientRewrite();
                    UNIT_ASSERT_VALUES_EQUAL(cache, expectFollower() ? followerCache : leaderCache);
                    const auto [it, inserted] = selectedCaches.emplace(ev->Sender, cache);
                    UNIT_ASSERT(inserted || it->second == cache);
                    UNIT_ASSERT_VALUES_EQUAL(read->Record.HasSnapshot(), !expectFollower());
                    if (read->Record.HasSnapshot()) {
                        const auto& snapshot = read->Record.GetSnapshot();
                        const TRowVersion version(snapshot.GetStep(), snapshot.GetTxId());
                        if (!postingSnapshot) {
                            postingSnapshot = version;
                        }
                        UNIT_ASSERT_VALUES_EQUAL(version, *postingSnapshot);
                    }
                    if (stale && RetryAcrossShards && !retried) {
                        // Delay the second read and check that its retry uses the same snapshot.
                        reader = ev->Sender;
                        if (forward.TabletId == postingShards.front()) {
                            firstReadId = read->Record.GetReadId();
                        } else if (forward.TabletId == postingShards.back()) {
                            if (!secondDropped) {
                                secondDropped = true;
                                retrySecondShard();
                                return TTestActorRuntime::EEventAction::DROP;
                            }
                            UNIT_ASSERT(firstResult);
                            retried = true;
                        }
                    }
                }
            } else if (stale && RetryAcrossShards && !checkedExecuterSnapshot && reader
                    && ev->GetTypeRewrite() == TEvKqpExecuter::TEvTxResponse::EventType) {
                const auto& result = *ev->Get<TEvKqpExecuter::TEvTxResponse>();
                if (result.ExecutionType == TEvKqpExecuter::TEvTxResponse::EExecutionType::Data) {
                    UNIT_ASSERT(!result.Snapshot.IsValid());
                    checkedExecuterSnapshot = true;
                }
            } else if (stale && RetryAcrossShards && !firstResult
                    && ev->GetTypeRewrite() == TEvDataShard::TEvReadResult::EventType
                    && ev->GetRecipientRewrite() == reader) {
                const auto& result = ev->Get<TEvDataShard::TEvReadResult>()->Record;
                if (firstReadId == result.GetReadId() && result.GetStatus().GetCode() == Ydb::StatusIds::SUCCESS) {
                    UNIT_ASSERT(result.GetFinished());
                    UNIT_ASSERT(result.HasSnapshot());
                    firstResult = true;
                    retrySecondShard();
                }
            } else if (ev->GetTypeRewrite() == TEvPipeCache::TEvUnlink::EventType) {
                if (const auto* selected = selectedCaches.FindPtr(ev->Sender)) {
                    UNIT_ASSERT_VALUES_EQUAL(ev->GetRecipientRewrite(), *selected);
                }
            } else if (ev->GetTypeRewrite() == TEvDataShard::TEvRead::EventType) {
                const auto& read = ev->Get<TEvDataShard::TEvRead>()->Record;
                if (read.HasVectorTopK() && read.GetVectorTopK().HasHnswIndexId()) {
                    const auto* shard = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(ev->GetRecipientRewrite()));
                    UNIT_ASSERT(shard);
                    UNIT_ASSERT_VALUES_EQUAL(shard->IsFollower(), expectFollower());
                    if (shard->IsFollower()) {
                        followers.insert(shard->FollowerId());
                    }
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        Y_DEFER { runtime.SetObserverFunc(observer); };

        const TString searchQuery = R"(
            SELECT pk FROM `/Root/HnswRouting` VIEW idx
            ORDER BY Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat([1.0f, 0.0f])) LIMIT 1;
        )";
        auto search = [&](const TTxSettings& tx) {
            postingSnapshot.reset();
            const auto result = kikimr.RunCall([&] {
                return session.ExecuteDataQuery(searchQuery, TTxControl::BeginTx(tx).CommitTx(),
                    TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Full)).ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[1u]]");
        };
        if (RetryAcrossShards) {
            search(TTxSettings::StaleRO());
            UNIT_ASSERT(retried);
            UNIT_ASSERT(checkedExecuterSnapshot);
        } else {
            constexpr size_t WaveSize = 3;
            TVector<TSession> sessions;
            for (size_t i = 0; i < 3 * WaveSize; ++i) {
                sessions.push_back(runtime.WaitFuture(db.CreateSession()).GetSession());
            }
            TBlockEvents<TEvDataShard::TEvReadResult> results(runtime, [&](const auto& ev) {
                return selectedCaches.contains(ev->GetRecipientRewrite());
            });
            TVector<NThreading::TFuture<TDataQueryResult>> searches;
            for (size_t wave = 0; wave < 3; ++wave) {
                for (size_t i = 0; i < WaveSize; ++i) {
                    searches.push_back(sessions[wave * WaveSize + i].ExecuteDataQuery(searchQuery,
                        TTxControl::BeginTx(TTxSettings::StaleRO()).CommitTx()));
                }
                runtime.WaitFor("parallel HNSW posting reads", [&] { return results.size() >= searches.size(); },
                    TDuration::Seconds(10));
            }
            UNIT_ASSERT_VALUES_EQUAL(followers.size(), 3u);
            results.Stop().Unblock();
            for (auto& pending : searches) {
                const auto result = runtime.WaitFuture(pending);
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[1u]]");
            }
        }
        stale = false;
        const size_t reads = selectedCaches.size();
        search(TTxSettings::SnapshotRO());
        UNIT_ASSERT_GT(selectedCaches.size(), reads);
    }

    void CheckHnswSearchRequiresDatabase(NActors::TTestActorRuntime& runtime, TActorId sender,
            THolder<TEvKqp::TEvQueryRequest> request) {
        bool acquiredSnapshot = false;
        const auto snapshots = runtime.AddObserver<NLongTxService::TEvLongTxService::TEvAcquireReadSnapshot>([&](auto&) {
            acquiredSnapshot = true;
        });
        runtime.Send(MakeKqpProxyID(runtime.GetNodeId()), sender, request.Release());
        const auto response = runtime.GrabEdgeEventRethrow<TEvKqp::TEvQueryResponse>(sender);
        const auto& record = response->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL_C(record.GetYdbStatus(), Ydb::StatusIds::BAD_REQUEST, record.GetResponse().DebugString());
        UNIT_ASSERT_STRING_CONTAINS(record.GetResponse().DebugString(), "Database is required for HNSW search");
        UNIT_ASSERT(!acquiredSnapshot);
    }

    Y_UNIT_TEST_TWIN(HnswRemotePlacementDefersSnapshot, ExhaustMemory) {
        auto settings = TKikimrSettings().SetEnableHnswIndex(true).SetUseRealThreads(false).SetNodeCount(2);
        auto& tableService = *settings.AppConfig.MutableTableServiceConfig();
        tableService.SetEnableVectorSearchActor(true);
        tableService.MutableResourceManager()->SetMaxNonParallelTopStageExecutionLimit(0);
        settings.FeatureFlags.SetEnableComputeSchedulerMemory(false);
        settings.FeatureFlags.SetEnableAccessToIndexImplTables(false);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.GetTableClient();
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        const auto created = runtime.WaitFuture(session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/Vectors` (id Uint64 NOT NULL, emb String, PRIMARY KEY (id),
                INDEX idx GLOBAL USING hnsw ON (emb)
                WITH (distance=euclidean, vector_type=float, vector_dimension=2,
                      levels=1, clusters=1, min_rows=1));
        )"));
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto written = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/Vectors` (id, emb) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());

        const auto node = runtime.GetNodeId();
        const auto sender = runtime.AllocateEdgeActor();
        runtime.GetAppData().EnableMvccSnapshotWithLegacyDomainRoot = false;
        auto rm = GetKqpResourceManager(node);
        runtime.WaitFor("remote planner resources", [&] {
            return AnyOf(rm->GetClusterResources(), [node](const auto& entry) {
                return entry.GetNodeId() != node && entry.GetAvailableComputeActors() > 0
                    && entry.GetTotalMemory() > entry.GetUsedMemory();
            });
        }, TDuration::Seconds(30));

        const auto resources = rm->GetLocalResources();
        UNIT_ASSERT_GT(resources.Memory, 0u);
        UNIT_ASSERT_GT(resources.ExecutionUnits, 0u);
        const NRm::TKqpResourcesRequest reservation{
            .ExecutionUnits = ExhaustMemory ? 0u : resources.ExecutionUnits,
            .Memory = ExhaustMemory ? resources.Memory : 0u,
        };
        const auto tx = MakeIntrusive<NRm::TTxState>(rm, Max<ui64>(), runtime.GetCurrentTime(), "", 100., "/Root", false);
        UNIT_ASSERT(runtime.RunCall([&] { return bool(rm->AllocateResources(*tx, 0, reservation)); }));
        Y_DEFER { runtime.RunCall([&] { rm->FreeResources(*tx, 0, reservation); return true; }); };
        const auto remaining = rm->GetLocalResources();
        if (ExhaustMemory) {
            UNIT_ASSERT_VALUES_EQUAL(remaining.Memory, 0u);
            UNIT_ASSERT_GT(remaining.ExecutionUnits, 0u);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(remaining.ExecutionUnits, 0u);
        }

        runtime.WaitFor("local resource exhaustion published", [&] {
            return AnyOf(rm->GetClusterResources(), [node](const auto& entry) {
                return entry.GetNodeId() == node && (ExhaustMemory
                    ? entry.GetUsedMemory() == entry.GetTotalMemory()
                    : entry.GetAvailableComputeActors() == 0);
            });
        }, TDuration::Seconds(30));

        bool startedRemoteSearch = false;
        bool requestedSnapshot = false;
        const auto snapshots = runtime.AddObserver<NLongTxService::TEvLongTxService::TEvAcquireReadSnapshot>([&](auto&) {
            requestedSnapshot = true;
        });
        const auto tasks = runtime.AddObserver<TEvKqpNode::TEvStartKqpTasksRequest>([&](auto& ev) {
            for (const auto& task : ev->Get()->Record.GetTasks()) {
                for (const auto& input : task.GetInputs()) {
                    NKikimrTxDataShard::TKqpVectorSearchSettings search;
                    if (input.HasTransform() && input.GetTransform().GetSettings().UnpackTo(&search)) {
                        UNIT_ASSERT_UNEQUAL(ev->GetRecipientRewrite().NodeId(), node);
                        UNIT_ASSERT(!search.HasSnapshot());
                        UNIT_ASSERT(search.GetUseFollowers());
                        startedRemoteSearch = true;
                    }
                }
            }
        });
        for (const TString& database : {TString("/Root"), TString()}) {
            auto request = MakeSQLRequest(R"(
                SELECT id FROM `/Root/Vectors` VIEW idx
                ORDER BY Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat([1.0f, 0.0f])) LIMIT 1;
            )");
            auto& query = *request->Record.MutableRequest();
            query.SetDatabase(database);
            query.SetCollectStats(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_FULL);
            query.MutableTxControl()->mutable_begin_tx()->mutable_stale_read_only();
            if (database.empty()) {
                CheckHnswSearchRequiresDatabase(runtime, sender, std::move(request));
                continue;
            }
            runtime.Send(MakeKqpProxyID(node), sender, request.Release());
            const auto response = runtime.GrabEdgeEventRethrow<TEvKqp::TEvQueryResponse>(sender);
            const auto& record = response->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL_C(record.GetYdbStatus(), Ydb::StatusIds::SUCCESS, record.GetResponse().DebugString());
            UNIT_ASSERT_VALUES_EQUAL(record.GetResponse().YdbResultsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(NYdb::TResultSet(record.GetResponse().GetYdbResults(0))), "[[1u]]");
            UNIT_ASSERT(startedRemoteSearch);
            UNIT_ASSERT(!requestedSnapshot);
        }
    }

    void CheckHnswSpecializedMultiShardSharesSnapshot(bool lagFollower, bool lookupTarget = false) {
        auto settings = TKikimrSettings().SetEnableHnswIndex(true).SetNeedsStatsCollectors(true)
            .SetUseRealThreads(false);
        NKikimrKqp::TKqpSetting scoreTransport;
        scoreTransport.SetName("_KqpEnableHnswScoreTransport");
        scoreTransport.SetValue("true");
        settings.SetKqpSettings({scoreTransport});
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto client = kikimr.GetQueryClient();
        const auto setup = kikimr.RunCall([&] {
            return client.ExecuteQuery(R"(
                CREATE TABLE Vectors (id Uint64 NOT NULL, emb String, PRIMARY KEY (id),
                    INDEX idx GLOBAL USING hnsw ON (emb)
                    WITH (distance=euclidean, vector_type=float, vector_dimension=2,
                          levels=1, clusters=1, min_rows=1));
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(setup.IsSuccess(), setup.GetIssues().ToString());
        const auto write = kikimr.RunCall([&] {
            return client.ExecuteQuery(R"(
                UPSERT INTO Vectors (id, emb) VALUES
                    (1u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                    (2u, Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector"));
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        if (lookupTarget) {
            const auto createQueries = kikimr.RunCall([&] {
                return client.ExecuteQuery(
                    "CREATE TABLE QueryVectors (id Uint64 NOT NULL, emb String, PRIMARY KEY (id));",
                    NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_C(createQueries.IsSuccess(), createQueries.GetIssues().ToString());
            const auto writeTarget = kikimr.RunCall([&] {
                return client.ExecuteQuery(R"(
                    UPSERT INTO QueryVectors (id, emb) VALUES
                        (1u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"));
                )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            });
            UNIT_ASSERT_C(writeTarget.IsSuccess(), writeTarget.GetIssues().ToString());
        }

        SetSplitMergePartCountLimit(&runtime, -1);
        const TString posting = "/Root/Vectors/idx/indexImplPostingTable";
        Tests::TServer::TPtr server(&kikimr.GetTestServer());
        const auto sender = runtime.AllocateEdgeActor();
        const auto shards = GetTableShards(server, sender, posting);
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);
        TVector<NKikimrMiniKQL::TValue> boundary(2);
        boundary[0].SetUint64(NTableIndex::NKMeans::SetPostingParentFlag(1));
        boundary[1].SetUint64(2);
        WaitTxNotification(server, sender, AsyncSplitTable(server, sender, posting, shards.front(), std::move(boundary)));
        const auto postingShards = GetTableShards(server, sender, posting);
        UNIT_ASSERT_VALUES_EQUAL(postingShards.size(), 2u);
        THashSet<ui64> readShards;
        THashSet<ui64> followerShards;
        std::optional<TRowVersion> postingSnapshot;
        std::optional<TRowVersion> lookupSnapshot;
        bool observeLookup = false;
        std::optional<ui64> laggingShard;
        TActorId laggingFollower;
        std::optional<ui64> laggingReadId;
        bool observedScoreRead = false;
        bool expectFollower = false;
        bool observedMissingSnapshot = false;
        bool observedLeaderRetry = false;
        bool registeredStaleSnapshot = false;
        const auto observeSnapshot = runtime.AddObserver<NLongTxService::TEvLongTxService::TEvAcquireReadSnapshot>([&](auto& ev) {
            if (ev->Get()->Snapshot) {
                UNIT_ASSERT(expectFollower);
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->DatabaseName, "/Root");
                registeredStaleSnapshot = true;
            }
        });
        const auto observeLookupResult = runtime.AddObserver<TEvKqpExecuter::TEvTxResponse>([&](auto& ev) {
            if (observeLookup && ev->Get()->ExecutionType == TEvKqpExecuter::TEvTxResponse::EExecutionType::Data) {
                const auto& snapshot = ev->Get()->Snapshot;
                UNIT_ASSERT(snapshot.IsValid());
                lookupSnapshot = TRowVersion(snapshot.Step, snapshot.TxId);
                observeLookup = false;
            }
        });
        const auto observeReads = runtime.AddObserver<TEvDataShard::TEvRead>([&](auto& ev) {
            const auto& read = ev->Get()->Record;
            if (read.HasVectorTopK() && read.GetVectorTopK().HasHnswIndexId()) {
                const auto* shard = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(ev->GetRecipientRewrite()));
                UNIT_ASSERT(shard);
                UNIT_ASSERT(read.HasSnapshot());
                const TRowVersion version(read.GetSnapshot().GetStep(), read.GetSnapshot().GetTxId());
                if (!postingSnapshot) {
                    postingSnapshot = version;
                }
                UNIT_ASSERT_VALUES_EQUAL(version, *postingSnapshot);
                if (lookupTarget) {
                    UNIT_ASSERT(lookupSnapshot);
                    UNIT_ASSERT_VALUES_EQUAL(version, *lookupSnapshot);
                }
                observedScoreRead |= read.GetVectorTopK().GetReturnScores();
                readShards.insert(shard->TabletID());
                if (shard->IsFollower()) {
                    UNIT_ASSERT(expectFollower);
                    followerShards.insert(shard->TabletID());
                    if (laggingShard == shard->TabletID()) {
                        laggingFollower = ev->GetRecipientRewrite();
                        laggingReadId = read.GetReadId();
                    }
                } else if (expectFollower) {
                    UNIT_ASSERT(laggingShard == shard->TabletID());
                    UNIT_ASSERT(observedMissingSnapshot);
                    observedLeaderRetry = true;
                }
            }
        });
        const auto observeResults = runtime.AddObserver<TEvDataShard::TEvReadResult>([&](auto& ev) {
            const auto& result = ev->Get()->Record;
            if (laggingReadId && ev->Sender == laggingFollower && result.GetReadId() == *laggingReadId) {
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus().GetCode(), Ydb::StatusIds::PRECONDITION_FAILED);
                UNIT_ASSERT_STRING_CONTAINS(result.GetStatus().DebugString(), "has no snapshot");
                observedMissingSnapshot = true;
            }
        });
        const auto params = NYdb::TParamsBuilder()
            .AddParam("$target").String(TString("\x00\x00\x80\x3F\x00\x00\x00\x00\x01", 9)).Build().Build();
        const TString sql = lookupTarget ? R"(
            PRAGMA ydb.HNSWFuseTopSort="true";
            $target = (SELECT emb FROM QueryVectors WHERE id = 1u);
            SELECT id FROM Vectors VIEW idx
            ORDER BY Knn::EuclideanDistance(emb, $target) LIMIT 1;
        )" : R"(
            PRAGMA ydb.HNSWFuseTopSort="true";
            DECLARE $target AS String;
            SELECT id FROM Vectors VIEW idx
            ORDER BY Knn::EuclideanDistance(emb, $target) LIMIT 1;
        )";
        const auto search = [&](const NYdb::NQuery::TTxSettings& tx, TStringBuf expected = "[[1u]]") {
            readShards.clear();
            followerShards.clear();
            postingSnapshot.reset();
            lookupSnapshot.reset();
            observeLookup = lookupTarget;
            observedScoreRead = false;
            registeredStaleSnapshot = false;
            const auto result = kikimr.RunCall([&] {
                auto control = NYdb::NQuery::TTxControl::BeginTx(tx).CommitTx();
                if (lookupTarget) {
                    return client.ExecuteQuery(sql, control).ExtractValueSync();
                }
                return client.ExecuteQuery(sql, control, params).ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), expected);
            UNIT_ASSERT_VALUES_EQUAL(readShards.size(), 2u);
        };
        auto counters = GetServiceCounters(runtime.GetAppData().Counters, "kqp");
        auto completed = counters->GetCounter("Vector/SpecializedCompleted", true);
        // A table without replicas uses a freshly acquired leader snapshot.
        search(NYdb::NQuery::TTxSettings::StaleRO());
        UNIT_ASSERT(followerShards.empty());
        UNIT_ASSERT(!registeredStaleSnapshot);
        const auto replicas = kikimr.RunCall([&] {
            return client.ExecuteQuery(
                "ALTER TABLE `/Root/Vectors/idx/indexImplPostingTable` "
                "SET (READ_REPLICAS_SETTINGS='PER_AZ:3', AUTO_PARTITIONING_MIN_PARTITIONS_COUNT=2);",
                NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(replicas.IsSuccess(), replicas.GetIssues().ToString());
        runtime.SimulateSleep(TDuration::Seconds(8));
        expectFollower = true;
        const auto before = completed->Val();
        search(NYdb::NQuery::TTxSettings::StaleRO());
        UNIT_ASSERT_VALUES_EQUAL(completed->Val(), before + 1);
        UNIT_ASSERT(observedScoreRead);
        UNIT_ASSERT(registeredStaleSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(followerShards.size(), 2u);
        UNIT_ASSERT(!observedLeaderRetry);

        if (lagFollower) {
            laggingShard = postingShards.front();
            TBlockEvents<TEvTablet::TEvFUpdate> updates(runtime, [&](const auto& ev) {
                const auto* shard = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(ev->GetRecipientRewrite()));
                return shard && shard->IsFollower() && shard->TabletID() == laggingShard;
            });
            const auto updated = kikimr.RunCall([&] {
                return client.ExecuteQuery(R"(
                    UPSERT INTO Vectors (id, emb) VALUES
                        (1u, Untag(Knn::ToBinaryStringFloat([4.0f, 0.0f]), "FloatVector"));
                )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            });
            UNIT_ASSERT_C(updated.IsSuccess(), updated.GetIssues().ToString());
            // Advance the requested snapshot past the write while the follower's edge is held back.
            runtime.SimulateSleep(HnswFollowerSnapshotLag + HnswFollowerReadEdgeInterval);
            UNIT_ASSERT(!updates.empty());
            search(NYdb::NQuery::TTxSettings::StaleRO(), "[[2u]]");
            UNIT_ASSERT(registeredStaleSnapshot);
            UNIT_ASSERT_VALUES_EQUAL(followerShards.size(), 2u);
            UNIT_ASSERT(observedMissingSnapshot);
            UNIT_ASSERT(observedLeaderRetry);
            updates.Stop().Unblock();
        }
        if (!lookupTarget) {
            expectFollower = false;
            search(NYdb::NQuery::TTxSettings::SnapshotRO(), lagFollower ? "[[2u]]" : "[[1u]]");
        }
    }

    Y_UNIT_TEST(HnswSpecializedMultiShardSharesSnapshot) {
        CheckHnswSpecializedMultiShardSharesSnapshot(false);
    }

    Y_UNIT_TEST(HnswSpecializedMultiShardSharesSnapshotWithLaggingFollower) {
        CheckHnswSpecializedMultiShardSharesSnapshot(true);
    }

    Y_UNIT_TEST(HnswSpecializedMultiShardSharesSnapshotWithTargetLookup) {
        CheckHnswSpecializedMultiShardSharesSnapshot(true, /* lookupTarget */ true);
    }

    const TString HnswDependentSearchQuery = R"(
        $q = (SELECT emb FROM `/Root/Vectors` VIEW idx
            ORDER BY Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat([1.0f, 0.0f])) LIMIT 1);
        SELECT id, Knn::EuclideanDistance(emb, $q) AS distance FROM `/Root/Vectors` VIEW idx
        ORDER BY distance LIMIT 1;
    )";

    void CheckHnswDependentSearchSnapshot(bool snapshotRead, const TString& database, bool firstPhaseUsesHnsw = true) {
        TKikimrRunner kikimr(TKikimrSettings().SetEnableHnswIndex(true).SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        if (database.empty()) {
            runtime.GetAppData().EnableMvccSnapshotWithLegacyDomainRoot = false;
        }
        auto client = kikimr.GetQueryClient();
        const auto created = kikimr.RunCall([&] {
            return client.ExecuteQuery(R"(
                CREATE TABLE Vectors (id Uint64 NOT NULL, emb String, PRIMARY KEY (id),
                    INDEX idx GLOBAL USING hnsw ON (emb)
                    WITH (distance=euclidean, vector_type=float, vector_dimension=2,
                          levels=1, clusters=1, min_rows=1));
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        const auto writeVector = [&](ui32 x) {
            const auto result = kikimr.RunCall([&] {
                const TString query = TStringBuilder() << "UPSERT INTO Vectors (id, emb) VALUES "
                    << "(1u, Untag(Knn::ToBinaryStringFloat([" << x << ".0f, 0.0f]), \"FloatVector\"));";
                return client.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        writeVector(1);

        const auto sender = runtime.AllocateEdgeActor();
        if (database.empty()) {
            auto request = MakeSQLRequest(HnswDependentSearchQuery);
            request->Record.MutableRequest()->MutableTxControl()->mutable_begin_tx()->mutable_stale_read_only();
            CheckHnswSearchRequiresDatabase(runtime, sender, std::move(request));

            const auto proxy = MakeKqpProxyID(runtime.GetNodeId());
            runtime.Send(proxy, sender, new TEvKqp::TEvCreateSessionRequest());
            const auto createdSession = runtime.GrabEdgeEventRethrow<TEvKqp::TEvCreateSessionResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL(createdSession->Get()->Record.GetYdbStatus(), Ydb::StatusIds::SUCCESS);
            const auto& sessionId = createdSession->Get()->Record.GetResponse().GetSessionId();

            auto prepare = MakeSQLRequest(HnswDependentSearchQuery);
            auto& prepareQuery = *prepare->Record.MutableRequest();
            prepareQuery.SetSessionId(sessionId);
            prepareQuery.SetAction(NKikimrKqp::QUERY_ACTION_PREPARE);
            prepareQuery.ClearTxControl();
            runtime.Send(proxy, sender, prepare.Release());
            const auto prepared = runtime.GrabEdgeEventRethrow<TEvKqp::TEvQueryResponse>(sender);
            const auto& compiled = prepared->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL_C(compiled.GetYdbStatus(), Ydb::StatusIds::SUCCESS, compiled.GetResponse().DebugString());
            UNIT_ASSERT(compiled.GetResponse().GetPreparedQuery());

            auto execute = MakeSQLRequest("");
            auto& executeQuery = *execute->Record.MutableRequest();
            executeQuery.SetSessionId(sessionId);
            executeQuery.SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE_PREPARED);
            executeQuery.SetType(NKikimrKqp::QUERY_TYPE_PREPARED_DML);
            executeQuery.SetPreparedQuery(compiled.GetResponse().GetPreparedQuery());
            executeQuery.MutableTxControl()->mutable_begin_tx()->mutable_stale_read_only();
            CheckHnswSearchRequiresDatabase(runtime, sender, std::move(execute));

            runtime.GetAppData().EnableMvccSnapshotWithLegacyDomainRoot = true;
            auto regular = MakeSQLRequest("SELECT id FROM `/Root/Vectors` WHERE id = 1u;");
            auto& regularQuery = *regular->Record.MutableRequest();
            regularQuery.SetSessionId(sessionId);
            regularQuery.MutableTxControl()->mutable_begin_tx()->mutable_snapshot_read_only();
            regularQuery.MutableTxControl()->set_commit_tx(false);
            bool requestedLegacySnapshot = false;
            const auto legacySnapshot = runtime.AddObserver<NLongTxService::TEvLongTxService::TEvAcquireReadSnapshot>([&](auto& ev) {
                UNIT_ASSERT(ev->Get()->DatabaseName.empty());
                requestedLegacySnapshot = true;
            });
            runtime.Send(proxy, sender, regular.Release());
            const auto response = runtime.GrabEdgeEventRethrow<TEvKqp::TEvQueryResponse>(sender);
            const auto& result = response->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetYdbStatus(), Ydb::StatusIds::SUCCESS, result.GetResponse().DebugString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetResponse().YdbResultsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(TResultSet(result.GetResponse().GetYdbResults(0))), "[[1u]]");
            UNIT_ASSERT(requestedLegacySnapshot);
            return;
        }

        THashSet<TActorId> postingReaders;
        std::optional<TRowVersion> postingSnapshot;
        const auto observeReads = runtime.AddObserver<TEvDataShard::TEvRead>([&](auto& ev) {
            const auto& read = ev->Get()->Record;
            if (read.HasVectorTopK() && read.GetVectorTopK().HasHnswIndexId()) {
                postingReaders.insert(ev->Sender);
                UNIT_ASSERT(read.HasSnapshot());
                const TRowVersion version(read.GetSnapshot().GetStep(), read.GetSnapshot().GetTxId());
                if (!postingSnapshot) {
                    postingSnapshot = version;
                }
                UNIT_ASSERT_VALUES_EQUAL(version, *postingSnapshot);
            }
        });
        bool captureFirstPhase = true;
        NActors::TBlockEvents<TEvKqpExecuter::TEvTxResponse> firstPhase(runtime, [&](const auto& ev) {
            if (captureFirstPhase && ev->Get()->ExecutionType == TEvKqpExecuter::TEvTxResponse::EExecutionType::Data) {
                captureFirstPhase = false;
                return true;
            }
            return false;
        });
        NActors::TBlockEvents<TEvKqp::TEvQueryResponse> queryResult(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == sender;
        });
        auto request = MakeSQLRequest(firstPhaseUsesHnsw ? HnswDependentSearchQuery : R"(
            $q = (SELECT emb FROM `/Root/Vectors` WHERE id = 1u);
            SELECT id, Knn::EuclideanDistance(emb, $q) AS distance FROM `/Root/Vectors` VIEW idx
            ORDER BY distance LIMIT 1;
        )");
        auto& query = *request->Record.MutableRequest();
        query.SetDatabase(database);
        query.SetCollectStats(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_FULL);
        auto& txSettings = *query.MutableTxControl()->mutable_begin_tx();
        if (snapshotRead) {
            txSettings.mutable_snapshot_read_only();
        } else {
            txSettings.mutable_stale_read_only();
        }
        runtime.Send(MakeKqpProxyID(runtime.GetNodeId()), sender, request.Release());
        Y_DEFER { firstPhase.Unblock(); };
        runtime.WaitFor("first read phase to finish", [&] { return !firstPhase.empty() || !queryResult.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_C(queryResult.empty(), queryResult.front()->Get()->Record.GetResponse().DebugString());
        UNIT_ASSERT_VALUES_EQUAL(firstPhase.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(postingReaders.size(), firstPhaseUsesHnsw ? 1u : 0u);
        const auto& snapshot = firstPhase.front()->Get()->Snapshot;
        UNIT_ASSERT(snapshot.IsValid());
        const TRowVersion firstVersion(snapshot.Step, snapshot.TxId);
        if (firstPhaseUsesHnsw) {
            UNIT_ASSERT(postingSnapshot);
            UNIT_ASSERT_VALUES_EQUAL(firstVersion, *postingSnapshot);
        }

        // The first result already contains [1, 0]. Commit a new embedding
        // before the session can use that result to start the second search.
        writeVector(2);
        firstPhase.Stop().Unblock();

        runtime.WaitFor("dependent HNSW search to finish", [&] { return !queryResult.empty(); }, TDuration::Seconds(30));
        const auto& result = queryResult.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetYdbStatus(), Ydb::StatusIds::SUCCESS, result.GetResponse().DebugString());
        UNIT_ASSERT_VALUES_EQUAL(postingReaders.size(), firstPhaseUsesHnsw ? 2u : 1u);
        UNIT_ASSERT(postingSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(firstVersion, *postingSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(result.GetResponse().YdbResultsSize(), 1);
        TResultSetParser rows(TResultSet(result.GetResponse().GetYdbResults(0)));
        UNIT_ASSERT(rows.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("id").GetUint64(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("distance").GetOptionalFloat().value(), 0.0f);
        UNIT_ASSERT(!rows.TryNextRow());
    }

    Y_UNIT_TEST_TWIN(HnswDependentSearchSnapshot, SnapshotRead) {
        CheckHnswDependentSearchSnapshot(SnapshotRead, "/Root");
    }

    Y_UNIT_TEST(HnswSearchAfterReadUsesSameSnapshot) {
        CheckHnswDependentSearchSnapshot(false, "/Root", /* firstPhaseUsesHnsw */ false);
    }

    Y_UNIT_TEST(HnswDependentSearchSnapshotWithoutDatabase) {
        CheckHnswDependentSearchSnapshot(false, {});
    }

    Y_UNIT_TEST(HnswDependentSearchSnapshotIsScopedToQuery) {
        using NYdb::NQuery::TTxControl;
        using NYdb::NQuery::TTxSettings;
        TKikimrRunner kikimr(TKikimrSettings().SetEnableHnswIndex(true).SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto client = kikimr.GetQueryClient();
        const auto created = kikimr.RunCall([&] {
            return client.ExecuteQuery(R"(
                CREATE TABLE Vectors (id Uint64 NOT NULL, emb String, PRIMARY KEY (id),
                    INDEX idx GLOBAL USING hnsw ON (emb)
                    WITH (distance=euclidean, vector_type=float, vector_dimension=2,
                          levels=1, clusters=1, min_rows=1));
            )", TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        auto writeVector = [&](ui32 x) {
            const TString query = TStringBuilder() << "UPSERT INTO Vectors (id, emb) VALUES "
                << "(1u, Untag(Knn::ToBinaryStringFloat([" << x << ".0f, 0.0f]), \"FloatVector\"));";
            const auto written = kikimr.RunCall([&] {
                return client.ExecuteQuery(query, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            });
            UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
        };
        writeVector(1);

        const auto sessionResult = kikimr.RunCall([&] { return client.GetSession().ExtractValueSync(); });
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();
        bool acquired = false;
        auto observeSnapshot = runtime.AddObserver<TEvKqpSnapshot::TEvCreateSnapshotResponse>([&](auto& ev) {
            acquired |= ev->Get()->Snapshot.IsValid();
        });
        const auto first = kikimr.RunCall([&] {
            return session.ExecuteQuery(HnswDependentSearchQuery, TTxControl::BeginTx(TTxSettings::StaleRO())).ExtractValueSync();
        });
        UNIT_ASSERT_C(first.IsSuccess(), first.GetIssues().ToString());
        UNIT_ASSERT(acquired);
        const auto tx = first.GetTransaction();
        UNIT_ASSERT(tx);

        writeVector(2);
        const auto second = kikimr.RunCall([&] {
            return session.ExecuteQuery(R"(
                SELECT Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat([2.0f, 0.0f])) AS distance
                FROM `/Root/Vectors` WHERE id = 1u;
            )", TTxControl::Tx(*tx).CommitTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(second.IsSuccess(), second.GetIssues().ToString());
        TResultSetParser rows(second.GetResultSet(0));
        UNIT_ASSERT(rows.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("distance").GetOptionalFloat().value(), 0.0f);
        UNIT_ASSERT(!rows.TryNextRow());
    }

    void CheckRankedScoreTransport(TStringBuf metricDDL, TStringBuf metricFunction, bool ascending, bool enableScoreTransport = true) {
        const bool innerProduct = metricFunction == "Knn::InnerProductSimilarity";
        const bool cosine = metricFunction == "Knn::CosineDistance" || metricFunction == "Knn::CosineSimilarity";
        auto settings = TKikimrSettings().SetEnableHnswIndex(true).SetNeedsStatsCollectors(true)
            .SetUseRealThreads(false);
        if (enableScoreTransport) {
            NKikimrKqp::TKqpSetting setting;
            setting.SetName("_KqpEnableHnswScoreTransport");
            setting.SetValue("true");
            settings.SetKqpSettings({setting});
        }
        TKikimrRunner kikimr(settings);
        auto* runtime = kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        auto scheme = [&](const TString& query) {
            auto result = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(query).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme("CREATE TABLE `/Root/RankedVectors` (pk Int64 NOT NULL, emb String, payload String, PRIMARY KEY (pk));");
        auto write = [&](const TString& query) {
            auto result = kikimr.RunCall([&] { return ExecuteDataQuery(session, query); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        write(R"(
            UPSERT INTO `/Root/RankedVectors` (pk, emb, payload) VALUES
            (1, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector"), "one"),
            (2, Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector"), "two"),
            (3, Untag(Knn::ToBinaryStringFloat([3.0f, 0.5f]), "FloatVector"), "three"),
            (4, Untag(Knn::ToBinaryStringFloat([4.0f, 0.0f]), "FloatVector"), "four");
        )");
        if (cosine) {
            write(R"(
                UPSERT INTO `/Root/RankedVectors` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([3.0f, 1.0f]), "FloatVector")),
                (3, Untag(Knn::ToBinaryStringFloat([1e-20f, 1.0f]), "FloatVector")),
                (4, Untag(Knn::ToBinaryStringFloat([-3.0f, 1.0f]), "FloatVector"));
            )");
        } else if (innerProduct) {
            write(R"(UPSERT INTO `/Root/RankedVectors` (pk,emb,payload) VALUES
                (1,Untag(Knn::ToBinaryStringFloat([1.0f,-0.5f]),"FloatVector"),"one"),
                (5,Untag(Knn::ToBinaryStringFloat([-2.0f,1.0f]),"FloatVector"),"five"),
                (6,Untag(Knn::ToBinaryStringFloat([-3.0f,-0.5f]),"FloatVector"),"six"),
                (7,NULL,"null-vector");)");
        }
        scheme(TStringBuilder() << "ALTER TABLE `/Root/RankedVectors` ADD INDEX idx GLOBAL USING hnsw ON (emb) WITH ("
            << metricDDL << ",vector_type=\"float\",vector_dimension=2,levels=1,clusters=1,min_rows=1)");
        scheme(TStringBuilder() << "ALTER TABLE `/Root/RankedVectors` ADD INDEX covered_idx GLOBAL USING hnsw ON (emb) COVER (payload) WITH ("
            << metricDDL << ",vector_type=\"float\",vector_dimension=2,levels=1,clusters=1,min_rows=1)");
        bool emulateLegacyShard = false;
        bool sawVectorRead = false;
        ui64 scoredResults = 0;
        ui64 omittedVectors = 0;
        bool sawPositiveDistance = false;
        bool sawNegativeDistance = false;
        auto observer = runtime->SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvDataShard::TEvRead::EventType) {
                auto* read = ev->Get<TEvDataShard::TEvRead>();
                if (read->Record.HasVectorTopK()) {
                    sawVectorRead = true;
                    auto& top = *read->Record.MutableVectorTopK();
                    if (!enableScoreTransport) {
                        UNIT_ASSERT(!top.GetReturnScores());
                        UNIT_ASSERT(!top.GetReturnCosineSimilarity());
                        UNIT_ASSERT(!top.GetOmitVectorPayload());
                        UNIT_ASSERT_UNEQUAL(read->Record.GetColumns(top.GetColumn()), 0);
                    }
                    if (emulateLegacyShard) {
                        top.ClearReturnScores();
                        top.ClearReturnCosineSimilarity();
                    }
                }
            }
            if (ev->GetTypeRewrite() == TEvDataShard::TEvReadResult::EventType) {
                const auto* result = ev->Get<TEvDataShard::TEvReadResult>();
                if (result->Record.VectorScoresSize() != 0) {
                    ++scoredResults;
                    UNIT_ASSERT_VALUES_EQUAL(result->Record.VectorScoresSize(), result->GetRowsCount());
                    UNIT_ASSERT_VALUES_EQUAL(result->Record.VectorCosineSimilaritiesSize(),
                        cosine ? result->Record.VectorScoresSize() : 0);
                    for (double distance : result->Record.GetVectorScores()) {
                        sawPositiveDistance |= distance > 0;
                        sawNegativeDistance |= distance < 0;
                    }
                    for (ui32 i = 0; i < result->GetRowsCount(); ++i) {
                        for (const auto& cell : result->GetCells(i)) {
                            omittedVectors += cell.IsNull();
                        }
                    }
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        Y_DEFER { runtime->SetObserverFunc(observer); };
        auto execute = [&](const TString& query, bool snapshot) {
            auto result = kikimr.RunCall([&] { return session.ExecuteDataQuery(query,
                TTxControl::BeginTx(snapshot ? TTxSettings::SnapshotRO() : TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return NYdb::FormatResultSetYson(result.GetResultSet(0));
        };
        const TString orderBy = TStringBuilder() << " ORDER BY " << metricFunction
            << "(emb,$q)" << (ascending ? " ASC" : " DESC") << " LIMIT 4;";
        auto compare = [&] {
            const ui64 queryKey = innerProduct ? 5 : 1;
            for (bool snapshot : {false, true}) {
                for (const TString& projection : TVector<TString>{"UNWRAP(CAST(pk AS String)) AS id", "pk", "pk, emb",
                        TStringBuilder() << "pk, " << metricFunction << "(emb,$q) AS d", "pk, payload", "*"}) {
                    const TString select = TStringBuilder() << "$q=(SELECT emb FROM `/Root/RankedVectors` WHERE pk="
                        << queryKey << "); SELECT " << projection << " FROM `/Root/RankedVectors`";
                    const auto expected = execute(select + " VIEW PRIMARY KEY" + orderBy, snapshot);
                    for (const TString indexName : {"idx", "covered_idx"}) {
                        const auto scoredBeforeQuery = scoredResults;
                        const auto omittedBeforeQuery = omittedVectors;
                        const auto actual = execute(select + " VIEW " + indexName + orderBy, snapshot);
                        UNIT_ASSERT_VALUES_EQUAL(actual, expected);
                        if (enableScoreTransport && !emulateLegacyShard && projection == "UNWRAP(CAST(pk AS String)) AS id") {
                            UNIT_ASSERT_C(scoredResults > scoredBeforeQuery, "ID conversion did not use score transport");
                            UNIT_ASSERT_C(omittedVectors > omittedBeforeQuery, "ID conversion retained the unprojected vector");
                        }
                    }
                }
            }
        };
        compare();
        if (!enableScoreTransport) {
            UNIT_ASSERT(sawVectorRead);
            UNIT_ASSERT_VALUES_EQUAL(scoredResults, 0);
            return;
        }
        const auto scoredBeforeLegacy = scoredResults;
        emulateLegacyShard = true;
        compare();
        UNIT_ASSERT_VALUES_EQUAL(scoredResults, scoredBeforeLegacy);
        emulateLegacyShard = false;
        write("DELETE FROM `/Root/RankedVectors` WHERE pk=2;");
        write(TStringBuilder() << R"(UPSERT INTO `/Root/RankedVectors` (pk,emb) VALUES
            (3,Untag(Knn::ToBinaryStringFloat([1.0f,)" << (cosine ? "1.0f" : "0.0f") << R"(]),"FloatVector"));)");
        compare();
        UNIT_ASSERT_C(scoredResults > 0, "No reads exercised ranked score transport");
        UNIT_ASSERT_C(omittedVectors > 0, "No reads exercised vector payload omission");
        if (innerProduct) {
            UNIT_ASSERT_C(sawPositiveDistance && sawNegativeDistance,
                "Inner-product transport did not exercise both signs of canonical distance");
            // Malformed stored vectors are rejected during index creation.
            // Exercise nullable and malformed query vectors against a valid index.
            for (const auto& [target, expectedStatus] : {
                    std::pair{"(SELECT emb FROM `/Root/RankedVectors` WHERE pk=7)", NYdb::EStatus::SUCCESS},
                    std::pair{"\"invalid-vector\"", NYdb::EStatus::BAD_REQUEST}}) {
                auto targetSession = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
                auto result = kikimr.RunCall([&] { return targetSession.ExecuteDataQuery(
                    TStringBuilder() << "$q=" << target << "; SELECT pk FROM `/Root/RankedVectors` VIEW idx" << orderBy,
                    TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expectedStatus, result.GetIssues().ToString());
                if (result.IsSuccess()) {
                    UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 0);
                }
            }
            // Compare score-only projections at a tie boundary without imposing
            // an SQL order on keys with equal similarity.
            write(R"(UPSERT INTO `/Root/RankedVectors` (pk,emb) VALUES
                (6,Untag(Knn::ToBinaryStringFloat([2.0f,0.0f]),"FloatVector"));)");
            const TString select = "$q=Knn::ToBinaryStringFloat([1.0f,0.0f]); SELECT Knn::InnerProductSimilarity(emb,$q) AS score "
                "FROM `/Root/RankedVectors`";
            const auto expected = execute(select + " VIEW PRIMARY KEY" + orderBy, false);
            const auto actual = execute(select + " VIEW idx" + orderBy, false);
            UNIT_ASSERT_VALUES_EQUAL(actual, expected);
        }
    }

    Y_UNIT_TEST(HnswRankedScoreTransportMatchesGenericReads) {
        CheckRankedScoreTransport("distance=euclidean", "Knn::EuclideanDistance", true);
    }

    Y_UNIT_TEST(HnswScoreTransportIsDisabledByDefault) {
        CheckRankedScoreTransport("distance=euclidean", "Knn::EuclideanDistance", true, false);
    }

    Y_UNIT_TEST(HnswDrainsFinalPostingBatchPastReadBudget) {
        TKikimrRunner kikimr(TKikimrSettings().SetEnableHnswIndex(true).SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        auto scheme = [&](const TString& query) {
            const auto result = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(query).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme("CREATE TABLE `/Root/WideVectors` (pk Uint64 NOT NULL, emb String, payload String, PRIMARY KEY (pk));");
        for (ui64 offset = 0; offset < 66; offset += 22) {
            const auto result = kikimr.RunCall([&] { return ExecuteDataQuery(session,
                TStringBuilder() << "$offset = " << offset << "ul;" << R"(
                    $payload = String::LeftPad("", 524288ul, "x");
                    $rows = ListMap(ListFromRange($offset, $offset + 22ul), ($key) -> {
                        RETURN AsStruct($key AS pk, $payload AS payload,
                            Untag(Knn::ToBinaryStringFloat([CAST($key AS Float), 1.0f]), "FloatVector") AS emb);
                    });
                    UPSERT INTO `/Root/WideVectors` SELECT * FROM AS_TABLE($rows);
                )"); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        scheme(R"(
            ALTER TABLE `/Root/WideVectors` ADD INDEX idx GLOBAL USING hnsw ON (emb) COVER (payload)
            WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1, min_rows=1);
        )");

        bool sawOversizedFinalBatch = false;
        auto observer = runtime.AddObserver<TEvDataShard::TEvReadResult>([&](auto& ev) {
            const auto& result = *ev->Get();
            if (result.Record.GetFinished() && result.Record.GetResultFormat() == NKikimrDataEvents::FORMAT_CELLVEC
                    && result.GetRowsCount() == 66 && result.Record.HasStats()) {
                ui64 payloadBytes = 0;
                for (ui32 i = 0; i < result.GetRowsCount(); ++i) {
                    for (const auto& cell : result.GetCells(i)) {
                        payloadBytes += cell.Size();
                    }
                }
                sawOversizedFinalBatch |= payloadBytes > 32_MB;
            }
        });
        const auto result = kikimr.RunCall([&] { return session.ExecuteDataQuery(R"(
            $q = Knn::ToBinaryStringFloat([0.0f, 1.0f]);
            SELECT COUNT(*) AS count, SUM(LENGTH(payload)) AS bytes FROM (
                SELECT payload FROM `/Root/WideVectors` VIEW idx
                ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 66
            );
        )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(),
            TExecDataQuerySettings().OperationTimeout(TDuration::Seconds(10)).ClientTimeout(TDuration::Seconds(15)))
                .ExtractValueSync(); });
        UNIT_ASSERT_C(sawOversizedFinalBatch, "The posting shard did not finish with a batch over the read budget");
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("count").GetUint64(), 66u);
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("bytes").GetOptionalUint64(), 66 * 512_KB);
    }

    Y_UNIT_TEST(HnswRankedInnerProductScoreTransportMatchesGenericReads) {
        CheckRankedScoreTransport("similarity=inner_product", "Knn::InnerProductSimilarity", false);
    }

    Y_UNIT_TEST(HnswRankedManhattanScoreTransportMatchesGenericReads) {
        CheckRankedScoreTransport("distance=manhattan", "Knn::ManhattanDistance", true);
    }

    Y_UNIT_TEST_QUAD(HnswRankedCosineScoreTransportMatchesGenericReads, SimilarityIndex, SimilarityOrder) {
        CheckRankedScoreTransport(SimilarityIndex ? "similarity=cosine" : "distance=cosine",
            SimilarityOrder ? "Knn::CosineSimilarity" : "Knn::CosineDistance", !SimilarityOrder);
    }

    Y_UNIT_TEST(HnswMetadataRoundTrip) {
        NKikimrSchemeOp::TIndexDescription index;
        index.SetName("vidx");
        index.SetType(NKikimrSchemeOp::EIndexTypeGlobalHnsw);
        index.SetState(NKikimrSchemeOp::EIndexStateReady);
        index.SetPathOwnerId(42);
        index.SetLocalPathId(99);
        index.SetSchemaVersion(7);
        index.AddKeyColumnNames("embedding");
        index.AddDataColumnNames("payload");
        auto& settings = *index.MutableHnswIndexDescription()->MutableSettings();
        settings.set_levels(1);
        settings.set_clusters(2);
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::SIMILARITY_INNER_PRODUCT);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.mutable_settings()->set_vector_dimension(2);
        settings.mutable_settings()->set_m(24);
        settings.mutable_settings()->set_ef_construction(100);
        settings.mutable_settings()->set_min_rows(1);
        settings.mutable_settings()->set_delta_rows(5);
        const NYql::TIndexDescription metadata(index);
        const auto& actual = std::get<NKikimrKqp::TVectorIndexKmeansTreeDescription>(metadata.SpecializedIndexDescription);
        UNIT_ASSERT_VALUES_EQUAL(actual.GetSettings().SerializeAsString(), settings.SerializeAsString());
        NKikimrKqp::TIndexDescriptionProto serialized;
        metadata.ToMessage(&serialized);
        const NYql::TIndexDescription restored(&serialized);
        UNIT_ASSERT(restored.Type == NYql::TIndexDescription::EType::GlobalSyncHnsw);
        UNIT_ASSERT_VALUES_EQUAL(restored.PathOwnerId, 42u);
        UNIT_ASSERT_VALUES_EQUAL(restored.LocalPathId, 99u);
        UNIT_ASSERT_VALUES_EQUAL(restored.SchemaVersion, 7u);
        UNIT_ASSERT(restored.KeyColumns == metadata.KeyColumns);
        UNIT_ASSERT(restored.DataColumns == metadata.DataColumns);
        UNIT_ASSERT_VALUES_EQUAL(std::get<NKikimrKqp::TVectorIndexKmeansTreeDescription>(
            restored.SpecializedIndexDescription).GetSettings().SerializeAsString(), settings.SerializeAsString());
    }

    Y_UNIT_TEST_TWIN(HnswRejectsMOne, OnlineBuild) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        if (OnlineBuild) {
            const auto create = session.ExecuteSchemeQuery(
                "CREATE TABLE `/Root/HnswMOne` (pk Uint64 NOT NULL, emb String, PRIMARY KEY(pk));").ExtractValueSync();
            UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
        }
        const TString definition = "INDEX idx GLOBAL USING hnsw ON (emb) "
            "WITH (distance=euclidean, vector_type=float, vector_dimension=2, clusters=1, levels=1, M=1)";
        const TString query = OnlineBuild
            ? "ALTER TABLE `/Root/HnswMOne` ADD " + definition + ";"
            : "CREATE TABLE `/Root/HnswMOne` (pk Uint64 NOT NULL, emb String, PRIMARY KEY(pk), " + definition + ");";
        const auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();
        UNIT_ASSERT_C(!result.IsSuccess(), "M=1 was accepted");
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "between 2 and 100");
    }

    Y_UNIT_TEST_TWIN(HnswMultipleIndexesMaintainIndependentEmbeddings, EnableVectorSearchActor) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableVectorSearchActor(EnableVectorSearchActor);
        config.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        config.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(config).SetEnableHnswIndex(true)
            .SetNeedsStatsCollectors(true).SetUseRealThreads(false)};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        const auto created = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswMultiple` (
                pk Uint64 NOT NULL, image String, text String, PRIMARY KEY(pk),
                INDEX image_idx GLOBAL USING hnsw ON (image)
                    WITH (distance=cosine, vector_type=float, vector_dimension=2,
                          levels=1, clusters=1, min_rows=1, M=16),
                INDEX text_idx GLOBAL USING hnsw ON (text)
                    WITH (similarity=inner_product, vector_type=float, vector_dimension=2,
                          levels=1, clusters=1, min_rows=1, M=24));
        )").ExtractValueSync(); });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        auto write = [&](const TString& sql) {
            const auto result = kikimr.RunCall([&] { return ExecuteDataQuery(session, sql); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        auto check = [&](const TString& index, const TString& score, ui64 expected) {
            const TString posting = "/Root/HnswMultiple/" + index + "/indexImplPostingTable";
            const TString expectedYson = TStringBuilder() << "[[" << expected << "u]]";
            for (ui32 attempt = 0; attempt < 30; ++attempt) {
                const auto result = kikimr.RunCall([&] { return session.ExecuteDataQuery(
                    "$q = Knn::ToBinaryStringFloat([1.0f, 0.0f]); SELECT pk FROM `/Root/HnswMultiple` VIEW "
                        + index + " ORDER BY " + score + " LIMIT 1;",
                    TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(),
                    TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic)).ExtractValueSync(); });
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), expectedYson);
                ui64 readRows = 0;
                for (const auto& phase : NYdb::TProtoAccessor::GetProto(*result.GetStats()).query_phases()) {
                    for (const auto& access : phase.table_access()) {
                        if (access.name() == posting) {
                            readRows += access.reads().rows();
                        }
                    }
                }
                if (readRows == 1) {
                    return;
                }
                runtime.SimulateSleep(TDuration::Seconds(1));
            }
            UNIT_FAIL("HNSW index did not become ready: " << index);
        };
        const TString imageScore = "Knn::CosineDistance(image, $q)";
        const TString textScore = "Knn::InnerProductSimilarity(text, $q) DESC";
        write(R"(
            INSERT INTO `/Root/HnswMultiple` (pk, image, text) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"),
                     Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f]), "FloatVector")),
                (2u, Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f]), "FloatVector"),
                     Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector")),
                (3u, Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector"),
                     Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector"));
        )");
        check("image_idx", imageScore, 1);
        check("text_idx", textScore, 2);
        write(R"(
            UPSERT INTO `/Root/HnswMultiple` (pk, image, text) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f]), "FloatVector"),
                     Untag(Knn::ToBinaryStringFloat([3.0f, 0.0f]), "FloatVector"));
            UPSERT INTO `/Root/HnswMultiple` (pk, image) VALUES
                (2u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"));
        )");
        check("image_idx", imageScore, 2);
        check("text_idx", textScore, 1);
        write("DELETE FROM `/Root/HnswMultiple` WHERE pk = 1u;");
        check("image_idx", imageScore, 2);
        check("text_idx", textScore, 2);
    }

    Y_UNIT_TEST_TWIN(HnswFullRangeUsesCachedSettings, Parameterized) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true).SetNeedsStatsCollectors(true)};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto scheme = [&](const TString& query) {
            const auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme(Q_(R"(
            CREATE TABLE `/Root/HnswFullRange` (
                pk Int64 NOT NULL,
                emb String,
                PRIMARY KEY (pk)
            );
        )"));
        const auto write = ExecuteDataQuery(session, Q_(R"(
            UPSERT INTO `/Root/HnswFullRange` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector")),
                (3, Untag(Knn::ToBinaryStringFloat([3.0f, 0.0f]), "FloatVector"));
        )"));
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        scheme(Q_(R"(
            ALTER TABLE `/Root/HnswFullRange`
                ADD INDEX index GLOBAL USING hnsw ON (emb)
                WITH (similarity=inner_product, vector_type="float", vector_dimension=2,
                      levels=1, clusters=2, min_rows=1);
        )"));

        // Like the benchmark, search the posting table directly. Its query
        // requests auto-detected dimensions and omits the graph's tuning.
        const TString target = Parameterized
            ? "DECLARE $q AS List<Float>; $target = Knn::ToBinaryStringFloat($q);"
            : "$target = Knn::ToBinaryStringFloat([1.0f, 0.0f]);";
        const TString query = target + Q_(R"(
            SELECT pk FROM `/Root/HnswFullRange/index/indexImplPostingTable`
            ORDER BY Knn::InnerProductSimilarity(emb, $target) DESC LIMIT 1;
        )");
        auto params = db.GetParamsBuilder();
        if (Parameterized) {
            params.AddParam("$q").BeginList()
                .AddListItem().Float(1.0f)
                .AddListItem().Float(0.0f)
                .EndList().Build();
        }
        const auto values = params.Build();
        const auto settings = TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic);
        ui32 cacheHits = 0;
        const auto deadline = TInstant::Now() + TDuration::Seconds(10);
        while (cacheHits < 2 && TInstant::Now() < deadline) {
            const auto result = session.ExecuteDataQuery(query,
                TTxControl::BeginTx(TTxSettings::OnlineRO(
                    TTxOnlineSettings().AllowInconsistentReads(true))).CommitTx(),
                values, settings).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[3]]");
            ui64 rows = 0;
            for (const auto& phase : NYdb::TProtoAccessor::GetProto(*result.GetStats()).query_phases()) {
                for (const auto& access : phase.table_access()) {
                    rows += access.reads().rows();
                }
            }
            if (rows == 1) {
                ++cacheHits;
            } else {
                Sleep(TDuration::MilliSeconds(100));
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(cacheHits, 2);

        // The task that merges the posting shards can also run the final sort.
        for (const bool lookup : {false, true}) {
            for (const bool project : {false, true}) {
                for (const bool fuse : {false, true}) {
                    const TString sortedQuery = TStringBuilder()
                        << "PRAGMA ydb.HNSWFuseTopSort = \"" << (fuse ? "true" : "false") << "\"; "
                        << "DECLARE $limit AS Uint64; "
                        << (lookup ? "DECLARE $lookup AS Int64; $target = (SELECT emb FROM `/Root/HnswFullRange` WHERE pk=$lookup); " : target)
                        << "SELECT " << (project ? "UNWRAP(CAST(pk AS String)) AS pk" : "pk")
                        << " FROM `/Root/HnswFullRange` VIEW index "
                        << "ORDER BY Knn::InnerProductSimilarity(emb, $target) DESC LIMIT $limit;";
                    const auto explained = session.ExplainDataQuery(sortedQuery).ExtractValueSync();
                    UNIT_ASSERT_C(explained.IsSuccess(), explained.GetIssues().ToString());
                    NJson::TJsonValue plan;
                    NJson::ReadJsonTree(explained.GetPlan(), &plan, true);
                    UNIT_ASSERT_VALUES_EQUAL_C(CountPlanNodesByKv(plan, "Node Type", "VectorSearch"), 1u,
                        explained.GetPlan());
                    // Sorting on a materialized score lets the unfused plan
                    // use TopSort followed by Merge.
                    const auto merge = FindPlanNodeByKv(plan, "Node Type", "Merge");
                    const bool mergesVectorResults = merge.IsDefined()
                        && CountPlanNodesByKv(merge, "Node Type", "VectorSearch") > 0;
                    const bool hasSeparateSortStage = CountPlanNodesByKv(plan, "Name", "Top") > 0 || mergesVectorResults;
                    UNIT_ASSERT_VALUES_EQUAL_C(hasSeparateSortStage, !fuse, explained.GetPlan());
                    for (const ui64 limit : {0ul, 2ul, 3ul}) {
                        auto builder = db.GetParamsBuilder();
                        if (lookup) {
                            builder.AddParam("$lookup").Int64(1).Build();
                        } else if (Parameterized) {
                            builder.AddParam("$q").BeginList().AddListItem().Float(1.0f)
                                .AddListItem().Float(0.0f).EndList().Build();
                        }
                        builder.AddParam("$limit").Uint64(limit).Build();
                        const auto result = session.ExecuteDataQuery(sortedQuery,
                            TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(),
                            builder.Build()).ExtractValueSync();
                        UNIT_ASSERT_C(result.IsSuccess(), TStringBuilder() << "lookup=" << lookup
                            << " project=" << project << " fuse=" << fuse << " limit=" << limit
                            << ": " << result.GetIssues().ToString());
                        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)),
                            limit == 0 ? "[]" : project
                                ? (limit == 2 ? "[[\"3\"];[\"2\"]]" : "[[\"3\"];[\"2\"];[\"1\"]]")
                                : (limit == 2 ? "[[3];[2]]" : "[[3];[2];[1]]"));
                    }
                }
            }
        }

        // SnapshotRW takes read locks, so it must retain the exact scan path
        // while preserving its old result across a concurrent write.
        auto snapshot = session.ExecuteDataQuery(query,
            TTxControl::BeginTx(TTxSettings::SnapshotRW()),
            values, settings).ExtractValueSync();
        UNIT_ASSERT_C(snapshot.IsSuccess(), snapshot.GetIssues().ToString());
        const auto tx = snapshot.GetTransaction();
        UNIT_ASSERT(tx);
        auto writer = db.CreateSession().GetValueSync().GetSession();
        const auto update = ExecuteDataQuery(writer, Q_(R"(
            UPSERT INTO `/Root/HnswFullRange` (pk, emb) VALUES
                (3, Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector"));
        )"));
        UNIT_ASSERT_C(update.IsSuccess(), update.GetIssues().ToString());
        snapshot = session.ExecuteDataQuery(query, TTxControl::Tx(*tx).CommitTx(),
            values, settings).ExtractValueSync();
        UNIT_ASSERT_C(snapshot.IsSuccess(), snapshot.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(snapshot.GetResultSet(0)), "[[3]]");
        AssertTableReads(snapshot, "/Root/HnswFullRange/index/indexImplPostingTable", 3);
    }

    void TestHnswPostingReadBounds(bool prefixed) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableVectorSearchActor(true);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true)
            .SetNeedsStatsCollectors(true).SetUseRealThreads(false)};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        auto scheme = [&](const TString& query) {
            const auto result = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(query).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme(R"(
            CREATE TABLE `/Root/HnswBounds` (
                pk Uint64 NOT NULL, tenant Uint32 NOT NULL, emb String, PRIMARY KEY (pk)
            );
        )");
        const auto written = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswBounds` (pk, tenant, emb) VALUES
                (1u, 1u, Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector")),
                (2u, 1u, Untag(Knn::ToBinaryStringFloat([4.0f, 0.0f]), "FloatVector")),
                (3u, 2u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
        scheme(TStringBuilder() << "ALTER TABLE `/Root/HnswBounds` ADD INDEX idx GLOBAL USING hnsw ON ("
            << (prefixed ? "tenant, emb" : "emb") << ") WITH (distance=euclidean, vector_type=float, "
            << "vector_dimension=2, levels=1, clusters=1, min_rows=1);");

        const TString posting = "/Root/HnswBounds/idx/indexImplPostingTable";
        const auto selectedParent = kikimr.RunCall([&] { return ExecuteDataQuery(session,
            "SELECT __ydb_parent FROM `" + posting + "` WHERE pk = 1u;"); });
        UNIT_ASSERT_C(selectedParent.IsSuccess(), selectedParent.GetIssues().ToString());
        TResultSetParser parents(selectedParent.GetResultSet(0));
        UNIT_ASSERT(parents.TryNextRow());
        const ui64 parent = parents.ColumnParser(0).GetUint64();
        UNIT_ASSERT(!parents.TryNextRow());

        const auto sender = runtime.AllocateEdgeActor();
        auto shards = GetTableShards(&kikimr.GetTestServer(), sender, posting);
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);
        if (!prefixed) {
            // Route the cluster to a partition with a finite lower boundary.
            const auto status = kikimr.RunCall([&] {
                return kikimr.GetTestClient().SplitTable(posting, shards.front(), parent);
            });
            UNIT_ASSERT_VALUES_EQUAL(status, NMsgBusProxy::MSTATUS_OK);
            shards = GetTableShards(&kikimr.GetTestServer(), sender, posting);
            UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);
        }
        const auto postingId = Navigate(runtime, sender, posting,
            NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown)->ResultSet.at(0).TableId.PathId.LocalPathId;
        const auto shardActor = ResolveTablet(runtime, shards.back());
        auto graphStats = [&] {
            const auto* shard = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(shardActor));
            UNIT_ASSERT(shard);
            return shard->GetHnswIndexStats(shard->GetUserTables().at(postingId)->LocalTid, {});
        };

        const TString query = TStringBuilder()
            << "PRAGMA ydb.KMeansTreeSearchTopSize = \"1\"; "
            << "SELECT pk FROM `/Root/HnswBounds` VIEW idx "
            << (prefixed ? "WHERE tenant = 1u " : "")
            << "ORDER BY Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat([1.0f, 0.0f])) LIMIT 1;";
        auto search = [&] {
            auto result = kikimr.RunCall([&] { return session.ExecuteDataQuery(query,
                TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(),
                TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic)).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };
        auto before = graphStats();
        for (ui32 attempt = 0; attempt < 30 && (!before || !before->Ready); ++attempt) {
            search();
            runtime.SimulateSleep(TDuration::MilliSeconds(200));
            before = graphStats();
        }
        UNIT_ASSERT_C(before && before->Ready, "Posting shard did not build an HNSW graph");

        ui32 postingReads = 0;
        const auto observer = runtime.AddObserver<TEvDataShard::TEvRead>([&](auto& ev) {
            const auto* request = ev->Get();
            if (request->Record.GetTableId().GetTableId() != postingId) {
                return;
            }
            ++postingReads;
            UNIT_ASSERT(request->Record.HasVectorTopK());
            UNIT_ASSERT_VALUES_EQUAL(request->Ranges.size(), 1u);
            const auto& range = request->Ranges.front();
            UNIT_ASSERT(range.ToInclusive);
            if (prefixed) {
                UNIT_ASSERT(!range.FromInclusive);
                UNIT_ASSERT_VALUES_EQUAL(range.From.GetCells().size(), 1u);
                UNIT_ASSERT_VALUES_EQUAL(range.To.GetCells().size(), 1u);
                UNIT_ASSERT_VALUES_EQUAL(range.From.GetCells().front().template AsValue<ui64>(), parent - 1);
                UNIT_ASSERT_VALUES_EQUAL(range.To.GetCells().front().template AsValue<ui64>(), parent);
            } else {
                UNIT_ASSERT(range.FromInclusive);
                UNIT_ASSERT_VALUES_EQUAL(range.From.GetCells().size(), 1u);
                UNIT_ASSERT_VALUES_EQUAL(range.From.GetCells().front().template AsValue<ui64>(), parent);
                UNIT_ASSERT(range.To.GetCells().empty());
            }
        });
        const auto result = search();
        UNIT_ASSERT_VALUES_EQUAL(postingReads, 1u);
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), prefixed ? "[[1u]]" : "[[3u]]");
        AssertTableReads(result, posting, 1u);
        const auto after = graphStats();
        UNIT_ASSERT(after && after->Ready);
        UNIT_ASSERT_GT(after->CacheHits, before->CacheHits);
        UNIT_ASSERT_VALUES_EQUAL(after->RangeFallbacks, before->RangeFallbacks);
    }

    Y_UNIT_TEST(HnswPrefixedPostingReadKeepsClusterRange) {
        TestHnswPostingReadBounds(true);
    }

    Y_UNIT_TEST(HnswUnprefixedPostingReadUsesShardBounds) {
        TestHnswPostingReadBounds(false);
    }

    Y_UNIT_TEST_TWIN(HnswPreciseShardRouting, Split) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true)
            .SetNeedsStatsCollectors(true).SetUseRealThreads(false)};
        auto* runtime = kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        auto scheme = [&](const TString& query) {
            const auto result = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(query).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme(Q_(R"(
            CREATE TABLE `/Root/HnswPrecise` (
                pk Uint64 NOT NULL, sub Uint64, emb String, PRIMARY KEY (pk, sub)
            );
        )"));
        const auto write = kikimr.RunCall([&] { return ExecuteDataQuery(session, Q_(R"(
            $rows = ListMap(ListFromRange(0ul, 128ul), ($key) -> {
                RETURN AsStruct($key AS pk, IF($key % 2ul == 0ul, NULL, 1ul) AS sub,
                    Untag(Knn::ToBinaryStringFloat([
                        IF($key < 64ul, -1000.0f, 1000.0f), Unwrap(CAST($key % 64ul AS Float))
                    ]), "FloatVector") AS emb);
            });
            UPSERT INTO `/Root/HnswPrecise` SELECT * FROM AS_TABLE($rows);
        )")); });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        scheme(Q_(R"(
            ALTER TABLE `/Root/HnswPrecise` ADD INDEX vidx GLOBAL USING hnsw ON (emb)
            WITH (distance=euclidean, vector_type="float", vector_dimension=2,
                  levels=1, clusters=2, min_rows=1);
        )"));
        const TString posting = "/Root/HnswPrecise/vidx/indexImplPostingTable";
        const auto target = kikimr.RunCall([&] { return ExecuteDataQuery(session, TStringBuilder()
            << "SELECT __ydb_parent FROM `" << posting
            << "` ORDER BY __ydb_parent DESC, pk LIMIT 1;"); });
        UNIT_ASSERT_C(target.IsSuccess(), target.GetIssues().ToString());
        TResultSetParser parser(target.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        const ui64 parent = parser.ColumnParser(0).GetUint64();
        // K-means can converge to centroids separated along either axis. A
        // document from this cluster can still lie on their decision boundary.
        // Choose a query near the actual centroid so adaptation has a clear
        // nearest cluster; offset both coordinates to avoid document ties.
        const auto centroid = kikimr.RunCall([&] { return ExecuteDataQuery(session, TStringBuilder()
            << "SELECT UNWRAP(__ydb_centroid) FROM `/Root/HnswPrecise/vidx/indexImplLevelTable` "
            << "WHERE __ydb_id = " << parent << ";"); });
        UNIT_ASSERT_C(centroid.IsSuccess(), centroid.GetIssues().ToString());
        TResultSetParser centroidParser(centroid.GetResultSet(0));
        UNIT_ASSERT(centroidParser.TryNextRow());
        TString embedding(centroidParser.ColumnParser(0).GetString());
        UNIT_ASSERT_VALUES_EQUAL(embedding.size(), 2 * sizeof(float) + 1);
        for (ui32 coordinate = 0; coordinate < 2; ++coordinate) {
            float value;
            std::memcpy(&value, embedding.data() + coordinate * sizeof(float), sizeof(float));
            value += 0.25f;
            std::memcpy(embedding.Detach() + coordinate * sizeof(float), &value, sizeof(float));
        }
        auto targetParamsBuilder = db.GetParamsBuilder();
        targetParamsBuilder.AddParam("$q").String(embedding).Build();
        const auto targetParams = targetParamsBuilder.Build();
        const auto expected = kikimr.RunCall([&] { return session.ExecuteDataQuery(
            "DECLARE $q AS String; SELECT pk FROM `/Root/HnswPrecise` "
            "ORDER BY Knn::EuclideanDistance(emb, $q), pk LIMIT 1;",
            TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(), targetParams).ExtractValueSync(); });
        UNIT_ASSERT_C(expected.IsSuccess(), expected.GetIssues().ToString());
        TResultSetParser expectedParser(expected.GetResultSet(0));
        UNIT_ASSERT(expectedParser.TryNextRow());
        const ui64 expectedPk = expectedParser.ColumnParser(0).GetUint64();
        const auto sender = runtime->AllocateEdgeActor();
        if (Split) {
            const auto shards = GetTableShards(&kikimr.GetTestServer(), sender, posting);
            UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);
            const auto status = kikimr.RunCall([&] {
                return kikimr.GetTestClient().SplitTable(posting, shards.front(), parent);
            });
            UNIT_ASSERT_VALUES_EQUAL(status, NMsgBusProxy::MSTATUS_OK);
            UNIT_ASSERT_VALUES_EQUAL(GetTableShards(&kikimr.GetTestServer(), sender, posting).size(), 2u);
        }
        const auto postingId = Navigate(*runtime, sender, posting,
            NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown)->ResultSet.at(0).TableId.PathId.LocalPathId;
        const auto statsSettings = TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic);
        ui32 expectedPostingEf = 15;
        ui64 adaptivePostingReads = 0;
        bool allowPostingFallback = false;
        ui64 fallbackPostingReads = 0;
        const auto observer = runtime->SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvDataShard::TEvRead::EventType) {
                const auto& read = ev->Get<TEvDataShard::TEvRead>()->Record;
                if (read.GetTableId().GetTableId() == postingId && read.HasVectorTopK()) {
                    const ui32 ef = read.GetVectorTopK().GetHnswEfSearch();
                    if (allowPostingFallback && ef == 15) {
                        ++fallbackPostingReads;
                    } else {
                        UNIT_ASSERT_VALUES_EQUAL(ef, expectedPostingEf);
                    }
                    adaptivePostingReads += ef == 100;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        Y_DEFER { runtime->SetObserverFunc(observer); };
        const auto query = [&](ui64 limit, bool adaptive, ui32 probes) -> TString {
            return TStringBuilder()
                << "PRAGMA ydb.HNSWAdaptiveProbeRatio=\"" << (adaptive ? 1.15 : 0.0) << "\"; "
                << "PRAGMA ydb.HNSWAdaptiveOneProbeEfSearch=\"" << (adaptive ? 100u : 0u) << "\"; "
                << "PRAGMA ydb.KMeansTreeSearchTopSize=\"" << (adaptive ? 2u : probes) << "\"; DECLARE $q AS String; "
                << "SELECT pk FROM `/Root/HnswPrecise` VIEW vidx "
                << "ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT " << limit << ";";
        };
        const auto run = [&](ui64 limit = 1, bool adaptive = false, ui32 probes = 1) {
            expectedPostingEf = adaptive ? 100 : 15;
            allowPostingFallback = adaptive && limit > 1;
            return kikimr.RunCall([&] { return session.ExecuteDataQuery(query(limit, adaptive, probes),
                TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(),
                targetParams, statsSettings).ExtractValueSync(); });
        };
        bool ready = false;
        for (ui32 attempt = 0; attempt < 30; ++attempt) {
            const auto result = run();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            ui64 rows = 0;
            for (const auto& phase : NYdb::TProtoAccessor::GetProto(*result.GetStats()).query_phases()) {
                for (const auto& access : phase.table_access()) {
                    if (access.name() == posting) {
                        rows += access.reads().rows();
                    }
                }
            }
            if (rows == 1) {
                ready = true;
                break;
            }
            runtime->SimulateSleep(TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT_C(ready, "HNSW graphs did not become ready");
        const auto routed = run();
        UNIT_ASSERT_C(routed.IsSuccess(), routed.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(routed.GetResultSet(0)),
            TStringBuilder() << "[[" << expectedPk << "u]]");
        // The default routing skips the shard before (parent, NULL, NULL).
        AssertTableReads(routed, posting, 1u);
        for (const bool adaptive : {false, true, false}) {
            const auto result = run(1, adaptive, 2);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)),
                TStringBuilder() << "[[" << expectedPk << "u]]");
            // The query is near a centroid and confidently
            // selects one cluster. Turning adaptation off restores two probes.
            AssertTableReads(result, posting, Split && !adaptive ? 2u : 1u);
        }
        UNIT_ASSERT_GT(adaptivePostingReads, 0u);
        if (!Split) {
            for (const TString ratio : {"-1", "0.5", "1000001", "nan", "inf"}) {
                const auto invalid = kikimr.RunCall([&] {
                    return session.ExplainDataQuery("PRAGMA ydb.HNSWAdaptiveProbeRatio=\"" + ratio
                        + "\"; SELECT 1;").ExtractValueSync();
                });
                UNIT_ASSERT_C(!invalid.IsSuccess(), "Invalid adaptive ratio accepted: " + ratio);
            }
        }
        for (const bool adaptive : {false, true}) {
            const auto all = run(128, adaptive, Split ? 2 : 1);
            UNIT_ASSERT_C(all.IsSuccess(), all.GetIssues().ToString());
            // Selected graphs may include rows from several clusters.
            // If one split graph cannot fill K, adaptation restores the
            // original probes, without repeating rows from the first attempt.
            UNIT_ASSERT_VALUES_EQUAL(all.GetResultSet(0).RowsCount(), 128u);
            TResultSetParser allParser(all.GetResultSet(0));
            THashSet<ui64> keys;
            while (allParser.TryNextRow()) {
                keys.insert(allParser.ColumnParser(0).GetUint64());
            }
            UNIT_ASSERT_VALUES_EQUAL(keys.size(), 128u);
        }
        if (Split) {
            UNIT_ASSERT_GT(fallbackPostingReads, 0u);
        }
    }

    Y_UNIT_TEST_TWIN(HnswIndexViewRoutesByDefault, EnableVectorSearchActor) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableVectorSearchActor(EnableVectorSearchActor);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true).SetNeedsStatsCollectors(true)
            .SetUseRealThreads(false)};
        auto* runtime = kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        auto scheme = [&](const TString& query) {
            const auto result = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(query).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme("CREATE TABLE `/Root/HnswView` (pk Uint64 NOT NULL, emb String, PRIMARY KEY (pk));");
        const auto write = kikimr.RunCall([&] { return ExecuteDataQuery(session, Q_(R"(
            $rows = ListMap(ListFromRange(0ul, 128ul), ($key) -> {
                RETURN AsStruct($key AS pk,
                    Untag(Knn::ToBinaryStringFloat([
                        IF($key < 64ul, -1000.0f, 1000.0f), Unwrap(CAST($key % 64ul AS Float))
                    ]), "FloatVector") AS emb);
            });
            UPSERT INTO `/Root/HnswView` SELECT * FROM AS_TABLE($rows);
        )")); });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        scheme(Q_(R"(
            ALTER TABLE `/Root/HnswView` ADD INDEX vidx GLOBAL USING hnsw ON (emb)
            WITH (distance=euclidean, vector_type="float", vector_dimension=2,
                  levels=1, clusters=2, min_rows=1, M=24, ef_construction=100,
                  delta_rows=5);
        )"));
        const auto description = kikimr.RunCall([&] {
            return session.DescribeTable("/Root/HnswView").ExtractValueSync();
        });
        UNIT_ASSERT_C(description.IsSuccess(), description.GetIssues().ToString());
        const auto indexes = description.GetTableDescription().GetIndexDescriptions();
        UNIT_ASSERT_VALUES_EQUAL(indexes.size(), 1u);
        const auto& index = indexes.front();
        UNIT_ASSERT_VALUES_EQUAL(index.GetIndexType(), EIndexType::GlobalHnsw);
        const auto& vectorSettings = std::get<TKMeansTreeSettings>(index.GetIndexSettings()).Settings;
        UNIT_ASSERT_VALUES_EQUAL(vectorSettings.MinRows, 1u);
        UNIT_ASSERT_VALUES_EQUAL(vectorSettings.M, 24u);
        UNIT_ASSERT_VALUES_EQUAL(vectorSettings.EfConstruction, 100u);
        UNIT_ASSERT_VALUES_EQUAL(vectorSettings.DeltaRows, 5u);
        const auto show = kikimr.RunCall([&] {
            return kikimr.GetQueryClient().ExecuteQuery("SHOW CREATE TABLE `/Root/HnswView`;",
                NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(show.IsSuccess(), show.GetIssues().ToString());
        TResultSetParser createParser(show.GetResultSet(0));
        UNIT_ASSERT(createParser.TryNextRow());
        const TString createText = createParser.ColumnParser(0).GetOptionalUtf8().value_or("");
        UNIT_ASSERT_STRING_CONTAINS(createText, "USING hnsw");
        UNIT_ASSERT_STRING_CONTAINS(createText, "min_rows = 1");
        UNIT_ASSERT_STRING_CONTAINS(createText, "M = 24");
        UNIT_ASSERT_STRING_CONTAINS(createText, "ef_construction = 100");
        UNIT_ASSERT_STRING_CONTAINS(createText, "delta_rows = 5");
        UNIT_ASSERT(!createText.Contains("hnsw_search_candidates"));

        const TString posting = "/Root/HnswView/vidx/indexImplPostingTable";
        const auto postingId = Navigate(*runtime, runtime->AllocateEdgeActor(), posting,
            NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown)->ResultSet.at(0).TableId.PathId.LocalPathId;
        ui32 expectedEfSearch = 15;
        ui64 vectorReads = 0;
        ui64 routedPostingReads = 0;
        bool checkRoutedPosting = false;
        TVector<std::pair<ui32, ui32>> observedEfSearch;
        auto observer = runtime->SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvDataShard::TEvRead::EventType) {
                const auto& read = ev->Get<TEvDataShard::TEvRead>()->Record;
                if (read.GetTableId().GetTableId() == postingId && read.HasVectorTopK()) {
                    observedEfSearch.emplace_back(read.GetVectorTopK().GetHnswEfSearch(), expectedEfSearch);
                    ++vectorReads;
                    if (checkRoutedPosting) {
                        ++routedPostingReads;
                        const auto* request = ev->Get<TEvDataShard::TEvRead>();
                        // Two semantic clusters share this shard.
                        UNIT_ASSERT_VALUES_EQUAL(request->Ranges.size(), 1u);
                        // The read actor normalizes unbounded wire ranges to
                        // empty prefix keys, rather than a NULL-padded lower key.
                        const auto& range = request->Ranges.front();
                        UNIT_ASSERT(range.From.GetCells().empty());
                        UNIT_ASSERT(range.To.GetCells().empty());
                        UNIT_ASSERT_VALUES_EQUAL(read.GetVectorTopK().DistinctColumnsSize(), 0u);
                    }
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        Y_DEFER { runtime->SetObserverFunc(observer); };
        // A query override must reach the shard without changing later defaults.
        for (const bool positive : {false, true, false}) {
            expectedEfSearch = positive ? 50 : 15;
            const ui64 readsBefore = vectorReads;
            const TString query = TStringBuilder()
                << (positive ? "PRAGMA ydb.HNSWEfSearch = \"50\"; " : "")
                << "PRAGMA ydb.KMeansTreeSearchTopSize = \"1\"; "
                << "$q = Knn::ToBinaryStringFloat([" << (positive ? "1000.0f" : "-1000.0f") << ", 32.0f]); "
                << "SELECT pk FROM `/Root/HnswView` VIEW vidx "
                << "ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 1;";
            bool accelerated = false;
            for (ui32 attempt = 0; attempt < 30; ++attempt) {
                const auto result = kikimr.RunCall([&] {
                    return session.ExecuteDataQuery(query,
                        TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(),
                        TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic)).ExtractValueSync();
                });
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), positive ? "[[96u]]" : "[[32u]]");
                ui64 rowsRead = 0;
                for (const auto& phase : NYdb::TProtoAccessor::GetProto(*result.GetStats()).query_phases()) {
                    for (const auto& access : phase.table_access()) {
                        if (access.name() == posting) {
                            rowsRead += access.reads().rows();
                        }
                    }
                }
                if (rowsRead == 1) {
                    accelerated = true;
                    break;
                }
                runtime->SimulateSleep(TDuration::Seconds(1));
            }
            UNIT_ASSERT_C(accelerated, "VIEW vidx did not use its partition-local HNSW graph");
            UNIT_ASSERT_GT(vectorReads, readsBefore);
        }
        // A query without routing pragmas traverses the level table.
        expectedEfSearch = 15;
        checkRoutedPosting = true;
        for (const bool fuse : {false, true}) {
            const TString query = TStringBuilder()
                << "PRAGMA ydb.HNSWFuseTopSort = \"" << (fuse ? "true" : "false") << "\"; "
                << "PRAGMA ydb.KMeansTreeSearchTopSize = \"1\"; "
                << "$q = Knn::ToBinaryStringFloat([1000.0f, 32.0f]); "
                << "SELECT pk FROM `/Root/HnswView` VIEW vidx "
                << "ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 1;";
            const auto result = kikimr.RunCall([&] {
                return session.ExecuteDataQuery(query,
                    TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(),
                    TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic)).ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[96u]]");
            ui64 centroidRows = 0;
            for (const auto& phase : NYdb::TProtoAccessor::GetProto(*result.GetStats()).query_phases()) {
                for (const auto& access : phase.table_access()) {
                    if (access.name().EndsWith("/indexImplLevelTable")) {
                        centroidRows += access.reads().rows();
                    }
                }
            }
            UNIT_ASSERT_GT(centroidRows, 0u);
        }
        // Routing chooses graphs, rather than filtering the selected graph's
        // rows to one cluster. K larger than that cluster must still return
        // all rows in this single graph, including the other cluster.
        const auto routedAll = kikimr.RunCall([&] {
            return session.ExecuteDataQuery(Q_(R"(
                PRAGMA ydb.KMeansTreeSearchTopSize = "1";
                $q = Knn::ToBinaryStringFloat([1000.0f, 32.0f]);
                SELECT pk FROM `/Root/HnswView` VIEW vidx
                ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 128;
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(routedAll.IsSuccess(), routedAll.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(routedAll.GetResultSet(0).RowsCount(), 128u);
        UNIT_ASSERT_GT(routedPostingReads, 0u);
        checkRoutedPosting = false;
        expectedEfSearch = 75;
        const ui64 readsBefore = vectorReads;
        const auto direct = kikimr.RunCall([&] {
            return session.ExecuteDataQuery(Q_(R"(
                PRAGMA ydb.HNSWEfSearch = "75";
                $q = Knn::ToBinaryStringFloat([1000.0f, 32.0f]);
                SELECT pk FROM `/Root/HnswView/vidx/indexImplPostingTable`
                ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 1;
            )"), TTxControl::BeginTx(TTxSettings::StaleRO()).CommitTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(direct.IsSuccess(), direct.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(direct.GetResultSet(0)), "[[96u]]");
        UNIT_ASSERT_GT(vectorReads, readsBefore);
        for (const auto& [actual, expected] : observedEfSearch) {
            UNIT_ASSERT_VALUES_EQUAL(actual, expected);
        }
    }

    Y_UNIT_TEST_TWIN(HnswAutomaticRoutingSettings, Prefixed) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true).SetEnableRebuildIndex(true)
            .SetNeedsStatsCollectors(true).SetUseRealThreads(false)};
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        auto scheme = [&](const TString& sql) {
            const auto result = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(sql).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme(R"(
            CREATE TABLE `/Root/HnswAutomatic` (
                pk Int64 NOT NULL, prefix Uint32, emb String, PRIMARY KEY(pk));
        )");
        const auto write = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswAutomatic` (pk, prefix, emb) VALUES
                (1, 1u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2, 1u, Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f]), "FloatVector")),
                (3, 2u, Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        scheme(TStringBuilder() << "ALTER TABLE `/Root/HnswAutomatic` ADD INDEX idx GLOBAL USING hnsw ON ("
            << (Prefixed ? "prefix, emb" : "emb") << ") WITH (distance=cosine, vector_type=float, vector_dimension=2, min_rows=1);");
        auto checkSettings = [&](const TString& table) {
            const auto result = kikimr.RunCall([&] { return session.DescribeTable(table).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            const auto& proto = NYdb::TProtoAccessor::GetProto(result.GetTableDescription());
            UNIT_ASSERT_VALUES_EQUAL(proto.indexes_size(), 1);
            const auto& settings = proto.indexes(0).global_hnsw_index().vector_settings();
            UNIT_ASSERT_VALUES_EQUAL(settings.levels(), 1);
            UNIT_ASSERT_VALUES_EQUAL(settings.clusters(), 1);
            UNIT_ASSERT(!settings.adaptive_clusters());
        };
        checkSettings("/Root/HnswAutomatic");
        const auto query = kikimr.RunCall([&] { return session.ExecuteDataQuery(TStringBuilder()
            << "$q = Knn::ToBinaryStringFloat([1.0f, 0.0f]); SELECT pk FROM `/Root/HnswAutomatic` VIEW idx "
            << (Prefixed ? "WHERE prefix=1u " : "")
            << "ORDER BY Knn::CosineDistance(emb, $q) LIMIT 1;",
            TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
        UNIT_ASSERT_C(query.IsSuccess(), query.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(query.GetResultSet(0)), "[[1]]");
        const auto routedQuery = kikimr.RunCall([&] { return session.ExecuteDataQuery(TStringBuilder()
            << "$q = Knn::ToBinaryStringFloat([-1.0f, 0.0f]); SELECT pk FROM `/Root/HnswAutomatic` VIEW idx "
            << (Prefixed ? "WHERE prefix=1u " : "")
            << "ORDER BY Knn::CosineDistance(emb, $q) LIMIT 1;",
            TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
        UNIT_ASSERT_C(routedQuery.IsSuccess(), routedQuery.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(routedQuery.GetResultSet(0)), Prefixed ? "[[2]]" : "[[3]]");
        scheme("ALTER TABLE `/Root/HnswAutomatic` REBUILD INDEX idx WITH (clusters=1);");
        checkSettings("/Root/HnswAutomatic");
        scheme(R"(
            CREATE TABLE `/Root/HnswAutomaticEmpty` (
                pk Int64 NOT NULL, emb String, PRIMARY KEY(pk),
                INDEX idx GLOBAL USING hnsw ON (emb)
                WITH (distance=cosine, vector_type=float, vector_dimension=2));
        )");
        checkSettings("/Root/HnswAutomaticEmpty");
    }

    Y_UNIT_TEST_TWIN(HnswFeatureFlagCreation, Enabled) {
        NKikimrConfig::TFeatureFlags defaults;
        UNIT_ASSERT(!defaults.GetEnableHnswIndex());
        auto settings = TKikimrSettings();
        if (Enabled) {
            settings.SetEnableHnswIndex(true);
        }
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        const auto check = [&](const auto& status) {
            UNIT_ASSERT_VALUES_EQUAL_C(status.IsSuccess(), Enabled, status.GetIssues().ToString());
            if (!Enabled) {
                UNIT_ASSERT_STRING_CONTAINS(status.GetIssues().ToString(), "EnableHnswIndex");
            }
        };
        check(session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswInlineFlag` (
                id Uint64 NOT NULL, emb String, PRIMARY KEY(id),
                INDEX vidx GLOBAL USING hnsw ON (emb)
                    WITH (distance=cosine, vector_type=float, vector_dimension=2, levels=1, clusters=2)
            );
        )").ExtractValueSync());
        auto result = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswAlterFlag` (id Uint64 NOT NULL, emb String, PRIMARY KEY(id));
            CREATE TABLE `/Root/KmeansFlag` (
                id Uint64 NOT NULL, emb String, PRIMARY KEY(id),
                INDEX vidx GLOBAL USING vector_kmeans_tree ON (emb)
                    WITH (distance=cosine, vector_type=float, vector_dimension=2, levels=1, clusters=2)
            );
        )").ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        check(session.ExecuteSchemeQuery(R"(
            ALTER TABLE `/Root/HnswAlterFlag` ADD INDEX vidx GLOBAL USING hnsw ON (emb)
                WITH (distance=cosine, vector_type=float, vector_dimension=2, levels=1, clusters=2);
        )").ExtractValueSync());
    }

    Y_UNIT_TEST(HnswRejectsColumnStorage) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto db = kikimr.GetQueryClient();
        const auto execute = [&](const TString& query) {
            return db.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
        };
        const auto checkRejected = [](const auto& result) {
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "HNSW indexes require STORE = ROW");
        };

        checkRejected(execute(R"(
            CREATE TABLE `/Root/HnswColumnStorage` (
                id Uint64 NOT NULL, emb String, PRIMARY KEY(id),
                INDEX vidx GLOBAL USING hnsw ON (emb)
                    WITH (distance=cosine, vector_type=float, vector_dimension=2, levels=1, clusters=2)
            ) WITH (STORE = COLUMN);
        )"));

        const auto created = execute(R"(
            CREATE TABLE `/Root/HnswColumnStorage` (
                id Uint64 NOT NULL, emb String, PRIMARY KEY(id)
            ) WITH (STORE = COLUMN);
        )");
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        checkRejected(execute(R"(
            ALTER TABLE `/Root/HnswColumnStorage` ADD INDEX vidx GLOBAL USING hnsw ON (emb)
                WITH (distance=cosine, vector_type=float, vector_dimension=2, levels=1, clusters=2);
        )"));
    }

    Y_UNIT_TEST(HnswFeatureFlagExistingIndex) {
        NKikimrConfig::TAppConfig config;
        config.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        config.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(config).SetEnableHnswIndex(true).SetNeedsStatsCollectors(true).SetUseRealThreads(false)};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        const auto create = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswFlagExisting` (id Uint64 NOT NULL, emb String, PRIMARY KEY(id));
        )").ExtractValueSync(); });
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
        const auto write = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswFlagExisting` (id, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([2.0f, 5.0f]), "FloatVector")),
                (3, Untag(Knn::ToBinaryStringFloat([3.0f, 0.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        const auto added = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(R"(
            ALTER TABLE `/Root/HnswFlagExisting` ADD INDEX idx GLOBAL USING hnsw ON (emb)
            WITH (similarity=inner_product, vector_type=float, vector_dimension=2,
                  levels=1, clusters=2, min_rows=1);
        )").ExtractValueSync(); });
        UNIT_ASSERT_C(added.IsSuccess(), added.GetIssues().ToString());
        TString expected = "[[3u]]";
        auto read = [&] {
            const auto result = kikimr.RunCall([&] { return session.ExecuteDataQuery(R"(
                $q = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
                SELECT id FROM `/Root/HnswFlagExisting` VIEW idx
                ORDER BY Knn::InnerProductSimilarity(emb, $q) DESC LIMIT 1;
            )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(),
                TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic)).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), expected);
            return result;
        };
        const TString posting = "/Root/HnswFlagExisting/idx/indexImplPostingTable";
        bool ready = false;
        for (ui32 attempt = 0; attempt < 30; ++attempt) {
            const auto result = read();
            ui64 rowsRead = 0;
            for (const auto& phase : NYdb::TProtoAccessor::GetProto(*result.GetStats()).query_phases()) {
                for (const auto& access : phase.table_access()) {
                    if (access.name() == posting) {
                        rowsRead += access.reads().rows();
                    }
                }
            }
            if (rowsRead == 1) {
                ready = true;
                break;
            }
            runtime.SimulateSleep(TDuration::Seconds(1));
        }
        UNIT_ASSERT_C(ready, "HNSW graph did not become ready before disabling the feature");
        NKikimrConfig::TAppConfig update;
        update.MutableFeatureFlags()->SetEnableHnswIndex(false);
        update.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
        for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
            runtime.GetAppData(node).UpdateRuntimeFlags(update.GetFeatureFlags());
            const auto sender = runtime.AllocateEdgeActor(node);
            for (const auto service : {MakeKqpProxyID(runtime.GetNodeId(node)), MakeKqpCompileServiceID(runtime.GetNodeId(node))}) {
                auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
                *request->Record.MutableConfig() = update;
                runtime.Send(service, sender, request.Release());
                UNIT_ASSERT(runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(sender, TDuration::Seconds(10)));
            }
        }
        const auto sender = runtime.AllocateEdgeActor();
        auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        *request->Record.MutableConfig() = update;
        runtime.SendToPipe(Tests::SchemeRoot, sender, request.Release());
        UNIT_ASSERT(runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(sender, TDuration::Seconds(10)));
        AssertTableReads(read(), posting, 3);
        const auto writeDisabled = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswFlagExisting` (id, emb) VALUES
                (4, Untag(Knn::ToBinaryStringFloat([4.0f, 0.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(writeDisabled.IsSuccess(), writeDisabled.GetIssues().ToString());
        expected = "[[4u]]";
        AssertTableReads(read(), posting, 4);
        const auto rebuild = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(
            "ALTER TABLE `/Root/HnswFlagExisting` REBUILD INDEX idx;").ExtractValueSync(); });
        UNIT_ASSERT_C(!rebuild.IsSuccess(), "HNSW rebuild was accepted with the feature disabled");
        UNIT_ASSERT_STRING_CONTAINS(rebuild.GetIssues().ToString(), "EnableHnswIndex");
        AssertTableReads(read(), posting, 4);
        const auto drop = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(
            "ALTER TABLE `/Root/HnswFlagExisting` DROP INDEX idx;").ExtractValueSync(); });
        UNIT_ASSERT_C(drop.IsSuccess(), drop.GetIssues().ToString());
    }

    Y_UNIT_TEST(HnswEfSearchPragmaValidation) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        for (const TString& value : {"0", "1001", "-1", "invalid"}) {
            const auto result = session.ExplainDataQuery(
                "PRAGMA ydb.HNSWEfSearch = \"" + value + "\"; SELECT 1;").ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), value);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "HNSWEfSearch");
        }
        for (const TString& value : {"1", "15", "1000"}) {
            const auto result = session.ExplainDataQuery(
                "PRAGMA ydb.HNSWEfSearch = \"" + value + "\"; SELECT 1;").ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(HnswCacheTracksLeaderWrites) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true).SetNeedsStatsCollectors(true)};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto execute = [&](const TString& query) {
            auto result = session.ExecuteDataQuery(query,
                TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };
        auto scheme = [&](const TString& query) {
            auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };

        scheme(Q_(R"(
            CREATE TABLE `/Root/HnswWrites` (
                pk Int64 NOT NULL,
                emb String,
                PRIMARY KEY (pk)
            );
        )"));
        execute(Q_(R"(
            UPSERT INTO `/Root/HnswWrites` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector")),
                (3, Untag(Knn::ToBinaryStringFloat([0.0f, -1.0f]), "FloatVector"));
        )"));
        scheme(Q_(R"(
            ALTER TABLE `/Root/HnswWrites`
                ADD INDEX index
                GLOBAL USING hnsw
                ON (emb)
                WITH (similarity=cosine, vector_type="float", vector_dimension=2,
                      levels=1, clusters=2, min_rows=1);
        )"));

        const TString search(Q_(R"(
            $target = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
            SELECT pk FROM `/Root/HnswWrites` VIEW index
            ORDER BY Knn::CosineDistance(emb, $target)
            LIMIT 1;
        )"));
        auto nearest = [&] {
            auto result = session.ExecuteDataQuery(search,
                TTxControl::BeginTx(TTxSettings::OnlineRO(
                    TTxOnlineSettings().AllowInconsistentReads(true))).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return NYdb::FormatResultSetYson(result.GetResultSet(0));
        };

        // Exercise the eagerly-built graph before updating it through normal
        // DataShard writes.
        nearest();
        nearest();

        execute(Q_(R"(
            UPSERT INTO `/Root/HnswWrites` (pk, emb) VALUES
                (4, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"));
        )"));
        UNIT_ASSERT_VALUES_EQUAL(nearest(), "[[4]]");

        execute(Q_(R"(
            UPSERT INTO `/Root/HnswWrites` (pk, emb) VALUES
                (4, Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"));
        )"));
        UNIT_ASSERT_VALUES_EQUAL(nearest(), "[[2]]");

        execute(Q_(R"(DELETE FROM `/Root/HnswWrites` WHERE pk = 2;)"));
        UNIT_ASSERT_UNEQUAL(nearest(), "[[2]]");

        execute(Q_(R"(
            UPSERT INTO `/Root/HnswWrites` (pk, emb) VALUES
                (1, NULL),
                (3, "malformed");
        )"));
        UNIT_ASSERT_VALUES_EQUAL(nearest(), "[[4]]");
    }

    Y_UNIT_TEST_TWIN(HnswMvccPendingCommitAndRollback, Commit) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true).SetNeedsStatsCollectors(true)};
        auto db = kikimr.GetTableClient();
        auto reader = db.CreateSession().GetValueSync().GetSession();
        auto writer = db.CreateSession().GetValueSync().GetSession();
        auto scheme = [&](const TString& query) {
            auto result = reader.ExecuteSchemeQuery(query).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme(Q_(R"(
            CREATE TABLE `/Root/HnswPending` (pk Int64 NOT NULL, emb String, PRIMARY KEY (pk));
        )"));
        auto initial = reader.ExecuteDataQuery(Q_(R"(
            UPSERT INTO `/Root/HnswPending` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector"));
        )"), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(initial.IsSuccess(), initial.GetIssues().ToString());
        scheme(Q_(R"(
            ALTER TABLE `/Root/HnswPending` ADD INDEX index GLOBAL USING hnsw ON (emb)
                WITH (similarity=cosine, vector_type="float", vector_dimension=2,
                    levels=1, clusters=2, min_rows=1,
                    delta_rows=1000);
        )"));
        const TString search(Q_(R"(
            $target = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
            SELECT pk FROM `/Root/HnswPending` VIEW index
                ORDER BY Knn::CosineDistance(emb, $target) LIMIT 1;
        )"));
        auto nearest = [&] {
            auto result = reader.ExecuteDataQuery(search,
                TTxControl::BeginTx(TTxSettings::OnlineRO(
                    TTxOnlineSettings().AllowInconsistentReads(true))).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return NYdb::FormatResultSetYson(result.GetResultSet(0));
        };
        UNIT_ASSERT_VALUES_EQUAL(nearest(), "[[1]]");
        auto pending = writer.ExecuteDataQuery(Q_(R"(
            UPSERT INTO `/Root/HnswPending` (pk, emb) VALUES
                (3, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"));
        )"), TTxControl::BeginTx(TTxSettings::SnapshotRW())).ExtractValueSync();
        UNIT_ASSERT_C(pending.IsSuccess(), pending.GetIssues().ToString());
        auto tx = pending.GetTransaction();
        UNIT_ASSERT(tx);
        UNIT_ASSERT_VALUES_EQUAL(nearest(), "[[1]]");
        // Own writes use the transaction-aware table path until ANN conflict
        // observation supports this context.
        auto own = writer.ExecuteDataQuery(search, TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_C(own.IsSuccess(), own.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(own.GetResultSet(0)), "[[3]]");
        if (Commit) {
            const auto result = tx->Commit().ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        } else {
            const auto result = tx->Rollback().ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        UNIT_ASSERT_VALUES_EQUAL(nearest(), Commit ? "[[3]]" : "[[1]]");
    }

    Y_UNIT_TEST(HnswSnapshotConsistencyAcrossWrites) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true).SetNeedsStatsCollectors(true)};
        auto db = kikimr.GetTableClient();
        auto snapshotSession = db.CreateSession().GetValueSync().GetSession();
        auto headSession = db.CreateSession().GetValueSync().GetSession();

        auto scheme = [&](const TString& query) {
            auto result = headSession.ExecuteSchemeQuery(query).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        auto head = [&](const TString& query) {
            auto result = headSession.ExecuteDataQuery(query,
                TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };

        scheme(Q_(R"(
            CREATE TABLE `/Root/HnswMvcc` (
                pk Int64 NOT NULL,
                emb String,
                PRIMARY KEY (pk)
            );
        )"));
        head(Q_(R"(
            UPSERT INTO `/Root/HnswMvcc` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector"));
        )"));
        scheme(Q_(R"(
            ALTER TABLE `/Root/HnswMvcc`
                ADD INDEX index
                GLOBAL USING hnsw
                ON (emb)
                WITH (similarity=cosine, vector_type="float", vector_dimension=2,
                      levels=1, clusters=2, min_rows=1);
        )"));

        const TString search(Q_(R"(
            $target = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
            SELECT pk FROM `/Root/HnswMvcc` VIEW index
            ORDER BY Knn::CosineDistance(emb, $target)
            LIMIT 1;
        )"));
        auto oldResult = snapshotSession.ExecuteDataQuery(search,
            TTxControl::BeginTx(TTxSettings::SnapshotRW())).ExtractValueSync();
        UNIT_ASSERT_C(oldResult.IsSuccess(), oldResult.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(oldResult.GetResultSet(0)), "[[1]]");
        auto snapshot = oldResult.GetTransaction();
        UNIT_ASSERT(snapshot);

        head(Q_(R"(
            UPSERT INTO `/Root/HnswMvcc` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"));
        )"));
        auto headResult = headSession.ExecuteDataQuery(search,
            TTxControl::BeginTx(TTxSettings::OnlineRO(
                TTxOnlineSettings().AllowInconsistentReads(true))).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(headResult.IsSuccess(), headResult.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(headResult.GetResultSet(0)), "[[2]]");

        oldResult = snapshotSession.ExecuteDataQuery(search,
            TTxControl::Tx(*snapshot).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(oldResult.IsSuccess(), oldResult.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(oldResult.GetResultSet(0)), "[[1]]");
    }

    void TestHnswFallback(ui64 cacheBytes, ui64 minRows) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(cacheBytes);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(cacheBytes);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true).SetNeedsStatsCollectors(true)};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto scheme = [&](const TString& query) {
            auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        auto execute = [&](const TString& query) {
            auto result = session.ExecuteDataQuery(query,
                TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };

        scheme(Q_(R"(
            CREATE TABLE `/Root/HnswFallback` (
                pk Int64 NOT NULL,
                emb String,
                PRIMARY KEY (pk)
            );
        )"));
        execute(Q_(R"(
            UPSERT INTO `/Root/HnswFallback` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector"));
        )"));
        scheme(Q1_(std::format(R"(
            ALTER TABLE `/Root/HnswFallback`
                ADD INDEX index
                GLOBAL USING hnsw
                ON (emb)
                WITH (similarity=cosine, vector_type="float", vector_dimension=2,
                      levels=1, clusters=2, min_rows={});
        )", minRows)));

        const TString search(Q_(R"(
            $target = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
            SELECT pk FROM `/Root/HnswFallback` VIEW index
            ORDER BY Knn::CosineDistance(emb, $target)
            LIMIT 1;
        )"));
        for (ui32 attempt = 0; attempt < 2; ++attempt) {
            auto result = session.ExecuteDataQuery(search,
                TTxControl::BeginTx(TTxSettings::OnlineRO(
                    TTxOnlineSettings().AllowInconsistentReads(true))).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[1]]");
        }
    }

    Y_UNIT_TEST(HnswFallbackBelowMinRows) {
        TestHnswFallback(64_MB, 3);
    }

    Y_UNIT_TEST(HnswFallbackWithCacheDisabled) {
        TestHnswFallback(0, 1);
    }

    Y_UNIT_TEST(HnswFallbackWithInsufficientMemory) {
        TestHnswFallback(1, 1);
    }

    Y_UNIT_TEST_TWIN(HnswEmptyIndexCreatesSingleCluster, Inline) {
        NKikimrConfig::TFeatureFlags flags;
        flags.SetEnableAccessToIndexImplTables(true);
        flags.SetEnableHnswIndex(true);
        TKikimrRunner kikimr{TKikimrSettings().SetFeatureFlags(flags)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto scheme = [&](const TString& sql) {
            const auto result = session.ExecuteSchemeQuery(sql).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        if (Inline) {
            scheme(R"(
                CREATE TABLE EmptyHnsw (
                    id Uint64 NOT NULL, emb String, PRIMARY KEY(id),
                    INDEX idx GLOBAL USING hnsw ON (emb)
                        WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=4)
                );
            )");
        } else {
            scheme("CREATE TABLE EmptyHnsw (id Uint64 NOT NULL, emb String, PRIMARY KEY(id));");
            scheme(R"(
                ALTER TABLE EmptyHnsw ADD INDEX idx GLOBAL USING hnsw ON (emb)
                    WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=4);
            )");
        }

        const auto empty = ExecuteDataQuery(session, R"(
            SELECT __ydb_parent, __ydb_id FROM `/Root/EmptyHnsw/idx/indexImplLevelTable`;
            SELECT COUNT(*) FROM `/Root/EmptyHnsw/idx/indexImplPostingTable`;
        )");
        UNIT_ASSERT_C(empty.IsSuccess(), empty.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(empty.GetResultSet(0)), "[[0u;9223372036854775809u]]");
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(empty.GetResultSet(1)), "[[0u]]");

        const auto inserted = ExecuteDataQuery(session, R"(
            UPSERT INTO EmptyHnsw (id, emb) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"));
        )");
        UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());
        const auto found = ExecuteDataQuery(session, R"(
            SELECT __ydb_parent, id FROM `/Root/EmptyHnsw/idx/indexImplPostingTable`;
            SELECT id FROM EmptyHnsw VIEW idx
                ORDER BY Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat([1.0f, 0.0f])) LIMIT 1;
        )");
        UNIT_ASSERT_C(found.IsSuccess(), found.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(found.GetResultSet(0)), "[[9223372036854775809u;1u]]");
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(found.GetResultSet(1)), "[[1u]]");
    }

    Y_UNIT_TEST(HnswLegacyInlineIndexRoutesWithoutCentroid) {
        NKikimrConfig::TFeatureFlags flags;
        flags.SetEnableAccessToIndexImplTables(true);
        flags.SetEnableHnswIndex(true);
        TKikimrRunner kikimr{TKikimrSettings().SetFeatureFlags(flags).SetUseRealThreads(false)};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto session = kikimr.RunCall([&] {
            return kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        });

        // Reproduce the SchemeShard request emitted before inline centroid seeding.
        bool seedOmitted = false;
        const auto observer = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            if (record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
                return;
            }
            NKikimrTxDataShard::TFlatSchemeTransaction schemeTx;
            if (schemeTx.ParseFromString(record.GetTxBody()) && schemeTx.HasInitialHnswCentroid()) {
                schemeTx.ClearInitialHnswCentroid();
                record.SetTxBody(schemeTx.SerializeAsString());
                seedOmitted = true;
            }
        });
        const auto created = kikimr.RunCall([&] {
            return session.ExecuteSchemeQuery(R"(
                CREATE TABLE LegacyHnsw (
                    id Uint64 NOT NULL, emb String, PRIMARY KEY(id),
                    INDEX idx GLOBAL USING hnsw ON (emb)
                        WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=4)
                );
            )").ExtractValueSync();
        });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        UNIT_ASSERT(seedOmitted);

        const auto result = kikimr.RunCall([&] {
            return ExecuteDataQuery(session, R"(
                SELECT COUNT(*) FROM `/Root/LegacyHnsw/idx/indexImplLevelTable`;
                UPSERT INTO LegacyHnsw (id, emb) VALUES
                    (1u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                    (2u, Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector")),
                    (3u, ""),
                    (4u, NULL);
                DELETE FROM LegacyHnsw WHERE id = 1u;
                SELECT __ydb_parent, id FROM `/Root/LegacyHnsw/idx/indexImplPostingTable`;
            )");
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), "[[0u]]");
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(1)), "[[9223372036854775809u;2u]]");
    }

    Y_UNIT_TEST_TWIN(HnswInlineIndexMaintainsEmbeddings, Covered) {
        NKikimrConfig::TAppConfig config;
        config.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        config.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(config).SetEnableHnswIndex(true).SetNeedsStatsCollectors(true)};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE TABLE `/Root/HnswInlineDml` (
                pk Int64 NOT NULL, emb String, payload String, PRIMARY KEY(pk),
                INDEX idx GLOBAL USING hnsw ON (emb) )" << (Covered ? "COVER (payload) " : "") << R"(
                WITH (distance=euclidean, vector_type=float, vector_dimension=2,
                    levels=1, clusters=1, min_rows=1));
        )").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        auto write = [&](const TString& sql) {
            const auto result = ExecuteDataQuery(session, sql);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        auto check = [&](i64 key, const TString& payload) {
            const auto result = session.ExecuteDataQuery(R"(
                $q = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
                SELECT pk, payload FROM `/Root/HnswInlineDml` VIEW idx
                ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 1;
            )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            TResultSetParser rows(result.GetResultSet(0));
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("pk").GetInt64(), key);
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("payload").GetOptionalString().value(), payload);
            UNIT_ASSERT(!rows.TryNextRow());
        };
        write(R"(
            INSERT INTO `/Root/HnswInlineDml` (pk, emb, payload) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"), "one"),
                (2, Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector"), "two")
            RETURNING pk;
        )");
        check(1, "one");
        write(R"(
            UPDATE `/Root/HnswInlineDml` SET emb=Untag(Knn::ToBinaryStringFloat([3.0f, 0.0f]), "FloatVector")
            WHERE pk=1;
            UPDATE `/Root/HnswInlineDml` SET payload="updated" WHERE pk=2;
        )");
        check(2, "updated");
        write(R"(
            REPLACE INTO `/Root/HnswInlineDml` (pk, emb, payload) VALUES
                (2, Untag(Knn::ToBinaryStringFloat([9.0f, 0.0f]), "FloatVector"), "replaced");
        )");
        check(1, "one");
        write(R"(
            UPSERT INTO `/Root/HnswInlineDml` (pk, emb, payload) VALUES
                (3, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"), "three");
        )");
        check(3, "three");
        write("DELETE FROM `/Root/HnswInlineDml` WHERE pk=3;");
        check(1, "one");
        write("UPDATE `/Root/HnswInlineDml` SET emb=NULL WHERE pk=1;");
        check(2, "replaced");
    }

    Y_UNIT_TEST_QUAD(HnswFilteredSearchAppliesLimitAfterWhere, EnableVectorSearchActor, CacheEnabled) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableVectorSearchActor(EnableVectorSearchActor);
        config.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(CacheEnabled ? 64_MB : 0);
        config.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(CacheEnabled ? 64_MB : 0);
        TKikimrRunner kikimr{TKikimrSettings(config).SetEnableHnswIndex(true)
            .SetNeedsStatsCollectors(true).SetUseRealThreads(false)};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        const auto created = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswFiltered` (
                id Uint64 NOT NULL, emb String, active Bool, PRIMARY KEY(id),
                INDEX plain GLOBAL USING hnsw ON (emb)
                    WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1, min_rows=1),
                INDEX covered GLOBAL USING hnsw ON (emb) COVER (active)
                    WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1, min_rows=1));
        )").ExtractValueSync(); });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto written = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            INSERT INTO `/Root/HnswFiltered` (id, emb, active) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([0.5f, 0.0f]), "FloatVector"), false),
                (2u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"), true),
                (3u, Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector"), true),
                (4u, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector"), NULL);
        )"); });
        UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
        for (const TString index : {"plain", "covered"}) {
            const auto posting = Navigate(runtime, runtime.AllocateEdgeActor(),
                "/Root/HnswFiltered/" + index + "/indexImplPostingTable",
                NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown)->ResultSet.at(0).TableId.PathId.LocalPathId;
            ui32 postingReads = 0;
            bool expectPushdown = true;
            auto observer = runtime.AddObserver<TEvDataShard::TEvRead>([&](auto& ev) {
                const auto& read = ev->Get()->Record;
                if (read.GetTableId().GetTableId() == posting) {
                    ++postingReads;
                    UNIT_ASSERT_VALUES_EQUAL(read.HasVectorTopK(), expectPushdown);
                }
            });
            auto read = [&](const TString& projection, const TString& predicate, ui32 limit, bool alias = false) {
                const TString query = TStringBuilder() << "$q = Knn::ToBinaryStringFloat([0.0f, 0.0f]); SELECT "
                    << projection << " FROM `/Root/HnswFiltered` VIEW " << index
                    << (predicate.empty() ? "" : TString(" WHERE ") + predicate)
                    << " ORDER BY " << (alias ? "distance" : "Knn::EuclideanDistance(emb, $q)")
                    << " LIMIT " << limit << ";";
                auto result = kikimr.RunCall([&] { return session.ExecuteDataQuery(query,
                    TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(),
                    TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic)).ExtractValueSync(); });
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                return result;
            };
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(read("id", "", 1).GetResultSet(0)), "[[4u]]");
            UNIT_ASSERT(postingReads > 0);
            if (CacheEnabled) {
                bool ready = false;
                for (ui32 attempt = 0; attempt < 30; ++attempt) {
                    const auto result = read("id", "", 1);
                    ui64 rows = 0;
                    for (const auto& phase : NYdb::TProtoAccessor::GetProto(*result.GetStats()).query_phases()) {
                        for (const auto& access : phase.table_access()) {
                            if (access.name().EndsWith("/indexImplPostingTable")) {
                                rows += access.reads().rows();
                            }
                        }
                    }
                    if (rows == 1) {
                        ready = true;
                        break;
                    }
                    runtime.SimulateSleep(TDuration::Seconds(1));
                }
                UNIT_ASSERT_C(ready, "HNSW graph did not become ready for " << index);
            }
            expectPushdown = false;
            postingReads = 0;
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(read("id", "active", 1).GetResultSet(0)), "[[2u]]");
            UNIT_ASSERT(postingReads > 0);
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(read("id", "active", 3).GetResultSet(0)), "[[2u];[3u]]");
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(read("id", "active AND id > 10u", 1).GetResultSet(0)), "[]");
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(read("id", "active", 0).GetResultSet(0)), "[]");
            const auto projected = read("id, Knn::EuclideanDistance(emb, $q) AS distance", "active AND id >= 2u", 1, true);
            TResultSetParser parser(projected.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("id").GetUint64(), 2u);
            UNIT_ASSERT(!parser.TryNextRow());
        }
    }

    Y_UNIT_TEST_TWIN(HnswFilteredSearchDeduplicatesOverlappingPostings, Covered) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto result = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswOverlapFiltered` (id Uint64 NOT NULL, emb String, active Bool, PRIMARY KEY(id));
        )").ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto written = ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswOverlapFiltered` (id, emb, active) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector"), false),
                (2u, Untag(Knn::ToBinaryStringFloat([10.0f, 0.0f]), "FloatVector"), true),
                (3u, Untag(Knn::ToBinaryStringFloat([100.0f, 0.0f]), "FloatVector"), true);
        )");
        UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
        result = session.ExecuteSchemeQuery(TStringBuilder()
            << "ALTER TABLE `/Root/HnswOverlapFiltered` ADD INDEX idx GLOBAL USING hnsw ON (emb) "
            << (Covered ? "COVER (active) " : "")
            << "WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=2, overlap_clusters=2);").ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto count = ExecuteDataQuery(session,
            "SELECT COUNT(*) AS n FROM `/Root/HnswOverlapFiltered/idx/indexImplPostingTable`;");
        UNIT_ASSERT_C(count.IsSuccess(), count.GetIssues().ToString());
        TResultSetParser counts(count.GetResultSet(0));
        UNIT_ASSERT(counts.TryNextRow());
        UNIT_ASSERT_GT(counts.ColumnParser("n").GetUint64(), 3u);
        const auto read = ExecuteDataQuery(session, R"(
            $q = Knn::ToBinaryStringFloat([0.0f, 0.0f]);
            SELECT id FROM `/Root/HnswOverlapFiltered` VIEW idx WHERE active
            ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 3;
        )");
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(read.GetResultSet(0)), "[[2u];[3u]]");
    }

    Y_UNIT_TEST_QUAD(HnswFilteredSearchKeepsFrozenEmbedding, Covered, Overlap) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto created = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswFrozenFilter` (id Uint64 NOT NULL, emb String, active Bool, PRIMARY KEY(id));
        )").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        auto write = ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswFrozenFilter` (id, emb, active) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector"), true),
                (2u, Untag(Knn::ToBinaryStringFloat([10.0f, 0.0f]), "FloatVector"), true);
        )");
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        created = session.ExecuteSchemeQuery(TStringBuilder()
            << "ALTER TABLE `/Root/HnswFrozenFilter` ADD INDEX idx GLOBAL USING hnsw ON (emb) "
            << (Covered ? "COVER (active) " : "")
            << "WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters="
            << (Overlap ? 2 : 1) << ", overlap_clusters=" << (Overlap ? 2 : 1) << ", autoupdate=false);").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        write = ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswFrozenFilter` (id, emb, active) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([20.0f, 0.0f]), "FloatVector"), true),
                (3u, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector"), true);
        )");
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        const auto read = ExecuteDataQuery(session, R"(
            $q = Knn::ToBinaryStringFloat([0.0f, 0.0f]);
            SELECT id FROM `/Root/HnswFrozenFilter` VIEW idx WHERE active
            ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 1;
            SELECT id FROM `/Root/HnswFrozenFilter` VIEW idx WHERE active
            ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 3;
            SELECT id, Knn::EuclideanDistance(emb, $q) AS distance
            FROM `/Root/HnswFrozenFilter` VIEW idx WHERE active ORDER BY distance LIMIT 1;
        )");
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(read.GetResultSet(0)), "[[1u]]");
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(read.GetResultSet(1)), "[[1u];[2u]]");
        TResultSetParser rows(read.GetResultSet(2));
        UNIT_ASSERT(rows.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("id").GetUint64(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("distance").GetOptionalFloat().value(), 0.0f);
        UNIT_ASSERT(!rows.TryNextRow());
    }

    Y_UNIT_TEST(HnswHybridRankPreservesNullableKey) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto db = kikimr.GetQueryClient();
        const auto ddl = db.ExecuteQuery(R"(
            CREATE TABLE HybridNullable (
                id Uint64, a String, b String, PRIMARY KEY(id),
                INDEX idx_a GLOBAL USING hnsw ON (a)
                    WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1),
                INDEX idx_b GLOBAL USING hnsw ON (b)
                    WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1)
            );
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(ddl.IsSuccess(), ddl.GetIssues().ToString());
        const auto write = db.ExecuteQuery(R"(
            $near = Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector");
            $far = Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector");
            UPSERT INTO HybridNullable (id, a, b) VALUES (NULL, $near, $near), (1u, $far, $far);
        )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        const auto result = db.ExecuteQuery(R"(
            $near = Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector");
            SELECT id FROM HybridNullable
            ORDER BY HybridRank(
                Knn::EuclideanDistance(a, $near),
                Knn::EuclideanDistance(b, $near),
                ($ranks) -> {
                    RETURN 1.0 / (60 + COALESCE($ranks[0], 100000)) +
                           1.0 / (60 + COALESCE($ranks[1], 100000));
                } AS RankLambda)
            LIMIT 1;
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), "[[#]]");
    }

    Y_UNIT_TEST(HnswChecksProjectedEmbeddingAndMappedTarget) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto ddl = session.ExecuteSchemeQuery(R"(
            CREATE TABLE Projected (
                id Uint64 NOT NULL, emb String NOT NULL, other_emb String NOT NULL, tag String, PRIMARY KEY(id),
                INDEX idx GLOBAL USING hnsw ON (emb) COVER (other_emb, tag)
                WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1)
            );
        )").ExtractValueSync();
        UNIT_ASSERT_C(ddl.IsSuccess(), ddl.GetIssues().ToString());
        const auto write = ExecuteDataQuery(session, R"(
            $near = Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector");
            $far = Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector");
            $near3 = Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f, 0.0f]), "FloatVector");
            $far3 = Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f, 0.0f]), "FloatVector");
            UPSERT INTO Projected (id, emb, other_emb, tag)
                VALUES (1u, $near, $far3, "present"), (2u, $far, $near3, NULL);
        )");
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        const auto projected = ExecuteDataQuery(session, R"(
            SELECT id FROM (SELECT id, other_emb AS emb FROM Projected VIEW idx)
            ORDER BY Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat([0.0f, 0.0f, 0.0f])) LIMIT 1;
        )");
        UNIT_ASSERT_C(projected.IsSuccess(), projected.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(projected.GetResultSet(0)), "[[2u]]");

        const auto guarded = ExecuteDataQuery(session, R"(
            $target = Knn::ToBinaryStringFloat([0.0f, 0.0f]);
            $score = ($embedding, $present) -> {
                RETURN YQL::FlatMap($present, ($tag) -> { RETURN Knn::EuclideanDistance($embedding, $target); });
            };
            SELECT id FROM Projected VIEW idx
            ORDER BY $score(emb, tag) LIMIT 1;
        )");
        UNIT_ASSERT_C(guarded.IsSuccess(), guarded.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(guarded.GetResultSet(0)), "[[2u]]");

        auto params = kikimr.GetTableClient().GetParamsBuilder();
        params.AddParam("$coords").BeginOptional().BeginList()
            .AddListItem().Float(0.0f).AddListItem().Float(0.0f).EndList().EndOptional().Build();
        const auto queryParams = params.Build();
        const auto mapped = session.ExecuteDataQuery(R"(
            DECLARE $coords AS List<Float>?;
            SELECT id FROM Projected VIEW idx
            ORDER BY Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat($coords)) LIMIT 1;
        )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(), queryParams).ExtractValueSync();
        UNIT_ASSERT_C(mapped.IsSuccess(), mapped.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(mapped.GetResultSet(0)), "[[1u]]");

        const auto filtered = session.ExecuteDataQuery(R"(
            DECLARE $coords AS List<Float>?;
            SELECT id FROM Projected VIEW idx WHERE tag IS NOT NULL
            ORDER BY Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat($coords)) LIMIT 1;
        )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(), queryParams).ExtractValueSync();
        UNIT_ASSERT_C(filtered.IsSuccess(), filtered.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(filtered.GetResultSet(0)), "[[1u]]");
    }

    Y_UNIT_TEST(HnswTopKAfterFlatten) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto ddl = session.ExecuteSchemeQuery(R"(
            CREATE TABLE Flattened (
                id Uint64 NOT NULL, emb String NOT NULL, payload String, PRIMARY KEY(id),
                INDEX idx GLOBAL USING hnsw ON (emb) COVER (payload)
                WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1)
            );
        )").ExtractValueSync();
        UNIT_ASSERT_C(ddl.IsSuccess(), ddl.GetIssues().ToString());
        const auto write = ExecuteDataQuery(session, R"(
            INSERT INTO Flattened (id, emb, payload) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector"), NULL),
                (2u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"), "kept");
        )");
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        const auto result = ExecuteDataQuery(session, R"(
            SELECT id FROM Flattened VIEW idx FLATTEN LIST BY (IF(payload IS NULL, ListCreate(Uint64), AsList(id)) AS item)
            ORDER BY Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat([0.0f, 0.0f])) LIMIT 1;
        )");
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), "[[2u]]");
    }

    Y_UNIT_TEST(HnswFrozenSearchSkipsDeletedWinners) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto ddl = session.ExecuteSchemeQuery(R"(
            CREATE TABLE Frozen (id Uint64 NOT NULL, emb String, payload String, PRIMARY KEY(id));
        )").ExtractValueSync();
        UNIT_ASSERT_C(ddl.IsSuccess(), ddl.GetIssues().ToString());
        auto write = ExecuteDataQuery(session, R"(
            UPSERT INTO Frozen (id, emb, payload) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector"), "deleted"),
                (2u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"), "kept");
        )");
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        ddl = session.ExecuteSchemeQuery(R"(
            ALTER TABLE Frozen ADD INDEX idx GLOBAL USING hnsw ON (emb)
            WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1, autoupdate=false);
        )").ExtractValueSync();
        UNIT_ASSERT_C(ddl.IsSuccess(), ddl.GetIssues().ToString());
        write = ExecuteDataQuery(session, "DELETE FROM Frozen WHERE id = 1u;");
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        const auto read = ExecuteDataQuery(session, R"(
            PRAGMA ydb.EnableOrderPreservingLookupJoin = "true";
            SELECT id, payload FROM Frozen VIEW idx
            ORDER BY Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat([0.0f, 0.0f])) LIMIT 1;
        )");
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(read.GetResultSet(0)), R"([[2u;["kept"]]])");
        const auto partitions = ExecuteDataQuery(session, R"(
            PRAGMA kikimr.EnableSystemColumns = "true";
            SELECT _yql_partition_id FROM Frozen VIEW idx
            ORDER BY Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat([0.0f, 0.0f])) LIMIT 1;
            SELECT _yql_partition_id FROM Frozen WHERE id = 2u;
        )");
        UNIT_ASSERT_C(partitions.IsSuccess(), partitions.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(partitions.GetResultSet(0)),
            FormatResultSetYson(partitions.GetResultSet(1)));
    }

    Y_UNIT_TEST_TWIN(HnswFilteredSearchKeepsNullableKeysAndCoveredValues, Frozen) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto schema = [&](const TString& sql) {
            const auto result = session.ExecuteSchemeQuery(sql).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        schema(R"(
            CREATE TABLE `/Root/HnswNullableFilter` (
                id Uint64, emb String, active Bool, note String, PRIMARY KEY(id));
        )");
        auto written = ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswNullableFilter` (id, emb, active, note) VALUES
                (NULL, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector"), true, "old"),
                (1u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"), true, "other");
        )");
        UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
        schema(TStringBuilder() << R"(
            ALTER TABLE `/Root/HnswNullableFilter` ADD INDEX idx GLOBAL USING hnsw ON (emb) COVER (active)
            WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1, autoupdate=)"
            << (Frozen ? "false" : "true") << ");");
        if (Frozen) {
            written = ExecuteDataQuery(session, R"(
                UPDATE `/Root/HnswNullableFilter` SET active=false, emb=NULL, note="updated" WHERE id IS NULL;
            )");
            UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
        }
        for (const TString projection : {"id", "id, note"}) {
            const auto read = ExecuteDataQuery(session, TStringBuilder()
                << "$q = Knn::ToBinaryStringFloat([0.0f, 0.0f]); SELECT " << projection
                << " FROM `/Root/HnswNullableFilter` VIEW idx WHERE active"
                << " ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 1;");
            UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
            TResultSetParser rows(read.GetResultSet(0));
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT(!rows.ColumnParser("id").GetOptionalUint64());
            if (projection == "id, note") {
                UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("note").GetOptionalString().value(), Frozen ? "updated" : "old");
            }
            if (projection == "id, note" && !Frozen) {
                UNIT_ASSERT(read.GetStats());
                ui64 mainRows = 0;
                for (const auto& phase : NYdb::TProtoAccessor::GetProto(*read.GetStats()).query_phases()) {
                    for (const auto& access : phase.table_access()) {
                        if (access.name() == "/Root/HnswNullableFilter") {
                            mainRows += access.reads().rows();
                        }
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL(mainRows, 1u);
            }
            UNIT_ASSERT(!rows.TryNextRow());
        }
        if (Frozen) {
            const auto unfiltered = ExecuteDataQuery(session, R"(
                $q = Knn::ToBinaryStringFloat([0.0f, 0.0f]);
                SELECT active, note FROM `/Root/HnswNullableFilter` VIEW idx
                ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 1;
            )");
            UNIT_ASSERT_C(unfiltered.IsSuccess(), unfiltered.GetIssues().ToString());
            TResultSetParser rows(unfiltered.GetResultSet(0));
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("active").GetOptionalBool().value(), true);
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("note").GetOptionalString().value(), "updated");
            UNIT_ASSERT(!rows.TryNextRow());
        }
    }

    Y_UNIT_TEST(HnswFilteredSearchSupportsRowDependentTarget) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswRowTarget` (
                id Uint64 NOT NULL, emb String NOT NULL, other_emb String NOT NULL, active Bool, PRIMARY KEY(id),
                INDEX idx GLOBAL USING hnsw ON (emb)
                WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1));
        )").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto result = ExecuteDataQuery(session, R"(
            $zero = Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector");
            $one = Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector");
            UPSERT INTO `/Root/HnswRowTarget` (id, emb, other_emb, active) VALUES
                (1u, $zero, $one, true), (2u, $one, $one, true);
        )");
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        for (const TString where : {"", " WHERE active"}) {
            const auto read = ExecuteDataQuery(session, TStringBuilder()
                << "SELECT id FROM `/Root/HnswRowTarget` VIEW idx" << where
                << " ORDER BY Knn::EuclideanDistance(emb, other_emb) LIMIT 1;");
            UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(read.GetResultSet(0)), "[[2u]]");
        }
    }

    Y_UNIT_TEST(HnswSearchRanksEmbeddingAgainstItself) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto ddl = session.ExecuteSchemeQuery(R"(
            CREATE TABLE SelfRank (
                id Uint64 NOT NULL, emb String NOT NULL, PRIMARY KEY(id),
                INDEX idx GLOBAL USING hnsw ON (emb)
                WITH (similarity=inner_product, vector_type=float, vector_dimension=2, levels=1, clusters=1));
        )").ExtractValueSync();
        UNIT_ASSERT_C(ddl.IsSuccess(), ddl.GetIssues().ToString());
        const auto write = ExecuteDataQuery(session, R"(
            UPSERT INTO SelfRank (id, emb) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2u, Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector"));
        )");
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        const auto read = ExecuteDataQuery(session, R"(
            SELECT id FROM SelfRank VIEW idx ORDER BY Knn::InnerProductSimilarity(emb, emb) DESC LIMIT 1;
        )");
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(read.GetResultSet(0)), "[[2u]]");
    }

    Y_UNIT_TEST_QUAD(HnswFilteredSearchValidatesTarget, Covered, Parameterized) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE TABLE `/Root/HnswFilteredTarget` (id Uint64 NOT NULL, emb String, active Bool, PRIMARY KEY(id),
                INDEX idx GLOBAL USING hnsw ON (emb) )" << (Covered ? "COVER (active) " : "") << R"(
                WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1));
        )").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto written = ExecuteDataQuery(session, R"(
            INSERT INTO `/Root/HnswFilteredTarget` (id, emb, active) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector"), true);
        )");
        UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
        auto read = [&](ui32 dimensions, const TString& predicate, ui32 limit = 1) {
            TString query = Parameterized ? "DECLARE $coordinates AS List<Float>; " : "";
            query += "$q = Knn::ToBinaryStringFloat(";
            if (Parameterized) {
                query += "$coordinates";
            } else {
                query += "[0.0f";
                for (ui32 i = 1; i < dimensions; ++i) {
                    query += ", 0.0f";
                }
                query += "]";
            }
            query += TStringBuilder() << "); SELECT id FROM `/Root/HnswFilteredTarget` VIEW idx WHERE "
                << predicate << " ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT " << limit << ";";
            auto params = db.GetParamsBuilder();
            if (Parameterized) {
                auto& list = params.AddParam("$coordinates").BeginList();
                for (ui32 i = 0; i < dimensions; ++i) {
                    list.AddListItem().Float(0.0f);
                }
                list.EndList().Build();
            }
            return session.ExecuteDataQuery(query, TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(),
                params.Build()).ExtractValueSync();
        };
        auto valid = read(2, "active");
        UNIT_ASSERT_C(valid.IsSuccess(), valid.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(valid.GetResultSet(0)), "[[1u]]");
        for (const ui32 dimensions : {1u, 3u}) {
            for (const TString predicate : {"active", "active AND id > 10u"}) {
                const auto invalid = read(dimensions, predicate);
                UNIT_ASSERT_VALUES_EQUAL_C(invalid.GetStatus(), EStatus::BAD_REQUEST,
                    "dimensions=" << dimensions << ", predicate=" << predicate << ": " << invalid.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS(invalid.GetIssues().ToString(), "Target vector has invalid format");
            }
        }
        const auto zero = read(3, "active", 0);
        UNIT_ASSERT_C(zero.IsSuccess(), zero.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(zero.GetResultSet(0)), "[]");
        auto emptyTargetParams = db.GetParamsBuilder();
        emptyTargetParams.AddParam("$target").OptionalString(std::string{}).Build();
        auto nullTargetParams = db.GetParamsBuilder();
        nullTargetParams.AddParam("$target").EmptyOptional(EPrimitiveType::String).Build();
        for (const auto& params : {nullTargetParams.Build(), emptyTargetParams.Build()}) {
            const auto result = session.ExecuteDataQuery(R"(
                DECLARE $target AS String?;
                SELECT id FROM `/Root/HnswFilteredTarget` VIEW idx WHERE active
                ORDER BY Knn::EuclideanDistance(emb, $target) LIMIT 1;
            )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(), params,
                TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic)).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), "[]");
            UNIT_ASSERT(result.GetStats());
            const auto& stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
            for (const auto& phase : stats.query_phases()) {
                for (const auto& access : phase.table_access()) {
                    UNIT_ASSERT_VALUES_EQUAL_C(access.reads().rows(), 0, access.name());
                }
            }
        }
        for (const TString& target : {TString("\x01\x00\x02", 3), TString("invalid")}) {
            const auto params = db.GetParamsBuilder().AddParam("$target").String(target).Build().Build();
            const auto invalid = session.ExecuteDataQuery(R"(
                DECLARE $target AS String;
                SELECT id FROM `/Root/HnswFilteredTarget` VIEW idx WHERE active
                ORDER BY Knn::EuclideanDistance(emb, $target) LIMIT 1;
            )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(), params).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(invalid.GetStatus(), EStatus::BAD_REQUEST, invalid.GetIssues().ToString());
        }
        const auto unfilteredInvalid = ExecuteDataQuery(session, R"(
            SELECT id FROM `/Root/HnswFilteredTarget` VIEW idx
            ORDER BY Knn::EuclideanDistance(emb, "invalid") LIMIT 1;
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(unfilteredInvalid.GetStatus(), EStatus::BAD_REQUEST,
            unfilteredInvalid.GetIssues().ToString());
        const auto deleted = ExecuteDataQuery(session, "DELETE FROM `/Root/HnswFilteredTarget`;");
        UNIT_ASSERT_C(deleted.IsSuccess(), deleted.GetIssues().ToString());
        const auto emptyInvalid = read(3, "active");
        UNIT_ASSERT_VALUES_EQUAL_C(emptyInvalid.GetStatus(), EStatus::BAD_REQUEST, emptyInvalid.GetIssues().ToString());
    }

    Y_UNIT_TEST(HnswFilteredSearchRejectsMalformedPackedTargets) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(R"(
            CREATE TABLE PackedTarget (
                id Uint64 NOT NULL, emb String, active Bool, PRIMARY KEY(id),
                INDEX idx GLOBAL USING hnsw ON (emb) COVER (active)
                    WITH (distance=euclidean, vector_type=uint4, vector_dimension=1, levels=1, clusters=1));
        )").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        const auto read = [&](const std::string& target, ui64 limit) {
            auto params = db.GetParamsBuilder();
            params.AddParam("$target").String(target).Build();
            params.AddParam("$limit").Uint64(limit).Build();
            return session.ExecuteDataQuery(R"(
                DECLARE $target AS String;
                DECLARE $limit AS Uint64;
                SELECT id FROM PackedTarget VIEW idx WHERE active
                ORDER BY Knn::EuclideanDistance(emb, $target) LIMIT $limit;
            )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(), params.Build()).ExtractValueSync();
        };
        // A single UINT4 coordinate has one padding nibble followed by the format byte.
        const auto valid = read(std::string("\x01\x01\x08", 3), 1);
        UNIT_ASSERT_C(valid.IsSuccess(), valid.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(valid.GetResultSet(0)), "[]");
        for (const auto& malformed : {std::string("\x11\x01\x08", 3), std::string("\x01\x02\x08", 3)}) {
            const auto invalid = read(malformed, 1);
            UNIT_ASSERT_VALUES_EQUAL_C(invalid.GetStatus(), EStatus::BAD_REQUEST, invalid.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(invalid.GetIssues().ToString(), "Invalid packed 4-bit vector payload or padding");
        }
    }

    Y_UNIT_TEST_TWIN(HnswShowCreatePreservesAdaptiveClusters, Adaptive) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE TABLE `/Root/HnswAdaptiveOriginal` (id Uint64 NOT NULL, tenant Uint32, emb String, PRIMARY KEY(id),
                INDEX idx GLOBAL USING hnsw ON (tenant, emb)
                WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=4,
                    adaptive_clusters=)" << (Adaptive ? "true" : "false") << "));").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto shown = kikimr.GetQueryClient().ExecuteQuery("SHOW CREATE TABLE `/Root/HnswAdaptiveOriginal`;",
            NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(shown.IsSuccess(), shown.GetIssues().ToString());
        TResultSetParser parser(shown.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        TString ddl = parser.ColumnParser(0).GetOptionalUtf8().value();
        UNIT_ASSERT_STRING_CONTAINS(ddl, "adaptive_clusters");
        SubstGlobal(ddl, "HnswAdaptiveOriginal", "HnswAdaptiveReplay");
        const auto replayed = session.ExecuteSchemeQuery(ddl).ExtractValueSync();
        UNIT_ASSERT_C(replayed.IsSuccess(), replayed.GetIssues().ToString());
        for (const TString name : {"HnswAdaptiveOriginal", "HnswAdaptiveReplay"}) {
            const auto described = session.DescribeTable("/Root/" + name).ExtractValueSync();
            UNIT_ASSERT_C(described.IsSuccess(), described.GetIssues().ToString());
            const auto& proto = NYdb::TProtoAccessor::GetProto(described.GetTableDescription());
            UNIT_ASSERT_VALUES_EQUAL(proto.indexes_size(), 1);
            const auto& settings = proto.indexes(0).global_hnsw_index().vector_settings();
            UNIT_ASSERT(settings.has_adaptive_clusters());
            UNIT_ASSERT_VALUES_EQUAL(settings.adaptive_clusters(), Adaptive);
        }
    }

    Y_UNIT_TEST_QUAD(HnswInsertAllowsMissingCoveredColumns, StreamWrite, Prefixed) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamWrite);
        TKikimrRunner kikimr{TKikimrSettings(config).SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE TABLE `/Root/HnswMissingCover` (
                id Uint64 NOT NULL, tenant Uint32, emb String, payload String, note String, PRIMARY KEY(id),
                INDEX idx GLOBAL USING hnsw ON ()" << (Prefixed ? "tenant, emb" : "emb") << R"() COVER (payload, note)
                WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1, min_rows=1));
        )").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto first = ExecuteDataQuery(session, R"(
            INSERT INTO `/Root/HnswMissingCover` (id, tenant, emb) VALUES
                (1u, 7u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")) RETURNING id;
        )");
        UNIT_ASSERT_C(first.IsSuccess(), first.GetIssues().ToString());
        const auto second = ExecuteDataQuery(session, R"(
            INSERT INTO `/Root/HnswMissingCover` (id, tenant, emb, note) VALUES
                (2u, 7u, Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector"), "kept");
        )");
        UNIT_ASSERT_C(second.IsSuccess(), second.GetIssues().ToString());
        const auto missingKeys = ExecuteDataQuery(session, R"(
            INSERT INTO `/Root/HnswMissingCover` (id) VALUES (3u);
            SELECT id, emb FROM `/Root/HnswMissingCover` WHERE id = 3u;
        )");
        UNIT_ASSERT_C(missingKeys.IsSuccess(), missingKeys.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(missingKeys.GetResultSet(0)), "[[3u;#]]");
        for (const TString table : {"/Root/HnswMissingCover", "/Root/HnswMissingCover/idx/indexImplPostingTable"}) {
            const auto read = ExecuteDataQuery(session, "SELECT id, payload, note FROM `" + table + "` WHERE id < 3u ORDER BY id;");
            UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
            TResultSetParser rows(read.GetResultSet(0));
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("id").GetUint64(), 1u);
            UNIT_ASSERT(!rows.ColumnParser("payload").GetOptionalString());
            UNIT_ASSERT(!rows.ColumnParser("note").GetOptionalString());
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("id").GetUint64(), 2u);
            UNIT_ASSERT(!rows.ColumnParser("payload").GetOptionalString());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("note").GetOptionalString().value(), "kept");
            UNIT_ASSERT(!rows.TryNextRow());
        }
    }

    Y_UNIT_TEST_TWIN(HnswShowCreatePreservesAutoupdate, AutoUpdate) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE TABLE `/Root/HnswFrozenOriginal` (id Uint64 NOT NULL, emb String, PRIMARY KEY(id),
                INDEX idx GLOBAL USING hnsw ON (emb)
                WITH (distance=euclidean, vector_type=float, vector_dimension=2,
                    levels=1, clusters=1, min_rows=1, autoupdate=)" << (AutoUpdate ? "true" : "false") << "));").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto shown = kikimr.GetQueryClient().ExecuteQuery("SHOW CREATE TABLE `/Root/HnswFrozenOriginal`;",
            NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(shown.IsSuccess(), shown.GetIssues().ToString());
        TResultSetParser parser(shown.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        TString ddl = parser.ColumnParser(0).GetOptionalUtf8().value();
        UNIT_ASSERT_STRING_CONTAINS(ddl, "autoupdate");
        SubstGlobal(ddl, "HnswFrozenOriginal", "HnswFrozenReplay");
        const auto replayed = session.ExecuteSchemeQuery(ddl).ExtractValueSync();
        UNIT_ASSERT_C(replayed.IsSuccess(), replayed.GetIssues().ToString());
        for (const TString name : {"HnswFrozenOriginal", "HnswFrozenReplay"}) {
            const auto written = ExecuteDataQuery(session, "$v = Knn::ToBinaryStringFloat([1.0f, 0.0f]); INSERT INTO `/Root/"
                + name + "` (id, emb) VALUES (1u, Untag($v, \"FloatVector\"));");
            UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
            const auto read = ExecuteDataQuery(session,
                "SELECT COUNT(*) AS n FROM `/Root/" + name + "/idx/indexImplPostingTable`;");
            UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
            TResultSetParser rows(read.GetResultSet(0));
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("n").GetUint64(), AutoUpdate ? 1u : 0u);
        }
    }

    Y_UNIT_TEST_TWIN(HnswBuildReadinessTimeoutSurvivesRestart, DisableFeature) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        appConfig.MutableSchemeShardConfig()->SetHnswIndexBuildWaitTimeoutSeconds(30);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true)
            .SetNeedsStatsCollectors(true).SetUseRealThreads(false)};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        const auto create = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswTimeout` (pk Int64 NOT NULL, emb String, PRIMARY KEY(pk));
        )").ExtractValueSync(); });
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
        const auto write = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswTimeout` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        ui64 probes = 0;
        ui64 schemeShardId = 0;
        ui64 buildId = 0;
        TActorId postingActor;
        const auto observer = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvDataShard::TEvGetTableStatsResult::EventType) {
                auto& record = ev->Get<TEvDataShard::TEvGetTableStatsResult>()->Record;
                if (record.GetHnswIndexBuildId()) {
                    buildId = record.GetHnswIndexBuildId();
                    schemeShardId = record.GetTableOwnerId();
                    if (!record.GetFollowerId()
                            && dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(ev->Sender))) {
                        postingActor = ev->Sender;
                    }
                    ++probes;
                    record.SetHnswBuildInProgress(true);
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        Y_DEFER { runtime.SetObserverFunc(observer); };
        auto build = session.ExecuteSchemeQuery(R"(
            ALTER TABLE `/Root/HnswTimeout` ADD INDEX idx GLOBAL USING hnsw ON (emb)
            WITH (similarity=cosine, vector_type=float, vector_dimension=2,
                  levels=1, clusters=2, min_rows=1);
        )");
        runtime.WaitFor("readiness probe", [&] { return probes != 0; });
        runtime.SimulateSleep(TDuration::Seconds(20));
        UNIT_ASSERT(!build.HasValue());
        const auto sender = runtime.AllocateEdgeActor();
        if (DisableFeature) {
            runtime.GetAppData().FeatureFlags.SetEnableHnswIndex(false);
        }
        RebootTablet(runtime, schemeShardId, sender);
        runtime.SimulateSleep(TDuration::Seconds(15));
        runtime.SendToPipe(schemeShardId, sender,
            new NSchemeShard::TEvIndexBuilder::TEvGetRequest("/Root", buildId));
        const auto response = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvIndexBuilder::TEvGetResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        runtime.WaitFuture(build);
        auto* shard = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(postingActor));
        UNIT_ASSERT(shard);
        UNIT_ASSERT_VALUES_EQUAL(shard->GetUserTables().begin()->second->HnswInitialBuildId, 0);
    }

    Y_UNIT_TEST_TWIN(HnswBuildProgressWithLegacyShardOrRejectedSplit, LegacyShard) {
        TCapturedLog log;
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true)
            .SetNeedsStatsCollectors(true).SetUseRealThreads(false).SetLogCapture(log)};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        if (!LegacyShard) {
            SetSplitMergePartCountLimit(&runtime, 0);
        }
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        const auto create = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(R"(
            CREATE TABLE HnswProbe (pk Uint64 NOT NULL, emb String, PRIMARY KEY(pk));
        )").ExtractValueSync(); });
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
        const auto write = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO HnswProbe (pk, emb) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2u, Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());

        bool hold = true;
        bool startRequested = false;
        bool releaseRequested = false;
        bool simulateLegacy = LegacyShard;
        TActorId postingActor;
        TActorId replyTo;
        TAutoPtr<IEventHandle> heldReply;
        const auto observer = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvDataShard::TEvGetTableStats::EventType) {
                auto& req = ev->Get<TEvDataShard::TEvGetTableStats>()->Record;
                if (req.HasHnswProbeRound()) {
                    replyTo = ev->Sender;
                    startRequested |= req.GetHnswStartBuild();
                    releaseRequested |= req.GetHnswReleaseBuild();
                    if (simulateLegacy) {
                        // Pass only the fields that a pre-upgrade DataShard understands.
                        req.ClearHnswIndexBuildId();
                        req.ClearHnswProbeRound();
                        req.ClearHnswStartBuild();
                        req.ClearHnswReleaseBuild();
                    }
                }
            } else if (ev->GetTypeRewrite() == NSchemeShard::TEvIndexBuilder::TEvCheckHnswBuildGate::EventType) {
                if (simulateLegacy) {
                    return TTestActorRuntime::EEventAction::DROP;
                }
                postingActor = ev->Sender;
            } else if (ev->GetTypeRewrite() == TEvDataShard::TEvGetTableStatsResult::EventType && ev->Recipient == replyTo) {
                auto& rec = ev->Get<TEvDataShard::TEvGetTableStatsResult>()->Record;
                if (LegacyShard) {
                    postingActor = ev->Sender;
                    UNIT_ASSERT(!rec.HasHnswIndexBuildId() && !rec.HasHnswProbeRound());
                    rec.ClearShardState();
                    rec.SetFullStatsReady(false);
                    if (hold) {
                        if (!heldReply) {
                            heldReply = ev.Release();
                        }
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                } else if (hold) {
                    rec.SetHnswStatsFresh(false);
                } else if (rec.GetHnswStatsFresh() && rec.GetFullStatsReady()) {
                    auto* stats = rec.MutableTableStats();
                    stats->SetDataSize(3_GB);
                    stats->SetSplitProtocolVersion(3);
                    stats->SetSplitBySizeSuggestedKey(TSerializedCellVec::Serialize(
                        {TCell::Make(NTableIndex::NKMeans::SetPostingParentFlag(2))}));
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        Y_DEFER { runtime.SetObserverFunc(observer); };

        auto build = session.ExecuteSchemeQuery(R"(
            ALTER TABLE HnswProbe ADD INDEX idx GLOBAL USING hnsw ON (emb)
            WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=2, min_rows=1);
        )");
        const auto sender = runtime.AllocateEdgeActor();
        if (LegacyShard) {
            runtime.WaitFor("legacy stats reply", [&] { return bool(heldReply); }, TDuration::Seconds(60));
            const auto& rec = heldReply->Get<TEvDataShard::TEvGetTableStatsResult>()->Record;
            auto ordinary = MakeHolder<TEvDataShard::TEvGetTableStatsResult>();
            ordinary->Record = rec;
            runtime.SendToPipe(rec.GetTableOwnerId(), sender, ordinary.Release());
            runtime.SimulateSleep(TDuration::Seconds(20));
            UNIT_ASSERT_C(!startRequested, "An unrelated stats reply advanced partition planning");
            hold = false;
            runtime.Send(heldReply.Release());
        } else {
            runtime.WaitFor("posting stats request", [&] { return bool(replyTo); }, TDuration::Seconds(60));
            // Let the periodic partition stats reach SchemeShard before proposing the split.
            runtime.SimulateSleep(TDuration::Seconds(60));
            hold = false;
        }
        runtime.WaitFor("completed index build", [&] { return build.HasValue(); }, TDuration::Seconds(90));
        const auto result = build.ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT(startRequested && releaseRequested);
        if (LegacyShard) {
            auto* shard = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(postingActor));
            UNIT_ASSERT(shard);
            const ui64 tableId = shard->GetUserTables().begin()->first;
            const ui64 tabletId = shard->TabletID();
            const auto& table = *shard->GetUserTables().at(tableId);
            UNIT_ASSERT(table.HnswInitialBuildId);
            const auto deadline = table.HnswInitialBuildDeadline;
            simulateLegacy = false;
            postingActor = {};
            RebootTablet(runtime, tabletId, sender);
            runtime.WaitFor("orphaned HNSW build gate cleared", [&] {
                if (!postingActor) {
                    return false;
                }
                const auto* restarted = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(postingActor));
                return restarted && !restarted->GetUserTables().at(tableId)->HnswInitialBuildId;
            }, TDuration::Seconds(60));
            UNIT_ASSERT(runtime.GetCurrentTime() < deadline);

            RebootTablet(runtime, tabletId, sender);
            runtime.SendToPipe(tabletId, sender, new TEvDataShard::TEvGetTableStats(tableId));
            const auto stats = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvGetTableStatsResult>(sender);
            const auto* restarted = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(stats->Sender));
            UNIT_ASSERT(restarted);
            UNIT_ASSERT_VALUES_EQUAL(restarted->GetUserTables().at(tableId)->HnswInitialBuildId, 0);
        } else {
            UNIT_ASSERT_STRING_CONTAINS(log.Snapshot(), "too many src parts");
            UNIT_ASSERT_VALUES_EQUAL(GetTableShards(&kikimr.GetTestServer(), sender,
                "/Root/HnswProbe/idx/indexImplPostingTable").size(), 1u);
        }
    }

    Y_UNIT_TEST_TWIN(HnswBuildWaitsForPostingShards, Split) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true).SetNeedsStatsCollectors(true).SetUseRealThreads(false)};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_NOTICE);
        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_NOTICE);
        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_NOTICE);
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        auto buildSession = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        const auto create = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswBuildWait` (pk Int64 NOT NULL, emb String, PRIMARY KEY(pk));
        )").ExtractValueSync(); });
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
        // Each embedding has a larger inner product with itself than with either other embedding.
        // This keeps both posting clusters populated regardless of the initial centroid sample.
        const auto write = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswBuildWait` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([2.0f, 5.0f]), "FloatVector")),
                (3, Untag(Knn::ToBinaryStringFloat([3.0f, 0.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());

        bool holdStatus = true;
        bool holdBuildResults = Split;
        ui64 probes = 0;
        ui64 schemeShardId = 0;
        ui64 buildId = 0;
        bool sawDisabledStats = false;
        ui64 forceSplitTablet = 0;
        ui64 forceSplitParent = 0;
        bool holdChildStatistics = Split;
        THashSet<ui64> childProbes;
        ui64 lastProbeRound = 0;
        ui32 staleFinishedReplies = 0;
        NKikimrTxDataShard::TEvGetTableStatsResult staleReply;
        TVector<TAutoPtr<IEventHandle>> buildResults;
        const auto observer = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction::EventType) {
                auto& record = ev->Get<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>()->Record;
                for (auto& tx : *record.MutableTransaction()) {
                    if (tx.HasInitiateIndexBuild() && tx.GetInitiateIndexBuild().GetIndex().GetName() == "idx") {
                        auto* index = tx.MutableInitiateIndexBuild()->MutableIndex();
                        index->ClearIndexImplTableDescriptions();
                        index->AddIndexImplTableDescriptions(); // level table
                        auto* config = index->AddIndexImplTableDescriptions()->MutablePartitionConfig();
                        if (!Split) {
                            config->SetDisableStatisticsCalculation(true);
                        } else {
                            // The fake 3 GB parent below has only three rows.
                            // Keep its split children from auto-merging while
                            // the test holds their statistics and graph results.
                            auto* policy = config->MutablePartitioningPolicy();
                            policy->SetSizeToSplit(2_GB);
                            policy->SetMinPartitionsCount(0);
                        }
                    }
                }
            } else if (!Split && ev->GetTypeRewrite() == TEvDataShard::TEvProposeTransaction::EventType) {
                auto& record = ev->Get<TEvDataShard::TEvProposeTransaction>()->Record;
                if (record.GetTxKind() == NKikimrTxDataShard::TX_KIND_SCHEME) {
                    NKikimrTxDataShard::TFlatSchemeTransaction tx;
                    UNIT_ASSERT(tx.ParseFromString(record.GetTxBody()));
                    if (tx.HasAlterTable() && tx.GetAlterTable().HasLocalHnswIndex()) {
                        tx.MutableAlterTable()->MutablePartitionConfig()->SetDisableStatisticsCalculation(true);
                        UNIT_ASSERT(tx.SerializeToString(record.MutableTxBody()));
                    }
                }
            } else if (ev->GetTypeRewrite() == TEvDataShard::TEvGetTableStatsResult::EventType) {
                auto& record = ev->Get<TEvDataShard::TEvGetTableStatsResult>()->Record;
                if (record.HasHnswIndexBuildId()) {
                    ++probes;
                    if (!staleReply.HasHnswIndexBuildId() && !record.GetFollowerId()) {
                        staleReply = record;
                    }
                    lastProbeRound = Max(lastProbeRound, record.GetHnswProbeRound());
                    schemeShardId = record.GetTableOwnerId();
                    buildId = record.GetHnswIndexBuildId();
                    sawDisabledStats |= !record.GetFollowerId() && record.GetHnswStatisticsDisabled();
                    if (Split && holdStatus && !forceSplitTablet && !record.GetFollowerId()) {
                        // Hold partition planning before graph authorization.
                        // Lazy reads and tablet restarts must honor this gate too.
                        record.SetHnswStatsFresh(false);
                    }
                    if (holdChildStatistics && forceSplitTablet && record.GetDatashardId() != forceSplitTablet
                            && !record.GetFollowerId()) {
                        childProbes.insert(record.GetDatashardId());
                        record.SetHnswStatsFresh(false);
                    }
                    if (Split && !holdBuildResults && record.GetHnswBuildFinished() && !record.GetFollowerId()) {
                        // Ongoing writes need not leave a globally quiet stats
                        // snapshot after the planned graphs are installed.
                        record.SetHnswStatsFresh(false);
                        ++staleFinishedReplies;
                    }
                    if (holdStatus) {
                        record.SetHnswBuildInProgress(true);
                    }
                    if (forceSplitTablet && record.GetDatashardId() == forceSplitTablet && !record.GetFollowerId()
                            && record.GetFullStatsReady() && record.GetHnswStatsFresh()) {
                        // Model the large posting shard from the regression:
                        // its data is published, but a size split is pending.
                        record.SetHnswBuildInProgress(false);
                        auto* stats = record.MutableTableStats();
                        stats->SetDataSize(3_GB);
                        stats->SetSplitProtocolVersion(3);
                        stats->SetSplitBySizeSuggestedKey(TSerializedCellVec::Serialize(
                            TVector<TCell>{TCell::Make(forceSplitParent)}));
                        holdStatus = false;
                    }
                }
            } else if (holdBuildResults && ev->GetTypeRewrite() == NDataShard::TDataShard::HnswIndexBuildResultEvent) {
                buildResults.emplace_back(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        Y_DEFER { runtime.SetObserverFunc(observer); };
        auto build = kikimr.RunInThreadPool([&] { return buildSession.ExecuteSchemeQuery(R"(
            ALTER TABLE `/Root/HnswBuildWait` ADD INDEX idx GLOBAL USING hnsw ON (emb)
            WITH (similarity=inner_product, vector_type="float", vector_dimension=2,
                  levels=1, clusters=2, min_rows=1);
        )").ExtractValueSync(); });
        runtime.WaitFor("HNSW readiness probe", [&] { return probes > 0; }, TDuration::Seconds(60));
        if (!Split) {
            UNIT_ASSERT_C(sawDisabledStats, "Fixture did not disable posting-table statistics");
        }
        runtime.SimulateSleep(TDuration::Seconds(6));
        UNIT_ASSERT_C(!build.HasValue(), "Index build completed before its posting shards were ready");

        const TString posting = "/Root/HnswBuildWait/idx/indexImplPostingTable";
        const auto sender = runtime.AllocateEdgeActor();
        auto shards = GetTableShards(&kikimr.GetTestServer(), sender, posting);
        if (Split) {
            runtime.SimulateSleep(TDuration::Seconds(60));
            UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);
            UNIT_ASSERT_C(buildResults.empty(), "Oversized parent constructed a graph before partition planning finished");
            RebootTablet(runtime, shards.front(), sender);
            runtime.SimulateSleep(TDuration::Seconds(10));
            const auto read = kikimr.RunCall([&] {
                return session.ExecuteDataQuery("SELECT pk FROM `" + posting + "` "
                    "ORDER BY Knn::InnerProductSimilarity(emb, Knn::ToBinaryStringFloat([1.0f, 0.0f])) DESC LIMIT 1;",
                    TTxControl::BeginTx(TTxSettings::OnlineRO(TTxOnlineSettings().AllowInconsistentReads(true))).CommitTx())
                    .ExtractValueSync();
            });
            UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
            const auto parents = kikimr.RunCall([&] { return ExecuteDataQuery(session,
                "SELECT DISTINCT __ydb_parent FROM `" + posting + "` ORDER BY __ydb_parent;"); });
            UNIT_ASSERT_C(parents.IsSuccess(), parents.GetIssues().ToString());
            TResultSetParser parser(parents.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_C(buildResults.empty(), "Restart/read bypassed deferred initial graph construction");
            forceSplitTablet = shards.front();
            forceSplitParent = parser.ColumnParser(0).GetUint64();
            runtime.WaitFor("split children waiting for statistics", [&] { return childProbes.size() == 2; },
                TDuration::Seconds(60));
            runtime.SimulateSleep(TDuration::Seconds(10));
            UNIT_ASSERT_C(buildResults.empty(), "Split children constructed graphs before their size statistics were ready");
            holdChildStatistics = false;
            runtime.WaitFor("split-child HNSW builders", [&] { return buildResults.size() == 2; }, TDuration::Seconds(60));
            shards = GetTableShards(&kikimr.GetTestServer(), sender, posting);
            UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);
            holdStatus = false;
        }
        runtime.SimulateSleep(TDuration::Seconds(10));
        UNIT_ASSERT_C(!build.HasValue(), "Index build ignored unfinished replacement-shard builders before restart");
        auto getState = [&] {
            runtime.SendToPipe(schemeShardId, sender, new NSchemeShard::TEvIndexBuilder::TEvGetRequest("/Root", buildId));
            const auto response = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvIndexBuilder::TEvGetResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
            return response->Get()->Record.GetIndexBuild().GetState();
        };
        {
            const auto previousProbes = probes;
            const auto previousRound = lastProbeRound;
            RebootTablet(runtime, schemeShardId, sender);
            runtime.WaitFor("HNSW readiness after SchemeShard restart", [&] {
                return probes > previousProbes && lastProbeRound > previousRound;
            },
                TDuration::Seconds(60));
        }
        // A delayed, completed reply from before restart cannot authorize
        // construction or release the durable operation in a later round.
        staleReply.SetHnswBuildInProgress(false);
        staleReply.SetHnswBuildFinished(true);
        staleReply.SetHnswBuildReleased(true);
        auto stale = MakeHolder<TEvDataShard::TEvGetTableStatsResult>(
            staleReply.GetDatashardId(), staleReply.GetTableOwnerId(), staleReply.GetTableLocalId());
        stale->Record = staleReply;
        runtime.SendToPipe(schemeShardId, sender, stale.Release());
        runtime.SimulateSleep(TDuration::Seconds(10));
        // Restart can terminate the waiting SQL RPC. The durable operation
        // must nevertheless remain pending until the shard work completes.
        UNIT_ASSERT_VALUES_EQUAL(getState(), Ydb::Table::IndexBuildState::STATE_APPLYING);
        if (Split) {
            const auto writeDuringBuild = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
                UPSERT INTO `/Root/HnswBuildWait` (pk, emb) VALUES
                    (4, Untag(Knn::ToBinaryStringFloat([0.0f, 10.0f]), "FloatVector"));
            )"); });
            UNIT_ASSERT_C(writeDuringBuild.IsSuccess(), writeDuringBuild.GetIssues().ToString());
        }
        holdStatus = false;
        holdBuildResults = false;
        for (auto& event : buildResults) {
            runtime.Send(event.Release());
        }
        for (ui32 attempt = 0; attempt < 30 && getState() != Ydb::Table::IndexBuildState::STATE_DONE; ++attempt) {
            runtime.SimulateSleep(TDuration::Seconds(1));
        }
        UNIT_ASSERT_VALUES_EQUAL(getState(), Ydb::Table::IndexBuildState::STATE_DONE);
        if (Split) {
            UNIT_ASSERT_C(staleFinishedReplies, "Fixture did not exercise changing statistics after graph construction");
        }
        runtime.WaitFuture(build);
        // Size-based merges may change the layout again while graphs build.
        shards = GetTableShards(&kikimr.GetTestServer(), sender, posting);
        const auto query = kikimr.RunCall([&] { return session.ExecuteDataQuery(R"(
            $q = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
            SELECT pk FROM `/Root/HnswBuildWait` VIEW idx
            ORDER BY Knn::InnerProductSimilarity(emb, $q) DESC LIMIT 1;
        )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(),
            TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic)).ExtractValueSync(); });
        UNIT_ASSERT_C(query.IsSuccess(), query.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(query.GetResultSet(0)), "[[3]]");
        AssertTableReads(query, posting, shards.size());
        if (Split) {
            const auto recent = kikimr.RunCall([&] { return session.ExecuteDataQuery(R"(
                $q = Knn::ToBinaryStringFloat([0.0f, 1.0f]);
                SELECT pk FROM `/Root/HnswBuildWait` VIEW idx
                ORDER BY Knn::InnerProductSimilarity(emb, $q) DESC LIMIT 1;
            )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
            UNIT_ASSERT_C(recent.IsSuccess(), recent.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(recent.GetResultSet(0)), "[[4]]");
        }
    }

    Y_UNIT_TEST(HnswUnsupportedVectorTypeUsesExactScan) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswUint8` (
                pk Int64 NOT NULL, emb String, PRIMARY KEY(pk),
                INDEX idx GLOBAL USING hnsw ON (emb)
                WITH (similarity=inner_product, vector_type=uint8, vector_dimension=2, levels=1, clusters=1));
        )").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto write = ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswUint8` (pk, emb) VALUES (1, "\x01\x00\x02"), (2, "\x00\x01\x02");
        )");
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        const auto result = session.ExecuteDataQuery(R"(
            SELECT pk FROM `/Root/HnswUint8` VIEW idx
            ORDER BY Knn::InnerProductSimilarity(emb, "\x01\x00\x02") DESC LIMIT 1;
        )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[1]]");
    }

}

} // namespace NKikimr::NKqp
