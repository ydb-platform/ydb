#include "ut_helpers.h"

#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/index_builder.pb.h>
#include <ydb/core/scheme/scheme_tablecell.h>
#include <ydb/core/testlib/test_client.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/tx_proxy/upload_rows.h>

#include <yql/essentials/public/issue/yql_issue_message.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {
using namespace Tests;
using Ydb::Table::VectorIndexSettings;
using namespace NTableIndex::NKMeans;

static std::atomic<ui64> sId = 1;
static constexpr const char* kDatabaseName = "/Root";
static constexpr const char* kMainTable = "/Root/table-main";
static constexpr const char* kPostingTable = "/Root/table-posting";

Y_UNIT_TEST_SUITE (TTxDataShardReshuffleKMeansScan) {

    static void DoBadRequest(Tests::TServer::TPtr server, TActorId sender,
        std::function<void(NKikimrTxDataShard::TEvReshuffleKMeansRequest&)> setupRequest,
        const TString& expectedError, bool expectedErrorSubstring = false)
    {
        auto id = sId.fetch_add(1, std::memory_order_relaxed);
        auto snapshot = CreateVolatileSnapshot(server, {kMainTable});
        auto datashards = GetTableShards(server, sender, kMainTable);
        TTableId tableId = ResolveTableId(server, sender, kMainTable);

        TStringBuilder data;
        TString err;
        UNIT_ASSERT(datashards.size() == 1);

        auto ev = std::make_unique<TEvDataShard::TEvReshuffleKMeansRequest>();
        auto& rec = ev->Record;
        rec.SetId(1);

        rec.SetSeqNoGeneration(id);
        rec.SetSeqNoRound(1);

        rec.SetTabletId(datashards[0]);
        tableId.PathId.ToProto(rec.MutablePathId());

        rec.SetSnapshotTxId(snapshot.TxId);
        rec.SetSnapshotStep(snapshot.Step);

        VectorIndexSettings settings;
        settings.set_vector_dimension(2);
        settings.set_vector_type(VectorIndexSettings::VECTOR_TYPE_UINT8);
        settings.set_metric(VectorIndexSettings::DISTANCE_COSINE);
        *rec.MutableSettings() = settings;

        rec.SetUpload(NKikimrTxDataShard::EKMeansState::UPLOAD_MAIN_TO_POSTING);

        rec.SetParent(0);
        rec.SetChild(1);

        rec.AddClusters("ab\2");

        rec.SetEmbeddingColumn("embedding");

        rec.SetDatabaseName(kDatabaseName);
        rec.SetOutputName(kPostingTable);

        setupRequest(rec);

        NKikimr::DoBadRequest<TEvDataShard::TEvReshuffleKMeansResponse>(server, sender, std::move(ev), datashards[0], expectedError, expectedErrorSubstring);
    }

    static TString DoReshuffleKMeans(Tests::TServer::TPtr server, TActorId sender, NTableIndex::NKMeans::TClusterId parent,
        const std::vector<TString>& level, NKikimrTxDataShard::EKMeansState upload,
        VectorIndexSettings::VectorType type, VectorIndexSettings::Metric metric, ui32 overlapClusters = 0,
        ui32 maxBatchRows = 50000, std::optional<TSerializedTableRange> keyRange = {},
        NKikimrSchemeOp::EIndexType indexType = NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree)
    {
        auto id = sId.fetch_add(1, std::memory_order_relaxed);
        auto& runtime = *server->GetRuntime();
        auto snapshot = CreateVolatileSnapshot(server, {kMainTable});
        auto datashards = GetTableShards(server, sender, kMainTable);
        TTableId tableId = ResolveTableId(server, sender, kMainTable);

        TString err;

        for (auto tid : datashards) {
            auto ev1 = std::make_unique<TEvDataShard::TEvReshuffleKMeansRequest>();
            auto ev2 = std::make_unique<TEvDataShard::TEvReshuffleKMeansRequest>();
            auto fill = [&](std::unique_ptr<TEvDataShard::TEvReshuffleKMeansRequest>& ev) {
                auto& rec = ev->Record;
                rec.SetId(1);

                rec.SetSeqNoGeneration(id);
                rec.SetSeqNoRound(1);

                rec.SetTabletId(tid);
                tableId.PathId.ToProto(rec.MutablePathId());

                rec.SetSnapshotTxId(snapshot.TxId);
                rec.SetSnapshotStep(snapshot.Step);

                VectorIndexSettings settings;
                settings.set_vector_dimension(2);
                settings.set_vector_type(type);
                settings.set_metric(metric);
                *rec.MutableSettings() = settings;

                rec.SetUpload(upload);

                *rec.MutableClusters() = {level.begin(), level.end()};

                rec.SetParent(parent);
                rec.SetChild(parent + 1);

                rec.SetEmbeddingColumn("embedding");
                rec.AddDataColumns("data");
                rec.SetIndexType(indexType);

                rec.SetDatabaseName(kDatabaseName);

                rec.SetOverlapClusters(overlapClusters);
                rec.SetOverlapRatio(2);
                rec.SetOverlapOutForeign(upload == NKikimrTxDataShard::EKMeansState::UPLOAD_MAIN_TO_BUILD ||
                    upload == NKikimrTxDataShard::EKMeansState::UPLOAD_BUILD_TO_BUILD);

                rec.SetOutputName(kPostingTable);

                rec.MutableScanSettings()->SetMaxBatchRows(maxBatchRows);

                if (keyRange) {
                    keyRange->Serialize(*rec.MutableKeyRange());
                }
            };
            fill(ev1);
            fill(ev2);

            runtime.SendToPipe(tid, sender, ev1.release(), 0, GetPipeConfigWithRetries());
            runtime.SendToPipe(tid, sender, ev2.release(), 0, GetPipeConfigWithRetries());

            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvReshuffleKMeansResponse>(handle);

            NYql::TIssues issues;
            NYql::IssuesFromMessage(reply->Record.GetIssues(), issues);
            UNIT_ASSERT_EQUAL_C(reply->Record.GetStatus(), NKikimrIndexBuilder::EBuildStatus::DONE,
                                issues.ToOneLineString());
        }

        auto posting = ReadShardedTable(server, kPostingTable);
        Cerr << "Posting:" << Endl;
        Cerr << posting << Endl;
        return std::move(posting);
    }

    // Returns the LastKeyAck from the DONE response (collected after all IN_PROGRESS messages are drained).
    static TString DoReshuffleKMeansCollectProgress(Tests::TServer::TPtr server, TActorId sender,
        NTableIndex::NKMeans::TClusterId parent, const std::vector<TString>& level,
        NKikimrTxDataShard::EKMeansState upload, VectorIndexSettings::VectorType type,
        VectorIndexSettings::Metric metric, ui32 maxBatchRows,
        TVector<TString>& outInProgressKeys, ui64 maxCheckpointBytes = 0, ui32 overlapClusters = 0)
    {
        auto id = sId.fetch_add(1, std::memory_order_relaxed);
        auto& runtime = *server->GetRuntime();
        auto snapshot = CreateVolatileSnapshot(server, {kMainTable});
        auto datashards = GetTableShards(server, sender, kMainTable);
        TTableId tableId = ResolveTableId(server, sender, kMainTable);

        UNIT_ASSERT_EQUAL(datashards.size(), 1u);
        auto tid = datashards[0];

        auto ev = std::make_unique<TEvDataShard::TEvReshuffleKMeansRequest>();
        auto& rec = ev->Record;
        rec.SetId(1);
        rec.SetSeqNoGeneration(id);
        rec.SetSeqNoRound(1);
        rec.SetTabletId(tid);
        tableId.PathId.ToProto(rec.MutablePathId());
        rec.SetSnapshotTxId(snapshot.TxId);
        rec.SetSnapshotStep(snapshot.Step);

        VectorIndexSettings settings;
        settings.set_vector_dimension(2);
        settings.set_vector_type(type);
        settings.set_metric(metric);
        *rec.MutableSettings() = settings;

        rec.SetUpload(upload);
        *rec.MutableClusters() = {level.begin(), level.end()};
        rec.SetParent(parent);
        rec.SetChild(parent + 1);
        rec.SetOverlapClusters(overlapClusters);
        rec.SetEmbeddingColumn("embedding");
        rec.AddDataColumns("data");
        rec.SetDatabaseName(kDatabaseName);
        rec.SetOutputName(kPostingTable);
        rec.MutableScanSettings()->SetMaxBatchRows(maxBatchRows);
        if (maxCheckpointBytes > 0) {
            rec.MutableScanSettings()->SetMaxCheckpointBytes(maxCheckpointBytes);
        }

        runtime.SendToPipe(tid, sender, ev.release(), 0, GetPipeConfigWithRetries());

        TString lastKeyAck;
        while (true) {
            TAutoPtr<IEventHandle> handle;
            runtime.GrabEdgeEvents<TEvDataShard::TEvReshuffleKMeansResponse>(handle);
            auto* reply = handle->Get<TEvDataShard::TEvReshuffleKMeansResponse>();
            if (reply->Record.GetStatus() == NKikimrIndexBuilder::EBuildStatus::IN_PROGRESS) {
                outInProgressKeys.push_back(reply->Record.GetLastKeyAck());
            } else {
                NYql::TIssues issues;
                NYql::IssuesFromMessage(reply->Record.GetIssues(), issues);
                UNIT_ASSERT_EQUAL_C(reply->Record.GetStatus(), NKikimrIndexBuilder::EBuildStatus::DONE,
                                    issues.ToOneLineString());
                lastKeyAck = reply->Record.GetLastKeyAck();
                break;
            }
        }

        return lastKeyAck;
    }

    static void DropTable(Tests::TServer::TPtr server, TActorId sender, const char* name)
    {
        ui64 txId = AsyncDropTable(server, sender, "/Root", name);
        WaitTxNotification(server, txId);
    }

    Y_UNIT_TEST(BadRequest) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root");

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        InitRoot(server, sender);

        TShardedTableOptions options;
        options.EnableOutOfOrder(true); // TODO(mbkkt) what is it?
        options.Shards(1);
        CreateMainTable(server, sender, options);

        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvReshuffleKMeansRequest& request) {
            request.SetTabletId(0);
        }, TStringBuilder() << "{ <main>: Error: Wrong shard 0 this is " << GetTableShards(server, sender, kMainTable)[0] << " }");
        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvReshuffleKMeansRequest& request) {
            TPathId(0, 0).ToProto(request.MutablePathId());
        }, "{ <main>: Error: Unknown table id: 0 }");

        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvReshuffleKMeansRequest& request) {
            request.SetSnapshotStep(request.GetSnapshotStep() + 1);
        }, "Error: Unknown snapshot", true);
        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvReshuffleKMeansRequest& request) {
            request.SetSnapshotTxId(request.GetSnapshotTxId() + 1);
        }, "Error: Unknown snapshot", true);

        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvReshuffleKMeansRequest& request) {
            request.MutableSettings()->set_vector_type(VectorIndexSettings::VECTOR_TYPE_UNSPECIFIED);
        }, "{ <main>: Error: vector_type should be set }");
        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvReshuffleKMeansRequest& request) {
            request.MutableSettings()->set_metric(VectorIndexSettings::METRIC_UNSPECIFIED);
        }, "{ <main>: Error: either distance or similarity should be set }");

        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvReshuffleKMeansRequest& request) {
            request.SetUpload(NKikimrTxDataShard::UNSPECIFIED);
        }, "{ <main>: Error: Wrong upload }");
        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvReshuffleKMeansRequest& request) {
            request.SetUpload(NKikimrTxDataShard::SAMPLE);
        }, "{ <main>: Error: Wrong upload }");

        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvReshuffleKMeansRequest& request) {
            request.ClearClusters();
        }, "{ <main>: Error: Should be requested for at least one cluster }");
        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvReshuffleKMeansRequest& request) {
            request.ClearClusters();
            request.AddClusters("something");
        }, "{ <main>: Error: Clusters have invalid format }");

        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvReshuffleKMeansRequest& request) {
            request.ClearOutputName();
        }, "{ <main>: Error: Empty output table name }");

        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvReshuffleKMeansRequest& request) {
            request.SetEmbeddingColumn("some");
        }, "{ <main>: Error: Unknown embedding column: some }");
        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvReshuffleKMeansRequest& request) {
            request.AddDataColumns("some");
        }, "{ <main>: Error: Unknown data column: some }");

        // test multiple issues:
        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvReshuffleKMeansRequest& request) {
            request.ClearClusters();
            request.SetEmbeddingColumn("some");
        }, "[ { <main>: Error: Unknown embedding column: some } { <main>: Error: Should be requested for at least one cluster } ]");
    }

    Y_UNIT_TEST(HnswRetainsEmbeddingWithoutCover) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root");
        Tests::TServer::TPtr server = new TServer(settings);
        auto sender = server->GetRuntime()->AllocateEdgeActor();
        InitRoot(server, sender);
        TShardedTableOptions options;
        options.Shards(1);
        CreateMainTable(server, sender, options);
        CreateBuildTable(server, sender, options, "table-posting");
        ExecSQL(server, sender, R"(
            UPSERT INTO `/Root/table-main` (key, embedding, data)
            VALUES (1, "ab\x02", "one");
        )");
        const auto posting = DoReshuffleKMeans(server, sender, 0, {"ab\2"},
            NKikimrTxDataShard::UPLOAD_MAIN_TO_POSTING, VectorIndexSettings::VECTOR_TYPE_UINT8,
            VectorIndexSettings::DISTANCE_EUCLIDEAN, 0, 1, {}, NKikimrSchemeOp::EIndexTypeGlobalHnsw);
        UNIT_ASSERT_STRING_CONTAINS(posting, "key = 1, embedding = ab\2, data = one\n");
    }

    Y_UNIT_TEST(MainToPosting) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root");

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        InitRoot(server, sender);

        TShardedTableOptions options;
        options.EnableOutOfOrder(true); // TODO(mbkkt) what is it?
        options.Shards(1);
        CreateMainTable(server, sender, options);

        // Upsert some initial values
        ExecSQL(server, sender,
                R"(
        UPSERT INTO `/Root/table-main`
            (key, embedding, data)
        VALUES )"
                "(1, \"\x30\x30\2\", \"one\"),"
                "(2, \"\x31\x31\2\", \"two\"),"
                "(3, \"\x32\x32\2\", \"three\"),"
                "(4, \"\x65\x65\2\", \"four\"),"
                "(5, \"\x75\x75\2\", \"five\");");

        auto create = [&] { CreatePostingTable(server, sender, options); };
        create();
        auto recreate = [&] {
            DropTable(server, sender, "table-posting");
            create();
        };

        for (auto distance : {VectorIndexSettings::DISTANCE_MANHATTAN, VectorIndexSettings::DISTANCE_EUCLIDEAN}) {
            std::vector<TString> level = {
                "mm\2",
                "11\2",
            };
            auto posting = DoReshuffleKMeans(server, sender, 0, level,
                                            NKikimrTxDataShard::EKMeansState::UPLOAD_MAIN_TO_POSTING,
                                            VectorIndexSettings::VECTOR_TYPE_UINT8, distance);
            UNIT_ASSERT_VALUES_EQUAL(posting, "__ydb_parent = 9223372036854775809, key = 4, data = four\n"
                                            "__ydb_parent = 9223372036854775809, key = 5, data = five\n"
                                            "__ydb_parent = 9223372036854775810, key = 1, data = one\n"
                                            "__ydb_parent = 9223372036854775810, key = 2, data = two\n"
                                            "__ydb_parent = 9223372036854775810, key = 3, data = three\n");
            recreate();
        }
        for (auto distance : {VectorIndexSettings::DISTANCE_MANHATTAN, VectorIndexSettings::DISTANCE_EUCLIDEAN}) {
            std::vector<TString> level = {
                "11\2",
                "mm\2",
            };
            auto posting = DoReshuffleKMeans(server, sender, 0, level,
                                            NKikimrTxDataShard::EKMeansState::UPLOAD_MAIN_TO_POSTING,
                                            VectorIndexSettings::VECTOR_TYPE_UINT8, distance);
            UNIT_ASSERT_VALUES_EQUAL(posting, "__ydb_parent = 9223372036854775809, key = 1, data = one\n"
                                            "__ydb_parent = 9223372036854775809, key = 2, data = two\n"
                                            "__ydb_parent = 9223372036854775809, key = 3, data = three\n"
                                            "__ydb_parent = 9223372036854775810, key = 4, data = four\n"
                                            "__ydb_parent = 9223372036854775810, key = 5, data = five\n");
            recreate();
        }
        for (auto similarity : {VectorIndexSettings::SIMILARITY_INNER_PRODUCT, VectorIndexSettings::SIMILARITY_COSINE,
                                VectorIndexSettings::DISTANCE_COSINE})
        {
            std::vector<TString> level = {
                "II\2",
            };
            auto posting = DoReshuffleKMeans(server, sender, 0, level,
                                            NKikimrTxDataShard::EKMeansState::UPLOAD_MAIN_TO_POSTING,
                                            VectorIndexSettings::VECTOR_TYPE_UINT8, similarity);
            UNIT_ASSERT_VALUES_EQUAL(posting, "__ydb_parent = 9223372036854775809, key = 1, data = one\n"
                                            "__ydb_parent = 9223372036854775809, key = 2, data = two\n"
                                            "__ydb_parent = 9223372036854775809, key = 3, data = three\n"
                                            "__ydb_parent = 9223372036854775809, key = 4, data = four\n"
                                            "__ydb_parent = 9223372036854775809, key = 5, data = five\n");
            recreate();
        }
    }

    Y_UNIT_TEST(MainToPostingWithOverlap) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root");

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        InitRoot(server, sender);

        TShardedTableOptions options;
        options.EnableOutOfOrder(true); // TODO(mbkkt) what is it?
        options.Shards(1);
        CreateMainTable(server, sender, options);

        // Upsert some initial values
        ExecSQL(server, sender, MainTableForOverlap);

        auto create = [&] { CreatePostingTable(server, sender, options); };
        create();

        auto similarity = VectorIndexSettings::DISTANCE_COSINE;
        {
            std::vector<TString> level = {
                "\x10\x80\x02",
                "\x80\x10\x02",
                "\x0E\x0E\x02",
            };
            auto posting = DoReshuffleKMeans(server, sender, 0, level,
                NKikimrTxDataShard::EKMeansState::UPLOAD_MAIN_TO_POSTING,
                VectorIndexSettings::VECTOR_TYPE_UINT8, similarity, 2);
            UNIT_ASSERT_VALUES_EQUAL(posting,
                "__ydb_parent = 9223372036854775809, key = 1, data = one\n"
                "__ydb_parent = 9223372036854775809, key = 4, data = four\n"
                "__ydb_parent = 9223372036854775809, key = 5, data = five\n"
                "__ydb_parent = 9223372036854775809, key = 11, data = ffff\n"
                "__ydb_parent = 9223372036854775810, key = 2, data = two\n"
                "__ydb_parent = 9223372036854775810, key = 6, data = aaa\n"
                "__ydb_parent = 9223372036854775810, key = 7, data = bbbb\n"
                "__ydb_parent = 9223372036854775810, key = 10, data = eee\n"
                "__ydb_parent = 9223372036854775811, key = 3, data = three\n"
                "__ydb_parent = 9223372036854775811, key = 8, data = ccccc\n"
                "__ydb_parent = 9223372036854775811, key = 9, data = dddd\n"
                "__ydb_parent = 9223372036854775811, key = 10, data = eee\n"
                "__ydb_parent = 9223372036854775811, key = 11, data = ffff\n"
                "__ydb_parent = 9223372036854775811, key = 12, data = ggggg\n"
                "__ydb_parent = 9223372036854775811, key = 13, data = hhhh\n");
        }
    }

    Y_UNIT_TEST(MainToBuild) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root");

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        InitRoot(server, sender);

        TShardedTableOptions options;
        options.EnableOutOfOrder(true); // TODO(mbkkt) what is it?
        options.Shards(1);
        CreateMainTable(server, sender, options);

        // Upsert some initial values
        ExecSQL(server, sender,
                R"(
        UPSERT INTO `/Root/table-main`
            (key, embedding, data)
        VALUES )"
                "(1, \"\x30\x30\2\", \"one\"),"
                "(2, \"\x31\x31\2\", \"two\"),"
                "(3, \"\x32\x32\2\", \"three\"),"
                "(4, \"\x65\x65\2\", \"four\"),"
                "(5, \"\x75\x75\2\", \"five\");");

        auto create = [&] { CreateBuildTable(server, sender, options, "table-posting"); };
        create();
        auto recreate = [&] {
            DropTable(server, sender, "table-posting");
            create();
        };

        for (auto distance : {VectorIndexSettings::DISTANCE_MANHATTAN, VectorIndexSettings::DISTANCE_EUCLIDEAN}) {
            std::vector<TString> level = {
                "mm\2",
                "11\2",
            };
            auto posting = DoReshuffleKMeans(server, sender, 0, level,
                                             NKikimrTxDataShard::EKMeansState::UPLOAD_MAIN_TO_BUILD,
                                             VectorIndexSettings::VECTOR_TYPE_UINT8, distance);
            UNIT_ASSERT_VALUES_EQUAL(posting, "__ydb_parent = 1, key = 4, embedding = \x65\x65\2, data = four\n"
                                              "__ydb_parent = 1, key = 5, embedding = \x75\x75\2, data = five\n"
                                              "__ydb_parent = 2, key = 1, embedding = \x30\x30\2, data = one\n"
                                              "__ydb_parent = 2, key = 2, embedding = \x31\x31\2, data = two\n"
                                              "__ydb_parent = 2, key = 3, embedding = \x32\x32\2, data = three\n");
            recreate();
        }
        for (auto distance : {VectorIndexSettings::DISTANCE_MANHATTAN, VectorIndexSettings::DISTANCE_EUCLIDEAN}) {
            std::vector<TString> level = {
                "11\2",
                "mm\2",
            };
            auto posting = DoReshuffleKMeans(server, sender, 0, level,
                                             NKikimrTxDataShard::EKMeansState::UPLOAD_MAIN_TO_BUILD,
                                             VectorIndexSettings::VECTOR_TYPE_UINT8, distance);
            UNIT_ASSERT_VALUES_EQUAL(posting, "__ydb_parent = 1, key = 1, embedding = \x30\x30\2, data = one\n"
                                              "__ydb_parent = 1, key = 2, embedding = \x31\x31\2, data = two\n"
                                              "__ydb_parent = 1, key = 3, embedding = \x32\x32\2, data = three\n"
                                              "__ydb_parent = 2, key = 4, embedding = \x65\x65\2, data = four\n"
                                              "__ydb_parent = 2, key = 5, embedding = \x75\x75\2, data = five\n");
            recreate();
        }
        for (auto similarity : {VectorIndexSettings::SIMILARITY_INNER_PRODUCT, VectorIndexSettings::SIMILARITY_COSINE,
                                VectorIndexSettings::DISTANCE_COSINE})
        {
            std::vector<TString> level = {
                "II\2",
            };
            auto posting = DoReshuffleKMeans(server, sender, 0, level,
                                             NKikimrTxDataShard::EKMeansState::UPLOAD_MAIN_TO_BUILD,
                                             VectorIndexSettings::VECTOR_TYPE_UINT8, similarity);
            UNIT_ASSERT_VALUES_EQUAL(posting, "__ydb_parent = 1, key = 1, embedding = \x30\x30\2, data = one\n"
                                              "__ydb_parent = 1, key = 2, embedding = \x31\x31\2, data = two\n"
                                              "__ydb_parent = 1, key = 3, embedding = \x32\x32\2, data = three\n"
                                              "__ydb_parent = 1, key = 4, embedding = \x65\x65\2, data = four\n"
                                              "__ydb_parent = 1, key = 5, embedding = \x75\x75\2, data = five\n");
            recreate();
        }
    }

    Y_UNIT_TEST(MainToBuildWithOverlap) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root");

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        InitRoot(server, sender);

        TShardedTableOptions options;
        options.EnableOutOfOrder(true); // TODO(mbkkt) what is it?
        options.Shards(1);
        CreateMainTable(server, sender, options);

        // Upsert some initial values
        ExecSQL(server, sender, MainTableForOverlap);

        auto create = [&] { CreateBuildTableWithForeignOut(server, sender, options, "table-posting"); };
        create();

        auto similarity = VectorIndexSettings::DISTANCE_COSINE;
        {
            std::vector<TString> level = {
                "\x10\x80\x02",
                "\x80\x10\x02",
                "\x0E\x0E\x02",
            };
            auto posting = DoReshuffleKMeans(server, sender, 0, level,
                NKikimrTxDataShard::EKMeansState::UPLOAD_MAIN_TO_BUILD,
                VectorIndexSettings::VECTOR_TYPE_UINT8, similarity, 2);
            UNIT_ASSERT_VALUES_EQUAL(posting,
                "key = 1, __ydb_parent = 1, __ydb_foreign = 0, __ydb_distance = 0, embedding = \x10\x80\x02, data = one\n"
                "key = 2, __ydb_parent = 2, __ydb_foreign = 0, __ydb_distance = 0, embedding = \x80\x10\x02, data = two\n"
                "key = 3, __ydb_parent = 3, __ydb_foreign = 0, __ydb_distance = 0, embedding = \x10\x10\x02, data = three\n"
                "key = 4, __ydb_parent = 1, __ydb_foreign = 0, __ydb_distance = 2.226386727e-05, embedding = \x11\x81\x02, data = four\n"
                "key = 5, __ydb_parent = 1, __ydb_foreign = 0, __ydb_distance = 2.952767713e-05, embedding = \x11\x80\x02, data = five\n"
                "key = 6, __ydb_parent = 2, __ydb_foreign = 0, __ydb_distance = 2.226386727e-05, embedding = \x81\x11\x02, data = aaa\n"
                "key = 7, __ydb_parent = 2, __ydb_foreign = 0, __ydb_distance = 4.552470524e-07, embedding = \x81\x10\x02, data = bbbb\n"
                "key = 8, __ydb_parent = 3, __ydb_foreign = 0, __ydb_distance = 0.0004588208546, embedding = \x11\x10\x02, data = ccccc\n"
                "key = 9, __ydb_parent = 3, __ydb_foreign = 0, __ydb_distance = 0.0004588208546, embedding = \x10\x11\x02, data = dddd\n"
                "key = 10, __ydb_parent = 2, __ydb_foreign = 1, __ydb_distance = 0.06500247368, embedding = \x11\x09\x02, data = eee\n"
                "key = 10, __ydb_parent = 3, __ydb_foreign = 0, __ydb_distance = 0.04422099128, embedding = \x11\x09\x02, data = eee\n"
                "key = 11, __ydb_parent = 1, __ydb_foreign = 1, __ydb_distance = 0.06500247368, embedding = \x09\x11\x02, data = ffff\n"
                "key = 11, __ydb_parent = 3, __ydb_foreign = 0, __ydb_distance = 0.04422099128, embedding = \x09\x11\x02, data = ffff\n"
                "key = 12, __ydb_parent = 3, __ydb_foreign = 0, __ydb_distance = 0, embedding = \x09\x09\x02, data = ggggg\n"
                "key = 13, __ydb_parent = 3, __ydb_foreign = 0, __ydb_distance = 0, embedding = \x11\x11\x02, data = hhhh\n");
        }
    }

    Y_UNIT_TEST(BuildToPosting) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root");

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        InitRoot(server, sender);

        TShardedTableOptions options;
        options.EnableOutOfOrder(true); // TODO(mbkkt) what is it?
        options.Shards(1);

        CreateBuildTable(server, sender, options, "table-main");
        // Upsert some initial values
        ExecSQL(server, sender,
                R"(
        UPSERT INTO `/Root/table-main`
            (__ydb_parent, key, embedding, data)
        VALUES )"
                "(39, 1, \"\x30\x30\2\", \"one\"),"
                "(40, 1, \"\x30\x30\2\", \"one\"),"
                "(40, 2, \"\x31\x31\2\", \"two\"),"
                "(40, 3, \"\x32\x32\2\", \"three\"),"
                "(40, 4, \"\x65\x65\2\", \"four\"),"
                "(40, 5, \"\x75\x75\2\", \"five\"),"
                "(41, 5, \"\x75\x75\2\", \"five\");");

        auto create = [&] { CreatePostingTable(server, sender, options); };
        create();
        auto recreate = [&] {
            DropTable(server, sender, "table-posting");
            create();
        };

        for (auto distance : {VectorIndexSettings::DISTANCE_MANHATTAN, VectorIndexSettings::DISTANCE_EUCLIDEAN}) {
            std::vector<TString> level = {
                "mm\2",
                "11\2",
            };
            auto posting = DoReshuffleKMeans(server, sender, 40, level,
                                            NKikimrTxDataShard::EKMeansState::UPLOAD_BUILD_TO_POSTING,
                                            VectorIndexSettings::VECTOR_TYPE_UINT8, distance);
            UNIT_ASSERT_VALUES_EQUAL(posting, "__ydb_parent = 9223372036854775849, key = 4, data = four\n"
                                            "__ydb_parent = 9223372036854775849, key = 5, data = five\n"
                                            "__ydb_parent = 9223372036854775850, key = 1, data = one\n"
                                            "__ydb_parent = 9223372036854775850, key = 2, data = two\n"
                                            "__ydb_parent = 9223372036854775850, key = 3, data = three\n");
            recreate();
        }
        for (auto distance : {VectorIndexSettings::DISTANCE_MANHATTAN, VectorIndexSettings::DISTANCE_EUCLIDEAN}) {
            std::vector<TString> level = {
                "11\2",
                "mm\2",
            };
            auto posting = DoReshuffleKMeans(server, sender, 40, level,
                                            NKikimrTxDataShard::EKMeansState::UPLOAD_BUILD_TO_POSTING,
                                            VectorIndexSettings::VECTOR_TYPE_UINT8, distance);
            UNIT_ASSERT_VALUES_EQUAL(posting, "__ydb_parent = 9223372036854775849, key = 1, data = one\n"
                                            "__ydb_parent = 9223372036854775849, key = 2, data = two\n"
                                            "__ydb_parent = 9223372036854775849, key = 3, data = three\n"
                                            "__ydb_parent = 9223372036854775850, key = 4, data = four\n"
                                            "__ydb_parent = 9223372036854775850, key = 5, data = five\n");
            recreate();
        }
        for (auto similarity : {VectorIndexSettings::SIMILARITY_INNER_PRODUCT, VectorIndexSettings::SIMILARITY_COSINE,
                                VectorIndexSettings::DISTANCE_COSINE})
        {
            std::vector<TString> level = {
                "II\2",
            };
            auto posting = DoReshuffleKMeans(server, sender, 40, level,
                                            NKikimrTxDataShard::EKMeansState::UPLOAD_BUILD_TO_POSTING,
                                            VectorIndexSettings::VECTOR_TYPE_UINT8, similarity);
            UNIT_ASSERT_VALUES_EQUAL(posting, "__ydb_parent = 9223372036854775849, key = 1, data = one\n"
                                            "__ydb_parent = 9223372036854775849, key = 2, data = two\n"
                                            "__ydb_parent = 9223372036854775849, key = 3, data = three\n"
                                            "__ydb_parent = 9223372036854775849, key = 4, data = four\n"
                                            "__ydb_parent = 9223372036854775849, key = 5, data = five\n");
            recreate();
        }
    }

    Y_UNIT_TEST(BuildToBuild) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root");

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        InitRoot(server, sender);

        TShardedTableOptions options;
        options.EnableOutOfOrder(true); // TODO(mbkkt) what is it?
        options.Shards(1);

        CreateBuildTable(server, sender, options, "table-main");
        // Upsert some initial values
        ExecSQL(server, sender,
                R"(
        UPSERT INTO `/Root/table-main`
            (__ydb_parent, key, embedding, data)
        VALUES )"
                "(39, 1, \"\x30\x30\2\", \"one\"),"
                "(40, 1, \"\x30\x30\2\", \"one\"),"
                "(40, 2, \"\x31\x31\2\", \"two\"),"
                "(40, 3, \"\x32\x32\2\", \"three\"),"
                "(40, 4, \"\x65\x65\2\", \"four\"),"
                "(40, 5, \"\x75\x75\2\", \"five\"),"
                "(41, 5, \"\x75\x75\2\", \"five\");");

        auto create = [&] { CreateBuildTable(server, sender, options, "table-posting"); };
        create();
        auto recreate = [&] {
            DropTable(server, sender, "table-posting");
            create();
        };

        for (auto distance : {VectorIndexSettings::DISTANCE_MANHATTAN, VectorIndexSettings::DISTANCE_EUCLIDEAN}) {
            std::vector<TString> level = {
                "mm\2",
                "11\2",
            };
            auto posting = DoReshuffleKMeans(server, sender, 40, level,
                                             NKikimrTxDataShard::EKMeansState::UPLOAD_BUILD_TO_BUILD,
                                             VectorIndexSettings::VECTOR_TYPE_UINT8, distance);
            UNIT_ASSERT_VALUES_EQUAL(posting, "__ydb_parent = 41, key = 4, embedding = \x65\x65\2, data = four\n"
                                              "__ydb_parent = 41, key = 5, embedding = \x75\x75\2, data = five\n"
                                              "__ydb_parent = 42, key = 1, embedding = \x30\x30\2, data = one\n"
                                              "__ydb_parent = 42, key = 2, embedding = \x31\x31\2, data = two\n"
                                              "__ydb_parent = 42, key = 3, embedding = \x32\x32\2, data = three\n");
            recreate();
        }
        for (auto distance : {VectorIndexSettings::DISTANCE_MANHATTAN, VectorIndexSettings::DISTANCE_EUCLIDEAN}) {
            std::vector<TString> level = {
                "11\2",
                "mm\2",
            };
            auto posting = DoReshuffleKMeans(server, sender, 40, level,
                                             NKikimrTxDataShard::EKMeansState::UPLOAD_BUILD_TO_BUILD,
                                             VectorIndexSettings::VECTOR_TYPE_UINT8, distance);
            UNIT_ASSERT_VALUES_EQUAL(posting, "__ydb_parent = 41, key = 1, embedding = \x30\x30\2, data = one\n"
                                              "__ydb_parent = 41, key = 2, embedding = \x31\x31\2, data = two\n"
                                              "__ydb_parent = 41, key = 3, embedding = \x32\x32\2, data = three\n"
                                              "__ydb_parent = 42, key = 4, embedding = \x65\x65\2, data = four\n"
                                              "__ydb_parent = 42, key = 5, embedding = \x75\x75\2, data = five\n");
            recreate();
        }
        for (auto similarity : {VectorIndexSettings::SIMILARITY_INNER_PRODUCT, VectorIndexSettings::SIMILARITY_COSINE,
                                VectorIndexSettings::DISTANCE_COSINE})
        {
            std::vector<TString> level = {
                "II\2",
            };
            auto posting = DoReshuffleKMeans(server, sender, 40, level,
                                             NKikimrTxDataShard::EKMeansState::UPLOAD_BUILD_TO_BUILD,
                                             VectorIndexSettings::VECTOR_TYPE_UINT8, similarity);
            UNIT_ASSERT_VALUES_EQUAL(posting, "__ydb_parent = 41, key = 1, embedding = \x30\x30\2, data = one\n"
                                              "__ydb_parent = 41, key = 2, embedding = \x31\x31\2, data = two\n"
                                              "__ydb_parent = 41, key = 3, embedding = \x32\x32\2, data = three\n"
                                              "__ydb_parent = 41, key = 4, embedding = \x65\x65\2, data = four\n"
                                              "__ydb_parent = 41, key = 5, embedding = \x75\x75\2, data = five\n");
            recreate();
        }
    }

    Y_UNIT_TEST (BuildToBuildWithOverlap) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root");

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        InitRoot(server, sender);

        TShardedTableOptions options;
        options.EnableOutOfOrder(true); // TODO(mbkkt) what is it?
        options.Shards(1);

        CreateBuildTableWithForeignIn(server, sender, options, "table-main");
        // Upsert some initial values
        ExecSQL(server, sender, BuildTableWithOverlapIn);

        auto create = [&] {
            CreateLevelTable(server, sender, options);
            CreateBuildTableWithForeignOut(server, sender, options, "table-posting");
        };
        create();

        auto similarity = VectorIndexSettings::DISTANCE_COSINE;
        std::vector<TString> level = {
            "\x0e\x35\x02",
            "\x64\x0e\x02",
        };
        auto posting = DoReshuffleKMeans(server, sender, 40, level,
            NKikimrTxDataShard::EKMeansState::UPLOAD_BUILD_TO_BUILD,
            VectorIndexSettings::VECTOR_TYPE_UINT8, similarity, 2);
        UNIT_ASSERT_VALUES_EQUAL(posting, BuildToBuildWithOverlapOutReshuffle);
    }

    Y_UNIT_TEST(MainToPostingWithKeyRange) {
        // Verify that specifying a KeyRange in the request causes only the rows
        // after the given key to be scanned and uploaded.
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root");

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        InitRoot(server, sender);

        TShardedTableOptions options;
        options.EnableOutOfOrder(true);
        options.Shards(1);
        CreateMainTable(server, sender, options);

        ExecSQL(server, sender,
            R"(UPSERT INTO `/Root/table-main` (key, embedding, data) VALUES )"
            "(1, \"mm\2\", \"one\"),"
            "(2, \"mm\2\", \"two\"),"
            "(3, \"mm\2\", \"three\"),"
            "(4, \"11\2\", \"four\"),"
            "(5, \"11\2\", \"five\");");

        auto create = [&] { CreatePostingTable(server, sender, options); };
        create();
        auto recreate = [&] {
            DropTable(server, sender, "table-posting");
            create();
        };

        std::vector<TString> level = {"mm\2", "11\2"};

        // Full scan: all 5 rows
        auto fullPosting = DoReshuffleKMeans(server, sender, 0, level,
            NKikimrTxDataShard::EKMeansState::UPLOAD_MAIN_TO_POSTING,
            VectorIndexSettings::VECTOR_TYPE_UINT8, VectorIndexSettings::DISTANCE_COSINE);
        recreate();

        // Resume scan starting strictly after key=2 (exclusive lower bound).
        // Only rows 3,4,5 should be processed.
        TCell fromCell = TCell::Make(ui32(2));
        TSerializedTableRange resumeRange{TArrayRef<const TCell>{&fromCell, 1}, false, {}, false};
        auto resumedPosting = DoReshuffleKMeans(server, sender, 0, level,
            NKikimrTxDataShard::EKMeansState::UPLOAD_MAIN_TO_POSTING,
            VectorIndexSettings::VECTOR_TYPE_UINT8, VectorIndexSettings::DISTANCE_COSINE,
            0 /*overlapClusters*/, 50000, resumeRange);

        // Full scan contains rows 1..5; resumed scan skips rows 1 and 2.
        UNIT_ASSERT(resumedPosting.size() < fullPosting.size());
        UNIT_ASSERT(!resumedPosting.Contains("key = 1,"));
        UNIT_ASSERT(!resumedPosting.Contains("key = 2,"));
        UNIT_ASSERT(resumedPosting.Contains("key = 3,"));
        UNIT_ASSERT(resumedPosting.Contains("key = 4,"));
        UNIT_ASSERT(resumedPosting.Contains("key = 5,"));
    }

    Y_UNIT_TEST(MainToPostingLastKeyAckInProgress) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        InitRoot(server, sender);

        TShardedTableOptions options;
        options.EnableOutOfOrder(true);
        options.Shards(1);
        CreateMainTable(server, sender, options);

        ExecSQL(server, sender,
            R"(UPSERT INTO `/Root/table-main` (key, embedding, data) VALUES )"
            "(1, \"mm\2\", \"one\"),"
            "(2, \"mm\2\", \"two\"),"
            "(3, \"mm\2\", \"three\"),"
            "(4, \"11\2\", \"four\"),"
            "(5, \"11\2\", \"five\");");

        CreatePostingTable(server, sender, options);

        constexpr ui32 overlapClusters = 2;
        const std::vector<TString> level(overlapClusters, "mm\2");
        auto scan = runtime.AddObserver<TEvDataShard::TEvReshuffleKMeansRequest>([](const auto& ev) {
            ev->Get()->Record.MutableScanSettings()->SetMaxBatchBytes(40);
        });
        size_t acknowledged = 0;
        auto uploads = runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([](const auto& ev) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.RowsSize(), 1);
        });
        auto uploadAck = runtime.AddObserver<TEvTxUserProxy::TEvUploadRowsResponse>([&](const auto& ev) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, Ydb::StatusIds::SUCCESS);
            ++acknowledged;
        });
        auto progress = runtime.AddObserver<TEvDataShard::TEvReshuffleKMeansResponse>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetStatus() == NKikimrIndexBuilder::IN_PROGRESS) {
                // Each source row needs two acknowledged batches before it is safe to resume past it.
                const TSerializedCellVec key(record.GetLastKeyAck());
                UNIT_ASSERT_GE(acknowledged, overlapClusters * key.GetCells().front().AsValue<ui32>());
            }
        });

        TVector<TString> inProgressKeys;
        const TString lastKeyAck = DoReshuffleKMeansCollectProgress(server, sender, 0, level,
            NKikimrTxDataShard::EKMeansState::UPLOAD_MAIN_TO_POSTING,
            VectorIndexSettings::VECTOR_TYPE_UINT8, VectorIndexSettings::DISTANCE_COSINE,
            50000 /*maxBatchRows*/, inProgressKeys, 1 /*maxCheckpointBytes*/, overlapClusters);

        UNIT_ASSERT_VALUES_EQUAL(acknowledged, 5 * overlapClusters);
        UNIT_ASSERT_VALUES_EQUAL(inProgressKeys.size(), 4);
        for (ui32 i = 0; i < inProgressKeys.size(); ++i) {
            const TSerializedCellVec key(inProgressKeys[i]);
            UNIT_ASSERT_VALUES_EQUAL(key.GetCells().front().AsValue<ui32>(), i + 1);
        }
        UNIT_ASSERT_VALUES_EQUAL(lastKeyAck, inProgressKeys.back());
    }

    Y_UNIT_TEST(OverlapPostingsResumeInBatches) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false);
        Tests::TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);
        CreateMainTable(server, sender, TShardedTableOptions().Shards(1));
        CreatePostingTable(server, sender, TShardedTableOptions().Shards(1));
        ExecSQL(server, sender,
            R"(UPSERT INTO `/Root/table-main` (key, embedding, data) VALUES (1, "mm\x02", "one");)");

        constexpr ui32 clusters = 6;
        THashSet<ui64> parents;
        size_t acknowledged = 0;
        auto upload = runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.RowsSize(), 1);
            const TSerializedCellVec key(record.GetRows(0).GetKeyColumns());
            UNIT_ASSERT(parents.insert(key.GetCells().at(0).AsValue<ui64>()).second);
        });
        auto uploadAck = runtime.AddObserver<TEvTxUserProxy::TEvUploadRowsResponse>([&](const auto& ev) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, Ydb::StatusIds::SUCCESS);
            ++acknowledged;
        });
        auto progress = runtime.AddObserver<TEvDataShard::TEvReshuffleKMeansResponse>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetStatus() == NKikimrIndexBuilder::IN_PROGRESS || record.GetStatus() == NKikimrIndexBuilder::DONE) {
                UNIT_ASSERT_VALUES_EQUAL(acknowledged, clusters);
            }
            if (record.GetStatus() == NKikimrIndexBuilder::DONE) {
                UNIT_ASSERT_VALUES_EQUAL(record.GetMeteringStats().GetReadRows(), 1);
            }
        });

        TVector<TString> inProgressKeys;
        DoReshuffleKMeansCollectProgress(server, sender, 0, std::vector<TString>(clusters, "mm\2"),
            NKikimrTxDataShard::UPLOAD_MAIN_TO_POSTING,
            VectorIndexSettings::VECTOR_TYPE_UINT8, VectorIndexSettings::DISTANCE_COSINE,
            0 /*maxBatchRows*/, inProgressKeys, 1 /*maxCheckpointBytes*/, clusters);
        UNIT_ASSERT_VALUES_EQUAL(parents.size(), clusters);
        UNIT_ASSERT_VALUES_EQUAL(acknowledged, clusters);
    }

    Y_UNIT_TEST(MainToPostingResumeFromLastKeyAck) {
        // Run a scan, capture its LastKeyAck, then run another scan starting
        // from that key and verify the two partial scans together equal a full scan.
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root");

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        InitRoot(server, sender);

        TShardedTableOptions options;
        options.EnableOutOfOrder(true);
        options.Shards(1);
        CreateMainTable(server, sender, options);

        ExecSQL(server, sender,
            R"(UPSERT INTO `/Root/table-main` (key, embedding, data) VALUES )"
            "(1, \"mm\2\", \"one\"),"
            "(2, \"mm\2\", \"two\"),"
            "(3, \"mm\2\", \"three\"),"
            "(4, \"11\2\", \"four\"),"
            "(5, \"11\2\", \"five\");");

        auto create = [&] { CreatePostingTable(server, sender, options); };
        create();
        auto recreate = [&] {
            DropTable(server, sender, "table-posting");
            create();
        };

        std::vector<TString> level = {"mm\2", "11\2"};

        // First pass: scan rows 1..3 only (stop after key=3 by using KeyRange to+inclusive).
        TCell toCell = TCell::Make(ui32(3));
        TSerializedTableRange firstRange{{}, true, TArrayRef<const TCell>{&toCell, 1}, true};
        auto firstPosting = DoReshuffleKMeans(server, sender, 0, level,
            NKikimrTxDataShard::EKMeansState::UPLOAD_MAIN_TO_POSTING,
            VectorIndexSettings::VECTOR_TYPE_UINT8, VectorIndexSettings::DISTANCE_COSINE,
            0, 50000, firstRange);
        recreate();

        // Second pass: resume from key=3 (exclusive lower bound) to scan rows 4..5.
        TCell fromCell = TCell::Make(ui32(3));
        TSerializedTableRange secondRange{TArrayRef<const TCell>{&fromCell, 1}, false, {}, false};
        auto secondPosting = DoReshuffleKMeans(server, sender, 0, level,
            NKikimrTxDataShard::EKMeansState::UPLOAD_MAIN_TO_POSTING,
            VectorIndexSettings::VECTOR_TYPE_UINT8, VectorIndexSettings::DISTANCE_COSINE,
            0, 50000, secondRange);

        UNIT_ASSERT(firstPosting.Contains("key = 1,"));
        UNIT_ASSERT(firstPosting.Contains("key = 2,"));
        UNIT_ASSERT(firstPosting.Contains("key = 3,"));
        UNIT_ASSERT(!firstPosting.Contains("key = 4,"));
        UNIT_ASSERT(!firstPosting.Contains("key = 5,"));

        UNIT_ASSERT(!secondPosting.Contains("key = 1,"));
        UNIT_ASSERT(!secondPosting.Contains("key = 2,"));
        UNIT_ASSERT(!secondPosting.Contains("key = 3,"));
        UNIT_ASSERT(secondPosting.Contains("key = 4,"));
        UNIT_ASSERT(secondPosting.Contains("key = 5,"));
    }

    Y_UNIT_TEST(DimensionMismatchError) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root");

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        InitRoot(server, sender);

        TShardedTableOptions options;
        options.EnableOutOfOrder(true);
        options.Shards(1);
        CreateMainTable(server, sender, options);
        CreatePostingTable(server, sender, options);

        // 2 valid rows, 1 invalid row with wrong dimension
        ExecSQL(server, sender,
            R"(UPSERT INTO `/Root/table-main` (key, embedding, data) VALUES )"
            "(1, \"\x30\x30\2\", \"one\"),"
            "(2, \"\x31\x31\2\", \"two\"),"
            "(3, \"\x30\x30\x30\2\", \"three\");");

        auto id = sId.fetch_add(1, std::memory_order_relaxed);
        auto snapshot = CreateVolatileSnapshot(server, {kMainTable});
        auto datashards = GetTableShards(server, sender, kMainTable);
        TTableId tableId = ResolveTableId(server, sender, kMainTable);
        auto tid = datashards[0];

        auto ev = std::make_unique<TEvDataShard::TEvReshuffleKMeansRequest>();
        auto& rec = ev->Record;
        rec.SetId(1);
        rec.SetSeqNoGeneration(id);
        rec.SetSeqNoRound(1);
        rec.SetTabletId(tid);
        tableId.PathId.ToProto(rec.MutablePathId());
        rec.SetSnapshotTxId(snapshot.TxId);
        rec.SetSnapshotStep(snapshot.Step);

        VectorIndexSettings settings;
        settings.set_vector_dimension(2);
        settings.set_vector_type(VectorIndexSettings::VECTOR_TYPE_UINT8);
        settings.set_metric(VectorIndexSettings::DISTANCE_COSINE);
        *rec.MutableSettings() = settings;

        rec.SetUpload(NKikimrTxDataShard::EKMeansState::UPLOAD_MAIN_TO_POSTING);
        rec.AddClusters("\x30\x30\2");
        rec.AddClusters("\x31\x31\2");
        rec.SetParent(0);
        rec.SetChild(1);
        rec.SetEmbeddingColumn("embedding");
        rec.AddDataColumns("data");
        rec.SetDatabaseName(kDatabaseName);
        rec.SetOutputName(kPostingTable);

        runtime.SendToPipe(tid, sender, ev.release(), 0, GetPipeConfigWithRetries());

        TAutoPtr<IEventHandle> handle;
        auto reply = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvReshuffleKMeansResponse>(handle);

        UNIT_ASSERT_EQUAL(reply->Record.GetStatus(), NKikimrIndexBuilder::EBuildStatus::BUILD_ERROR);

        NYql::TIssues issues;
        NYql::IssuesFromMessage(reply->Record.GetIssues(), issues);
        TString issuesStr = issues.ToOneLineString();
        UNIT_ASSERT_STRING_CONTAINS(issuesStr, "Vector dimension mismatch");
    }

    Y_UNIT_TEST(NullEmbedding) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root");

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        InitRoot(server, sender);

        TShardedTableOptions options;
        options.EnableOutOfOrder(true);
        options.Shards(1);
        CreateMainTable(server, sender, options);
        CreatePostingTable(server, sender, options);

        // 2 valid rows, 1 row with NULL embedding (column omitted)
        ExecSQL(server, sender,
            R"(UPSERT INTO `/Root/table-main` (key, embedding, data) VALUES )"
            "(1, \"\x30\x30\2\", \"one\"),"
            "(2, \"\x31\x31\2\", \"two\");");
        ExecSQL(server, sender,
            R"(UPSERT INTO `/Root/table-main` (key, data) VALUES )"
            "(3, \"null_embed\");");

        std::vector<TString> level = { "\x30\x30\2", "\x31\x31\2" };
        auto posting = DoReshuffleKMeans(server, sender, 0, level,
            NKikimrTxDataShard::EKMeansState::UPLOAD_MAIN_TO_POSTING,
            VectorIndexSettings::VECTOR_TYPE_UINT8, VectorIndexSettings::DISTANCE_COSINE);

        // Valid rows should be in posting, null embedding row should be skipped
        UNIT_ASSERT(posting.Contains("key = 1,"));
        UNIT_ASSERT(posting.Contains("key = 2,"));
        UNIT_ASSERT(!posting.Contains("key = 3,"));
    }
}

}
