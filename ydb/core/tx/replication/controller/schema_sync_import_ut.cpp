#include "schema_sync_ut_env.h"

#include <ydb/core/tablet/resource_broker.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/tx/replication/ut_helpers/test_topic.h>
#include <ydb/core/wrappers/ut_helpers/s3_mock.h>
#include <ydb/library/aws_init/aws.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/export/export.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/import/import.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/operation/operation.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/result/result.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>
#include <util/string/printf.h>

namespace NKikimr::NReplication::NController {

// S3 import (index population BUILD) into a followed source directory.
Y_UNIT_TEST_SUITE(SchemaSyncImport) {
    using namespace NResourceBroker;
    using TEnv = TSchemaSyncEnv::TEnv;

    constexpr ui64 Rows = 1000;

    enum class EJoin {
        Concurrent,
        BeforeTransfer,
        DuringIndexBuild,
        AfterImport,
    };

    // Takes the whole queue so no task of that type can start.
    struct TQueueHold {
        TEnv& Env;
        TActorId Edge;
        ui64 TaskId = 0;

        TQueueHold(TEnv& env, const TString& queueName, const TString& taskType)
            : Env(env)
        {
            auto& runtime = Env.GetRuntime();
            Edge = runtime.AllocateEdgeActor();
            runtime.Send(IEventHandle::New(MakeResourceBrokerID(), Edge, NActors::NewEvent<TEvResourceBroker::TEvConfigRequest>(queueName)));
            const auto queue = runtime.GrabEdgeEvent<TEvResourceBroker::TEvConfigResponse>(Edge)->Get()->QueueConfig;
            UNIT_ASSERT(queue && queue->GetLimit().HasCpu());
            runtime.Send(IEventHandle::New(MakeResourceBrokerID(), Edge, NActors::NewEvent<TEvResourceBroker::TEvSubmitTask>(
                "hold", NKikimr::NResourceBroker::TResourceValues{{queue->GetLimit().GetCpu(), 0}}, taskType, 0, nullptr)));
            TaskId = runtime.GrabEdgeEvent<TEvResourceBroker::TEvResourceAllocated>(Edge)->Get()->TaskId;
        }

        void Release() {
            Env.GetRuntime().Send(IEventHandle::New(MakeResourceBrokerID(), Edge, NActors::NewEvent<TEvResourceBroker::TEvFinishTask>(TaskId)));
        }
    };

    // -1 when the query keeps failing (e.g. a missing index).
    i64 Count(TEnv& env, const TString& from) {
        NYdb::NTable::TTableClient client(env.GetDriver());
        for (int attempt = 0; attempt < 10; ++attempt) {
            auto created = client.CreateSession().GetValueSync();
            if (!created.IsSuccess()) {
                Sleep(TDuration::MilliSeconds(200));
                continue;
            }
            auto session = created.GetSession();
            const auto result = session.ExecuteDataQuery(TStringBuilder() << "SELECT COUNT(*) FROM " << from << ";",
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
            if (result.IsSuccess()) {
                NYdb::TResultSetParser parser(result.GetResultSet(0));
                UNIT_ASSERT(parser.TryNextRow());
                return parser.ColumnParser(0).GetUint64();
            }
            Sleep(TDuration::MilliSeconds(200));
        }
        return -1;
    }

    bool HasTarget(TSchemaSyncEnv& env, const TString& srcPath) {
        const auto desc = env.Describe();
        for (const auto& target : desc.GetTargets()) {
            if (target.GetSrcPath() == srcPath) {
                return true;
            }
        }
        return false;
    }

    TString ObjectIssue(TSchemaSyncEnv& env, const TString& srcPath) {
        const auto desc = env.Describe();
        for (const auto& object : desc.GetSchemaSync().GetObjects()) {
            if (object.GetSrcPath() == srcPath) {
                return object.GetIssue();
            }
        }
        return {};
    }

    void Alter(TSchemaSyncEnv& env, const TString& settings) {
        env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
            << "` SET (" << settings << ");");
    }

    void WaitForOperation(TSchemaSyncEnv& env, NYdb::NOperation::TOperationClient& client, const NYdb::TOperation::TOperationId& id,
            const TString& what) {
        env.WaitFor([&] {
            const auto result = client.Get<NYdb::NImport::TImportFromS3Response>(id).GetValueSync();
            UNIT_ASSERT_C(result.Status().IsSuccess(), what << ": " << result.Status().GetIssues().ToString());
            return result.Ready();
        }, what, TDuration::Seconds(120));
    }

    void ExportToS3(TSchemaSyncEnv& env, ui16 port, const TString& sourcePath) {
        NYdb::NOperation::TOperationClient operations(env.Source.GetDriver());
        NYdb::NExport::TExportClient exportClient(env.Source.GetDriver());
        auto exportSettings = NYdb::NExport::TExportToS3Settings()
            .Endpoint(Sprintf("localhost:%u", port)).Scheme(NYdb::ES3Scheme::HTTP)
            .Bucket("bucket").AccessKey("key").SecretKey("secret");
        exportSettings.AppendItem({.Src = sourcePath, .Dst = "snap"});
        const auto exported = exportClient.ExportToS3(exportSettings).GetValueSync();
        UNIT_ASSERT_C(exported.Status().IsSuccess(), exported.Status().GetIssues().ToString());
        env.WaitFor([&] {
            const auto result = operations.Get<NYdb::NExport::TExportToS3Response>(exported.Id()).GetValueSync();
            UNIT_ASSERT_C(result.Status().IsSuccess(), "export: " << result.Status().GetIssues().ToString());
            return result.Ready();
        }, "export");
    }

    void Run(EJoin join, ui32 tables = 1) {
        InitAwsAPI();
        Y_DEFER { ShutdownAwsAPI(); };
        TPortManager ports;
        const auto port = ports.GetPort();
        NWrappers::NTestHelpers::TS3Mock s3({}, NWrappers::NTestHelpers::TS3Mock::TSettings(port));
        UNIT_ASSERT_C(s3.Start(), s3.GetError());
        TDataShardExportFactory exportFactory;

        auto flags = TSchemaSyncEnv::DefaultFlags();
        flags.FeatureFlags.SetEnableChangefeedsOnIndexTables(true);
        // A join between the restore and the index build sees the index later: under ROW it is left out without this flag.
        flags.FeatureFlags.SetEnableAsyncReplicationRowSyncIndex(join == EJoin::Concurrent);
        TSchemaSyncEnv env(true, flags);
        env.Source.GetRuntime().GetAppData().DataShardExportFactory = &exportFactory;
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");

        env.Exec(env.Source, R"(CREATE TABLE `/Root/orig` (key Uint32, v Uint32, PRIMARY KEY (key),
            INDEX by_v GLOBAL SYNC ON (v)) WITH (UNIFORM_PARTITIONS = 4);)");
        env.ExecData(env.Source, Sprintf(R"(
            $rows = ListMap(ListFromRange(0u, %luu), ($x) -> (AsStruct($x * 4000000u AS key, $x AS v)));
            UPSERT INTO `/Root/orig` SELECT * FROM AS_TABLE($rows);)", Rows));
        UNIT_ASSERT_VALUES_EQUAL(Count(env.Source, "`/Root/orig` VIEW by_v"), (i64)Rows);

        ExportToS3(env, port, "/Root/orig");

        if (join != EJoin::Concurrent) {
            Alter(env, "STATE = 'PAUSED'");
            env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        }
        std::optional<TQueueHold> hold;
        if (join == EJoin::BeforeTransfer) {
            hold.emplace(env.Source, "queue_restore", "restore");
        } else if (join == EJoin::DuringIndexBuild) {
            hold.emplace(env.Source, "queue_build_index", "build_index");
        }

        NYdb::NImport::TImportClient importClient(env.Source.GetDriver());
        auto importSettings = NYdb::NImport::TImportFromS3Settings()
            .Endpoint(Sprintf("localhost:%u", port)).Scheme(NYdb::ES3Scheme::HTTP)
            .Bucket("bucket").AccessKey("key").SecretKey("secret")
            .IndexPopulationMode(NYdb::NImport::EIndexPopulationMode::Build);
        TVector<TString> paths;
        for (ui32 i = 0; i < tables; ++i) {
            paths.push_back(Sprintf("/Root/src/t%03u", i + 42));
            importSettings.AppendItem({.Src = "snap", .Dst = paths.back()});
        }
        const auto imported = importClient.ImportFromS3(importSettings).GetValueSync();
        UNIT_ASSERT_C(imported.Status().IsSuccess(), imported.Status().GetIssues().ToString());

        if (join == EJoin::BeforeTransfer || join == EJoin::DuringIndexBuild) {
            env.WaitFor([&] {
                const auto desc = env.Source.GetDescription(paths[0]);
                return desc.GetPathDescription().HasTable()
                    && desc.GetPathDescription().GetTable().TableIndexesSize() == (join == EJoin::DuringIndexBuild ? 1 : 0);
            }, "imported table in the held phase");
            Alter(env, "STATE = 'STANDBY'");
            if (join == EJoin::BeforeTransfer) {
                env.WaitFor([&] { return HasTarget(env, paths[0]); }, "join in the held phase");
                env.WaitRound();
                env.WaitRound();
            } else {
                // The join is deferred while the source index builds.
                env.WaitFor([&] { return ObjectIssue(env, paths[0]).Contains("Waiting for source index build: by_v"); },
                    "deferred join in the held phase");
                env.WaitRound();
                env.WaitRound();
                const auto desc = env.Describe();
                UNIT_ASSERT_C(!HasTarget(env, paths[0]), desc.ShortDebugString());
                UNIT_ASSERT_STRING_CONTAINS(ObjectIssue(env, paths[0]), "Waiting for source index build: by_v");
            }
            hold->Release();
        }

        NYdb::NOperation::TOperationClient operations(env.Source.GetDriver());
        WaitForOperation(env, operations, imported.Id(), "import");
        const auto importResult = operations.Get<NYdb::NImport::TImportFromS3Response>(imported.Id()).GetValueSync();
        UNIT_ASSERT_C(importResult.Status().IsSuccess(), importResult.Status().GetIssues().ToString());

        if (join == EJoin::AfterImport) {
            Alter(env, "STATE = 'STANDBY'");
        }

        for (const auto& path : paths) {
            UNIT_ASSERT_VALUES_EQUAL(Count(env.Source, "`" + path + "`"), (i64)Rows);
            UNIT_ASSERT_VALUES_EQUAL(Count(env.Source, "`" + path + "` VIEW by_v"), (i64)Rows);
        }

        TString state;
        const auto deadline = TInstant::Now() + TDuration::Seconds(90);
        bool ok = false;
        while (!ok && TInstant::Now() < deadline) {
            ok = true;
            state.clear();
            for (const auto& path : paths) {
                const TString dst = "/Root/dst" + path.substr(TStringBuf("/Root/src").size());
                const auto main = Count(env.Destination, "`" + dst + "`");
                const auto impl = Count(env.Destination, "`" + dst + "/by_v/indexImplTable`");
                const auto view = Count(env.Destination, "`" + dst + "` VIEW by_v");
                state += Sprintf("%s main=%ld impl=%ld view=%ld; ", dst.c_str(), main, impl, view);
                ok = ok && main == (i64)Rows && impl == (i64)Rows && view == (i64)Rows;
            }
            if (!ok) {
                Sleep(TDuration::MilliSeconds(500));
            }
        }
        UNIT_ASSERT_C(ok, "destination short: " << state << " describe: " << env.Describe().ShortDebugString());
    }

    const TString SrcTopic = "/Root/src/topic";
    const TString DstTopic = "/Root/dst/topic";

    struct TTopicImportEnv: TSchemaSyncEnv {
        TTopicImportEnv()
            : TSchemaSyncEnv(false, TopicFlags(), {"CREATE TOPIC `/Root/src/topic`;"},
                "/Root/src", {}, "[::1]", "root@builtin", 0, 1,
                NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_IMPORT)
        {
            WaitFor([&] { return Describe().GetState().HasPaused(); }, "paused");
        }

        void StartAndWaitForStandby() {
            Alter(*this, "STATE = 'STANDBY'");
            WaitFor([&] {
                const auto replication = Describe();
                UNIT_ASSERT_C(!replication.GetState().HasError(), replication.ShortDebugString());
                return replication.GetState().HasStandBy();
            }, "standby");
        }

        void StartAndExpectError(const TString& reason) {
            Alter(*this, "STATE = 'STANDBY'");
            WaitFor([&] { return Describe().GetState().HasError(); }, "topic import error");
            UNIT_ASSERT_STRING_CONTAINS(Describe().GetState().GetError().ShortDebugString(), reason);
        }
    };

    Y_UNIT_TEST(BootstrapImportAttachesRestoredTopic) {
        InitAwsAPI();
        Y_DEFER { ShutdownAwsAPI(); };
        TPortManager ports;
        const auto port = ports.GetPort();
        NWrappers::NTestHelpers::TS3Mock s3({}, NWrappers::NTestHelpers::TS3Mock::TSettings(port));
        UNIT_ASSERT_C(s3.Start(), s3.GetError());

        TMirrorReaderFactory mirrorReader;
        TTopicImportEnv env;
        env.SetMirrorReaderFactory(mirrorReader);
        env.WriteTopic(env.Source, SrcTopic, {"before backup"});
        ExportToS3(env, port, SrcTopic);

        NYdb::NImport::TImportClient importClient(env.Destination.GetDriver());
        const auto imported = importClient.ImportFromS3(NYdb::NImport::TImportFromS3Settings()
            .Endpoint(Sprintf("localhost:%u", port)).Scheme(NYdb::ES3Scheme::HTTP)
            .Bucket("bucket").AccessKey("key").SecretKey("secret")
            .AppendItem({.Src = "snap", .Dst = DstTopic})).GetValueSync();
        UNIT_ASSERT_C(imported.Status().IsSuccess(), imported.Status().GetIssues().ToString());
        NYdb::NOperation::TOperationClient destinationOperations(env.Destination.GetDriver());
        WaitForOperation(env, destinationOperations, imported.Id(), "topic import");
        const auto importedPath = env.Destination.GetPathId(DstTopic);
        const auto restored = env.Destination.GetDescription(DstTopic);
        UNIT_ASSERT(restored.GetPathDescription().HasPersQueueGroup());
        UNIT_ASSERT(!restored.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig().HasReplicationSourceConsumer());

        env.StartAndWaitForStandby();
        env.WriteTopic(env.Source, SrcTopic, {"after standby"});
        const TVector<TString> expected{"before backup", "after standby"};
        UNIT_ASSERT_VALUES_EQUAL(env.ReadTopic(env.Destination, DstTopic, expected.size()), expected);
        UNIT_ASSERT_VALUES_EQUAL(env.Destination.GetPathId(DstTopic), importedPath);
    }

    Y_UNIT_TEST(BootstrapImportCreatesMissingTopic) {
        TMirrorReaderFactory mirrorReader;
        TTopicImportEnv env;
        env.SetMirrorReaderFactory(mirrorReader);
        UNIT_ASSERT_VALUES_EQUAL(env.Destination.GetDescription(DstTopic).GetSchemeStatus(),
            NKikimrScheme::StatusPathDoesNotExist);

        env.StartAndWaitForStandby();
        const TVector<TString> payloads{"without topic schema"};
        env.WriteTopic(env.Source, SrcTopic, payloads);
        UNIT_ASSERT_VALUES_EQUAL(env.ReadTopic(env.Destination, DstTopic, payloads.size()), payloads);
    }

    Y_UNIT_TEST(BootstrapImportRejectsIncompatibleTopic) {
        TTopicImportEnv env;
        env.CreateTopic(env.Destination, DstTopic, 2);
        const auto originalPath = env.Destination.GetPathId(DstTopic);

        env.StartAndExpectError("unexpected destination partition");

        UNIT_ASSERT_VALUES_EQUAL(env.Destination.GetPathId(DstTopic), originalPath);
        const auto desc = env.Destination.GetDescription(DstTopic);
        const auto& config = desc.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT(!config.HasReplicationSourceConsumer());
        UNIT_ASSERT(!config.GetPartitionConfig().HasMirrorFrom());
    }

    Y_UNIT_TEST(BootstrapImportPreservesForeignTopicOnCascade) {
        TTopicImportEnv env;
        env.Destination.RunCall([&] {
            auto topic = NTestHelpers::MakeTopicDescription({.Name = "dst/topic"});
            topic->MutablePQTabletConfig()->SetReplicationSourceConsumer("other-replication");
            UNIT_ASSERT_VALUES_EQUAL(env.Destination.CreateTopic("/Root", *topic), NMsgBusProxy::MSTATUS_OK);
        });
        const auto originalPath = env.Destination.GetPathId(DstTopic);

        env.StartAndExpectError("not created by this replication");
        env.Exec(env.Destination, "DROP ASYNC REPLICATION `/Root/replication` CASCADE;");

        UNIT_ASSERT_VALUES_EQUAL(env.Destination.GetPathId(DstTopic), originalPath);
        const auto desc = env.Destination.GetDescription(DstTopic);
        const auto& config = desc.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT_VALUES_EQUAL(config.GetReplicationSourceConsumer(), "other-replication");
        UNIT_ASSERT(!config.GetPartitionConfig().HasMirrorFrom());
    }

    Y_UNIT_TEST(Concurrent) {
        Run(EJoin::Concurrent, 8);
    }

    // YDBBUGS-1534: joined without the index, the destination got it READY from a later describe and stayed empty.
    Y_UNIT_TEST(JoinBeforeTransfer) {
        Run(EJoin::BeforeTransfer);
    }

    // Deferred until the source build is done, then joined with the index.
    Y_UNIT_TEST(JoinDuringIndexBuild) {
        Run(EJoin::DuringIndexBuild);
    }

    Y_UNIT_TEST(JoinAfterImport) {
        Run(EJoin::AfterImport);
    }
}

}
