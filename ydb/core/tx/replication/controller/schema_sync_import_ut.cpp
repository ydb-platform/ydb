#include "schema_sync_ut_env.h"

#include <ydb/core/tablet/resource_broker.h>
#include <ydb/core/testlib/basics/appdata.h>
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
            runtime.Send(IEventHandle::Create(MakeResourceBrokerID(), Edge, new TEvResourceBroker::TEvConfigRequest(queueName)));
            const auto queue = runtime.GrabEdgeEvent<TEvResourceBroker::TEvConfigResponse>(Edge)->Get()->QueueConfig;
            UNIT_ASSERT(queue && queue->GetLimit().HasCpu());
            runtime.Send(IEventHandle::Create(MakeResourceBrokerID(), Edge, new TEvResourceBroker::TEvSubmitTask(
                "hold", {{queue->GetLimit().GetCpu(), 0}}, taskType, 0, nullptr)));
            TaskId = runtime.GrabEdgeEvent<TEvResourceBroker::TEvResourceAllocated>(Edge)->Get()->TaskId;
        }

        void Release() {
            Env.GetRuntime().Send(IEventHandle::Create(MakeResourceBrokerID(), Edge, new TEvResourceBroker::TEvFinishTask(TaskId)));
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
        TSchemaSyncEnv env(true, flags);
        env.Source.GetRuntime().GetAppData().DataShardExportFactory = &exportFactory;
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");

        env.Exec(env.Source, R"(CREATE TABLE `/Root/orig` (key Uint32, v Uint32, PRIMARY KEY (key),
            INDEX by_v GLOBAL SYNC ON (v)) WITH (UNIFORM_PARTITIONS = 4);)");
        env.ExecData(env.Source, Sprintf(R"(
            $rows = ListMap(ListFromRange(0u, %luu), ($x) -> (AsStruct($x * 4000000u AS key, $x AS v)));
            UPSERT INTO `/Root/orig` SELECT * FROM AS_TABLE($rows);)", Rows));
        UNIT_ASSERT_VALUES_EQUAL(Count(env.Source, "`/Root/orig` VIEW by_v"), (i64)Rows);

        NYdb::NOperation::TOperationClient operations(env.Source.GetDriver());
        NYdb::NExport::TExportClient exportClient(env.Source.GetDriver());
        auto exportSettings = NYdb::NExport::TExportToS3Settings()
            .Endpoint(Sprintf("localhost:%u", port)).Scheme(NYdb::ES3Scheme::HTTP)
            .Bucket("bucket").AccessKey("key").SecretKey("secret");
        exportSettings.AppendItem({.Src = "/Root/orig", .Dst = "snap"});
        const auto exported = exportClient.ExportToS3(exportSettings).GetValueSync();
        UNIT_ASSERT_C(exported.Status().IsSuccess(), exported.Status().GetIssues().ToString());
        env.WaitFor([&] {
            const auto result = operations.Get<NYdb::NExport::TExportToS3Response>(exported.Id()).GetValueSync();
            UNIT_ASSERT_C(result.Status().IsSuccess(), "export: " << result.Status().GetIssues().ToString());
            return result.Ready();
        }, "export");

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
