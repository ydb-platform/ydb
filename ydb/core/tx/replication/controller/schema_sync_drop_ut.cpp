#include "schema_sync_ut_env.h"

#include <ydb/core/protos/replication.pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NReplication::NController {

namespace {

const TString CreateT = "CREATE TABLE `/Root/src/t` (key Uint32, value Utf8, PRIMARY KEY (key));";

bool DstExists(TSchemaSyncEnv& env, const TString& path) {
    return env.Destination.GetDescription(path).GetSchemeStatus() == NKikimrScheme::StatusSuccess;
}

void WaitReplicated(TSchemaSyncEnv& env, const TString& rows) {
    env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t") == rows; }, rows);
}

ui32 CountBarrierWorkers(TSchemaSyncEnv& env, ui64 rid) {
    return env.LocalQuery(Sprintf(R"((
        (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('TargetId (Null) (Void)) '('WorkerId (Null) (Void))))
        (return (AsList (SetResult 'R (SelectRange 'SchemaBarrierWorkers range '('WorkerId) '()))))
    ))", rid, rid)).GetValue().GetStruct(0).GetOptional().GetStruct(0).ListSize();
}

TVector<ui64> TargetWorkers(TSchemaSyncEnv& env, ui64 rid, ui64 tid) {
    const auto list = env.LocalQuery(Sprintf(R"((
        (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('TargetId (Uint64 '%lu) (Uint64 '%lu)) '('WorkerId (Null) (Void))))
        (return (AsList (SetResult 'R (SelectRange 'Workers range '('WorkerId) '()))))
    ))", rid, rid, tid, tid)).GetValue().GetStruct(0).GetOptional().GetStruct(0);
    TVector<ui64> result;
    for (ui32 i = 0; i < list.ListSize(); ++i) {
        result.push_back(list.GetList(i).GetStruct(0).GetOptional().GetUint64());
    }
    return result;
}

ui64 TargetId(const NKikimrReplication::TEvDescribeReplicationResult& desc, const TString& dstPath) {
    for (const auto& target : desc.GetTargets()) {
        if (target.GetDstPath() == dstPath) {
            return target.GetId();
        }
    }
    UNIT_FAIL("no target for " << dstPath);
    return 0;
}

const TString CreateKeep = "CREATE TABLE `/Root/src/keep` (key Uint32, value Utf8, PRIMARY KEY (key));";

}

Y_UNIT_TEST_SUITE(SchemaSyncDrop) {
    Y_UNIT_TEST(SourceDropDropsDestination) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT,
            "CREATE TABLE `/Root/src/keep` (key Uint32, value Utf8, PRIMARY KEY (key));"});
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "a"u);)");
        WaitReplicated(env, R"([[[1u];["a"]]])");

        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.WaitFor([&] { return !DstExists(env, "/Root/dst/t"); }, "destination dropped");
        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.GetSchemaSync().GetObjectCount() == 1 && desc.TargetsSize() == 1;
        }, "catalog row and target erased");

        const auto desc = env.Describe();
        UNIT_ASSERT_C(desc.GetState().HasStandBy(), desc.ShortDebugString());
        UNIT_ASSERT(DstExists(env, "/Root/dst/keep"));
    }

    Y_UNIT_TEST(DropAndRecreateKeepsOnlyNewRows) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT});
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "old"u), (2u, "old"u);)");
        WaitReplicated(env, R"([[[1u];["old"]];[[2u];["old"]]])");
        const auto oldId = env.Destination.GetPathId("/Root/dst/t");

        // Same DDL, between two rounds: identity is the creation transaction, not the shape (H3).
        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.Exec(env.Source, CreateT);
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (3u, "new"u);)");

        WaitReplicated(env, R"([[[3u];["new"]]])");
        UNIT_ASSERT(env.Destination.GetPathId("/Root/dst/t") != oldId);

        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (4u, "new"u);)");
        WaitReplicated(env, R"([[[3u];["new"]];[[4u];["new"]]])");
        const auto desc = env.Describe();
        UNIT_ASSERT_C(desc.GetState().HasStandBy(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(desc.TargetsSize(), 1);
    }

    Y_UNIT_TEST(DropTableWithSyncIndex) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {R"(CREATE TABLE `/Root/src/t` (
            key Uint32, value Utf8, PRIMARY KEY (key), INDEX by_value GLOBAL SYNC ON (value));)"});
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "a"u);)");
        WaitReplicated(env, R"([[[1u];["a"]]])");
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 2);

        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.TargetsSize() == 0 && desc.GetSchemaSync().GetObjectCount() == 0;
        }, "table and index targets removed");
        UNIT_ASSERT(!DstExists(env, "/Root/dst/t"));
        UNIT_ASSERT_C(env.Describe().GetState().HasStandBy(), env.Describe().ShortDebugString());
    }

    Y_UNIT_TEST(RestartWhileDroppingThenRecreate) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT});
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "old"u);)");
        WaitReplicated(env, R"([[[1u];["old"]]])");

        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.WaitFor([&] {
            const auto desc = env.Describe();
            for (const auto& object : desc.GetSchemaSync().GetObjects()) {
                if (object.GetState() == NKikimrReplication::TSchemaSyncState::OBJECT_STATE_DROPPING) {
                    return true;
                }
            }
            return desc.GetSchemaSync().GetObjectCount() == 0;
        }, "drop path started");
        env.RebootController();

        env.WaitFor([&] { return !DstExists(env, "/Root/dst/t") && env.Describe().GetSchemaSync().GetObjectCount() == 0; },
            "drop finished after restart");
        env.Exec(env.Source, CreateT);
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (2u, "new"u);)");
        WaitReplicated(env, R"([[[2u];["new"]]])");
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 1);
    }

    Y_UNIT_TEST(RestartDuringDstCreateThenSourceDropDropsDestination) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT});
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "a"u);)");
        WaitReplicated(env, R"([[[1u];["a"]]])");
        // Rounds slow enough that the old incarnation cannot see the drop twice before the restart.
        env.Destination.GetRuntime().GetAppData().ReplicationConfig.SetSchemaSyncPollIntervalSeconds(5);

        // The state a restart leaves when CreateTable committed but its result was not persisted.
        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL(desc.TargetsSize(), 1);
        const auto rid = env.GetReplicationId();
        const auto tid = desc.GetTargets(0).GetId();
        const auto workers = env.LocalQuery(Sprintf(R"((
            (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('TargetId (Uint64 '%lu) (Uint64 '%lu)) '('WorkerId (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'Workers range '('WorkerId) '()))))
        ))", rid, rid, tid, tid)).GetValue().GetStruct(0).GetOptional().GetStruct(0);
        for (ui32 i = 0; i < workers.ListSize(); ++i) {
            env.LocalQuery(Sprintf(R"((
                (let key '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu)) '('WorkerId (Uint64 '%lu))))
                (return (AsList (EraseRow 'Workers key)))
            ))", rid, tid, workers.GetList(i).GetStruct(0).GetOptional().GetUint64()));
        }
        env.LocalQuery(Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Targets key '(
                '('DstState (Uint8 '0))
                '('DstPathOwnerId (Uint64 '%lu))
                '('DstPathLocalId (Uint64 '%lu))))))
        ))", rid, tid, InvalidOwnerId, InvalidLocalPathId));
        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.RebootController();

        env.WaitFor([&] { return !DstExists(env, "/Root/dst/t"); }, "destination of the failed resumed create dropped");
        NKikimrReplication::TEvDescribeReplicationResult last;
        env.WaitFor([&] {
            last = env.Describe();
            return last.TargetsSize() == 0 && last.GetSchemaSync().GetObjectCount() == 0;
        }, "target and catalog row gone");
        UNIT_ASSERT_C(!last.GetState().HasError(), last.ShortDebugString());
    }

    Y_UNIT_TEST(ChangefeedDroppedByHandIsAnError) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT});
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "a"u);)");
        WaitReplicated(env, R"([[[1u];["a"]]])");

        const auto table = env.Source.GetDescription("/Root/src/t").GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(table.CdcStreamsSize(), 1);
        env.Exec(env.Source, TStringBuilder() << "ALTER TABLE `/Root/src/t` DROP CHANGEFEED `"
            << table.GetCdcStreams(0).GetName() << "`;");

        env.WaitFor([&] { return env.Describe().GetState().HasError(); }, "replication error");
        UNIT_ASSERT(DstExists(env, "/Root/dst/t"));
        UNIT_ASSERT_VALUES_EQUAL(env.Read(env.Destination, "/Root/dst/t"), R"([[[1u];["a"]]])");
    }

    Y_UNIT_TEST(DirectoryAtTablePathDropsDestination) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT, CreateKeep});
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "a"u);)");
        WaitReplicated(env, R"([[[1u];["a"]]])");

        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.Source.RunCall([&] {
            UNIT_ASSERT_VALUES_EQUAL(env.Source.MkDir("/Root/src", "t"), NMsgBusProxy::MSTATUS_OK);
        });
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && !DstExists(env, "/Root/dst/t"); }, "target removed");
        const auto desc = env.Describe();
        UNIT_ASSERT_C(desc.GetState().HasStandBy(), desc.ShortDebugString());
    }

    Y_UNIT_TEST(DropAfterSchemaChangeKeepsControllerBootable) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT, CreateKeep});
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "a"u);)");
        WaitReplicated(env, R"([[[1u];["a"]]])");

        env.Exec(env.Source, "ALTER TABLE `/Root/src/t` ADD COLUMN extra Uint64;");
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value, extra) VALUES (2u, "b"u, 7ul);)");
        env.WaitFor([&] {
            return env.Destination.GetDescription("/Root/dst/t").GetPathDescription().GetTable().ColumnsSize() == 3;
        }, "column added at the destination");
        const auto rid = env.GetReplicationId();
        UNIT_ASSERT_GT(CountBarrierWorkers(env, rid), 0);

        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && !DstExists(env, "/Root/dst/t"); }, "target removed");
        UNIT_ASSERT_VALUES_EQUAL(CountBarrierWorkers(env, rid), 0);

        env.RebootController();
        const auto desc = env.Describe();
        UNIT_ASSERT_C(desc.GetState().HasStandBy(), desc.ShortDebugString());
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/keep` (key, value) VALUES (1u, "k"u);)");
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/keep") == R"([[[1u];["k"]]])"; }, "keep replicated");
    }

    Y_UNIT_TEST(DropDuringCollectingBarrierDoesNotDeferAlter) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {
            "CREATE TABLE `/Root/src/t` (key Uint32, value Utf8, PRIMARY KEY (key)) WITH (UNIFORM_PARTITIONS = 2);",
            CreateKeep});
        env.WaitFor([&] { return env.Describe().TargetsSize() == 2 && DstExists(env, "/Root/dst/t"); }, "targets");
        const auto rid = env.GetReplicationId();
        const auto tid = TargetId(env.Describe(), "/Root/dst/t");
        TVector<ui64> workers;
        env.WaitFor([&] { workers = TargetWorkers(env, rid, tid); return workers.size() == 2; }, "two workers");

        // Only one worker reports: the barrier stays Collecting.
        NKikimrReplication::TSchemaChange schema;
        schema.MutableVersion()->SetStep(Max<ui32>());
        schema.MutableVersion()->SetTxId(1);
        schema.SetSourceSchemaVersion(100);
        for (const auto& [name, type] : TVector<std::pair<TString, TString>>{{"key", "Uint32"}, {"value", "Utf8"}, {"extra", "Uint64"}}) {
            auto& column = *schema.AddColumns();
            column.SetName(name);
            column.SetType(type);
        }
        schema.AddPrimaryKeyColumnNames("key");
        env.WaitFor([&] {
            auto report = MakeHolder<TEvService::TEvSchemaChangeReport>();
            TWorkerId(rid, tid, workers[0]).Serialize(*report->Record.MutableWorker());
            report->Record.MutableSchema()->CopyFrom(schema);
            ForwardToTablet(env.Destination.GetRuntime(), env.ControllerId, env.Destination.GetSender(), report.Release());
            Sleep(TDuration::MilliSeconds(200));
            return CountBarrierWorkers(env, rid) == 2;
        }, "collecting barrier");

        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && !DstExists(env, "/Root/dst/t"); }, "target removed");

        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause, false), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");

        env.RebootController();
        UNIT_ASSERT_C(env.Describe().GetState().HasPaused(), env.Describe().ShortDebugString());
    }
}

}
