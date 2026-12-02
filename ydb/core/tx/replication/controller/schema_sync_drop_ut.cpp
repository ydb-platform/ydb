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
        auto& config = env.Destination.GetRuntime().GetAppData().ReplicationConfig;
        config.SetSchemaSyncPollIntervalSeconds(3600);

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
        config.SetSchemaSyncPollIntervalSeconds(1);
        env.RebootController(); // the next round was scheduled with the long interval
        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.TargetsSize() == 0 && desc.GetSchemaSync().GetObjectCount() == 0;
        }, "target and catalog row gone");
        UNIT_ASSERT_C(!env.Describe().GetState().HasError(), env.Describe().ShortDebugString());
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
}

}
