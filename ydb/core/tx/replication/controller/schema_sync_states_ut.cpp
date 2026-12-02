#include "schema_sync_ut_env.h"

#include <ydb/core/protos/replication.pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NReplication::NController {

namespace {

const TString CreateT = "CREATE TABLE `/Root/src/t` (key Uint32, value Utf8, PRIMARY KEY (key));";
const TString CreateLate = "CREATE TABLE `/Root/src/late` (key Uint32, value Utf8, PRIMARY KEY (key));";

void SetState(TSchemaSyncEnv& env, const TString& state) {
    env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
        << "` SET (" << state << ");");
}

bool HasObject(const NKikimrReplication::TEvDescribeReplicationResult& desc, ui32 count) {
    return desc.GetSchemaSync().GetObjectCount() == count;
}

}

Y_UNIT_TEST_SUITE(SchemaSyncStates) {
    Y_UNIT_TEST(PausedStopsRoundsAfterTheFirst) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT});
        env.WaitFor([&] { return HasObject(env.Describe(), 1); }, "initial round");

        SetState(env, "STATE = 'PAUSED'");
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        const auto lastRound = env.Describe().GetSchemaSync().GetLastRoundTime().seconds();

        env.Exec(env.Source, CreateLate);
        Sleep(TDuration::Seconds(4));
        auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetLastRoundTime().seconds(), lastRound);

        SetState(env, "STATE = 'STANDBY'");
        env.WaitFor([&] { return HasObject(env.Describe(), 2); }, "late join after STANDBY");
    }

    Y_UNIT_TEST(DoneStopsRoundsAndErasesCatalog) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT});
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && HasObject(env.Describe(), 1); }, "initial round");

        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");

        env.Exec(env.Source, CreateLate);
        Sleep(TDuration::Seconds(4));
        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 0, desc.ShortDebugString());
        UNIT_ASSERT(!desc.GetSchemaSync().HasLastRoundTime());
        const auto late = env.Destination.GetDescription("/Root/dst/late");
        UNIT_ASSERT_VALUES_UNEQUAL(late.GetSchemeStatus(), (int)NKikimrScheme::StatusSuccess);

        env.RebootController();
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().GetSchemaSync().GetObjectCount(), 0);
    }

    Y_UNIT_TEST(PauseDuringRemovalKeepsItRemoved) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT});
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "a"u);)");
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t") == R"([[[1u];["a"]]])"; }, "replicated");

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
        SetState(env, "STATE = 'PAUSED'");

        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.TargetsSize() == 0 && desc.GetSchemaSync().GetObjectCount() == 0 && desc.GetState().HasPaused();
        }, "removal finished while paused");
        UNIT_ASSERT_VALUES_UNEQUAL(env.Destination.GetDescription("/Root/dst/t").GetSchemeStatus(), (int)NKikimrScheme::StatusSuccess);

        SetState(env, "STATE = 'STANDBY'");
        env.WaitRound();
        const auto desc = env.Describe();
        UNIT_ASSERT_C(desc.GetState().HasStandBy(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.TargetsSize(), 0);
    }

    Y_UNIT_TEST(CredentialsChangeRestartsPoller) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT});
        env.WaitFor([&] { return HasObject(env.Describe(), 1); }, "initial round");

        SetState(env, "STATE = 'PAUSED'");
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        SetState(env, "TOKEN = 'root@builtin'");
        SetState(env, "STATE = 'STANDBY'");
        env.Exec(env.Source, CreateLate);
        env.WaitFor([&] { return HasObject(env.Describe(), 2) && env.Describe().TargetsSize() == 2; }, "late join after ALTER");
        UNIT_ASSERT(env.Describe().GetState().HasStandBy());
    }
}

}
