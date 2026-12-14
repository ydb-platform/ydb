#include "schema_sync_ut_env.h"

#include <ydb/core/protos/replication.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <optional>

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

bool DstExists(TSchemaSyncEnv& env, const TString& path) {
    return env.Destination.GetDescription(path).GetSchemeStatus() == NKikimrScheme::StatusSuccess;
}

bool IsDropping(TSchemaSyncEnv& env) {
    const auto desc = env.Describe();
    for (const auto& object : desc.GetSchemaSync().GetObjects()) {
        if (object.GetState() == NKikimrReplication::TSchemaSyncState::OBJECT_STATE_DROPPING) {
            return true;
        }
    }
    return false;
}

// DONE arrives while a source drop is removing t: its source stream drop waits for permission.
void DoneDuringRemoval(bool keep, bool reboot) {
    TVector<TString> setup = {CreateT};
    if (keep) {
        setup.push_back("CREATE TABLE `/Root/src/keep` (key Uint32, value Utf8, PRIMARY KEY (key));");
    }
    TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), setup);
    env.WaitFor([&] { return env.Describe().TargetsSize() == setup.size() && DstExists(env, "/Root/dst/t"); }, "targets");
    env.WaitFor([&] { return env.ScanConfirmedTargets() == setup.size(); }, "initial scans confirmed");

    env.SetDropStreamLimit(0);
    env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
    env.WaitFor([&] { return IsDropping(env); }, "drop path started");

    SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
    if (reboot) {
        env.RebootController();
    }
    Sleep(TDuration::Seconds(3));
    // The held source stream drop must hold the removal after a reboot too.
    UNIT_ASSERT(DstExists(env, "/Root/dst/t"));
    env.SetDropStreamLimit(1);
    env.PokeDropStreamQueue();

    env.WaitFor([&] { return !DstExists(env, "/Root/dst/t"); }, "destination of the dropped table dropped");
    env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
    const auto desc = env.Describe();
    UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), keep ? 1 : 0, desc.ShortDebugString());
    UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 0);
    if (keep) {
        UNIT_ASSERT(DstExists(env, "/Root/dst/keep"));
    }
}


size_t DstColumns(TSchemaSyncEnv& env, const TString& path) {
    return env.Destination.GetDescription(path).GetPathDescription().GetTable().ColumnsSize();
}

// A schema barrier on t stays active: its release to the worker is held at the service.
void StartBarrierOnT(TSchemaSyncEnv& env) {
    env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && DstExists(env, "/Root/dst/t"); }, "target");
    env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "a"u);)");
    env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t") == R"([[[1u];["a"]]])"; }, "replicated");
    env.HoldSchemaChangeResult(true);
    env.Exec(env.Source, "ALTER TABLE `/Root/src/t` ADD COLUMN extra Uint32;");
    env.WaitFor([&] { return DstColumns(env, "/Root/dst/t") == 3; }, "destination altered by the barrier");
}

ui64 MissingCount(TSchemaSyncEnv& env) {
    const auto rid = env.GetReplicationId();
    const auto rows = env.LocalQuery(Sprintf(R"((
        (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('Id (Null) (Void))))
        (return (AsList (SetResult 'R (SelectRange 'SchemaObjects range '('MissingCount) '()))))
    ))", rid, rid)).GetValue().GetStruct(0).GetOptional().GetStruct(0);
    UNIT_ASSERT_VALUES_EQUAL(rows.ListSize(), 1);
    const auto& count = rows.GetList(0).GetStruct(0);
    return count.HasOptional() ? count.GetOptional().GetUint32() : 0;
}

// A worker error under DONE must be reported, and stay so: DONE does not go on by itself.
void WaitTargetError(TSchemaSyncEnv& env) {
    env.WaitFor([&] { return env.Describe().GetState().HasError(); }, "error", TDuration::Seconds(30));
    Sleep(TDuration::Seconds(3));
    const auto desc = env.Describe();
    UNIT_ASSERT_C(desc.GetState().HasError(), desc.ShortDebugString());
    UNIT_ASSERT_STRING_CONTAINS(desc.GetState().GetError().ShortDebugString(), "Error in target");
}

std::optional<NKikimrReplication::TSchemaSyncState::TObject> FindObject(TSchemaSyncEnv& env, const TString& srcPath,
        NKikimrReplication::TSchemaSyncState::EObjectState state)
{
    const auto desc = env.Describe();
    for (const auto& object : desc.GetSchemaSync().GetObjects()) {
        if (object.GetSrcPath() == srcPath && object.GetState() == state) {
            return object;
        }
    }
    return std::nullopt;
}

// At DONE the object that never joined stays listed with its reason, across a reboot too.
void CheckUnjoinedAtDone(TSchemaSyncEnv& env, const TString& srcPath, NKikimrReplication::TSchemaSyncState::EObjectState state,
        const TString& reason)
{
    for (bool reboot : {false, true}) {
        if (reboot) {
            env.RebootController();
        }
        const auto desc = env.Describe();
        UNIT_ASSERT_C(desc.GetState().HasDone(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString());
        const auto object = FindObject(env, srcPath, state);
        UNIT_ASSERT_C(object.has_value(), desc.ShortDebugString());
        UNIT_ASSERT(!object->HasTargetId());
        UNIT_ASSERT_STRING_CONTAINS(object->GetIssue(), "Not replicated: DONE before the object joined");
        UNIT_ASSERT_STRING_CONTAINS(object->GetIssue(), reason);
    }
}

ui64 TargetId(TSchemaSyncEnv& env, const TString& srcPath) {
    const auto desc = env.Describe();
    for (const auto& target : desc.GetTargets()) {
        if (target.GetSrcPath() == srcPath) {
            return target.GetId();
        }
    }
    UNIT_FAIL("no target for " << srcPath << ": " << desc.ShortDebugString());
    return 0;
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
        env.WaitFor([&] { return env.ScanConfirmedTargets() == 1; }, "initial scan confirmed");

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
        env.RestartWorker(TWorkerId(env.GetReplicationId(), 1, 0));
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

    Y_UNIT_TEST(DoneWaitsForRemoval) {
        DoneDuringRemoval(true, false);
    }

    Y_UNIT_TEST(DoneWaitsForRemovalAcrossReboot) {
        DoneDuringRemoval(true, true);
    }

    Y_UNIT_TEST(DeferredDoneCompletesWhenLastTargetRemoved) {
        DoneDuringRemoval(false, false);
    }

    Y_UNIT_TEST(DeferredDoneCompletesWhenLastTargetRemovedAcrossReboot) {
        DoneDuringRemoval(false, true);
    }

    // A target altered while DONE is deferred must not complete DONE past the removal.
    Y_UNIT_TEST(DoneWaitsForRemovalWhileAnotherTargetIsAltered) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(),
            {CreateT, "CREATE TABLE `/Root/src/keep` (key Uint32, value Utf8, PRIMARY KEY (key));"});
        env.WaitFor([&] { return env.Describe().TargetsSize() == 2 && DstExists(env, "/Root/dst/t"); }, "targets");
        env.WaitFor([&] { return env.ScanConfirmedTargets() == 2; }, "initial scans confirmed");
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/keep` (key, value) VALUES (1u, "a"u);)");
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/keep") == R"([[[1u];["a"]]])"; }, "keep replicated");

        env.SetDropStreamLimit(0);
        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.RestartWorker(TWorkerId(env.GetReplicationId(), 1, 0));
        env.WaitFor([&] { return IsDropping(env); }, "drop path started");

        // PAUSE puts keep into Alter; its worker stop is held, so keep stays there.
        env.HoldStopWorker(true);
        SetState(env, "STATE = 'PAUSED'");
        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        Sleep(TDuration::Seconds(2));
        env.HoldStopWorker(false);
        Sleep(TDuration::Seconds(3));
        UNIT_ASSERT_C(!env.Describe().GetState().HasDone(), env.Describe().ShortDebugString());

        env.SetDropStreamLimit(1);
        env.PokeDropStreamQueue();
        env.WaitFor([&] { return !DstExists(env, "/Root/dst/t"); }, "destination of the dropped table dropped");
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 1, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 0);
        UNIT_ASSERT(DstExists(env, "/Root/dst/keep"));
    }

    // DONE while re-created tables wait for their old destinations: the new generations never join.
    Y_UNIT_TEST(DoneDuringRecreationListsUnjoinedPaths) {
        using TObject = NKikimrReplication::TSchemaSyncState;
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT});
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && DstExists(env, "/Root/dst/t"); }, "target");

        env.SetDropStreamLimit(0);
        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.Exec(env.Source, CreateT);
        env.WaitFor([&] {
            const auto pending = FindObject(env, "/Root/src/t", TObject::OBJECT_STATE_PENDING);
            return FindObject(env, "/Root/src/t", TObject::OBJECT_STATE_DROPPING) && pending && !pending->GetIssue().empty();
        }, "old generation dropping, new one pending");

        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        env.SetDropStreamLimit(1);
        env.PokeDropStreamQueue();
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
        UNIT_ASSERT(!DstExists(env, "/Root/dst/t"));
        CheckUnjoinedAtDone(env, "/Root/src/t", TObject::OBJECT_STATE_PENDING, "Destination path is held by an earlier object");
    }

    // DONE with a join blocked by a foreign destination keeps the blocked object and its reason.
    Y_UNIT_TEST(DoneListsBlockedJoin) {
        using TObject = NKikimrReplication::TSchemaSyncState;
        TSchemaSyncEnv env;
        env.Exec(env.Destination, "CREATE TABLE `/Root/dst/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.ExecData(env.Destination, R"(UPSERT INTO `/Root/dst/late` (key, value) VALUES (7u, "mine"u);)");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");

        env.Exec(env.Source, CreateLate);
        env.WaitFor([&] {
            return FindObject(env, "/Root/src/late", TObject::OBJECT_STATE_BLOCKED) && env.Describe().TargetsSize() == 0;
        }, "blocked object without a target");
        const TString reason = FindObject(env, "/Root/src/late", TObject::OBJECT_STATE_BLOCKED)->GetIssue();
        UNIT_ASSERT(!reason.empty());

        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
        CheckUnjoinedAtDone(env, "/Root/src/late", TObject::OBJECT_STATE_BLOCKED, reason);
        UNIT_ASSERT_VALUES_EQUAL(env.Read(env.Destination, "/Root/dst/late"), R"([[[7u];["mine"]]])");
    }

    // DONE before a round confirmed late's initial scan lists late with the reason; the confirmed t is not listed.
    Y_UNIT_TEST(DoneListsTableWithUnconfirmedScan) {
        using TObject = NKikimrReplication::TSchemaSyncState;
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT});
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "a"u);)");
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && env.ScanConfirmedTargets() == 1; }, "t scanned");

        // late's source stream, and so its initial scan, waits for permission.
        env.SetCreateStreamLimit(0);
        env.Exec(env.Source, CreateLate);
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/late` (key, value) VALUES (2u, "b"u);)");
        env.WaitFor([&] { return env.Describe().TargetsSize() == 2; }, "late joined");

        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        env.SetCreateStreamLimit(1);
        env.PokeCreateStreamQueue();
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
        UNIT_ASSERT_VALUES_EQUAL(env.ScanConfirmedTargets(), 1);

        for (bool reboot : {false, true}) {
            if (reboot) {
                env.RebootController();
            }
            const auto desc = env.Describe();
            UNIT_ASSERT_C(desc.GetState().HasDone(), desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString());
            const auto object = FindObject(env, "/Root/src/late", TObject::OBJECT_STATE_ACTIVE);
            UNIT_ASSERT_C(object.has_value(), desc.ShortDebugString());
            UNIT_ASSERT(!object->HasTargetId());
            UNIT_ASSERT_VALUES_EQUAL(object->GetIssue(), "Replica may be incomplete: initial scan not confirmed at DONE");
        }

        env.Exec(env.Destination, TStringBuilder() << "DROP ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath << "`;");
        env.WaitFor([&] { return !DstExists(env, TSchemaSyncEnv::ReplicationPath); }, "replication dropped");
    }

    // A worker failing while DONE waits for its barrier is not held for a round: rounds stop under DONE.
    Y_UNIT_TEST(WorkerErrorAfterDeferredDoneIsNotHeld) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT});
        StartBarrierOnT(env);
        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        Sleep(TDuration::Seconds(2));
        UNIT_ASSERT_C(!env.Describe().GetState().HasDone(), env.Describe().ShortDebugString());

        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.RestartWorker(TWorkerId(env.GetReplicationId(), 1, 0));
        WaitTargetError(env);
        env.RebootController();
        WaitTargetError(env);
    }

    // A hold taken before DONE is failed by DONE and reported: no round would ever release it.
    Y_UNIT_TEST(DoneFailsHeldTargetDuringBarrier) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT});
        StartBarrierOnT(env);
        // Only the hold requests a round now, and its recheck comes 5s later.
        env.Destination.GetRuntime().GetAppData().ReplicationConfig.SetSchemaSyncPollIntervalSeconds(600);
        env.WaitRound();

        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.RestartWorker(TWorkerId(env.GetReplicationId(), 1, 0));
        env.WaitFor([&] { return MissingCount(env) == 1; }, "worker error held and one round without t");
        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        WaitTargetError(env);
    }

    // With nothing pending, DONE must not end in Done over the error it just failed a hold with.
    Y_UNIT_TEST(DoneFailsHeldTarget) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT});
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && DstExists(env, "/Root/dst/t"); }, "target");
        env.Destination.GetRuntime().GetAppData().ReplicationConfig.SetSchemaSyncPollIntervalSeconds(600);
        env.WaitRound();

        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.RestartWorker(TWorkerId(env.GetReplicationId(), 1, 0));
        env.WaitFor([&] { return MissingCount(env) == 1; }, "worker error held and one round without t");
        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        WaitTargetError(env);
        env.RebootController();
        WaitTargetError(env);
    }

    // A hold survives a restart that comes before DONE; PAUSE keeps rounds from deciding it meanwhile.
    Y_UNIT_TEST(DoneFailsHeldTargetAcrossReboot) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT});
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && DstExists(env, "/Root/dst/t"); }, "target");
        env.Destination.GetRuntime().GetAppData().ReplicationConfig.SetSchemaSyncPollIntervalSeconds(600);
        env.WaitRound();

        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.RestartWorker(TWorkerId(env.GetReplicationId(), 1, 0));
        env.WaitFor([&] { return MissingCount(env) == 1; }, "worker error held and one round without t");
        SetState(env, "STATE = 'PAUSED'");
        env.RebootController();
        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        WaitTargetError(env);
    }

    // A worker error while DONE waits for another table's barrier is not overwritten when the barrier completes.
    Y_UNIT_TEST(DeferredDoneKeepsWorkerError) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(),
            {CreateT, "CREATE TABLE `/Root/src/u` (key Uint32, value Utf8, PRIMARY KEY (key));"});
        env.WaitFor([&] { return env.Describe().TargetsSize() == 2 && DstExists(env, "/Root/dst/u"); }, "targets");
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/u` (key, value) VALUES (1u, "a"u);)");
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/u") == R"([[[1u];["a"]]])"; }, "replicated");
        env.HoldSchemaChangeResult(true);
        env.Exec(env.Source, "ALTER TABLE `/Root/src/u` ADD COLUMN extra Uint32;");
        env.WaitFor([&] { return DstColumns(env, "/Root/dst/u") == 3; }, "destination altered by the barrier");

        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        Sleep(TDuration::Seconds(2));
        UNIT_ASSERT_C(!env.Describe().GetState().HasDone(), env.Describe().ShortDebugString());

        const auto t = TargetId(env, "/Root/src/t");
        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.RestartWorker(TWorkerId(env.GetReplicationId(), t, 0));
        env.WaitFor([&] { return env.Describe().GetState().HasError(); }, "error", TDuration::Seconds(30));

        env.HoldSchemaChangeResult(false);
        WaitTargetError(env);
        env.RebootController();
        WaitTargetError(env);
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
