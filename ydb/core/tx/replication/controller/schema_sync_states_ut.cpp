#include "schema_sync_ut_env.h"

#include <ydb/core/protos/replication.pb.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/charset/utf8.h>
#include <util/generic/size_literals.h>

#include <util/generic/algorithm.h>

#include <optional>

namespace NKikimr::NReplication::NController {

namespace {

const TString CreateT = "CREATE TABLE `/Root/src/t` (key Uint32, value Utf8, PRIMARY KEY (key));";
const TString CreateIndexedT = "CREATE TABLE `/Root/src/t` (key Uint32, value Utf8, PRIMARY KEY (key), "
    "INDEX by_value GLOBAL SYNC ON (value));";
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
    env.WaitFor([&] { return env.SyncDoneTargets() == setup.size(); }, "initial scans confirmed");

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

TWorkerId WaitReplicatingIndexWorker(TSchemaSyncEnv& env) {
    env.WaitFor([&] { return env.Describe().TargetsSize() == 2 && DstExists(env, "/Root/dst/t"); }, "targets");
    env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "a"u);)");
    env.WaitFor([&] {
        const auto rows = env.Read(env.Destination, "/Root/dst/t/by_value/indexImplTable");
        return rows == R"([[["a"];[1u]]])" || rows == R"([[[1u];["a"]]])";
    }, "index replicated");
    const auto desc = env.Describe();
    for (const auto& target : desc.GetTargets()) {
        if (target.GetDstPath() == "/Root/dst/t/by_value/indexImplTable") {
            return TWorkerId(env.GetReplicationId(), target.GetId(), 0);
        }
    }
    UNIT_FAIL("no index table target: " << desc.ShortDebugString());
    return TWorkerId(0, 0, 0);
}

// Forwards everything to the source tx proxy; holds topic alters while closed, released in order.
class TTopicAlterGate: public TActor<TTopicAlterGate> {
public:
    static constexpr ui64 ReleaseOneTag = 0x7a12;

    TTopicAlterGate(const TActorId& proxy, std::shared_ptr<std::atomic<bool>> closed, std::shared_ptr<std::atomic<ui32>> held)
        : TActor(&TThis::StateWork)
        , Proxy(proxy)
        , Closed(std::move(closed))
        , HeldCount(std::move(held))
    {
    }

    STATEFN(StateWork) {
        if (ev->GetTypeRewrite() == TEvents::TSystem::Wakeup && ev->Get<TEvents::TEvWakeup>()->Tag == ReleaseOneTag) {
            if (!Held.empty()) {
                TActivationContext::Forward(Held.front(), Proxy);
                Held.pop_front();
            }
            return;
        }
        if (ev->GetTypeRewrite() == TEvTxUserProxy::EvProposeTransaction && Closed->load()
            && ev->Get<TEvTxUserProxy::TEvProposeTransaction>()->Record.GetTransaction().GetModifyScheme().GetOperationType()
                == NKikimrSchemeOp::ESchemeOpAlterPersQueueGroup)
        {
            Held.push_back(ev);
            ++*HeldCount;
            return;
        }
        TActivationContext::Forward(ev, Proxy);
    }

private:
    const TActorId Proxy;
    std::shared_ptr<std::atomic<bool>> Closed;
    std::shared_ptr<std::atomic<ui32>> HeldCount;
    TDeque<TAutoPtr<IEventHandle>> Held;
};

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
        env.WaitFor([&] { return env.SyncDoneTargets() == 1; }, "initial scan confirmed");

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

    Y_UNIT_TEST(DoneClearsGauges) {
        // No round timer refreshes the gauges after the initial walk.
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT, "CREATE TOPIC `/Root/src/topic`;"},
            "/Root/src", {}, {}, "root@builtin", 0, 600);
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && DstExists(env, "/Root/dst/t"); }, "initial round");
        env.WaitFor([&] { return env.Counters()["SchemaSyncNotReplicatedObjects"] == 1; }, "skipped topic counted");

        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
        // The skipped topic stays listed as a row, but no gauge counts a finished replication.
        env.WaitFor([&] {
            return FindObject(env, "/Root/src/topic", NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED).has_value();
        }, "topic kept at DONE");
        env.WaitFor([&] {
            auto counters = env.Counters();
            return counters["SchemaSyncNotReplicatedObjects"] == 0 && counters["SchemaSyncBlockedObjects"] == 0
                && counters["SchemaSyncPendingObjects"] == 0;
        }, "gauges cleared");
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

    // PAUSE stops a stream creator with a topic alter in flight. It commits after the replacement
    // creator's alter was described: that ApplyIf fails on a stale path version and must be retried.
    Y_UNIT_TEST(PauseDuringTopicAlterReachesPaused) {
        TSchemaSyncEnv env;
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");

        auto& runtime = env.Source.GetRuntime();
        auto closed = std::make_shared<std::atomic<bool>>(true);
        auto held = std::make_shared<std::atomic<ui32>>(0);
        const auto gate = runtime.Register(new TTopicAlterGate(runtime.GetLocalServiceId(MakeTxProxyID()), closed, held));
        runtime.RegisterService(MakeTxProxyID(), gate);
        auto releaseOne = [&] {
            runtime.Send(IEventHandle::New(gate, env.Source.GetSender(), NActors::NewEvent<TEvents::TEvWakeup>(TTopicAlterGate::ReleaseOneTag)));
        };

        env.Exec(env.Source, CreateT);
        env.WaitFor([&] { return held->load() == 1; }, "first creator's consumer add held");
        SetState(env, "STATE = 'PAUSED'");
        env.WaitFor([&] { return held->load() == 2; }, "replacement creator's consumer add held");

        releaseOne();
        const auto feed = env.Source.GetDescription("/Root/src/t").GetPathDescription().GetTable().GetCdcStreams(0).GetName();
        env.WaitFor([&] {
            return env.Source.GetDescription("/Root/src/t/" + feed + "/streamImpl")
                .GetPathDescription().GetPersQueueGroup().GetPQTabletConfig().ConsumersSize() == 1;
        }, "first creator's consumer committed");
        closed->store(false);
        releaseOne();

        const auto tid = env.Describe().GetTargets(0).GetId();
        env.WaitFor([&] {
            const auto desc = env.Describe();
            UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
            return desc.GetState().HasPaused() && env.StreamState(tid) == ui32(TReplication::EStreamState::Ready);
        }, "paused with the stream ready");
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
        env.WaitFor([&] { return env.SyncDoneTargets() == 2; }, "initial scans confirmed");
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

    // DONE keeps a table that lacks an index on the replica, with the index and its reason; DROP erases it.
    Y_UNIT_TEST(DoneKeepsNotReplicatedIndex) {
        using TObject = NKikimrReplication::TSchemaSyncState;
        auto flags = TSchemaSyncEnv::DefaultFlags();
        flags.SetEnableAsyncIndexReplication(false);
        TSchemaSyncEnv env(true, flags, {
            "CREATE TABLE `/Root/src/t` (key Uint32, value Utf8, PRIMARY KEY (key), INDEX by_async GLOBAL ASYNC ON (value));"});
        auto checkIndex = [](const NKikimrReplication::TEvDescribeReplicationResult& desc) {
            const auto sync = desc.GetSchemaSync();
            UNIT_ASSERT_VALUES_EQUAL_C(sync.NotReplicatedObjectsSize(), 1, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(sync.GetNotReplicatedObjects(0).GetSrcPath(), "/Root/src/t/by_async");
            UNIT_ASSERT_VALUES_EQUAL(sync.GetNotReplicatedObjects(0).GetReason(), "Async index replication is not enabled");
        };
        env.WaitFor([&] {
            return env.Describe().GetSchemaSync().NotReplicatedObjectsSize() == 1 && env.SyncDoneTargets() == 1;
        }, "index listed, scan confirmed");
        checkIndex(env.Describe());

        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
        for (bool reboot : {false, true}) {
            if (reboot) {
                env.RebootController();
            }
            const auto desc = env.Describe();
            UNIT_ASSERT_C(desc.GetState().HasDone(), desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString());
            const auto object = FindObject(env, "/Root/src/t", TObject::OBJECT_STATE_ACTIVE);
            UNIT_ASSERT_C(object.has_value(), desc.ShortDebugString());
            UNIT_ASSERT(!object->HasTargetId());
            checkIndex(desc);
        }

        // DROP erases the kept row with the replication.
        UNIT_ASSERT_VALUES_EQUAL(env.SchemaObjectRows(), 1);
        env.Exec(env.Destination, TStringBuilder() << "DROP ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath << "`;");
        env.WaitFor([&] { return !DstExists(env, TSchemaSyncEnv::ReplicationPath); }, "replication dropped");
    }

    // An index listed by an earlier version, whose row has no reason, gets a fallback reason.
    Y_UNIT_TEST(IndexFromOlderRowHasFallbackReason) {
        auto flags = TSchemaSyncEnv::DefaultFlags();
        flags.SetEnableAsyncIndexReplication(false);
        TSchemaSyncEnv env(true, flags, {
            "CREATE TABLE `/Root/src/t` (key Uint32, value Utf8, PRIMARY KEY (key), INDEX by_async GLOBAL ASYNC ON (value));"});
        env.WaitFor([&] { return env.Describe().GetSchemaSync().NotReplicatedObjectsSize() == 1; }, "index listed");
        SetState(env, "STATE = 'PAUSED'");
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");

        const auto rows = env.LocalQuery(R"((
            (let range '('('ReplicationId (Null) (Void)) '('Id (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'SchemaObjects range '('Id) '()))))
        ))").GetValue().GetStruct(0).GetOptional().GetStruct(0);
        UNIT_ASSERT_VALUES_EQUAL(rows.ListSize(), 1);
        env.LocalQuery(Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'SchemaObjects key '('('NotReplicatedReasons (Utf8 '""))))))
        ))", env.GetReplicationId(), rows.GetList(0).GetStruct(0).GetOptional().GetUint64()));
        env.RebootController();

        const auto sync = env.Describe().GetSchemaSync();
        UNIT_ASSERT_VALUES_EQUAL_C(sync.NotReplicatedObjectsSize(), 1, sync.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(sync.GetNotReplicatedObjects(0).GetSrcPath(), "/Root/src/t/by_async");
        UNIT_ASSERT_VALUES_EQUAL(sync.GetNotReplicatedObjects(0).GetReason(), "Reason not recorded by an earlier version");
    }

    // DONE keeps the last walk's topic that is not followed as a row with the reason; the walk's list survives a reboot.
    Y_UNIT_TEST_TWIN(DoneKeepsNotFollowedTopic, RebootBeforeDone) {
        using TObject = NKikimrReplication::TSchemaSyncState;
        TSchemaSyncEnv env;
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        env.CreateTopic(env.Source, "/Root/src/topic");
        auto listed = [&] {
            const auto desc = env.Describe();
            return AnyOf(desc.GetSchemaSync().GetNotReplicatedObjects(), [](const auto& entry) {
                return entry.GetSrcPath() == "/Root/src/topic" && entry.GetReason() == "Topics are not followed";
            });
        };
        env.WaitFor(listed, "topic listed with its reason");
        if (RebootBeforeDone) {
            // No round runs while paused, so only the persisted walk lists the topic.
            SetState(env, "STATE = 'PAUSED'");
            env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
            env.RebootController();
            UNIT_ASSERT_C(listed(), env.Describe().ShortDebugString());
        }

        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
        for (bool reboot : {false, true}) {
            if (reboot) {
                env.RebootController();
            }
            const auto desc = env.Describe();
            UNIT_ASSERT_C(desc.GetState().HasDone(), desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString());
            const auto object = FindObject(env, "/Root/src/topic", TObject::OBJECT_STATE_BLOCKED);
            UNIT_ASSERT_C(object.has_value(), desc.ShortDebugString());
            UNIT_ASSERT(!object->HasTargetId());
            UNIT_ASSERT_VALUES_EQUAL((int)object->GetKind(), (int)TObject::OBJECT_KIND_TOPIC);
            UNIT_ASSERT_VALUES_EQUAL(object->GetIssue(), "Not replicated: Topics are not followed");
        }

        // DROP erases the kept row with the replication.
        UNIT_ASSERT_VALUES_EQUAL(env.SchemaObjectRows(), 1);
        env.Exec(env.Destination, TStringBuilder() << "DROP ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath << "`;");
        env.WaitFor([&] { return !DstExists(env, TSchemaSyncEnv::ReplicationPath); }, "replication dropped");
    }

    // DONE keeps the last walk's table that the account cannot describe as a row with the reason, across a reboot.
    Y_UNIT_TEST_TWIN(DoneKeepsUndescribableTable, RebootBeforeDone) {
        using TObject = NKikimrReplication::TSchemaSyncState;
        const TString user = "replicator@builtin";
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {
            TStringBuilder() << "GRANT 'ydb.database.connect' ON `/Root` TO `" << user << "`;",
            TStringBuilder() << "GRANT 'ydb.generic.list' ON `/Root/src` TO `" << user << "`;",
        }, "/Root/src", {}, {}, user);
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        env.Exec(env.Source, "CREATE TABLE `/Root/src/t` (key Uint32, value Utf8, PRIMARY KEY (key));");
        // Without inheritance the list right on /Root/src does not reach the table.
        NYdb::NScheme::TSchemeClient client(env.Source.GetDriver());
        const auto status = client.ModifyPermissions("/Root/src/t",
            NYdb::NScheme::TModifyPermissionsSettings().AddInterruptInheritance(true)).GetValueSync();
        UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        auto listed = [&] {
            const auto desc = env.Describe();
            return AnyOf(desc.GetSchemaSync().GetNotReplicatedObjects(), [](const auto& entry) {
                return entry.GetSrcPath() == "/Root/src/t" && entry.GetReason().StartsWith("Cannot describe table: UNAUTHORIZED");
            });
        };
        env.WaitFor(listed, "table listed with its reason");
        if (RebootBeforeDone) {
            SetState(env, "STATE = 'PAUSED'");
            env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
            env.RebootController();
            UNIT_ASSERT_C(listed(), env.Describe().ShortDebugString());
        }

        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
        for (bool reboot : {false, true}) {
            if (reboot) {
                env.RebootController();
            }
            const auto desc = env.Describe();
            UNIT_ASSERT_C(desc.GetState().HasDone(), desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString());
            const auto object = FindObject(env, "/Root/src/t", TObject::OBJECT_STATE_BLOCKED);
            UNIT_ASSERT_C(object.has_value(), desc.ShortDebugString());
            UNIT_ASSERT(!object->HasTargetId());
            UNIT_ASSERT_VALUES_EQUAL((int)object->GetKind(), (int)TObject::OBJECT_KIND_TABLE);
            UNIT_ASSERT_STRING_CONTAINS(object->GetIssue(), "Not replicated: Cannot describe table: UNAUTHORIZED");
        }
    }

    // A followed table kept at DONE for its skipped index does not hide the reason its undescribable replacement is skipped.
    Y_UNIT_TEST_TWIN(DoneKeepsUndescribableReplacementOfKeptTable, RebootAfterDone) {
        using TObject = NKikimrReplication::TSchemaSyncState;
        const TString user = "replicator@builtin";
        auto flags = TSchemaSyncEnv::DefaultFlags();
        flags.SetEnableAsyncIndexReplication(false);
        const TString create = "CREATE TABLE `/Root/src/t` (key Uint32, value Utf8, PRIMARY KEY (key), INDEX by_async GLOBAL ASYNC ON (value));";
        TSchemaSyncEnv env(true, flags, {
            create,
            TStringBuilder() << "GRANT 'ydb.database.connect' ON `/Root` TO `" << user << "`;",
            TStringBuilder() << "GRANT 'ydb.generic.full' ON `/Root/src` TO `" << user << "`;",
        }, "/Root/src", {}, {}, user);
        env.WaitFor([&] {
            return env.Describe().GetSchemaSync().NotReplicatedObjectsSize() == 1 && env.SyncDoneTargets() == 1;
        }, "index listed, scan confirmed");

        // Re-created while paused: the first round after the resume sees only the replacement.
        SetState(env, "STATE = 'PAUSED'");
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.Exec(env.Source, create);
        NYdb::NScheme::TSchemeClient client(env.Source.GetDriver());
        const auto status = client.ModifyPermissions("/Root/src/t",
            NYdb::NScheme::TModifyPermissionsSettings().AddInterruptInheritance(true)).GetValueSync();
        UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        // No later round applies: a second missing round would retire the old row.
        auto seen = std::make_shared<std::atomic<bool>>(false);
        InstallControllerGate(env, [seen](THolder<IActor> controller) -> IActor* {
            return new TRoundsAfterSkipGate(std::move(controller), "/Root/src/t", "Cannot describe table: UNAUTHORIZED", seen);
        });
        SetState(env, "STATE = 'STANDBY'");
        env.WaitFor([&] {
            const auto desc = env.Describe();
            return seen->load() && AnyOf(desc.GetSchemaSync().GetNotReplicatedObjects(), [](const auto& entry) {
                return entry.GetSrcPath() == "/Root/src/t" && entry.GetReason().StartsWith("Cannot describe table: UNAUTHORIZED");
            });
        }, "replacement listed with its reason", TDuration::Seconds(30));
        SetState(env, "STATE = 'PAUSED'");
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused again");
        // The old row waits for a second missing round.
        UNIT_ASSERT_VALUES_EQUAL_C(env.Describe().GetSchemaSync().GetObjectCount(), 1, env.Describe().ShortDebugString());

        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
        if (RebootAfterDone) {
            env.RebootController();
        }
        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 2, desc.ShortDebugString());
        const auto old = FindObject(env, "/Root/src/t", TObject::OBJECT_STATE_ACTIVE);
        UNIT_ASSERT_C(old.has_value(), desc.ShortDebugString());
        const auto replacement = FindObject(env, "/Root/src/t", TObject::OBJECT_STATE_BLOCKED);
        UNIT_ASSERT_C(replacement.has_value(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL((int)replacement->GetKind(), (int)TObject::OBJECT_KIND_TABLE);
        UNIT_ASSERT_STRING_CONTAINS(replacement->GetIssue(), "Not replicated: Cannot describe table: UNAUTHORIZED");
    }

    // A table kept at DONE for its skipped index does not hide a skipped topic that the last walk saw at its path.
    Y_UNIT_TEST(DoneKeepsTopicAtPathOfKeptTable) {
        using TObject = NKikimrReplication::TSchemaSyncState;
        auto flags = TSchemaSyncEnv::DefaultFlags();
        flags.SetEnableAsyncIndexReplication(false);
        TSchemaSyncEnv env(true, flags, {
            "CREATE TABLE `/Root/src/t` (key Uint32, value Utf8, PRIMARY KEY (key), INDEX by_async GLOBAL ASYNC ON (value));"});
        env.CreateTopic(env.Source, "/Root/src/topic");
        env.WaitFor([&] {
            return env.Describe().GetSchemaSync().NotReplicatedObjectsSize() == 2 && env.SyncDoneTargets() == 1;
        }, "index and topic listed, scan confirmed");
        SetState(env, "STATE = 'PAUSED'");
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");

        // Stands in for a topic that replaced the table between two walks: the table row is still in the catalog.
        const auto rows = env.LocalQuery(R"((
            (let range '('('ReplicationId (Null) (Void)) '('Id (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'SchemaObjects range '('Id) '()))))
        ))").GetValue().GetStruct(0).GetOptional().GetStruct(0);
        UNIT_ASSERT_VALUES_EQUAL(rows.ListSize(), 1);
        env.LocalQuery(Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'SchemaObjects key '('('SrcPath (Utf8 '"/Root/src/topic"))))))
        ))", env.GetReplicationId(), rows.GetList(0).GetStruct(0).GetOptional().GetUint64()));
        env.RebootController();

        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
        for (bool reboot : {false, true}) {
            if (reboot) {
                env.RebootController();
            }
            const auto desc = env.Describe();
            UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 2, desc.ShortDebugString());
            const auto table = FindObject(env, "/Root/src/topic", TObject::OBJECT_STATE_ACTIVE);
            UNIT_ASSERT_C(table.has_value(), desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL((int)table->GetKind(), (int)TObject::OBJECT_KIND_TABLE);
            const auto topic = FindObject(env, "/Root/src/topic", TObject::OBJECT_STATE_BLOCKED);
            UNIT_ASSERT_C(topic.has_value(), desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL((int)topic->GetKind(), (int)TObject::OBJECT_KIND_TOPIC);
            UNIT_ASSERT_VALUES_EQUAL(topic->GetIssue(), "Not replicated: Topics are not followed");
        }
    }

    // Index scans are confirmed like table scans; DONE lists a table whose finished index scan is not confirmed as not checked.
    Y_UNIT_TEST(DoneListsTableWithUnconfirmedIndexScan) {
        using TObject = NKikimrReplication::TSchemaSyncState;
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {
            "CREATE TABLE `/Root/src/t` (key Uint32, value Utf8, PRIMARY KEY (key), INDEX by_value GLOBAL SYNC ON (value));"});
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "a"u);)");
        env.WaitFor([&] { return env.Describe().TargetsSize() == 2 && env.SyncDoneTargets() == 2; },
            "table and index scans confirmed");

        // The index scan reads as unconfirmed; no round runs while paused to confirm it again.
        SetState(env, "STATE = 'PAUSED'");
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        env.LocalQuery(Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Targets key '('('InitialSyncDone (Bool 'false))))))
        ))", env.GetReplicationId(), TargetId(env, "/Root/src/t/by_value")));
        env.RebootController();
        UNIT_ASSERT_VALUES_EQUAL(env.SyncDoneTargets(), 1);

        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
        for (bool reboot : {false, true}) {
            if (reboot) {
                env.RebootController();
            }
            const auto desc = env.Describe();
            UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString());
            const auto object = FindObject(env, "/Root/src/t", TObject::OBJECT_STATE_ACTIVE);
            UNIT_ASSERT_C(object.has_value(), desc.ShortDebugString());
            UNIT_ASSERT(!object->HasTargetId());
            UNIT_ASSERT_VALUES_EQUAL(object->GetIssue(), "Initial scan not checked: DONE before its completion was confirmed");
        }
    }

    // A target from before the upgrade has no InitialSyncDone: DONE before a round checks it lists it as not checked.
    Y_UNIT_TEST(DoneListsPreUpgradeTargetAsNotChecked) {
        using TObject = NKikimrReplication::TSchemaSyncState;
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT});
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "a"u);)");
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && env.SyncDoneTargets() == 1; }, "t scanned");

        SetState(env, "STATE = 'PAUSED'");
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        env.LocalQuery(Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Targets key '('('InitialSyncDone (Null))))))
        ))", env.GetReplicationId(), TargetId(env, "/Root/src/t")));
        env.RebootController();
        UNIT_ASSERT_VALUES_EQUAL(env.SyncDoneTargets(), 0);

        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
        const auto object = FindObject(env, "/Root/src/t", TObject::OBJECT_STATE_ACTIVE);
        UNIT_ASSERT_C(object.has_value(), env.Describe().ShortDebugString());
        UNIT_ASSERT(!object->HasTargetId());
        UNIT_ASSERT_VALUES_EQUAL(object->GetIssue(), "Initial scan not checked: DONE before its completion was confirmed");
    }

    // DONE before a round confirmed late's initial scan lists late with the reason; the confirmed t is not listed.
    Y_UNIT_TEST(DoneListsTableWithUnconfirmedScan) {
        using TObject = NKikimrReplication::TSchemaSyncState;
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT});
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "a"u);)");
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && env.SyncDoneTargets() == 1; }, "t scanned");

        // late's source stream, and so its initial scan, waits for permission.
        env.SetCreateStreamLimit(0);
        env.Exec(env.Source, CreateLate);
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/late` (key, value) VALUES (2u, "b"u);)");
        env.WaitFor([&] { return env.Describe().TargetsSize() == 2; }, "late joined");

        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        env.SetCreateStreamLimit(1);
        env.PokeCreateStreamQueue();
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
        UNIT_ASSERT_VALUES_EQUAL(env.SyncDoneTargets(), 1);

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
            UNIT_ASSERT_VALUES_EQUAL(object->GetIssue(), "Initial scan not checked: DONE before its completion was confirmed");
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
        UNIT_ASSERT_VALUES_EQUAL(env.Counters()["SchemaSyncFailedTargets"], 1);
        env.RebootController();
        WaitTargetError(env);
    }

    // A hold taken before DONE is failed by DONE and reported: no round would ever release it.
    Y_UNIT_TEST(DoneFailsHeldTargetDuringBarrier) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT});
        StartBarrierOnT(env);
        // Only the hold requests a round now, and its recheck comes 5s later.
        const auto since = TInstant::Now();
        env.Destination.GetRuntime().GetAppData().ReplicationConfig.SetSchemaSyncPollIntervalSeconds(600);
        env.WaitRound(since);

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
        const auto since = TInstant::Now();
        env.Destination.GetRuntime().GetAppData().ReplicationConfig.SetSchemaSyncPollIntervalSeconds(600);
        env.WaitRound(since);

        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.RestartWorker(TWorkerId(env.GetReplicationId(), 1, 0));
        env.WaitFor([&] { return MissingCount(env) == 1; }, "worker error held and one round without t");
        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        WaitTargetError(env);
        env.RebootController();
        WaitTargetError(env);
    }

    Y_UNIT_TEST(ShouldStopIndexWorkerWhenRoundConfirmsHeldTableError) {
        // given
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateIndexedT});
        const auto index = WaitReplicatingIndexWorker(env);
        const auto table = env.Source.GetDescription("/Root/src/t").GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(table.CdcStreamsSize(), 1);

        // when
        env.Exec(env.Source, TStringBuilder() << "ALTER TABLE `/Root/src/t` DROP CHANGEFEED `"
            << table.GetCdcStreams(0).GetName() << "`;");

        // then
        env.WaitFor([&] { return env.WasWorkerStopped(index); }, "index worker stopped");
        UNIT_ASSERT_STRING_CONTAINS(env.Describe().GetState().GetError().ShortDebugString(), "Error in target");
    }

    // A hold survives a restart that comes before DONE; PAUSE keeps rounds from deciding it meanwhile.
    Y_UNIT_TEST(DoneFailsHeldTargetAcrossReboot) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT});
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && DstExists(env, "/Root/dst/t"); }, "target");
        const auto since = TInstant::Now();
        env.Destination.GetRuntime().GetAppData().ReplicationConfig.SetSchemaSyncPollIntervalSeconds(600);
        env.WaitRound(since);

        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.RestartWorker(TWorkerId(env.GetReplicationId(), 1, 0));
        env.WaitFor([&] { return MissingCount(env) == 1; }, "worker error held and one round without t");
        SetState(env, "STATE = 'PAUSED'");
        env.RebootController();
        SetState(env, "STATE = 'DONE', FAILOVER_MODE = 'FORCE'");
        WaitTargetError(env);
    }

    // A held worker error is shown on its target as a warning, also after a reboot reloads it.
    Y_UNIT_TEST(DescribeShowsHeldWorkerError) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT});
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && DstExists(env, "/Root/dst/t"); }, "target");
        const auto since = TInstant::Now();
        env.Destination.GetRuntime().GetAppData().ReplicationConfig.SetSchemaSyncPollIntervalSeconds(600);
        env.WaitRound(since);

        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.RestartWorker(TWorkerId(env.GetReplicationId(), 1, 0));
        env.WaitFor([&] { return MissingCount(env) == 1; }, "worker error held and one round without t");
        SetState(env, "STATE = 'PAUSED'"); // no round decides the hold meanwhile

        const auto check = [&] {
            const auto desc = env.Describe();
            UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 1, desc.ShortDebugString());
            const auto& target = desc.GetTargets(0);
            UNIT_ASSERT_VALUES_EQUAL(target.GetSrcPath(), "/Root/src/t");
            UNIT_ASSERT_VALUES_EQUAL_C(target.IssuesSize(), 1, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(target.GetIssues(0).severity(), static_cast<ui32>(NYdb::NIssue::ESeverity::Warning));
            UNIT_ASSERT_STRING_CONTAINS(target.GetIssues(0).message(), "Worker stopped, waiting for a schema sync round: ");
            UNIT_ASSERT_GT(target.GetIssues(0).message().size(), TStringBuf("Worker stopped, waiting for a schema sync round: ").size());
        };
        check();
        env.RebootController();
        check();

        // The warning is capped like any target issue, without splitting a multibyte character.
        const TStringBuf prefix = "Worker stopped, waiting for a schema sync round: ";
        const TString held = TString(2_KB - 4 - prefix.size(), 'x') + "\xE2\x82\xAC\xE2\x82\xAC\xE2\x82\xAC";
        env.LocalQuery(Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '1))))
            (return (AsList (UpdateRow 'Targets key '('('HeldError (Utf8 '"%s"))))))
        ))", env.GetReplicationId(), held.c_str()));
        env.RebootController();
        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 1, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetTargets(0).IssuesSize(), 1);
        const TString message = desc.GetTargets(0).GetIssues(0).message();
        UNIT_ASSERT_LE(message.size(), 2_KB);
        UNIT_ASSERT_GT(message.size(), 2_KB - 4);
        UNIT_ASSERT_C(IsUtf(message), message);
        UNIT_ASSERT(message.StartsWith("Worker stopped, waiting for a schema sync round: x"));
        UNIT_ASSERT(message.EndsWith("x..."));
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
