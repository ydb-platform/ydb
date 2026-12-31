#include "schema_sync_ut_env.h"

#include <ydb/core/protos/replication.pb.h>
#include <ydb/library/actors/core/executor_pool_base.h>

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

void ForgeSchemaReport(TSchemaSyncEnv& env, ui64 rid, ui64 tid, ui64 wid) {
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
    auto report = MakeHolder<TEvService::TEvSchemaChangeReport>();
    TWorkerId(rid, tid, wid).Serialize(*report->Record.MutableWorker());
    report->Record.MutableSchema()->CopyFrom(schema);
    ForwardToTablet(env.Destination.GetRuntime(), env.ControllerId, env.Destination.GetSender(), report.Release());
}

std::pair<ui32, bool> DesiredStateAndDeferred(TSchemaSyncEnv& env, ui64 rid) {
    const auto row = env.LocalQuery(Sprintf(R"((
        (let key '('('Id (Uint64 '%lu))))
        (return (AsList (SetResult 'R (SelectRow 'Replications key '('DesiredState 'DeferredAlter)))))
    ))", rid)).GetValue().GetStruct(0).GetOptional().GetOptional();
    // Struct members come sorted by name.
    const auto& deferred = row.GetStruct(0);
    return {row.GetStruct(1).GetOptional().GetUint32(), deferred.HasOptional() && deferred.GetOptional().GetBool()};
}

ui32 TargetDstState(TSchemaSyncEnv& env, ui64 rid, ui64 tid) {
    const auto row = env.LocalQuery(Sprintf(R"((
        (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
        (return (AsList (SetResult 'R (SelectRow 'Targets key '('DstState)))))
    ))", rid, tid)).GetValue().GetStruct(0).GetOptional();
    UNIT_ASSERT_C(row.HasOptional(), "target removed");
    return row.GetOptional().GetStruct(0).GetOptional().GetUint32();
}

void InjectDstDropFailure(TSchemaSyncEnv& env, ui64 rid, ui64 tid) {
    ForwardToTablet(env.Destination.GetRuntime(), env.ControllerId, env.Destination.GetSender(),
        NActors::NewEvent<TEvPrivate::TEvDropStreamResult>(rid, tid, NYdb::TStatus(NYdb::EStatus::SUCCESS, {})));
    ForwardToTablet(env.Destination.GetRuntime(), env.ControllerId, env.Destination.GetSender(),
        NActors::NewEvent<TEvPrivate::TEvDropDstResult>(rid, tid, NKikimrScheme::StatusSchemeError, "injected"));
}

// Drops the source table and fails its destination drop until the target is left in Error.
// The real drop waits for a tx id until the caller releases HoldAllocateTxId.
void FailDstDrop(TSchemaSyncEnv& env, ui64 rid, ui64 tid) {
    env.HoldAllocateTxId(true);
    env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
    const auto deadline = TInstant::Now() + TDuration::Seconds(60);
    for (ui32 i = 0;; ++i) {
        InjectDstDropFailure(env, rid, tid);
        if (i % 20 == 0 && TargetDstState(env, rid, tid) == static_cast<ui32>(TReplication::EDstState::Error)) {
            UNIT_ASSERT(DstExists(env, "/Root/dst/t"));
            return;
        }
        UNIT_ASSERT_C(TInstant::Now() < deadline, "Timed out waiting for target in error");
        Sleep(TDuration::MilliSeconds(5));
    }
}

// A round that started before PAUSE may still retry the drop: fail it again until PAUSE stops the rounds.
void KeepFailingDstDropUntilPaused(TSchemaSyncEnv& env, ui64 rid, ui64 tid, TDuration roundInterval) {
    const auto deadline = TInstant::Now() + TDuration::Seconds(60);
    TInstant pausedAt;
    for (ui32 i = 0;; ++i) {
        InjectDstDropFailure(env, rid, tid);
        if (i % 20 == 0) {
            if (!pausedAt && DesiredStateAndDeferred(env, rid).first == static_cast<ui32>(TReplication::EState::Paused)) {
                pausedAt = TInstant::Now();
            }
            if (pausedAt && TInstant::Now() > pausedAt + roundInterval
                && TargetDstState(env, rid, tid) == static_cast<ui32>(TReplication::EDstState::Error))
            {
                return;
            }
        }
        UNIT_ASSERT_C(TInstant::Now() < deadline, "Timed out waiting for pause with the target in error");
        Sleep(TDuration::MilliSeconds(5));
    }
}

void PauseWithFailedDstDrop(TSchemaSyncEnv& env, ui64 rid, ui64 tid) {
    FailDstDrop(env, rid, tid);

    NKikimrSchemeOp::TReplicationDescription pause;
    pause.MutableState()->MutablePaused();
    UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause, false), NKikimrScheme::StatusAccepted);
    const auto interval = env.Destination.GetRuntime().GetAppData().ReplicationConfig.GetSchemaSyncPollIntervalSeconds();
    KeepFailingDstDropUntilPaused(env, rid, tid, TDuration::Seconds(interval));
    env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
}

bool TargetExists(TSchemaSyncEnv& env, ui64 rid, ui64 tid) {
    return env.LocalQuery(Sprintf(R"((
        (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
        (return (AsList (SetResult 'R (SelectRow 'Targets key '('DstState)))))
    ))", rid, tid)).GetValue().GetStruct(0).GetOptional().HasOptional();
}

ui32 TargetStreamState(TSchemaSyncEnv& env, ui64 rid, ui64 tid) {
    const auto row = env.LocalQuery(Sprintf(R"((
        (let key '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu))))
        (return (AsList (SetResult 'R (SelectRow 'SrcStreams key '('State)))))
    ))", rid, tid)).GetValue().GetStruct(0).GetOptional();
    UNIT_ASSERT_C(row.HasOptional(), "stream row removed");
    return row.GetOptional().GetStruct(0).GetOptional().GetUint32();
}

// Fails the pending source stream drop until the target is left in Error.
void FailStreamDrop(TSchemaSyncEnv& env, ui64 rid, ui64 tid) {
    const auto deadline = TInstant::Now() + TDuration::Seconds(60);
    for (ui32 i = 0;; ++i) {
        ForwardToTablet(env.Destination.GetRuntime(), env.ControllerId, env.Destination.GetSender(),
            NActors::NewEvent<TEvPrivate::TEvDropStreamResult>(rid, tid, NYdb::TStatus(NYdb::EStatus::UNAUTHORIZED, {})));
        if (i % 20 == 0 && TargetStreamState(env, rid, tid) == static_cast<ui32>(TReplication::EStreamState::Error)) {
            return;
        }
        UNIT_ASSERT_C(TInstant::Now() < deadline, "Timed out waiting for the stream in error");
        Sleep(TDuration::MilliSeconds(5));
    }
}

// Sets a column of the source path's catalog rows; a restart loads it.
void SetObjectColumn(TSchemaSyncEnv& env, const TString& srcPath, const TString& column, ui64 value) {
    const auto rid = env.GetReplicationId();
    const auto objects = env.LocalQuery(Sprintf(R"((
        (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('Id (Null) (Void))))
        (return (AsList (SetResult 'R (SelectRange 'SchemaObjects range '('Id 'SrcPath) '()))))
    ))", rid, rid)).GetValue().GetStruct(0).GetOptional().GetStruct(0);
    ui32 updated = 0;
    for (ui32 i = 0; i < objects.ListSize(); ++i) {
        const auto& row = objects.GetList(i);
        if (row.GetStruct(1).GetOptional().GetText() != srcPath) {
            continue;
        }
        env.LocalQuery(Sprintf(R"((
            (let object '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'SchemaObjects object '('('%s (Uint64 '%lu))))))
        ))", rid, row.GetStruct(0).GetOptional().GetUint64(), column.c_str(), value));
        ++updated;
    }
    UNIT_ASSERT_C(updated, "no object for " << srcPath);
}

ui64 ObjectColumn(TSchemaSyncEnv& env, const TString& srcPath, const TString& column) {
    const auto rid = env.GetReplicationId();
    const auto objects = env.LocalQuery(Sprintf(R"((
        (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('Id (Null) (Void))))
        (return (AsList (SetResult 'R (SelectRange 'SchemaObjects range '('SrcPath '%s) '()))))
    ))", rid, rid, column.c_str())).GetValue().GetStruct(0).GetOptional().GetStruct(0);
    for (ui32 i = 0; i < objects.ListSize(); ++i) {
        const auto& row = objects.GetList(i);
        // Struct members are sorted by name: the RemovalRetry* column comes before SrcPath.
        if (row.GetStruct(1).GetOptional().GetText() == srcPath) {
            const auto& value = row.GetStruct(0);
            return value.HasOptional() ? value.GetOptional().GetUint64() : 0;
        }
    }
    UNIT_FAIL("no object for " << srcPath);
    return 0;
}

TString LastWalkTime(const NKikimrReplication::TEvDescribeReplicationResult& desc) {
    return desc.GetSchemaSync().GetLastWalkTime().ShortDebugString();
}

bool IsStreamRemoving(TSchemaSyncEnv& env, ui64 rid, ui64 tid) {
    return TargetStreamState(env, rid, tid) == static_cast<ui32>(TReplication::EStreamState::Removing);
}

ui64 IndexTargetId(TSchemaSyncEnv& env, const TString& dstPrefix) {
    const auto desc = env.Describe();
    for (const auto& target : desc.GetTargets()) {
        if (target.GetDstPath().StartsWith(dstPrefix)) {
            return target.GetId();
        }
    }
    UNIT_FAIL("no index target under " << dstPrefix);
    return 0;
}

// Holds the controller's schema round wakeups and results (Progress may start a due round directly); notifies on the first one.
class TSchemaRoundGate: public TDecorator {
public:
    TSchemaRoundGate(THolder<IActor> actor, TActorId notify)
        : TDecorator(std::move(actor))
        , Notify(notify)
    {}

    bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext& ctx) override {
        if (ev->GetTypeRewrite() != TEvPrivate::TEvRunSchemaSyncRound::EventType
            && ev->GetTypeRewrite() != TEvPrivate::TEvSchemaRoundResult::EventType)
        {
            return true;
        }
        if (Held.empty()) {
            ctx.Send(Notify, NActors::NewEvent<TEvents::TEvWakeup>());
        }
        Held.push_back(std::move(ev));
        return false;
    }

private:
    const TActorId Notify;
    TVector<TAutoPtr<IEventHandle>> Held;
};

class TGateInstaller: public TActorRunnableItem::TImpl<TGateInstaller> {
public:
    explicit TGateInstaller(THolder<IActor> installer)
        : Installer(std::move(installer))
    {}

    void DoRun(IActor* controller) noexcept {
        const std::unique_ptr<TGateInstaller> self(this);
        if (controller) {
            TActivationContext::RegisterWithSameMailbox(Installer.Release(), controller->SelfId());
        }
    }

private:
    THolder<IActor> Installer;
};

// Swaps the gate in on the controller's mailbox (observers miss its self-sent events on real threads) and waits for a held round.
void HoldSchemaRounds(TSchemaSyncEnv& env) {
    auto& runtime = env.Destination.GetRuntime();
    const auto controller = ResolveTablet(runtime, env.ControllerId);
    const auto installed = runtime.AllocateEdgeActor();
    const auto held = runtime.AllocateEdgeActor();
    THolder<IActor> installer(new TFunctorActor([controller, held] {
        auto& mailbox = TActivationContext::AsActorContext().Mailbox;
        THolder<IActor> gate(new TSchemaRoundGate(THolder<IActor>(mailbox.DetachActor(controller.LocalId())), held));
        DoActorInit(TActivationContext::ActorSystem(), gate.Get(), controller, {});
        mailbox.AttachActor(controller.LocalId(), gate.Release());
    }, installed));
    auto request = NActors::MakeEventUnique<TEvents::TEvResumeRunnable>(nullptr);
    request->Item = new TGateInstaller(std::move(installer));
    runtime.Send(IEventHandle::New(controller, installed, request.release(), TEvents::TEvResumeRunnable::EventFlags));
    UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(installed, TDuration::Seconds(30)));
    // A round timer or result is pending whenever no round applies: once one is held, none applies.
    UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(held, TDuration::Seconds(30)));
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
        // Rounds slow enough that the old incarnation cannot see the drop twice before the restart.
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT}, "/Root/src", {}, {}, "root@builtin", 0, 5);
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "a"u);)");
        WaitReplicated(env, R"([[[1u];["a"]]])");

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
        env.WaitFor([&] {
            ForgeSchemaReport(env, rid, tid, workers[0]);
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

    // No round runs under DONE: DONE itself retries the failed destination drop and waits for it.
    Y_UNIT_TEST(DoneRetriesFailedDstDrop) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT, CreateKeep}, "/Root/src", {}, {}, "root@builtin", 0, 3);
        env.WaitFor([&] { return env.Describe().TargetsSize() == 2 && DstExists(env, "/Root/dst/t"); }, "targets");
        const auto rid = env.GetReplicationId();
        const auto tid = TargetId(env.Describe(), "/Root/dst/t");
        FailDstDrop(env, rid, tid);
        env.HoldAllocateTxId(false);

        env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
            << "` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 1, desc.ShortDebugString());
        UNIT_ASSERT(!DstExists(env, "/Root/dst/t"));
        UNIT_ASSERT(DstExists(env, "/Root/dst/keep"));
    }

    Y_UNIT_TEST(DropDuringCdcConsumerCreationSurvivesReboot) {
        class THoldStreamResult: public TDecorator {
        public:
            THoldStreamResult(THolder<IActor> actor, ui64 targetId)
                : TDecorator(std::move(actor))
                , TargetId(targetId)
            {
            }

            bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext&) override {
                using TResult = TEvPrivate::TEvCreateStreamResult;
                return ev->GetTypeRewrite() != TResult::EventType || ev->Get<TResult>()->TargetId != TargetId;
            }

        private:
            const ui64 TargetId;
        };

        TSchemaSyncEnv env(true, TSchemaSyncEnv::CdcFlags());
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        env.Exec(env.Destination, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');");
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        env.Exec(env.Source, CreateT);
        env.Exec(env.Source, "ALTER TABLE `/Root/src/t` ADD CHANGEFEED feed WITH (FORMAT = 'JSON', MODE = 'UPDATES');");

        env.SetCreateStreamLimit(0);
        env.Exec(env.Destination, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'STANDBY');");
        env.WaitFor([&] { return env.Describe().TargetsSize() == 2; }, "table and feed");
        const auto tid = TargetId(env.Describe(), "/Root/dst/t/feed");
        InstallControllerGate(env, [tid](THolder<IActor> controller) -> IActor* {
            return new THoldStreamResult(std::move(controller), tid);
        });
        env.SetCreateStreamLimit(2);
        env.PokeCreateStreamQueue();

        const auto topic = [&] {
            return env.Source.GetDescription("/Root/src/t/feed/streamImpl").GetPathDescription();
        };
        env.WaitFor([&] {
            return topic().GetPersQueueGroup().GetPQTabletConfig().ConsumersSize() == 1;
        }, "consumer committed before callback");

        // Keep the tablet alive until the test observes the reboot.
        env.SetDropStreamLimit(0);
        const auto rid = env.GetReplicationId();
        NYdb::NTable::TTableClient client(env.Destination.GetDriver());
        auto session = client.CreateSession().GetValueSync().GetSession();
        auto drop = session.ExecuteSchemeQuery("DROP ASYNC REPLICATION `/Root/replication`;");
        env.WaitFor([&] {
            const auto row = env.LocalQuery(Sprintf(R"((
                (let key '('('Id (Uint64 '%lu))))
                (return (AsList (SetResult 'R (SelectRow 'Replications key '('State)))))
            ))", rid)).GetValue().GetStruct(0).GetOptional();
            return row.HasOptional() && row.GetOptional().GetStruct(0).GetOptional().GetUint32() == static_cast<ui32>(TReplication::EState::Removing);
        }, "DROP persisted before reboot");

        UNIT_ASSERT_VALUES_EQUAL(TargetStreamState(env, rid, tid), static_cast<ui32>(TReplication::EStreamState::Creating));
        env.RebootController();
        env.WaitFor([&] {
            return TargetStreamState(env, rid, tid) == static_cast<ui32>(TReplication::EStreamState::Removing);
        }, "creator finished after reboot");

        env.SetDropStreamLimit(2);
        env.PokeDropStreamQueue();
        env.WaitFor([&] { return drop.HasValue(); }, "DROP completed");
        const auto result = drop.GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto source = topic();
        UNIT_ASSERT(source.HasPersQueueGroup());
        UNIT_ASSERT_VALUES_EQUAL(source.GetPersQueueGroup().GetPQTabletConfig().ConsumersSize(), 0);
    }

    Y_UNIT_TEST(DropStopsCdcAfterFailedTableRemoval) {
        const TString feed = "ALTER TABLE `/Root/src/t` ADD CHANGEFEED feed WITH (FORMAT = 'JSON', MODE = 'UPDATES');";
        TSchemaSyncEnv env(true, TSchemaSyncEnv::CdcFlags(), {CreateT, feed});
        const auto topic = [&] {
            return env.Destination.GetDescription("/Root/dst/t/feed/streamImpl").GetPathDescription();
        };
        env.WaitFor([&] {
            return topic().GetPersQueueGroup().GetPQTabletConfig().GetPartitionConfig().HasMirrorFrom();
        }, "CDC mirror started");

        const auto rid = env.GetReplicationId();
        const auto tid = TargetId(env.Describe(), "/Root/dst/t");
        PauseWithFailedDstDrop(env, rid, tid);
        env.HoldAllocateTxId(false);

        env.Exec(env.Destination, "DROP ASYNC REPLICATION `/Root/replication`;");
        const auto retained = topic();
        UNIT_ASSERT(retained.HasPersQueueGroup());
        UNIT_ASSERT(!retained.GetPersQueueGroup().GetPQTabletConfig().GetPartitionConfig().HasMirrorFrom());
    }

    // From PAUSED no round timer is left: the DONE that restarts the removal must start its remover itself.
    Y_UNIT_TEST(DoneFromPausedRetriesFailedDstDrop) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT, CreateKeep}, "/Root/src", {}, {}, "root@builtin", 0, 3);
        env.WaitFor([&] { return env.Describe().TargetsSize() == 2 && DstExists(env, "/Root/dst/t"); }, "targets");
        const auto rid = env.GetReplicationId();
        const auto tid = TargetId(env.Describe(), "/Root/dst/t");
        PauseWithFailedDstDrop(env, rid, tid);
        UNIT_ASSERT_VALUES_EQUAL(TargetDstState(env, rid, tid), static_cast<ui32>(TReplication::EDstState::Error));
        // Let the last scheduled round fire: nothing else wakes the replication up.
        Sleep(TDuration::Seconds(4));
        env.HoldAllocateTxId(false);

        env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
            << "` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 1, desc.ShortDebugString());
        UNIT_ASSERT(!DstExists(env, "/Root/dst/t"));
        UNIT_ASSERT(DstExists(env, "/Root/dst/keep"));
    }

    // A failed changefeed drop keeps the stream for the next round; the retry confirms it is gone with the table.
    Y_UNIT_TEST(FailedStreamDropIsRetried) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT, CreateKeep}, "/Root/src", {}, {}, "root@builtin", 0, 3);
        env.WaitFor([&] { return env.Describe().TargetsSize() == 2 && DstExists(env, "/Root/dst/t"); }, "targets");
        const auto rid = env.GetReplicationId();
        const auto tid = TargetId(env.Describe(), "/Root/dst/t");
        // The real drop waits for permission: the injected failure answers first.
        env.SetDropStreamLimit(0);

        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        const auto deadline = TInstant::Now() + TDuration::Seconds(60);
        for (ui32 i = 0;; ++i) {
            ForwardToTablet(env.Destination.GetRuntime(), env.ControllerId, env.Destination.GetSender(),
                NActors::NewEvent<TEvPrivate::TEvDropStreamResult>(rid, tid, NYdb::TStatus(NYdb::EStatus::UNAUTHORIZED, {})));
            if (i % 20 == 0 && TargetStreamState(env, rid, tid) == static_cast<ui32>(TReplication::EStreamState::Error)) {
                break;
            }
            UNIT_ASSERT_C(TInstant::Now() < deadline, "Timed out waiting for the stream in error");
            Sleep(TDuration::MilliSeconds(5));
        }
        UNIT_ASSERT(DstExists(env, "/Root/dst/t"));
        env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 2);

        env.SetDropStreamLimit(1);
        env.PokeDropStreamQueue();
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && !DstExists(env, "/Root/dst/t"); },
            "stream drop retried, destination dropped");
        const auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 1);
    }

    // Rounds retry a failed destination drop after a backoff; the retry then frees the path for the new table.
    Y_UNIT_TEST(FailedDstDropBacksOff) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT, CreateKeep});
        env.WaitFor([&] { return env.Describe().TargetsSize() == 2 && DstExists(env, "/Root/dst/t"); }, "targets");
        const auto rid = env.GetReplicationId();
        const auto tid = TargetId(env.Describe(), "/Root/dst/t");
        // The failure doubles it to the 10 min cap: the rounds below run inside the backoff whatever their pace.
        SetObjectColumn(env, "/Root/src/t", "RemovalRetryDelay", TDuration::Minutes(10).MicroSeconds());
        env.RebootController();
        FailDstDrop(env, rid, tid);
        env.HoldAllocateTxId(false);
        env.Exec(env.Source, CreateT);

        env.WaitRound();
        env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL(TargetDstState(env, rid, tid), static_cast<ui32>(TReplication::EDstState::Error));

        // The backoff over, a round retries the drop.
        SetObjectColumn(env, "/Root/src/t", "RemovalRetryAfter", 0);
        env.RebootController();

        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.TargetsSize() == 2 && AnyOf(desc.GetTargets(), [&](const auto& target) {
                return target.GetDstPath() == "/Root/dst/t" && target.GetId() != tid;
            });
        }, "new generation joined");
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "new"u);)");
        WaitReplicated(env, R"([[[1u];["new"]]])");
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().GetSchemaSync().GetObjectCount(), 2);
    }

    // A failed index changefeed drop keeps its backoff when the table drop then succeeds, and polls do not walk during it.
    Y_UNIT_TEST(FailedIndexStreamDropBacksOffAfterTableDropped) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {R"(CREATE TABLE `/Root/src/t` (
            key Uint32, value Utf8, PRIMARY KEY (key), INDEX by_value GLOBAL SYNC ON (value));)", CreateKeep},
            "/Root/src", {}, {}, "root@builtin", 3600);
        env.WaitFor([&] { return env.Describe().TargetsSize() == 3 && DstExists(env, "/Root/dst/t"); }, "targets");
        const auto rid = env.GetReplicationId();
        const auto desc = env.Describe();
        const auto tid = TargetId(desc, "/Root/dst/t");
        ui64 indexTid = 0;
        for (const auto& target : desc.GetTargets()) {
            if (target.GetDstPath().StartsWith("/Root/dst/t/")) {
                indexTid = target.GetId();
            }
        }
        UNIT_ASSERT(indexTid);
        // Source version changes do not walk: only the backoff check decides. A restart walks once to see the drop.
        // No round may persist the object over the seed before the restart loads it.
        HoldSchemaRounds(env);
        SetObjectColumn(env, "/Root/src/t", "RemovalRetryDelay", TDuration::Minutes(10).MicroSeconds());
        env.SetDropStreamLimit(0);
        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.RebootController();
        env.WaitFor([&] { return IsStreamRemoving(env, rid, tid) && IsStreamRemoving(env, rid, indexTid); }, "removal");

        FailStreamDrop(env, rid, indexTid);
        UNIT_ASSERT_VALUES_EQUAL(ObjectColumn(env, "/Root/src/t", "RemovalRetryDelay"), TDuration::Minutes(10).MicroSeconds());
        ForwardToTablet(env.Destination.GetRuntime(), env.ControllerId, env.Destination.GetSender(),
            NActors::NewEvent<TEvPrivate::TEvDropStreamResult>(rid, tid, NYdb::TStatus(NYdb::EStatus::SUCCESS, {})));
        env.WaitFor([&] { return TargetDstState(env, rid, tid) == static_cast<ui32>(TReplication::EDstState::Done); },
            "table dropped and parked");

        env.WaitRound();
        const auto walk = LastWalkTime(env.WaitRound());
        // A held recheck left from a hold that a round has since released.
        ForwardToTablet(env.Destination.GetRuntime(), env.ControllerId, env.Destination.GetSender(),
            NActors::NewEvent<TEvPrivate::TEvRunSchemaSyncRound>(rid, true, true));
        for (int i = 0; i < 3; ++i) {
            const auto round = env.WaitRound();
            UNIT_ASSERT_VALUES_EQUAL_C(LastWalkTime(round), walk, round.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(TargetStreamState(env, rid, indexTid), static_cast<ui32>(TReplication::EStreamState::Error));
        }
    }

    // Table and index changefeed drops failing in one attempt advance the object's backoff once.
    Y_UNIT_TEST(SiblingStreamDropFailuresAdvanceBackoffOnce) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {R"(CREATE TABLE `/Root/src/t` (
            key Uint32, value Utf8, PRIMARY KEY (key), INDEX by_value GLOBAL SYNC ON (value));)", CreateKeep});
        env.WaitFor([&] { return env.Describe().TargetsSize() == 3 && DstExists(env, "/Root/dst/t"); }, "targets");
        const auto rid = env.GetReplicationId();
        const auto desc = env.Describe();
        const auto tid = TargetId(desc, "/Root/dst/t");
        ui64 indexTid = 0;
        for (const auto& target : desc.GetTargets()) {
            if (target.GetDstPath().StartsWith("/Root/dst/t/")) {
                indexTid = target.GetId();
            }
        }
        UNIT_ASSERT(indexTid);
        env.SetDropStreamLimit(0);
        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.WaitFor([&] { return IsStreamRemoving(env, rid, tid) && IsStreamRemoving(env, rid, indexTid); }, "removal");

        FailStreamDrop(env, rid, indexTid);
        FailStreamDrop(env, rid, tid);
        UNIT_ASSERT_VALUES_EQUAL(ObjectColumn(env, "/Root/src/t", "RemovalRetryDelay"), TDuration::Seconds(5).MicroSeconds());
    }

    // A sibling failure of the same attempt after the deadline, with no retry started, does not advance the backoff.
    Y_UNIT_TEST(LateSiblingStreamDropFailureAdvancesBackoffOnce) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {R"(CREATE TABLE `/Root/src/t` (
            key Uint32, value Utf8, PRIMARY KEY (key), INDEX by_value GLOBAL SYNC ON (value));)", CreateKeep},
            "/Root/src", {}, {}, "root@builtin", 3600);
        env.WaitFor([&] { return env.Describe().TargetsSize() == 3 && DstExists(env, "/Root/dst/t"); }, "targets");
        const auto rid = env.GetReplicationId();
        const auto tid = TargetId(env.Describe(), "/Root/dst/t");
        const auto indexTid = IndexTargetId(env, "/Root/dst/t/");
        env.SetDropStreamLimit(0);
        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.RebootController();
        env.WaitFor([&] { return IsStreamRemoving(env, rid, tid) && IsStreamRemoving(env, rid, indexTid); }, "removal");
        // No round may retry the table before the index result.
        HoldSchemaRounds(env);

        FailStreamDrop(env, rid, tid);
        UNIT_ASSERT_VALUES_EQUAL(ObjectColumn(env, "/Root/src/t", "RemovalRetryDelay"), TDuration::Seconds(5).MicroSeconds());
        Sleep(TDuration::Seconds(6));
        // No round has retried the table meanwhile: the index failure belongs to the same attempt.
        UNIT_ASSERT_VALUES_EQUAL(TargetStreamState(env, rid, tid), static_cast<ui32>(TReplication::EStreamState::Error));
        FailStreamDrop(env, rid, indexTid);
        UNIT_ASSERT_VALUES_EQUAL(ObjectColumn(env, "/Root/src/t", "RemovalRetryDelay"), TDuration::Seconds(5).MicroSeconds());
    }

    // A table drop that succeeds while a sibling index retry is in flight keeps the history: the next failure doubles it.
    Y_UNIT_TEST(TableDropDuringIndexRetryKeepsBackoff) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {R"(CREATE TABLE `/Root/src/t` (
            key Uint32, value Utf8, PRIMARY KEY (key), INDEX by_value GLOBAL SYNC ON (value));)", CreateKeep},
            "/Root/src", {}, {}, "root@builtin", 3600);
        env.WaitFor([&] { return env.Describe().TargetsSize() == 3 && DstExists(env, "/Root/dst/t"); }, "targets");
        const auto rid = env.GetReplicationId();
        const auto tid = TargetId(env.Describe(), "/Root/dst/t");
        const auto indexTid = IndexTargetId(env, "/Root/dst/t/");
        env.SetDropStreamLimit(0);
        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.RebootController();
        env.WaitFor([&] { return IsStreamRemoving(env, rid, tid) && IsStreamRemoving(env, rid, indexTid); }, "removal");
        FailStreamDrop(env, rid, indexTid);
        FailStreamDrop(env, rid, tid);
        UNIT_ASSERT_VALUES_EQUAL(ObjectColumn(env, "/Root/src/t", "RemovalRetryDelay"), TDuration::Seconds(5).MicroSeconds());

        // The backoff over, the restart's round retries both.
        SetObjectColumn(env, "/Root/src/t", "RemovalRetryAfter", 0);
        env.RebootController();
        env.WaitFor([&] { return IsStreamRemoving(env, rid, tid) && IsStreamRemoving(env, rid, indexTid); }, "retry");

        ForwardToTablet(env.Destination.GetRuntime(), env.ControllerId, env.Destination.GetSender(),
            NActors::NewEvent<TEvPrivate::TEvDropStreamResult>(rid, tid, NYdb::TStatus(NYdb::EStatus::SUCCESS, {})));
        env.WaitFor([&] { return TargetDstState(env, rid, tid) == static_cast<ui32>(TReplication::EDstState::Done); },
            "table dropped and parked");
        UNIT_ASSERT(IsStreamRemoving(env, rid, indexTid));
        FailStreamDrop(env, rid, indexTid);
        UNIT_ASSERT_VALUES_EQUAL(ObjectColumn(env, "/Root/src/t", "RemovalRetryDelay"), TDuration::Seconds(10).MicroSeconds());
    }

    // Repeated removal failures at a 1 s poll are retried a bounded number of times, not on every round.
    Y_UNIT_TEST(FailedStreamDropBacksOff) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT, CreateKeep});
        env.WaitFor([&] { return env.Describe().TargetsSize() == 2 && DstExists(env, "/Root/dst/t"); }, "targets");
        const auto rid = env.GetReplicationId();
        const auto tid = TargetId(env.Describe(), "/Root/dst/t");
        env.SetDropStreamLimit(0);
        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        FailStreamDrop(env, rid, tid);

        ui32 attempts = 0;
        const auto end = TInstant::Now() + TDuration::Seconds(10);
        while (TInstant::Now() < end) {
            if (IsStreamRemoving(env, rid, tid)) {
                ++attempts;
                FailStreamDrop(env, rid, tid);
            }
            Sleep(TDuration::MilliSeconds(50));
        }
        UNIT_ASSERT_C(attempts >= 1 && attempts <= 3, "attempts: " << attempts);

        env.SetDropStreamLimit(1);
        env.PokeDropStreamQueue();
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && !DstExists(env, "/Root/dst/t"); },
            "removal retried after the backoff");
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().GetSchemaSync().GetObjectCount(), 1);
    }

    // DONE retries a failed removal at once, whatever its round backoff.
    Y_UNIT_TEST(DoneIgnoresRemovalBackoff) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT, CreateKeep});
        env.WaitFor([&] { return env.Describe().TargetsSize() == 2 && DstExists(env, "/Root/dst/t"); }, "targets");
        const auto rid = env.GetReplicationId();
        const auto tid = TargetId(env.Describe(), "/Root/dst/t");
        // The failure doubles it to the 10 min cap.
        SetObjectColumn(env, "/Root/src/t", "RemovalRetryDelay", TDuration::Minutes(10).MicroSeconds());
        // Load the seed before a round that sees the drop persists the object over it.
        env.RebootController();
        env.SetDropStreamLimit(0);
        env.Exec(env.Source, "DROP TABLE `/Root/src/t`;");
        env.WaitFor([&] { return IsStreamRemoving(env, rid, tid); }, "removal");
        FailStreamDrop(env, rid, tid);
        UNIT_ASSERT_VALUES_EQUAL(ObjectColumn(env, "/Root/src/t", "RemovalRetryDelay"), TDuration::Minutes(10).MicroSeconds());
        const auto retryAfter = TInstant::MicroSeconds(ObjectColumn(env, "/Root/src/t", "RemovalRetryAfter"));

        env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
            << "` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
        env.WaitFor([&] { return IsStreamRemoving(env, rid, tid); }, "DONE retry");
        UNIT_ASSERT_C(TInstant::Now() < retryAfter, "DONE waited for the backoff");

        env.SetDropStreamLimit(1);
        env.PokeDropStreamQueue();
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 1, desc.ShortDebugString());
        UNIT_ASSERT(!DstExists(env, "/Root/dst/t"));
    }

    // A replication DROP CASCADE does not wait for a round to retry a failed destination drop.
    Y_UNIT_TEST(DropCascadeAfterFailedDstDrop) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT, CreateKeep}, "/Root/src", {}, {}, "root@builtin", 0, 3);
        env.WaitFor([&] { return env.Describe().TargetsSize() == 2 && DstExists(env, "/Root/dst/t"); }, "targets");
        const auto rid = env.GetReplicationId();
        const auto tid = TargetId(env.Describe(), "/Root/dst/t");
        FailDstDrop(env, rid, tid);

        auto& runtime = env.Destination.GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        auto drop = MakeHolder<TEvController::TEvDropReplication>();
        env.ReplicationPathId.ToProto(drop->Record.MutablePathId());
        drop->Record.SetCascade(true);
        ForwardToTablet(runtime, env.ControllerId, edge, drop.Release());
        // Fail the drop under DROP too: the target must go anyway, before the real drop gets a tx id.
        const auto deadline = TInstant::Now() + TDuration::Seconds(60);
        for (ui32 i = 0;; ++i) {
            ForwardToTablet(runtime, env.ControllerId, env.Destination.GetSender(),
                NActors::NewEvent<TEvPrivate::TEvDropDstResult>(rid, tid, NKikimrScheme::StatusSchemeError, "injected"));
            if (i % 20 == 0 && !TargetExists(env, rid, tid)) {
                break;
            }
            UNIT_ASSERT_C(TInstant::Now() < deadline, "Timed out waiting for the failed target to go");
            Sleep(TDuration::MilliSeconds(5));
        }
        UNIT_ASSERT(DstExists(env, "/Root/dst/t"));
        env.HoldAllocateTxId(false);
        auto result = runtime.GrabEdgeEvent<TEvController::TEvDropReplicationResult>(edge, TDuration::Seconds(60));
        UNIT_ASSERT_C(result, "Timed out waiting for the replication drop");
        UNIT_ASSERT_C(result->Get()->Record.GetStatus() == NKikimrReplication::TEvDropReplicationResult::SUCCESS,
            result->Get()->Record.ShortDebugString());
    }

    Y_UNIT_TEST(RemovalErasesBarrierBeforeDstDrop) {
        // Rounds far enough apart that a round in flight at PAUSE is the last one.
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {
            "CREATE TABLE `/Root/src/t` (key Uint32, value Utf8, PRIMARY KEY (key)) WITH (UNIFORM_PARTITIONS = 2);",
            CreateKeep}, "/Root/src", {}, {}, "root@builtin", 0, 3);
        env.WaitFor([&] { return env.Describe().TargetsSize() == 2 && DstExists(env, "/Root/dst/t"); }, "targets");
        const auto rid = env.GetReplicationId();
        const auto tid = TargetId(env.Describe(), "/Root/dst/t");
        TVector<ui64> workers;
        env.WaitFor([&] { workers = TargetWorkers(env, rid, tid); return workers.size() == 2; }, "two workers");
        env.WaitFor([&] {
            ForgeSchemaReport(env, rid, tid, workers[0]);
            Sleep(TDuration::MilliSeconds(200));
            return CountBarrierWorkers(env, rid) == 2;
        }, "collecting barrier");

        FailDstDrop(env, rid, tid);
        UNIT_ASSERT(IsDropping(env));

        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause, false), NKikimrScheme::StatusAccepted);
        KeepFailingDstDropUntilPaused(env, rid, tid, TDuration::Seconds(3));
        UNIT_ASSERT(!DesiredStateAndDeferred(env, rid).second);
        UNIT_ASSERT_VALUES_EQUAL(CountBarrierWorkers(env, rid), 0);
        UNIT_ASSERT_VALUES_EQUAL(TargetDstState(env, rid, tid), static_cast<ui32>(TReplication::EDstState::Error));

        env.RebootController();
        UNIT_ASSERT_VALUES_EQUAL(CountBarrierWorkers(env, rid), 0);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        UNIT_ASSERT(!DesiredStateAndDeferred(env, rid).second);
    }
}

}
