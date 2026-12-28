#include "replication.h"
#include "schema_sync.h"
#include "schema_sync_ut_env.h"

#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tablet/resource_broker.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/library/actors/core/executor_pool_base.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>

#include <util/system/mutex.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NReplication::NController {

// Holds stream create requests at the controller until released; logs create and drop results.
struct TStreamLimiterLog {
    TMutex Lock;
    TVector<std::pair<ui64, NYdb::EStatus>> Creates;
    TVector<TActorId> Requests;
    TVector<TActorId> Grants; // creators, in the order each first received TEvAllowCreateStream
    THashSet<TActorId> GatedRecipients;
    THashMap<TActorId, ui64> RequesterTargets;
    THashMap<ui64, ui32> Drops;
    std::atomic<ui32> HeldCreates = 0;

    TVector<std::pair<ui64, NYdb::EStatus>> GetCreates() {
        with_lock (Lock) {
            return Creates;
        }
    }

    // Targets in the order their creators first received a grant.
    TVector<ui64> GetGrantOrder() {
        with_lock (Lock) {
            TVector<ui64> order;
            for (const auto& creator : Grants) {
                const ui64 target = RequesterTargets.Value(creator, 0);
                if (Find(order, target) == order.end()) {
                    order.push_back(target);
                }
            }
            return order;
        }
    }

    ui32 GetDrops(ui64 targetId) {
        with_lock (Lock) {
            return Drops.Value(targetId, 0);
        }
    }
};

class TStreamLimiterGate: public TDecorator {
public:
    static constexpr ui64 ReleaseTag = 0x1539;

    TStreamLimiterGate(THolder<IActor> actor, std::shared_ptr<TStreamLimiterLog> log)
        : TDecorator(std::move(actor))
        , Log(std::move(log))
    {}

    bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext& ctx) override {
        switch (ev->GetTypeRewrite()) {
        case TEvPrivate::TEvRequestCreateStream::EventType:
            with_lock (Log->Lock) {
                Log->Requests.push_back(ev->Sender);
            }
            if (Holding) {
                Pending.push_back(std::move(ev));
                ++Log->HeldCreates;
                return false;
            }
            break;
        case TEvPrivate::TEvCreateStreamResult::EventType:
            with_lock (Log->Lock) {
                const auto* result = ev->Get<TEvPrivate::TEvCreateStreamResult>();
                Log->Creates.emplace_back(result->TargetId, result->Status.GetStatus());
                Log->RequesterTargets[ev->Sender] = result->TargetId;
            }
            break;
        case TEvPrivate::TEvDropStreamResult::EventType:
            with_lock (Log->Lock) {
                ++Log->Drops[ev->Get<TEvPrivate::TEvDropStreamResult>()->TargetId];
            }
            break;
        case TEvents::TEvWakeup::EventType:
            if (ev->Get<TEvents::TEvWakeup>()->Tag == ReleaseTag) {
                // Back to the controller's mailbox in arrival order, ahead of any later grant.
                Holding = false;
                for (auto& pending : Pending) {
                    ctx.Send(pending.Release());
                }
                Pending.clear();
                return false;
            }
            break;
        }
        return true;
    }

private:
    std::shared_ptr<TStreamLimiterLog> Log;
    bool Holding = true;
    TVector<TAutoPtr<IEventHandle>> Pending;
};

// Wraps a stream-creator actor to record when it first receives its grant.
class TGrantRecipientGate: public TDecorator {
public:
    TGrantRecipientGate(THolder<IActor> actor, TActorId creator, std::shared_ptr<TStreamLimiterLog> log)
        : TDecorator(std::move(actor))
        , Creator(creator)
        , Log(std::move(log))
    {}

    bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext&) override {
        if (ev->GetTypeRewrite() == TEvPrivate::TEvAllowCreateStream::EventType) {
            with_lock (Log->Lock) {
                Log->Grants.push_back(Creator);
            }
        }
        return true;
    }

private:
    TActorId Creator;
    std::shared_ptr<TStreamLimiterLog> Log;
};

class TRegisterGateInstaller: public TActorRunnableItem::TImpl<TRegisterGateInstaller> {
public:
    explicit TRegisterGateInstaller(THolder<IActor> installer)
        : Installer(std::move(installer))
    {}

    void DoRun(IActor* controller) noexcept {
        const std::unique_ptr<TRegisterGateInstaller> self(this);
        if (controller) {
            TActivationContext::RegisterWithSameMailbox(Installer.Release(), controller->SelfId());
        }
    }

private:
    THolder<IActor> Installer;
};

// Drops schema round results until the reboot: a round commits in-memory NextTargetId and object rows over injected ones.
class TRoundResultDropGate: public TDecorator {
public:
    using TDecorator::TDecorator;

    bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext&) override {
        return ev->GetTypeRewrite() != TEvPrivate::TEvSchemaRoundResult::EventType;
    }
};

// Wraps the controller actor on its own mailbox; real threads leave runtime observers blind to it.
TActorId InstallControllerGate(TSchemaSyncEnv& env, std::function<IActor*(THolder<IActor>)> makeGate) {
    auto& runtime = env.Destination.GetRuntime();
    const TActorId controller = ResolveTablet(runtime, env.ControllerId);
    const TActorId installed = runtime.AllocateEdgeActor();
    THolder<IActor> installer(new TFunctorActor([controller, makeGate] {
        TMailbox& mailbox = TActivationContext::AsActorContext().Mailbox;
        THolder<IActor> gate(makeGate(THolder<IActor>(mailbox.DetachActor(controller.LocalId()))));
        DoActorInit(TActivationContext::ActorSystem(), gate.Get(), controller, {});
        mailbox.AttachActor(controller.LocalId(), gate.Release());
    }, installed));
    auto request = NActors::MakeEventUnique<TEvents::TEvResumeRunnable>(nullptr);
    request->Item = new TRegisterGateInstaller(std::move(installer));
    runtime.Send(IEventHandle::Create(controller, installed, request.release(), TEvents::TEvResumeRunnable::EventFlags));
    UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(installed, TDuration::Seconds(30)), "gate not installed");
    return controller;
}

TActorId InstallStreamLimiterGate(TSchemaSyncEnv& env, std::shared_ptr<TStreamLimiterLog> log) {
    return InstallControllerGate(env, [log](THolder<IActor> controller) -> IActor* {
        return new TStreamLimiterGate(std::move(controller), log);
    });
}

// Wraps a stream-creator actor on its own mailbox; it has no grant yet, so installing is race-free.
void InstallGrantRecipientGate(TSchemaSyncEnv& env, TActorId creator, std::shared_ptr<TStreamLimiterLog> log) {
    auto& runtime = env.Destination.GetRuntime();
    const TActorId installed = runtime.AllocateEdgeActor();
    THolder<IActor> installer(new TFunctorActor([creator, log] {
        TMailbox& mailbox = TActivationContext::AsActorContext().Mailbox;
        THolder<IActor> gate(new TGrantRecipientGate(THolder<IActor>(mailbox.DetachActor(creator.LocalId())), creator, log));
        DoActorInit(TActivationContext::ActorSystem(), gate.Get(), creator, {});
        mailbox.AttachActor(creator.LocalId(), gate.Release());
    }, installed));
    auto request = NActors::MakeEventUnique<TEvents::TEvResumeRunnable>(nullptr);
    request->Item = new TRegisterGateInstaller(std::move(installer));
    runtime.Send(IEventHandle::Create(creator, installed, request.release(), TEvents::TEvResumeRunnable::EventFlags));
    UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(installed, TDuration::Seconds(30)), "grant gate not installed");
}

// Installs a grant-recipient gate on every creator recorded in Requests that isn't gated yet.
void GateNewRequesters(TSchemaSyncEnv& env, std::shared_ptr<TStreamLimiterLog> log) {
    TVector<TActorId> fresh;
    with_lock (log->Lock) {
        for (const auto& sender : log->Requests) {
            if (log->GatedRecipients.insert(sender).second) {
                fresh.push_back(sender);
            }
        }
    }
    for (const auto& creator : fresh) {
        InstallGrantRecipientGate(env, creator, log);
    }
}

Y_UNIT_TEST_SUITE(SchemaSyncLateJoin) {
    Y_UNIT_TEST(LateTableJoinsWithRowsAndLaterWrites) {
        TSchemaSyncEnv env;
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");

        env.Exec(env.Source, "CREATE TABLE `/Root/src/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/late` (key, value) VALUES (1u, "a"u), (2u, "b"u);)");

        env.WaitFor([&] {
            return env.Read(env.Destination, "/Root/dst/late") == R"([[[1u];["a"]];[[2u];["b"]]])";
        }, "initial scan of the late table");

        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/late` (key, value) VALUES (3u, "c"u);)");
        env.WaitFor([&] {
            return env.Read(env.Destination, "/Root/dst/late") == R"([[[1u];["a"]];[[2u];["b"]];[[3u];["c"]]])";
        }, "later writes");

        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().ObjectsSize(), 0);
        UNIT_ASSERT(desc.GetState().HasStandBy());
    }

    Y_UNIT_TEST(LateTableInNestedDirectoryWithSyncIndex) {
        TSchemaSyncEnv env;
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");

        env.Exec(env.Source, R"(CREATE TABLE `/Root/src/a/b/x` (
            key Uint32, value Utf8, PRIMARY KEY (key), INDEX by_value GLOBAL SYNC ON (value));)");
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/a/b/x` (key, value) VALUES (1u, "a"u), (2u, "b"u);)");

        env.WaitFor([&] {
            return env.Read(env.Destination, "/Root/dst/a/b/x/by_value/indexImplTable") == R"([[[1u];["a"]];[[2u];["b"]]])"
                || env.Read(env.Destination, "/Root/dst/a/b/x/by_value/indexImplTable") == R"([[["a"];[1u]];[["b"];[2u]]])";
        }, "index impl table of the late table");
        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 2, desc.ShortDebugString());
    }

    size_t SrcStreams(TSchemaSyncEnv& env, const TString& path) {
        return env.Source.GetDescription(path).GetPathDescription().GetTable().CdcStreamsSize();
    }

    bool HasObject(TSchemaSyncEnv& env, NKikimrReplication::TSchemaSyncState::EObjectState state) {
        const auto desc = env.Describe();
        for (const auto& object : desc.GetSchemaSync().GetObjects()) {
            if (object.GetSrcPath() == "/Root/src/late" && object.GetState() == state) {
                return true;
            }
        }
        return false;
    }

    void WaitBlockedAndClean(TSchemaSyncEnv& env, bool indexed = true) {
        env.WaitFor([&] { return HasObject(env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED); },
            "blocked object");
        env.WaitFor([&] {
            return env.Describe().TargetsSize() == 0
                && SrcStreams(env, "/Root/src/late") == 0
                && (!indexed || SrcStreams(env, "/Root/src/late/by_value/indexImplTable") == 0);
        }, "blocked table and index targets and their changefeeds removed");
        const auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
    }

    void UpsertWithRetry(TSchemaSyncEnv& env, const TString& query) {
        NYdb::NTable::TTableClient client(env.Source.GetDriver());
        env.WaitFor([&] {
            auto session = env.Source.RunCall([&] { return client.CreateSession().GetValueSync().GetSession(); });
            return env.Source.RunCall([&] {
                return session.ExecuteDataQuery(query, NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
            }).IsSuccess();
        }, "source write while changefeeds are being added");
    }

    const TString CreateLateIndexed = R"(CREATE TABLE `/Root/src/late` (
        key Uint32, value Utf8, PRIMARY KEY (key), INDEX by_value GLOBAL SYNC ON (value));)";

    Y_UNIT_TEST(ForeignTableBlocksJoinOfIndexedTableThenPathFreed) {
        TSchemaSyncEnv env;
        env.Exec(env.Destination, "CREATE TABLE `/Root/dst/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");

        env.Exec(env.Source, CreateLateIndexed);
        UpsertWithRetry(env, R"(UPSERT INTO `/Root/src/late` (key, value) VALUES (1u, "a"u);)");
        WaitBlockedAndClean(env);

        // A restart retries the join at once: it is blocked again and leaves nothing behind again.
        env.RebootController();
        env.WaitRound();
        env.WaitRound();
        WaitBlockedAndClean(env);

        env.Exec(env.Destination, "DROP TABLE `/Root/dst/late`;");
        env.RebootController();
        env.WaitFor([&] {
            const auto rows = env.Read(env.Destination, "/Root/dst/late/by_value/indexImplTable");
            return rows == R"([[["a"];[1u]]])" || rows == R"([[[1u];["a"]]])";
        }, "index impl table replicated after the path is freed");
        UpsertWithRetry(env, R"(UPSERT INTO `/Root/src/late` (key, value) VALUES (2u, "b"u);)");
        env.WaitFor([&] {
            return env.Read(env.Destination, "/Root/dst/late") == R"([[[1u];["a"]];[[2u];["b"]]])";
        }, "later writes");

        const auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 2, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late"), 1);
        UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late/by_value/indexImplTable"), 1);
    }

    Y_UNIT_TEST(ForeignTableBlocksJoinOfIndexedTableThenSourceDropped) {
        TSchemaSyncEnv env;
        env.Exec(env.Destination, "CREATE TABLE `/Root/dst/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");

        env.Exec(env.Source, CreateLateIndexed);
        env.WaitFor([&] { return HasObject(env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED); },
            "blocked object");
        env.RebootController();
        env.Exec(env.Source, "DROP TABLE `/Root/src/late`;");

        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.TargetsSize() == 0 && desc.GetSchemaSync().GetObjectCount() == 0;
        }, "targets and catalog row gone with the source");
        env.WaitRound();
        const auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(env.Read(env.Destination, "/Root/dst/late"), "[]");
    }

    // The walks that see the source drop skip the row while its stream drop waits: the end of the cleanup forgets it.
    Y_UNIT_TEST(BlockedJoinIsForgottenWhenSourceIsDroppedDuringCleanup) {
        // No periodic rounds: only the requested ones and the one the end of the cleanup starts.
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {}, "/Root/src", {}, {}, "root@builtin", 0, 3600);
        const auto rid = env.GetReplicationId();
        auto requestRound = [&] {
            ForwardToTablet(env.Destination.GetRuntime(), env.ControllerId, env.Destination.GetSender(),
                NActors::NewEvent<TEvPrivate::TEvRunSchemaSyncRound>(rid, true));
        };
        env.Exec(env.Destination, "CREATE TABLE `/Root/dst/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        env.SetDropStreamLimit(0);
        env.Exec(env.Source, "CREATE TABLE `/Root/src/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        requestRound();
        env.WaitFor([&] {
            return HasObject(env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED)
                && env.Describe().TargetsSize() == 1 && SrcStreams(env, "/Root/src/late") == 1;
        }, "blocked join holding its stream drop");

        const auto dropped = TInstant::Now();
        env.Exec(env.Source, "DROP TABLE `/Root/src/late`;");
        requestRound();
        env.WaitFor([&] { return env.WalkedAfter(dropped); }, "walk after the source drop");
        // No round in flight: the last one stays the last for a while.
        auto lastRound = env.Describe().GetSchemaSync().GetLastRoundTime().ShortDebugString();
        for (auto stableSince = TInstant::Now(); TInstant::Now() - stableSince < TDuration::Seconds(3);) {
            Sleep(TDuration::MilliSeconds(100));
            const auto round = env.Describe().GetSchemaSync().GetLastRoundTime().ShortDebugString();
            if (round != lastRound) {
                lastRound = round;
                stableSince = TInstant::Now();
            }
        }
        UNIT_ASSERT(HasObject(env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED));

        env.SetDropStreamLimit(1);
        env.PokeDropStreamQueue();
        env.WaitFor([&] { return env.Describe().TargetsSize() == 0; }, "stream drop of the dropped source");
        // Well within the 30 s backoff of the blocked join.
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetObjectCount() == 0; },
            "catalog row gone with the source", TDuration::Seconds(10));
        const auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
    }

    struct TInjectedTarget {
        TReplication::ETargetKind Kind;
        TString SrcPath;
        TString DstPath;
        TReplication::EDstState DstState;
        TReplication::EStreamState StreamState;
    };

    // Persists targets of the blocked /Root/src/late object without a destination path id, as a restart would find them.
    // No round result is applied until the caller reboots the controller.
    void InjectTargets(TSchemaSyncEnv& env, const TVector<TInjectedTarget>& targets) {
        InstallControllerGate(env, [](THolder<IActor> controller) -> IActor* {
            return new TRoundResultDropGate(std::move(controller));
        });
        const auto rid = env.GetReplicationId();
        const auto replications = env.LocalQuery(R"((
            (let range '('('Id (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'Replications range '('Id 'NextTargetId) '()))))
        ))").GetValue().GetStruct(0).GetOptional().GetStruct(0);
        UNIT_ASSERT_VALUES_EQUAL(replications.ListSize(), 1);
        const auto& next = replications.GetList(0).GetStruct(1);
        const ui64 first = next.HasOptional() ? next.GetOptional().GetUint64() : 1;

        const auto objects = env.LocalQuery(Sprintf(R"((
            (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('Id (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'SchemaObjects range '('Id 'SrcPath 'TargetId) '()))))
        ))", rid, rid)).GetValue().GetStruct(0).GetOptional().GetStruct(0);
        std::optional<ui64> objectId;
        for (ui32 i = 0; i < objects.ListSize(); ++i) {
            const auto& row = objects.GetList(i);
            if (row.GetStruct(1).GetOptional().GetText() == "/Root/src/late") {
                const auto& targetId = row.GetStruct(2);
                UNIT_ASSERT(!targetId.HasOptional() || targetId.GetOptional().GetUint64() == 0);
                objectId = row.GetStruct(0).GetOptional().GetUint64();
            }
        }
        UNIT_ASSERT(objectId);

        ui64 tid = first;
        for (const auto& target : targets) {
            env.LocalQuery(Sprintf(R"((
                (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
                (let stream '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu))))
                (return (AsList
                    (UpdateRow 'Targets key '(
                        '('Kind (Uint8 '%u))
                        '('SrcPath (Utf8 '@@%s@@))
                        '('DstPath (Utf8 '@@%s@@))
                        '('DstState (Uint8 '%u))
                        '('DstPathOwnerId (Uint64 '%lu))
                        '('DstPathLocalId (Uint64 '%lu))
                        '('SrcIsImpl (Bool 'false))))
                    (UpdateRow 'SrcStreams stream '(
                        '('Name (Utf8 '@@replicationFeed%lu@@))
                        '('State (Uint8 '%u))))))
            ))", rid, tid, rid, tid, ui32(target.Kind), target.SrcPath.c_str(), target.DstPath.c_str(),
                ui32(target.DstState), InvalidOwnerId, InvalidLocalPathId, tid, ui32(target.StreamState)));
            ++tid;
        }
        env.LocalQuery(Sprintf(R"((
            (let replication '('('Id (Uint64 '%lu))))
            (let object '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList
                (UpdateRow 'Replications replication '('('NextTargetId (Uint64 '%lu))))
                (UpdateRow 'SchemaObjects object '('('TargetId (Uint64 '%lu))))))
        ))", rid, rid, *objectId, tid, first));
    }

    // The backoff survives a restart: expire it so the restart retries the join at once.
    void ExpireBackoff(TSchemaSyncEnv& env) {
        const auto rid = env.GetReplicationId();
        const auto objects = env.LocalQuery(Sprintf(R"((
            (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('Id (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'SchemaObjects range '('Id) '()))))
        ))", rid, rid)).GetValue().GetStruct(0).GetOptional().GetStruct(0);
        for (ui32 i = 0; i < objects.ListSize(); ++i) {
            env.LocalQuery(Sprintf(R"((
                (let object '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
                (return (AsList (UpdateRow 'SchemaObjects object '('('RetryAfter (Uint64 '0))))))
            ))", rid, objects.GetList(i).GetStruct(0).GetOptional().GetUint64()));
        }
    }

    // After cleanup the join is retried once the path is freed and replicates the table and its index.
    void FreePathAndRejoin(TSchemaSyncEnv& env, bool indexed = true) {
        env.Exec(env.Destination, "DROP TABLE `/Root/dst/late`;");
        ExpireBackoff(env);
        env.RebootController();
        if (!indexed) {
            env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/late") == R"([[[1u];["a"]]])"; },
                "table replicated after the path is freed");
            const auto desc = env.Describe();
            UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 1, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late"), 1);
            return;
        }
        env.WaitFor([&] {
            const auto rows = env.Read(env.Destination, "/Root/dst/late/by_value/indexImplTable");
            return rows == R"([[["a"];[1u]]])" || rows == R"([[[1u];["a"]]])";
        }, "index impl table replicated after the path is freed");
        const auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 2, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late"), 1);
        UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late/by_value/indexImplTable"), 1);
    }

    // Points the stored config at another endpoint, as a DNS flip would; takes effect after a reboot.
    void SetSourceEndpoint(TSchemaSyncEnv& env, const TString& endpoint) {
        const auto rid = env.GetReplicationId();
        const auto row = env.LocalQuery(Sprintf(R"((
            (let key '('('Id (Uint64 '%lu))))
            (return (AsList (SetResult 'R (SelectRow 'Replications key '('Config)))))
        ))", rid)).GetValue().GetStruct(0).GetOptional().GetOptional();
        NKikimrReplication::TReplicationConfig config;
        UNIT_ASSERT(config.ParseFromString(row.GetStruct(0).GetOptional().GetBytes()));
        config.MutableSrcConnectionParams()->SetEndpoint(endpoint);
        TStringBuilder escaped;
        for (const unsigned char c : config.SerializeAsString()) {
            escaped << Sprintf("\\x%02x", c);
        }
        env.LocalQuery(Sprintf(R"((
            (let key '('('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Replications key '('('Config (String '"%s"))))))
        ))", rid, escaped.c_str()));
    }

    // ALTER cannot change credentials together with the state, so the stored config is edited.
    void SetSourceTokenSecretName(TSchemaSyncEnv& env, const TString& name) {
        const auto rid = env.GetReplicationId();
        const auto row = env.LocalQuery(Sprintf(R"((
            (let key '('('Id (Uint64 '%lu))))
            (return (AsList (SetResult 'R (SelectRow 'Replications key '('Config)))))
        ))", rid)).GetValue().GetStruct(0).GetOptional().GetOptional();
        NKikimrReplication::TReplicationConfig config;
        UNIT_ASSERT(config.ParseFromString(row.GetStruct(0).GetOptional().GetBytes()));
        auto& token = *config.MutableSrcConnectionParams()->MutableOAuthToken();
        token.ClearToken();
        token.SetTokenSecretName(name);
        TStringBuilder escaped;
        for (const unsigned char c : config.SerializeAsString()) {
            escaped << Sprintf("\\x%02x", c);
        }
        env.LocalQuery(Sprintf(R"((
            (let key '('('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Replications key '('('Config (String '"%s"))))))
        ))", rid, escaped.c_str()));
    }

    void BlockJoin(TSchemaSyncEnv& env, bool indexed = true) {
        env.Exec(env.Destination, "CREATE TABLE `/Root/dst/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        env.Exec(env.Source, indexed ? CreateLateIndexed : "CREATE TABLE `/Root/src/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        UpsertWithRetry(env, R"(UPSERT INTO `/Root/src/late` (key, value) VALUES (1u, "a"u);)");
        WaitBlockedAndClean(env, indexed);
    }

    // DONE keeps the blocked join listed with its reason.
    void CheckBlockedListedAtDone(const NKikimrReplication::TEvDescribeReplicationResult& desc) {
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 1, desc.ShortDebugString());
        const auto object = desc.GetSchemaSync().GetObjects(0);
        UNIT_ASSERT_VALUES_EQUAL(object.GetSrcPath(), "/Root/src/late");
        UNIT_ASSERT_VALUES_EQUAL((int)object.GetState(), (int)NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED);
        UNIT_ASSERT(!object.HasTargetId());
        UNIT_ASSERT_STRING_CONTAINS(object.GetIssue(), "Not replicated: DONE before the object joined: ");
    }

    void WaitTargetsGone(TSchemaSyncEnv& env) {
        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.TargetsSize() == 0;
        }, "targets of the blocked join removed");
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT(HasObject(env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED));
    }

    // ALTER/PAUSE/RESUME during the join moved both targets to Alter; the table create then fails on the foreign table.
    Y_UNIT_TEST(IndexTargetMovedToAlterIsStoppedWhenJoinFails) {
        TSchemaSyncEnv env;
        BlockJoin(env);
        InjectTargets(env, {
            {TReplication::ETargetKind::Table, "/Root/src/late", "/Root/dst/late",
                TReplication::EDstState::Creating, TReplication::EStreamState::Removed},
            {TReplication::ETargetKind::IndexTable, "/Root/src/late/by_value", "/Root/dst/late/by_value/indexImplTable",
                TReplication::EDstState::Alter, TReplication::EStreamState::Removed},
        });
        env.RebootController();
        WaitTargetsGone(env);
        FreePathAndRejoin(env);
    }

    // The join fails while its index creator waits: the stopped creator is cleanup, not a failed target.
    Y_UNIT_TEST(StoppedIndexCreatorIsNotAFailedTarget) {
        TSchemaSyncEnv env;
        BlockJoin(env);
        InjectTargets(env, {
            {TReplication::ETargetKind::Table, "/Root/src/late", "/Root/dst/late",
                TReplication::EDstState::Creating, TReplication::EStreamState::Removed},
            {TReplication::ETargetKind::IndexTable, "/Root/src/late/by_value", "/Root/dst/late/by_value/indexImplTable",
                TReplication::EDstState::Creating, TReplication::EStreamState::Ready},
        });
        env.SetDropStreamLimit(0);
        env.RebootController();
        const auto rid = env.GetReplicationId();
        const auto column = [&](ui64 tid, const char* table, const char* key, const char* name) {
            const auto row = env.LocalQuery(Sprintf(R"((
                (let key '('('ReplicationId (Uint64 '%lu)) '('%s (Uint64 '%lu))))
                (return (AsList (SetResult 'R (SelectRow '%s key '('%s)))))
            ))", rid, key, tid, table, name)).GetValue().GetStruct(0).GetOptional();
            return row.HasOptional() ? row.GetOptional().GetStruct(0).GetOptional().GetUint32() : 0u;
        };
        env.WaitFor([&] {
            const auto desc = env.Describe();
            for (const auto& target : desc.GetTargets()) {
                if (target.GetSrcPath().EndsWith("/by_value")
                    && column(target.GetId(), "Targets", "Id", "DstState") == ui32(TReplication::EDstState::Error)
                    && column(target.GetId(), "SrcStreams", "TargetId", "State") == ui32(TReplication::EStreamState::Removing))
                {
                    return true;
                }
            }
            return false;
        }, "index creator stopped, its stream drop held");
        env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL(env.Counters()["SchemaSyncFailedTargets"], 0);
        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetState().GetStandBy().IssuesSize(), 0, desc.ShortDebugString());

        env.SetDropStreamLimit(1);
        env.PokeDropStreamQueue();
        WaitTargetsGone(env);
    }

    // A restart while the table target is parked behind an index target still being removed; the setup parks nothing.
    Y_UNIT_TEST(ParkedTableTargetSurvivesRestart) {
        TSchemaSyncEnv env;
        BlockJoin(env, false);
        InjectTargets(env, {
            {TReplication::ETargetKind::Table, "/Root/src/late", "/Root/dst/late",
                TReplication::EDstState::Done, TReplication::EStreamState::Removed},
            {TReplication::ETargetKind::IndexTable, "/Root/src/late/by_value", "/Root/dst/late/by_value/indexImplTable",
                TReplication::EDstState::Error, TReplication::EStreamState::Removing},
        });
        env.RebootController();
        WaitTargetsGone(env);
        env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 0);
        FreePathAndRejoin(env, false);
    }

    void ParkIndexTargetWithStreamCreate(TSchemaSyncEnv& env) {
        BlockJoin(env);
        InjectTargets(env, {
            {TReplication::ETargetKind::Table, "/Root/src/late", "/Root/dst/late",
                TReplication::EDstState::Done, TReplication::EStreamState::Removed},
            {TReplication::ETargetKind::IndexTable, "/Root/src/late/by_value", "/Root/dst/late/by_value/indexImplTable",
                TReplication::EDstState::Creating, TReplication::EStreamState::Creating},
        });
        env.SetCreateStreamLimit(0);
        env.RebootController();
        env.WaitRound();

        env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
            << "` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
    }

    // A parked table defers DONE until its index target leaves; that target's stream create result arrives after DONE.
    void DoneWaitsForIndexStreamCreate(bool reboot) {
        TSchemaSyncEnv env;
        ParkIndexTargetWithStreamCreate(env);
        if (reboot) {
            env.RebootController(); // DONE checks the source before the create goes on
        }
        Sleep(TDuration::Seconds(3));
        auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasDone(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 2, desc.ShortDebugString());

        env.SetCreateStreamLimit(1);
        env.PokeCreateStreamQueue();
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetState().HasDone();
        }, "done");
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
        CheckBlockedListedAtDone(desc);
        UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late"), 0);
        UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late/by_value/indexImplTable"), 0);
    }

    Y_UNIT_TEST(DoneWaitsForIndexStreamCreateOfParkedTable) {
        DoneWaitsForIndexStreamCreate(false);
    }

    Y_UNIT_TEST(DoneWaitsForIndexStreamCreateOfParkedTableAcrossReboot) {
        DoneWaitsForIndexStreamCreate(true);
    }

    TString CreatingStreamName(TSchemaSyncEnv& env) {
        const auto rid = env.GetReplicationId();
        const auto rows = env.LocalQuery(Sprintf(R"((
            (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('TargetId (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'SrcStreams range '('Name 'State) '()))))
        ))", rid, rid)).GetValue().GetStruct(0).GetOptional().GetStruct(0);
        for (size_t i = 0; i < rows.ListSize(); ++i) {
            const auto& row = rows.GetList(i);
            if (row.GetStruct(1).GetOptional().GetUint32() == static_cast<ui8>(TReplication::EStreamState::Creating)) {
                return row.GetStruct(0).GetOptional().GetText();
            }
        }
        UNIT_FAIL("no creating stream");
        return {};
    }

    // After a restart DONE checks the source: another database fails the check and the pending create is cancelled.
    Y_UNIT_TEST(DoneAfterRebootOnAnotherSourceCancelsIndexStreamCreate) {
        TSchemaSyncEnv env;
        ParkIndexTargetWithStreamCreate(env);
        // The endpoint now reaches another database with the same paths and a same-named changefeed.
        env.Exec(env.Destination, CreateLateIndexed);
        const auto name = CreatingStreamName(env);
        UNIT_ASSERT(!name.empty());
        {
            NYdb::NTable::TTableClient client(env.Destination.GetDriver());
            const auto result = env.Destination.RunCall([&] {
                return client.RetryOperationSync([&](NYdb::NTable::TSession session) -> NYdb::TStatus {
                    return session.AlterTable("/Root/src/late/by_value", NYdb::NTable::TAlterTableSettings()
                        .AppendAddChangefeeds(NYdb::NTable::TChangefeedDescription(name,
                            NYdb::NTable::EChangefeedMode::Updates, NYdb::NTable::EChangefeedFormat::Json))).GetValueSync();
                });
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        SetSourceEndpoint(env, env.Destination.GetEndpoint());
        env.SetDropStreamLimit(0); // a changefeed created on the foreign table would stay there
        env.RebootController();
        env.SetCreateStreamLimit(1);
        for (int i = 0; i < 5; ++i) {
            env.PokeCreateStreamQueue();
            Sleep(TDuration::Seconds(1));
        }
        const auto foreignStreams = [&] {
            return env.Destination.GetDescription("/Root/src/late/by_value/indexImplTable")
                .GetPathDescription().GetTable().CdcStreamsSize();
        };
        UNIT_ASSERT_VALUES_EQUAL(foreignStreams(), 1);

        env.SetDropStreamLimit(1);
        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            env.PokeDropStreamQueue();
            desc = env.Describe();
            return desc.GetState().HasDone();
        }, "done");
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
        CheckBlockedListedAtDone(desc);
        // The cleanup never reached the database that failed the check.
        UNIT_ASSERT_VALUES_EQUAL(foreignStreams(), 1);
        UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late/by_value/indexImplTable"), 0);
    }

    size_t CreatingStreams(TSchemaSyncEnv& env) {
        const auto rid = env.GetReplicationId();
        const auto rows = env.LocalQuery(Sprintf(R"((
            (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('TargetId (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'SrcStreams range '('State) '()))))
        ))", rid, rid)).GetValue().GetStruct(0).GetOptional().GetStruct(0);
        size_t creating = 0;
        for (size_t i = 0; i < rows.ListSize(); ++i) {
            creating += rows.GetList(i).GetStruct(0).GetOptional().GetUint32()
                == static_cast<ui8>(TReplication::EStreamState::Creating);
        }
        return creating;
    }

    // A source that does not answer fails DONE's check: the create is cancelled and its drop left behind, neither sent.
    Y_UNIT_TEST(DoneWithUnreachableSourceCancelsIndexStreamCreate) {
        TSchemaSyncEnv env;
        ParkIndexTargetWithStreamCreate(env);
        UNIT_ASSERT_VALUES_EQUAL(CreatingStreams(env), 1);
        SetSourceEndpoint(env, TSchemaSyncEnv::UnreachableEndpoint);
        env.RebootController();
        env.SetCreateStreamLimit(1);
        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            env.PokeCreateStreamQueue();
            env.PokeDropStreamQueue();
            desc = env.Describe();
            return desc.GetState().HasDone();
        }, "done", TDuration::Seconds(120));
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late/by_value/indexImplTable"), 0);
    }

    // After a restart the secret-named source credentials leave DONE without a source connection for that create.
    Y_UNIT_TEST(DoneWithoutSourceConnectionCancelsIndexStreamCreate) {
        TSchemaSyncEnv env;
        BlockJoin(env);
        InjectTargets(env, {
            {TReplication::ETargetKind::Table, "/Root/src/late", "/Root/dst/late",
                TReplication::EDstState::Done, TReplication::EStreamState::Removed},
            {TReplication::ETargetKind::IndexTable, "/Root/src/late/by_value", "/Root/dst/late/by_value/indexImplTable",
                TReplication::EDstState::Creating, TReplication::EStreamState::Creating},
        });
        env.SetCreateStreamLimit(0);
        env.RebootController();
        env.WaitRound();

        env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
            << "` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
        Sleep(TDuration::Seconds(3));
        SetSourceTokenSecretName(env, "missing-secret");
        auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasDone(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 2, desc.ShortDebugString());

        env.RebootController();
        env.SetCreateStreamLimit(1);
        env.PokeCreateStreamQueue();
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetState().HasDone();
        }, "done");
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
        CheckBlockedListedAtDone(desc);
        UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late/by_value/indexImplTable"), 0);
    }

    // DONE persisted as deferred, as a restart would find it.
    void SetDeferredDone(TSchemaSyncEnv& env) {
        env.LocalQuery(Sprintf(R"((
            (let key '('('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Replications key '(
                '('DesiredState (Uint8 '%u))
                '('DeferredAlter (Bool 'true))))))
        ))", env.GetReplicationId(), ui32(TReplication::EState::Done)));
    }

    // A restart under DONE finds the join's destination create unfinished and its source stream ready.
    void DoneAfterRebootFinishesDstCreate(bool noConnection) {
        TSchemaSyncEnv env;
        BlockJoin(env, false);
        InjectTargets(env, {
            {TReplication::ETargetKind::Table, "/Root/src/late", "/Root/dst/late",
                TReplication::EDstState::Creating, TReplication::EStreamState::Ready},
        });
        SetDeferredDone(env);
        if (noConnection) {
            SetSourceTokenSecretName(env, "missing-secret");
        }
        env.RebootController();

        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetState().HasDone();
        }, "done");
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
        CheckBlockedListedAtDone(desc);
        UNIT_ASSERT_VALUES_EQUAL(env.Read(env.Destination, "/Root/dst/late"), "[]");
    }

    Y_UNIT_TEST(DoneAfterRebootFinishesDstCreate) {
        DoneAfterRebootFinishesDstCreate(false);
    }

    Y_UNIT_TEST(DoneAfterRebootWithoutSourceConnectionCancelsDstCreate) {
        DoneAfterRebootFinishesDstCreate(true);
    }

    // A restart under deferred DONE finds a dropping table without its destination path id, though its create committed.
    void DoneAfterRebootDropsOwnDst(TReplication::EDstState dstState, bool noConnection) {
        TSchemaSyncEnv env;
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        env.Exec(env.Source, "CREATE TABLE `/Root/src/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        UpsertWithRetry(env, R"(UPSERT INTO `/Root/src/late` (key, value) VALUES (1u, "a"u);)");
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/late") == R"([[[1u];["a"]]])"; }, "joined");

        const auto rid = env.GetReplicationId();
        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL(desc.TargetsSize(), 1);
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
        const auto objects = env.LocalQuery(Sprintf(R"((
            (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('Id (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'SchemaObjects range '('Id) '()))))
        ))", rid, rid)).GetValue().GetStruct(0).GetOptional().GetStruct(0);
        UNIT_ASSERT_VALUES_EQUAL(objects.ListSize(), 1);
        env.LocalQuery(Sprintf(R"((
            (let target '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (let object '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList
                (UpdateRow 'Targets target '(
                    '('DstState (Uint8 '%u))
                    '('DstPathOwnerId (Uint64 '%lu))
                    '('DstPathLocalId (Uint64 '%lu))))
                (UpdateRow 'SchemaObjects object '('('State (Uint8 '%u))))))
        ))", rid, tid, rid, objects.GetList(0).GetStruct(0).GetOptional().GetUint64(), ui32(dstState),
            InvalidOwnerId, InvalidLocalPathId, ui32(ESchemaObjectState::Dropping)));
        SetDeferredDone(env);
        if (noConnection) {
            SetSourceTokenSecretName(env, "missing-secret");
        }
        env.RebootController();

        NKikimrReplication::TEvDescribeReplicationResult last;
        env.WaitFor([&] {
            last = env.Describe();
            return last.GetState().HasDone();
        }, "done");
        UNIT_ASSERT_VALUES_EQUAL_C(last.TargetsSize(), 0, last.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(env.Destination.GetDescription("/Root/dst/late").GetSchemeStatus(),
            NKikimrScheme::StatusPathDoesNotExist);
    }

    Y_UNIT_TEST(DoneAfterRebootWithoutSourceConnectionDropsOwnDst) {
        DoneAfterRebootDropsOwnDst(TReplication::EDstState::Creating, true);
    }

    Y_UNIT_TEST(DoneAfterRebootDropsOwnDstOfPathlessAlter) {
        DoneAfterRebootDropsOwnDst(TReplication::EDstState::Alter, false);
    }

    Y_UNIT_TEST(DoneAfterRebootWithoutSourceConnectionDropsOwnDstOfPathlessAlter) {
        DoneAfterRebootDropsOwnDst(TReplication::EDstState::Alter, true);
    }

    // A failed join still removing its source stream is not a failed removal: DONE waits for it.
    Y_UNIT_TEST(DoneWaitsForStreamCleanupOfBlockedJoin) {
        TSchemaSyncEnv env;
        BlockJoin(env, false);
        InjectTargets(env, {
            {TReplication::ETargetKind::Table, "/Root/src/late", "/Root/dst/late",
                TReplication::EDstState::Error, TReplication::EStreamState::Removing},
        });
        env.SetDropStreamLimit(0);
        env.RebootController();
        env.WaitRound();

        env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
            << "` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
        Sleep(TDuration::Seconds(3));
        auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasDone(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 1, desc.ShortDebugString());

        env.SetDropStreamLimit(1);
        env.PokeDropStreamQueue();
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetState().HasDone();
        }, "done");
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
        CheckBlockedListedAtDone(desc);
    }

    // Refuses every changefeed drop proposed to the source while armed.
    class TDropStreamRefusal: public TActor<TDropStreamRefusal> {
    public:
        TDropStreamRefusal(const TActorId& proxy, std::shared_ptr<std::atomic<bool>> armed)
            : TActor(&TThis::StateWork)
            , Proxy(proxy)
            , Armed(std::move(armed))
        {
        }

        STATEFN(StateWork) {
            if (ev->GetTypeRewrite() == TEvTxUserProxy::EvProposeTransaction && Armed->load()
                && ev->Get<TEvTxUserProxy::TEvProposeTransaction>()->Record.GetTransaction().GetModifyScheme()
                    .GetOperationType() == NKikimrSchemeOp::ESchemeOpDropCdcStream)
            {
                Send(ev->Sender, new TEvTxUserProxy::TEvProposeTransactionStatus(
                    TEvTxUserProxy::TResultStatus::AccessDenied), 0, ev->Cookie);
                return;
            }
            TActivationContext::Forward(ev, Proxy);
        }

    private:
        const TActorId Proxy;
        std::shared_ptr<std::atomic<bool>> Armed;
    };

    // The real remover fails and exits: the retry of a later round must start a new one for the same stream.
    Y_UNIT_TEST(FailedStreamDropOfBlockedJoinIsRetriedByNewRemover) {
        TSchemaSyncEnv env;
        env.Exec(env.Destination, "CREATE TABLE `/Root/dst/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        env.SetDropStreamLimit(0);
        env.Exec(env.Source, "CREATE TABLE `/Root/src/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] {
            return HasObject(env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED)
                && env.Describe().TargetsSize() == 1 && SrcStreams(env, "/Root/src/late") == 1;
        }, "blocked join holding its stream drop");
        const auto rid = env.GetReplicationId();
        const auto tid = env.Describe().GetTargets(0).GetId();
        const auto streamState = [&] {
            const auto row = env.LocalQuery(Sprintf(R"((
                (let key '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu))))
                (return (AsList (SetResult 'R (SelectRow 'SrcStreams key '('State)))))
            ))", rid, tid)).GetValue().GetStruct(0).GetOptional();
            UNIT_ASSERT_C(row.HasOptional(), "stream row removed");
            return row.GetOptional().GetStruct(0).GetOptional().GetUint32();
        };
        auto& source = env.Source.GetRuntime();
        auto refuse = std::make_shared<std::atomic<bool>>(true);
        source.RegisterService(MakeTxProxyID(), source.Register(
            new TDropStreamRefusal(source.GetLocalServiceId(MakeTxProxyID()), refuse)));
        env.SetDropStreamLimit(1);
        env.PokeDropStreamQueue();
        env.WaitFor([&] { return streamState() == ui32(TReplication::EStreamState::Error); }, "stream drop failed");
        UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late"), 1);

        refuse->store(false);
        env.WaitFor([&] {
            return env.Describe().TargetsSize() == 0 && SrcStreams(env, "/Root/src/late") == 0;
        }, "stream dropped by a new remover");
        UNIT_ASSERT(HasObject(env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED));
    }

    // Counts changefeed drops proposed to the source and holds the first one; refuses navigates while blind.
    class TDropStreamHold: public TActor<TDropStreamHold> {
    public:
        TDropStreamHold(const TActorId& proxy, std::shared_ptr<std::atomic<ui32>> drops,
                std::shared_ptr<std::atomic<bool>> blind)
            : TActor(&TThis::StateWork)
            , Proxy(proxy)
            , Drops(std::move(drops))
            , Blind(std::move(blind))
        {
        }

        STATEFN(StateWork) {
            if (ev->GetTypeRewrite() == TEvTxUserProxy::EvProposeTransaction
                && ev->Get<TEvTxUserProxy::TEvProposeTransaction>()->Record.GetTransaction().GetModifyScheme()
                    .GetOperationType() == NKikimrSchemeOp::ESchemeOpDropCdcStream
                && Drops->fetch_add(1) == 0)
            {
                Held = ev;
                return;
            }
            if (ev->GetTypeRewrite() == TEvTxUserProxy::EvNavigate && Blind->load()) {
                auto result = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
                result->Record.SetStatus(NKikimrScheme::StatusNotAvailable);
                Send(ev->Sender, result.Release());
                return;
            }
            TActivationContext::Forward(ev, Proxy);
        }

    private:
        const TActorId Proxy;
        std::shared_ptr<std::atomic<ui32>> Drops;
        std::shared_ptr<std::atomic<bool>> Blind;
        TAutoPtr<IEventHandle> Held;
    };

    // A credentials ALTER replaces the proxy while a drop is in flight: the remover must not resend it unchecked.
    Y_UNIT_TEST(ProxyChangeDuringStreamDropWaitsForSourceCheck) {
        TSchemaSyncEnv env;
        env.Exec(env.Destination, "CREATE TABLE `/Root/dst/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        env.SetDropStreamLimit(0);
        env.Exec(env.Source, "CREATE TABLE `/Root/src/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] {
            return HasObject(env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED)
                && env.Describe().TargetsSize() == 1 && SrcStreams(env, "/Root/src/late") == 1;
        }, "blocked join holding its stream drop");
        auto& source = env.Source.GetRuntime();
        auto drops = std::make_shared<std::atomic<ui32>>(0);
        auto blind = std::make_shared<std::atomic<bool>>(false);
        source.RegisterService(MakeTxProxyID(), source.Register(
            new TDropStreamHold(source.GetLocalServiceId(MakeTxProxyID()), drops, blind)));
        env.SetDropStreamLimit(1);
        env.PokeDropStreamQueue();
        env.WaitFor([&] { return drops->load() == 1; }, "drop held");

        // No round can check the new connection while blind.
        blind->store(true);
        const auto alter = [&](const TString& settings) {
            env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
                << "` SET (" << settings << ");");
        };
        alter("STATE = 'PAUSED'");
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        alter("TOKEN = 'root@builtin'");
        for (int i = 0; i < 5; ++i) {
            env.PokeDropStreamQueue();
            Sleep(TDuration::Seconds(1));
        }
        UNIT_ASSERT_VALUES_EQUAL(drops->load(), 1);

        // The ALTER cleared the stored identity: only a walk after resume checks the new connection.
        blind->store(false);
        alter("STATE = 'STANDBY'");
        env.WaitFor([&] {
            env.PokeDropStreamQueue();
            return env.Describe().TargetsSize() == 0 && SrcStreams(env, "/Root/src/late") == 0;
        }, "stream dropped after the check");
        UNIT_ASSERT_GE(drops->load(), 2u);
    }

    // A failed cleanup of a blocked join backs off on its own: the join keeps its 30 s delay.
    Y_UNIT_TEST(FailedCleanupKeepsJoinBackoff) {
        TSchemaSyncEnv env;
        env.Exec(env.Destination, "CREATE TABLE `/Root/dst/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        env.SetDropStreamLimit(0);
        env.Exec(env.Source, "CREATE TABLE `/Root/src/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] {
            return HasObject(env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED)
                && env.Describe().TargetsSize() == 1 && SrcStreams(env, "/Root/src/late") == 1;
        }, "blocked join holding its stream drop");
        const auto rid = env.GetReplicationId();
        const auto tid = env.Describe().GetTargets(0).GetId();
        const auto joinRetryDelay = [&] {
            const auto rows = env.LocalQuery(Sprintf(R"((
                (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('Id (Null) (Void))))
                (return (AsList (SetResult 'R (SelectRange 'SchemaObjects range '('RetryDelay 'SrcPath) '()))))
            ))", rid, rid)).GetValue().GetStruct(0).GetOptional().GetStruct(0);
            for (ui32 i = 0; i < rows.ListSize(); ++i) {
                if (rows.GetList(i).GetStruct(1).GetOptional().GetText() == "/Root/src/late") {
                    return rows.GetList(i).GetStruct(0).GetOptional().GetUint64();
                }
            }
            UNIT_FAIL("no object");
            return ui64(0);
        };
        UNIT_ASSERT_VALUES_EQUAL(joinRetryDelay(), TDuration::Seconds(30).MicroSeconds());

        env.WaitFor([&] {
            ForwardToTablet(env.Destination.GetRuntime(), env.ControllerId, env.Destination.GetSender(),
                NActors::NewEvent<TEvPrivate::TEvDropStreamResult>(rid, tid, NYdb::TStatus(NYdb::EStatus::UNAUTHORIZED, {})));
            const auto row = env.LocalQuery(Sprintf(R"((
                (let key '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu))))
                (return (AsList (SetResult 'R (SelectRow 'SrcStreams key '('State)))))
            ))", rid, tid)).GetValue().GetStruct(0).GetOptional();
            return row.GetOptional().GetStruct(0).GetOptional().GetUint32() == ui32(TReplication::EStreamState::Error);
        }, "stream drop failed");
        UNIT_ASSERT_VALUES_EQUAL(joinRetryDelay(), TDuration::Seconds(30).MicroSeconds());
    }

    ui64 LateObjectColumn(TSchemaSyncEnv& env, const TString& column) {
        const auto rid = env.GetReplicationId();
        const auto rows = env.LocalQuery(Sprintf(R"((
            (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('Id (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'SchemaObjects range '('SrcPath '%s) '()))))
        ))", rid, rid, column.c_str())).GetValue().GetStruct(0).GetOptional().GetStruct(0);
        for (ui32 i = 0; i < rows.ListSize(); ++i) {
            // Struct members are sorted by name: the RemovalRetry* column comes before SrcPath.
            if (rows.GetList(i).GetStruct(1).GetOptional().GetText() == "/Root/src/late") {
                const auto& value = rows.GetList(i).GetStruct(0);
                return value.HasOptional() ? value.GetOptional().GetUint64() : 0;
            }
        }
        UNIT_FAIL("no object");
        return 0;
    }

    void SetLateObjectColumn(TSchemaSyncEnv& env, const TString& column, ui64 value) {
        const auto rid = env.GetReplicationId();
        const auto rows = env.LocalQuery(Sprintf(R"((
            (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('Id (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'SchemaObjects range '('Id 'SrcPath) '()))))
        ))", rid, rid)).GetValue().GetStruct(0).GetOptional().GetStruct(0);
        for (ui32 i = 0; i < rows.ListSize(); ++i) {
            if (rows.GetList(i).GetStruct(1).GetOptional().GetText() == "/Root/src/late") {
                env.LocalQuery(Sprintf(R"((
                    (let object '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
                    (return (AsList (UpdateRow 'SchemaObjects object '('('%s (Uint64 '%lu))))))
                ))", rid, rows.GetList(i).GetStruct(0).GetOptional().GetUint64(), column.c_str(), value));
                return;
            }
        }
        UNIT_FAIL("no object");
    }

    ui32 LateStreamState(TSchemaSyncEnv& env, ui64 tid) {
        const auto row = env.LocalQuery(Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu))))
            (return (AsList (SetResult 'R (SelectRow 'SrcStreams key '('State)))))
        ))", env.GetReplicationId(), tid)).GetValue().GetStruct(0).GetOptional();
        return row.GetOptional().GetStruct(0).GetOptional().GetUint32();
    }

    // A stream-only cleanup of a blocked join that succeeds after a failure leaves no removal history on the row.
    Y_UNIT_TEST(StreamOnlyCleanupResetsRemovalBackoff) {
        TSchemaSyncEnv env;
        env.Exec(env.Destination, "CREATE TABLE `/Root/dst/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        env.SetDropStreamLimit(0);
        env.Exec(env.Source, "CREATE TABLE `/Root/src/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] {
            return HasObject(env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED)
                && env.Describe().TargetsSize() == 1 && SrcStreams(env, "/Root/src/late") == 1;
        }, "blocked join holding its stream drop");
        const auto rid = env.GetReplicationId();
        const auto tid = env.Describe().GetTargets(0).GetId();
        env.WaitFor([&] {
            ForwardToTablet(env.Destination.GetRuntime(), env.ControllerId, env.Destination.GetSender(),
                NActors::NewEvent<TEvPrivate::TEvDropStreamResult>(rid, tid, NYdb::TStatus(NYdb::EStatus::UNAUTHORIZED, {})));
            return LateStreamState(env, tid) == ui32(TReplication::EStreamState::Error);
        }, "stream drop failed");
        UNIT_ASSERT_VALUES_EQUAL(LateObjectColumn(env, "RemovalRetryDelay"), TDuration::Seconds(5).MicroSeconds());

        env.SetDropStreamLimit(1);
        env.WaitFor([&] {
            env.PokeDropStreamQueue();
            return env.Describe().TargetsSize() == 0 && SrcStreams(env, "/Root/src/late") == 0;
        }, "cleanup retried after the backoff");
        UNIT_ASSERT(HasObject(env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED));
        UNIT_ASSERT_VALUES_EQUAL(LateObjectColumn(env, "RemovalRetryDelay"), 0);
        UNIT_ASSERT_VALUES_EQUAL(LateObjectColumn(env, "RemovalRetryAfter"), 0);
    }

    // A sibling's stream create completing resumes the cleanup but leaves a failed removal to its backoff.
    Y_UNIT_TEST(CreateCompletionKeepsFailedSiblingBackoff) {
        TSchemaSyncEnv env;
        BlockJoin(env);
        InjectTargets(env, {
            {TReplication::ETargetKind::Table, "/Root/src/late", "/Root/dst/late",
                TReplication::EDstState::Error, TReplication::EStreamState::Error},
            {TReplication::ETargetKind::IndexTable, "/Root/src/late/by_value", "/Root/dst/late/by_value/indexImplTable",
                TReplication::EDstState::Creating, TReplication::EStreamState::Creating},
        });
        SetLateObjectColumn(env, "RemovalRetryDelay", TDuration::Minutes(10).MicroSeconds());
        SetLateObjectColumn(env, "RemovalRetryAfter", (TInstant::Now() + TDuration::Minutes(9)).MicroSeconds());
        env.SetCreateStreamLimit(0);
        env.SetDropStreamLimit(0);
        env.RebootController();
        env.WaitRound();
        ui64 tid = 0;
        ui64 indexTid = 0;
        const auto desc = env.Describe();
        for (const auto& target : desc.GetTargets()) {
            (target.GetDstPath() == "/Root/dst/late" ? tid : indexTid) = target.GetId();
        }
        UNIT_ASSERT(tid && indexTid);
        UNIT_ASSERT_VALUES_EQUAL(LateStreamState(env, tid), ui32(TReplication::EStreamState::Error));

        env.SetCreateStreamLimit(1);
        env.PokeCreateStreamQueue();
        env.WaitFor([&] { return LateStreamState(env, indexTid) == ui32(TReplication::EStreamState::Removing); },
            "index cleanup resumed by its create result");
        UNIT_ASSERT_VALUES_EQUAL(LateStreamState(env, tid), ui32(TReplication::EStreamState::Error));
    }

    // A blocked join waiting out its backoff, its cleanup done, leaves the rounds to the version check.
    Y_UNIT_TEST(BlockedJoinInBackoffDoesNotForceWalks) {
        TSchemaSyncEnv env;
        BlockJoin(env, false);
        auto desc = env.WaitRound();
        const auto lastWalk = desc.GetSchemaSync().GetLastWalkTime().seconds() * 1000000ull
            + desc.GetSchemaSync().GetLastWalkTime().nanos() / 1000;
        const auto lastRound = desc.GetSchemaSync().GetLastRoundTime().seconds();
        env.WaitRound();
        env.WaitRound();
        desc = env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetLastWalkTime().seconds() * 1000000ull
            + desc.GetSchemaSync().GetLastWalkTime().nanos() / 1000, lastWalk, desc.ShortDebugString());
        UNIT_ASSERT_C(desc.GetSchemaSync().GetLastRoundTime().seconds() > lastRound, desc.ShortDebugString());
        UNIT_ASSERT(HasObject(env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED));
    }

    // The backoff is persisted: a restarted controller does not retry the join (and touch the source) at once.
    Y_UNIT_TEST(BlockedJoinBackoffSurvivesReboot) {
        TSchemaSyncEnv env;
        BlockJoin(env, false);
        const ui64 pathVersion = env.Source.GetDescription("/Root/src/late").GetPathDescription().GetSelf().GetPathVersion();
        env.RebootController();
        env.WaitRound();
        env.WaitRound();
        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late"), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            env.Source.GetDescription("/Root/src/late").GetPathDescription().GetSelf().GetPathVersion(), pathVersion);
        UNIT_ASSERT(HasObject(env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED));
    }

    // PAUSE moved the joining table to Alter; its create then fails on a foreign table and nothing else is left.
    Y_UNIT_TEST(PauseCompletesWhenTheLastJoinFails) {
        TSchemaSyncEnv env;
        BlockJoin(env, false);
        InjectTargets(env, {
            {TReplication::ETargetKind::Table, "/Root/src/late", "/Root/dst/late",
                TReplication::EDstState::Alter, TReplication::EStreamState::Removed},
        });
        env.LocalQuery(Sprintf(R"((
            (let key '('('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Replications key '('('DesiredState (Uint8 '%u))))))
        ))", env.GetReplicationId(), ui32(TReplication::EState::Paused)));
        env.RebootController();
        WaitTargetsGone(env);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
    }

    Y_UNIT_TEST(ForeignTableAtDestinationBlocksJoin) {
        TSchemaSyncEnv env;
        env.Exec(env.Destination, "CREATE TABLE `/Root/dst/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.ExecData(env.Destination, R"(UPSERT INTO `/Root/dst/late` (key, value) VALUES (7u, "mine"u);)");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");

        env.Exec(env.Source, "CREATE TABLE `/Root/src/late` (key Uint32, value Utf8, PRIMARY KEY (key));");

        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            desc = env.Describe();
            for (const auto& object : desc.GetSchemaSync().GetObjects()) {
                if (object.GetSrcPath() == "/Root/src/late"
                    && object.GetState() == NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED)
                {
                    return true;
                }
            }
            return false;
        }, "blocked object");

        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(env.Read(env.Destination, "/Root/dst/late"), R"([[[7u];["mine"]]])");
        env.WaitFor([&] {
            return env.Describe().TargetsSize() == 0
                && env.Source.GetDescription("/Root/src/late").GetPathDescription().GetTable().CdcStreamsSize() == 0;
        }, "blocked target and its changefeed removed");

        // A blocked join backs off: no changefeed is created again for the next rounds.
        env.WaitRound();
        env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(env.Source.GetDescription("/Root/src/late").GetPathDescription().GetTable().CdcStreamsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(env.Read(env.Destination, "/Root/dst/late"), R"([[[7u];["mine"]]])");
    }

    // /Root/src/late seen by rounds only while its sync index by_v is held under build at the source.
    struct TDeferredJoin {
        TSchemaSyncEnv& Env;
        TActorId Edge;
        ui64 Hold = 0;
        NYdb::NTable::TTableClient Client;
        NYdb::NTable::TSession Session;
        NYdb::TAsyncStatus Build;

        explicit TDeferredJoin(TSchemaSyncEnv& env)
            : Env(env)
            , Client(env.Source.GetDriver())
            , Session(Client.CreateSession().GetValueSync().GetSession())
        {
            using namespace NResourceBroker;
            Env.WaitFor([&] { return Env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
            Alter("STATE = 'PAUSED'");
            Env.WaitFor([&] { return Env.Describe().GetState().HasPaused(); }, "paused");

            Env.Exec(Env.Source, "CREATE TABLE `/Root/src/late` (key Uint32, v Uint32, PRIMARY KEY (key));");
            Env.ExecData(Env.Source, "UPSERT INTO `/Root/src/late` (key, v) VALUES (1u, 10u), (2u, 20u), (3u, 30u);");

            // A task holding the whole build queue keeps the source index build from filling.
            auto& source = Env.Source.GetRuntime();
            Edge = source.AllocateEdgeActor();
            source.Send(IEventHandle::Create(MakeResourceBrokerID(), Edge, NActors::NewEvent<TEvResourceBroker::TEvConfigRequest>("queue_build_index")));
            const auto queue = source.GrabEdgeEvent<TEvResourceBroker::TEvConfigResponse>(Edge)->Get()->QueueConfig;
            UNIT_ASSERT(queue && queue->GetLimit().HasCpu());
            source.Send(IEventHandle::Create(MakeResourceBrokerID(), Edge, NActors::NewEvent<TEvResourceBroker::TEvSubmitTask>(
                "hold", NKikimr::NResourceBroker::TResourceValues{{queue->GetLimit().GetCpu(), 0}}, "build_index", 0, nullptr)));
            Hold = source.GrabEdgeEvent<TEvResourceBroker::TEvResourceAllocated>(Edge)->Get()->TaskId;

            Build = Session.ExecuteSchemeQuery("ALTER TABLE `/Root/src/late` ADD INDEX by_v GLOBAL SYNC ON (v);");
            Env.WaitFor([&] {
                return Env.Source.GetDescription("/Root/src/late").GetPathDescription().GetTable().TableIndexesSize() == 1;
            }, "source index under build");

            Alter("STATE = 'STANDBY'");
            ForceRound();
            ForceRound();
            const auto desc = Env.Describe();
            UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
            UNIT_ASSERT_C(HasObject(Env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_PENDING), desc.ShortDebugString());
            UNIT_ASSERT_STRING_CONTAINS(desc.GetSchemaSync().GetObjects(0).GetIssue(), "by_v");
            UNIT_ASSERT_VALUES_UNEQUAL(Env.Destination.GetDescription("/Root/dst/late").GetSchemeStatus(),
                (int)NKikimrScheme::StatusSuccess);
            UNIT_ASSERT(!Build.HasValue());
        }

        void Alter(const TString& settings) {
            Env.Exec(Env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
                << "` SET (" << settings << ");");
        }

        // Requested: the poll interval may be too long to wait for. Sent once: a request during a round queues another.
        void ForceRound() {
            const auto since = TInstant::Now();
            ForwardToTablet(Env.Destination.GetRuntime(), Env.ControllerId, Env.Destination.GetSender(),
                new TEvPrivate::TEvRunSchemaSyncRound(Env.GetReplicationId(), true));
            Env.WaitRound(since);
        }

        void Release() {
            Env.Source.GetRuntime().Send(IEventHandle::Create(NResourceBroker::MakeResourceBrokerID(), Edge,
                NActors::NewEvent<NResourceBroker::TEvResourceBroker::TEvFinishTask>(Hold)));
            const auto built = Build.GetValueSync();
            UNIT_ASSERT_C(built.IsSuccess(), built.GetIssues().ToString());
        }
    };

    Y_UNIT_TEST(JoinWaitsForSourceIndexBuild) {
        TSchemaSyncEnv env;
        TDeferredJoin join(env);
        join.Release();

        NYdb::NTable::TTableClient dst(env.Destination.GetDriver());
        auto dstSession = dst.CreateSession().GetValueSync().GetSession();
        TString viaIndex;
        env.WaitFor([&] {
            const auto result = dstSession.ExecuteDataQuery(
                "SELECT key, v FROM `/Root/dst/late` VIEW by_v WHERE v >= 10u ORDER BY key;",
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
            viaIndex = result.IsSuccess() ? NYdb::FormatResultSetYson(result.GetResultSet(0)) : TString(result.GetIssues().ToOneLineString());
            return viaIndex == "[[[1u];[10u]];[[2u];[20u]];[[3u];[30u]]]";
        }, "rows through the destination index");
    }

    // The round never takes a table's deferred-join issue for a topic that cannot be followed.
    Y_UNIT_TEST(BuildingIndexIssueNeverFailsTableTarget) {
        // Only requested rounds run.
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {}, "/Root/src", {}, {}, "root@builtin", 0, 600);
        TDeferredJoin join(env);

        // A table row that holds a target but is not Active is still described by every round.
        InjectTargets(env, {
            {TReplication::ETargetKind::Table, "/Root/src/late", "/Root/dst/late",
                TReplication::EDstState::Paused, TReplication::EStreamState::Error},
        });
        env.RebootController();
        const auto rid = env.GetReplicationId();
        for (int i = 0; i < 2; ++i) {
            const auto since = TInstant::Now();
            ForwardToTablet(env.Destination.GetRuntime(), env.ControllerId, env.Destination.GetSender(),
                NActors::NewEvent<TEvPrivate::TEvRunSchemaSyncRound>(rid, true));
            env.WaitFor([&] {
                const auto desc = env.Describe();
                const auto last = desc.GetSchemaSync().GetLastRoundTime();
                return desc.GetState().HasError()
                    || TInstant::Seconds(last.seconds()) + TDuration::MicroSeconds(last.nanos() / 1000) > since;
            }, "requested round");
        }

        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 1, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 1, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjects(0).GetTargetId(), desc.GetTargets(0).GetId(),
            desc.ShortDebugString());
        UNIT_ASSERT_C(!TString(desc.ShortDebugString()).Contains("cannot be followed"), desc.ShortDebugString());
        join.Release();
    }

    enum class EForbiddenOrder {
        SameBatchForbiddenFirst,
        SameBatchForbiddenLast,
        SameRoundForbiddenAndNeighbour,
        NeighbourAfterBlock,
        ForbiddenAfterNeighbour,
    };

    // YDBBUGS-1539: the replication account may only describe t3; t4 in the same directory must still flow.
    void ForbiddenTableDoesNotBlockNeighbour(EForbiddenOrder order) {
        const TString user = "replicator@builtin";
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {
            "CREATE TABLE `/Root/src/t1` (key Uint32, value Utf8, PRIMARY KEY (key));",
            TStringBuilder() << "GRANT 'ydb.database.connect' ON `/Root` TO `" << user << "`;",
            TStringBuilder() << "GRANT 'ydb.generic.list' ON `/Root/src` TO `" << user << "`;",
            TStringBuilder() << "GRANT 'ydb.generic.full' ON `/Root/src/t1` TO `" << user << "`;",
        }, "/Root/src", {}, {}, user);
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t1` (key, value) VALUES (1u, "a"u);)");
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == R"([[[1u];["a"]]])"; }, "t1 replicated");
        // A single create slot: a queued create waits for the one before it.
        UNIT_ASSERT_VALUES_EQUAL(env.Destination.GetRuntime().GetAppData().ReplicationConfig
            .GetSchemeOperationLimits().GetInflightCreateStreamLimit(), 1);

        const auto object = [&](const TString& path) {
            std::optional<NKikimrReplication::TSchemaSyncState::TObject> result;
            const auto desc = env.Describe();
            for (const auto& item : desc.GetSchemaSync().GetObjects()) {
                if (item.GetSrcPath() == path) {
                    result = item;
                }
            }
            return result;
        };
        const auto targetId = [&](const TString& path) {
            const auto desc = env.Describe();
            for (const auto& target : desc.GetTargets()) {
                if (target.GetSrcPath() == path) {
                    return target.GetId();
                }
            }
            return ui64(0);
        };
        const auto createT3 = [&] {
            env.Exec(env.Source, "CREATE TABLE `/Root/src/t3` (key Uint32, value Utf8, PRIMARY KEY (key));");
        };
        // The grant on t4 lands before its changefeed create, which the gate holds.
        const auto createT4 = [&] {
            env.Exec(env.Source, "CREATE TABLE `/Root/src/t4` (key Uint32, value Utf8, PRIMARY KEY (key));");
            env.Exec(env.Source, TStringBuilder() << "GRANT 'ydb.generic.full' ON `/Root/src/t4` TO `" << user << "`;");
            env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t4` (key, value) VALUES (1u, "a"u);)");
        };
        const auto t3Blocked = [&] {
            const auto t3 = object("/Root/src/t3");
            return t3 && t3->GetState() == NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED;
        };
        const auto log = std::make_shared<TStreamLimiterLog>();
        TActorId controller;
        const auto release = [&] {
            env.Destination.GetRuntime().Send(IEventHandle::Create(controller, env.Destination.GetSender(),
                NActors::NewEvent<TEvents::TEvWakeup>(TStreamLimiterGate::ReleaseTag)));
        };
        // Both creates reach the limiter in this order, back to back; the first takes the only slot.
        const auto sameBatch = [&](auto first, auto second) {
            first();
            env.WaitFor([&] { return log->HeldCreates.load() == 1; }, "first create held");
            GateNewRequesters(env, log); // the first creator has no grant yet: safe to gate it now
            second();
            env.WaitFor([&] { return log->HeldCreates.load() == 2; }, "second create held");
            GateNewRequesters(env, log); // neither creator has a grant yet: both requests are still held
            release();
        };

        // Bounded: a few poll intervals plus the initial scan, far below the 30 s backoff of t3.
        const auto bound = TDuration::Seconds(20);
        TInstant deadline;
        const auto left = [&] { return deadline - Min(deadline, TInstant::Now()); };
        switch (order) {
        case EForbiddenOrder::SameBatchForbiddenFirst:
            controller = InstallStreamLimiterGate(env, log);
            deadline = TInstant::Now() + bound;
            sameBatch(createT3, createT4);
            break;
        case EForbiddenOrder::SameBatchForbiddenLast:
            controller = InstallStreamLimiterGate(env, log);
            deadline = TInstant::Now() + bound;
            sameBatch(createT4, createT3);
            break;
        case EForbiddenOrder::SameRoundForbiddenAndNeighbour: {
            controller = InstallStreamLimiterGate(env, log);
            // No round starts while paused; let one in flight finish, then create both before the resume.
            NKikimrSchemeOp::TReplicationDescription pause;
            pause.MutableState()->MutablePaused();
            UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
            env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
            Sleep(TDuration::Seconds(3));
            const auto lastRound = env.Describe().GetSchemaSync().GetLastRoundTime().ShortDebugString();
            createT3();
            createT4();
            UNIT_ASSERT_VALUES_EQUAL(env.Describe().GetSchemaSync().GetLastRoundTime().ShortDebugString(), lastRound);
            NKikimrSchemeOp::TReplicationDescription resume;
            resume.MutableState()->MutableStandBy();
            deadline = TInstant::Now() + bound;
            UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(resume), NKikimrScheme::StatusAccepted);
            // Both targets are registered by the first round after the resume: both creates reach the limiter.
            env.WaitFor([&] { return log->HeldCreates.load() == 2; }, "both creates held", left());
            release();
            break;
        }
        case EForbiddenOrder::NeighbourAfterBlock:
            createT3();
            env.WaitFor(t3Blocked, "t3 blocked");
            controller = InstallStreamLimiterGate(env, log);
            deadline = TInstant::Now() + bound;
            createT4();
            release();
            break;
        case EForbiddenOrder::ForbiddenAfterNeighbour:
            controller = InstallStreamLimiterGate(env, log);
            createT4();
            release();
            env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t4") == R"([[[1u];["a"]]])"; }, "t4 replicated");
            deadline = TInstant::Now() + bound;
            createT3();
            break;
        }

        // One deadline from the creation through registration, the create results and the first rows.
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t4") == R"([[[1u];["a"]]])"; }, "t4 initial rows", left());
        env.WaitFor(t3Blocked, "t3 blocked", left());
        const ui64 t3 = targetId("/Root/src/t3");
        const ui64 t4 = targetId("/Root/src/t4");
        UNIT_ASSERT(t3 && t4);
        // Each target's final create status, whatever the arrival order of retries.
        std::optional<NYdb::EStatus> t3Final, t4Final;
        for (const auto& [id, status] : log->GetCreates()) {
            if (id == t3) {
                t3Final = status;
            } else if (id == t4) {
                t4Final = status;
            }
        }
        // In NeighbourAfterBlock t3 failed before the gate was installed; the object issue below covers it.
        if (order != EForbiddenOrder::NeighbourAfterBlock) {
            UNIT_ASSERT_C(t3Final == NYdb::EStatus::UNAUTHORIZED, "t3 final create status");
        }
        UNIT_ASSERT_C(t4Final == NYdb::EStatus::SUCCESS, "t4 final create status");
        // The order recipients first received TEvAllowCreateStream: the first request holds the only slot.
        const auto grants = log->GetGrantOrder();
        if (order == EForbiddenOrder::SameBatchForbiddenFirst) {
            UNIT_ASSERT_C(grants.size() >= 2 && grants[0] == t3 && grants[1] == t4, "t4 not granted behind t3");
        } else if (order == EForbiddenOrder::SameBatchForbiddenLast) {
            UNIT_ASSERT_C(grants.size() >= 2 && grants[0] == t4 && grants[1] == t3, "t3 not granted behind t4");
        }

        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t4` (key, value) VALUES (2u, "b"u);)");
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t1` (key, value) VALUES (2u, "b"u);)");
        env.WaitFor([&] {
            return env.Read(env.Destination, "/Root/dst/t4") == R"([[[1u];["a"]];[[2u];["b"]]])";
        }, "t4 control rows", bound);
        env.WaitFor([&] {
            return env.Read(env.Destination, "/Root/dst/t1") == R"([[[1u];["a"]];[[2u];["b"]]])";
        }, "t1 control rows", bound);

        // While the failed changefeed drop of t3 is retried.
        const ui32 drops = log->GetDrops(t3);
        env.WaitFor([&] { return log->GetDrops(t3) >= drops + 2; }, "t3 drop retried", bound);
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t4` (key, value) VALUES (3u, "c"u);)");
        env.WaitFor([&] {
            return env.Read(env.Destination, "/Root/dst/t4") == R"([[[1u];["a"]];[[2u];["b"]];[[3u];["c"]]])";
        }, "t4 later rows", bound);

        const auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        const auto t3Object = object("/Root/src/t3");
        UNIT_ASSERT_C(t3Object && t3Object->GetState() == NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED, desc.ShortDebugString());
        UNIT_ASSERT_STRING_CONTAINS(t3Object->GetIssue(), "UNAUTHORIZED");
        const auto t4Object = object("/Root/src/t4");
        UNIT_ASSERT_C(!t4Object || t4Object->GetState() != NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED, desc.ShortDebugString());
    }

    Y_UNIT_TEST(ForbiddenTableDoesNotBlockNeighbourInSameBatchForbiddenFirst) {
        ForbiddenTableDoesNotBlockNeighbour(EForbiddenOrder::SameBatchForbiddenFirst);
    }

    Y_UNIT_TEST(ForbiddenTableDoesNotBlockNeighbourInSameBatchForbiddenLast) {
        ForbiddenTableDoesNotBlockNeighbour(EForbiddenOrder::SameBatchForbiddenLast);
    }

    Y_UNIT_TEST(ForbiddenTableDoesNotBlockNeighbourInSameRound) {
        ForbiddenTableDoesNotBlockNeighbour(EForbiddenOrder::SameRoundForbiddenAndNeighbour);
    }

    Y_UNIT_TEST(ForbiddenTableDoesNotBlockNeighbourJoiningAfterBlock) {
        ForbiddenTableDoesNotBlockNeighbour(EForbiddenOrder::NeighbourAfterBlock);
    }

    Y_UNIT_TEST(ForbiddenTableDoesNotBlockReplicatedNeighbour) {
        ForbiddenTableDoesNotBlockNeighbour(EForbiddenOrder::ForbiddenAfterNeighbour);
    }

    // KIKIMR-28273: t3 is listed but not describable; t4 still joins, and t3 joins once the right is granted.
    Y_UNIT_TEST(UndescribableTableDoesNotBlockNeighbour) {
        const TString user = "replicator@builtin";
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {
            "CREATE TABLE `/Root/src/t1` (key Uint32, value Utf8, PRIMARY KEY (key));",
            TStringBuilder() << "GRANT 'ydb.database.connect' ON `/Root` TO `" << user << "`;",
            TStringBuilder() << "GRANT 'ydb.generic.list' ON `/Root/src` TO `" << user << "`;",
            TStringBuilder() << "GRANT 'ydb.generic.full' ON `/Root/src/t1` TO `" << user << "`;",
        }, "/Root/src", {}, {}, user);
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t1` (key, value) VALUES (1u, "a"u);)");
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == R"([[[1u];["a"]]])"; }, "t1 replicated");

        const auto createTable = [&](const TString& name, bool describable) {
            const TString path = "/Root/src/" + name;
            env.Exec(env.Source, TStringBuilder() << "CREATE TABLE `" << path << "` (key Uint32, value Utf8, PRIMARY KEY (key));");
            if (describable) {
                env.Exec(env.Source, TStringBuilder() << "GRANT 'ydb.generic.full' ON `" << path << "` TO `" << user << "`;");
            } else {
                // Without inheritance the list right on /Root/src does not reach the table.
                NYdb::NScheme::TSchemeClient client(env.Source.GetDriver());
                const auto status = client.ModifyPermissions(path,
                    NYdb::NScheme::TModifyPermissionsSettings().AddInterruptInheritance(true)).GetValueSync();
                UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
            }
            env.ExecData(env.Source, TStringBuilder() << "UPSERT INTO `" << path << "` (key, value) VALUES (1u, \"a\"u);");
        };
        const auto notReplicated = [&](const TString& path) {
            const auto desc = env.Describe();
            for (const auto& item : desc.GetSchemaSync().GetNotReplicatedObjects()) {
                if (item.GetSrcPath() == path) {
                    return std::optional<TString>(item.GetReason());
                }
            }
            return std::optional<TString>();
        };

        createTable("t3", false);
        env.WaitFor([&] { return notReplicated("/Root/src/t3").has_value(); }, "t3 not replicated");
        UNIT_ASSERT_STRING_CONTAINS(*notReplicated("/Root/src/t3"), "Cannot describe table: UNAUTHORIZED");
        createTable("t4", true);
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t4") == R"([[[1u];["a"]]])"; }, "t4 replicated");
        {
            const auto desc = env.Describe();
            UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
            UNIT_ASSERT_C(desc.GetSchemaSync().GetRoundIssue().empty(), desc.ShortDebugString());
            UNIT_ASSERT(notReplicated("/Root/src/t3"));
        }

        env.Exec(env.Source, TStringBuilder() << "GRANT 'ydb.generic.full' ON `/Root/src/t3` TO `" << user << "`;");
        createTable("t5", true); // a new child: the next round walks
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t3") == R"([[[1u];["a"]]])"; }, "t3 replicated");
        env.WaitFor([&] { return !notReplicated("/Root/src/t3"); }, "t3 replicated row gone");
    }
}

}
