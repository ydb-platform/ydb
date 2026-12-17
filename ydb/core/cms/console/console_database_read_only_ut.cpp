#include "console.h"

#include <ydb/core/base/blobstorage.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/base/path.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/testlib/tenant_runtime.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/public/api/protos/ydb_cms.pb.h>
#include <ydb/public/api/protos/ydb_operation.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/library/operation_id/operation_id.h>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/unknown_field_set.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

#include <optional>

namespace NKikimr::NConsole {

namespace {

using namespace NActors;

using TFreeze = NSchemeShard::TEvSchemeShard::TEvDatabaseFreeze;
using TFreezeResult = NSchemeShard::TEvSchemeShard::TEvDatabaseFreezeResult;
using TNavigate = TEvTxProxySchemeCache::TEvNavigateKeySet;
using TNavigateResult = TEvTxProxySchemeCache::TEvNavigateKeySetResult;
using TOperation = Ydb::Operations::Operation;
using TOperationParams = Ydb::Operations::OperationParams;
using TStatus = Ydb::StatusIds;

const auto& Database = TENANT1_1_NAME;

TTenantTestConfig ReadOnlyTestConfig() {
    auto config = DefaultTenantTestConfig;
    config.Domains.front().Subdomains.clear();
    config.FakeSchemeShard = false;
    config.CreateConsole = true;
    return config;
}

// Keep tenant creation, navigation and the tablet pipe real. Control only
// replies to the mode transition so these tests need no tables or CDC streams.
struct TEnv {
    TTenantTestRuntime Runtime{ReadOnlyTestConfig()};
    const TActorId Sender = Runtime.Sender;
    std::optional<TStatus::StatusCode> FreezeStatus = TStatus::SUCCESS;
    std::optional<TStatus::StatusCode> ThawStatus = TStatus::SUCCESS;
    TString FreezeProgress = "DRAIN_CDC: waiting for SchemeShard";
    TString ThawProgress = "OPEN: waiting for SchemeShard";
    TString TransitionError;
    const ui64 SchemeShard = SCHEME_SHARD1_ID;
    TActorId FreezeWorker;
    TActorId ThawWorker;
    ui64 FreezeRequests = 0;
    ui64 ThawRequests = 0;
    ui64 NavigationRequests = 0;
    THashMap<ui64, THashSet<ui64>> RequestedPathIds;
    TTestActorRuntime::TEventObserverHolder NavigationObserver;
    TTestActorRuntime::TEventObserverHolder SchemeShardObserver;

    TEnv() {
        NavigationObserver = Runtime.AddObserver<TNavigate>([this](auto& ev) {
            const auto& navigation = *ev->Get()->Request;
            if (navigation.DatabaseName == Database && navigation.ResultSet.size() == 1
                && navigation.ResultSet.front().SyncVersion
                && navigation.ResultSet.front().Path == NKikimr::SplitPath(Database))
            {
                ++NavigationRequests;
            }
            Runtime.EnableScheduleForActor(ev->Sender);
        });
        SchemeShardObserver = Runtime.AddObserver<TFreeze>([this](auto& ev) {
            const auto& request = ev->Get()->Record;
            const bool freeze = request.GetFreeze();
            auto& worker = freeze ? FreezeWorker : ThawWorker;
            auto& count = freeze ? FreezeRequests : ThawRequests;
            worker = ev->Sender;
            ++count;
            RequestedPathIds[request.GetEpoch()].insert(request.GetPathId());

            const auto& status = freeze ? FreezeStatus : ThawStatus;
            auto reply = MakeHolder<TFreezeResult>();
            reply->Record.SetPathId(request.GetPathId());
            reply->Record.SetEpoch(request.GetEpoch());
            reply->Record.SetReady(status.has_value());
            reply->Record.SetStatus(status.value_or(TStatus::SUCCESS));
            if (!status) {
                reply->Record.SetIssue(freeze ? FreezeProgress : ThawProgress);
            } else if (*status != TStatus::SUCCESS && !TransitionError.empty()) {
                reply->Record.SetIssue(TransitionError);
            }
            const auto nodeIndex = ev->Sender.NodeId() - Runtime.GetFirstNodeId();
            Runtime.Send(new IEventHandle(ev->Sender, ev->GetRecipientRewrite(), reply.Release(), 0, ev->Cookie),
                nodeIndex, /* viaActorSystem */ true);
            ev.Reset();
        });
        CreateDatabase(Database);
    }

    void CreateDatabase(const TString& path, const TString& storage = "hdd") {
        auto event = MakeHolder<TEvConsole::TEvCreateTenantRequest>();
        auto& request = *event->Record.MutableRequest();
        request.set_path(path);
        // This fixture has no tenant compute node for coordinators and mediators.
        request.mutable_options()->set_disable_tx_service(true);
        auto* pool = request.mutable_resources()->add_storage_units();
        pool->set_unit_kind(storage);
        pool->set_count(1);
        Runtime.SendToConsole(event.Release());
        auto operation = Receive<TEvConsole::TEvCreateTenantResponse>()->Get()->Record.GetResponse().operation();
        if (!operation.ready()) {
            operation = Wait(operation.id());
        }
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), TStatus::SUCCESS, operation.DebugString());

        Ydb::Cms::GetDatabaseStatusResult status;
        for (ui32 attempt = 0; attempt < 300; ++attempt) {
            status = DatabaseStatus(path);
            if (status.state() == Ydb::Cms::GetDatabaseStatusResult::RUNNING) {
                return;
            }
            Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
        UNIT_FAIL("Database did not reach RUNNING: " << status.ShortDebugString());
    }

    template <class TEv>
    typename TEv::TPtr Receive(TActorId sender = {}) {
        auto response = Runtime.GrabEdgeEventRethrow<TEv>(sender ? sender : Sender, TDuration::Seconds(30));
        UNIT_ASSERT_C(response, "No reply for event type " << TEv::EventType);
        return response;
    }

    template <class TEv>
    void AssertNoReply(const TActorId& recipient) {
        auto events = Runtime.CaptureMailboxEvents(recipient.Hint(), recipient.NodeId());
        const bool found = AnyOf(events, [](const auto& event) {
            return event->GetTypeRewrite() == TEv::EventType;
        });
        Runtime.PushMailboxEventsFront(recipient.Hint(), recipient.NodeId(), events);
        UNIT_ASSERT_C(!found, "Unexpected reply for event type " << TEv::EventType);
    }

    void AssertNoNewNavigation(ui64 before) {
        // Run queued actor bootstraps. The read-only worker sends navigation before waiting for a pipe.
        Runtime.SimulateSleep(TDuration::Zero());
        UNIT_ASSERT_VALUES_EQUAL(NavigationRequests, before);
    }

    TActorId StartAlter(Ydb::Cms::AlterDatabaseRequest request, const TString& token = {}) {
        if (request.path().empty()) {
            request.set_path(Database);
        }
        auto event = MakeHolder<TEvConsole::TEvAlterTenantRequest>();
        event->Record.MutableRequest()->Swap(&request);
        event->Record.SetUserToken(token);
        const auto sender = Runtime.AllocateEdgeActor();
        Runtime.SendToPipe(MakeConsoleID(), sender, event.Release(), 0, GetPipeConfigWithRetries());
        return sender;
    }

    TOperation FinishAlter(const TActorId& sender) {
        return Receive<TEvConsole::TEvAlterTenantResponse>(sender)->Get()->Record.GetResponse().operation();
    }

    TOperation Alter(Ydb::Cms::AlterDatabaseRequest request, const TString& token = {}) {
        return FinishAlter(StartAlter(std::move(request), token));
    }

    TOperation SetDataReadOnly(bool readOnly, const TString& key = {}, const TString& token = {}) {
        Ydb::Cms::AlterDatabaseRequest request;
        request.set_data_read_only(readOnly);
        request.set_idempotency_key(key);
        return Alter(std::move(request), token);
    }

    TOperation Remove() {
        auto request = MakeHolder<TEvConsole::TEvRemoveTenantRequest>();
        request->Record.MutableRequest()->set_path(Database);
        Runtime.SendToConsole(request.Release());
        return Receive<TEvConsole::TEvRemoveTenantResponse>()->Get()->Record.GetResponse().operation();
    }

    TOperation Get(const TString& id, const TString& token = {}) {
        auto request = MakeHolder<TEvConsole::TEvGetOperationRequest>();
        request->Record.MutableRequest()->set_id(id);
        request->Record.SetUserToken(token);
        Runtime.SendToConsole(request.Release());
        return Receive<TEvConsole::TEvGetOperationResponse>()->Get()->Record.GetResponse().operation();
    }

    TOperation Wait(const TString& id, const TString& token = {}) {
        UNIT_ASSERT(!id.empty());
        for (ui32 attempt = 0; attempt < 300; ++attempt) {
            auto operation = Get(id, token);
            if (operation.ready()) {
                return operation;
            }
            Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
        UNIT_FAIL("Console operation did not complete: " << id);
        return {};
    }

    TString WaitProgress(const TString& id, const TString& expected, const TString& token = {}) {
        for (ui32 attempt = 0; attempt < 300; ++attempt) {
            const auto operation = Get(id, token);
            UNIT_ASSERT_C(!operation.ready(), operation.DebugString());
            Ydb::Cms::DatabaseReadOnlyMetadata metadata;
            if (operation.has_metadata()) {
                UNIT_ASSERT(operation.metadata().UnpackTo(&metadata));
                if (TString(metadata.details()).Contains(expected)) {
                    return metadata.details();
                }
            }
            Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
        UNIT_FAIL("Missing Console progress containing " << expected << " for " << id);
        return {};
    }

    Ydb::Cms::GetDatabaseStatusResult DatabaseStatus(const TString& path = Database) {
        auto request = MakeHolder<TEvConsole::TEvGetTenantStatusRequest>();
        request->Record.MutableRequest()->set_path(path);
        Runtime.SendToConsole(request.Release());
        const auto response = Receive<TEvConsole::TEvGetTenantStatusResponse>();
        const auto& operation = response->Get()->Record.GetResponse().operation();
        UNIT_ASSERT_VALUES_EQUAL(operation.status(), TStatus::SUCCESS);
        Ydb::Cms::GetDatabaseStatusResult status;
        UNIT_ASSERT_C(operation.result().UnpackTo(&status), operation.DebugString());
        return status;
    }

    TActorId Subscribe(const TString& id, const TString& token = {}) {
        auto request = MakeHolder<TEvConsole::TEvNotifyOperationCompletionRequest>();
        request->Record.MutableRequest()->set_id(id);
        request->Record.SetUserToken(token);
        const auto sender = Runtime.AllocateEdgeActor();
        Runtime.SendToPipe(MakeConsoleID(), sender, request.Release(), 0, GetPipeConfigWithRetries());
        return sender;
    }

    void Reboot() {
        RebootTablet(Runtime, MakeConsoleID(), Sender);
    }

    void AssertAlterStatus(TStatus::StatusCode status) {
        Ydb::Cms::AlterDatabaseRequest request;
        (*request.mutable_alter_attributes())["console-test"] = "value";
        UNIT_ASSERT_VALUES_EQUAL(Alter(std::move(request)).status(), status);
    }
};

ui64 CheckPendingTransitionIdempotency(TEnv& env, bool readOnly,
                                       const Ydb::Operations::Operation& operation,
                                       const TString& key, const TString& nextKey,
                                       const TString& progress = {})
{
    const auto generation = env.DatabaseStatus().generation();
    for (const bool reboot : {false, true}) {
        if (reboot) {
            const auto worker = readOnly ? env.FreezeWorker : env.ThawWorker;
            env.Reboot();
            env.Runtime.WaitFor("resumed transition reaches SchemeShard", [&] {
                const auto& resumed = readOnly ? env.FreezeWorker : env.ThawWorker;
                return resumed && resumed != worker;
            }, TDuration::Seconds(30));
        }
        if (progress) {
            env.WaitProgress(operation.id(), progress);
        }
        const auto repeated = env.SetDataReadOnly(readOnly, key);
        UNIT_ASSERT_VALUES_EQUAL(repeated.id(), operation.id());
        UNIT_ASSERT(!repeated.ready());
        const auto unkeyed = env.SetDataReadOnly(readOnly);
        UNIT_ASSERT_VALUES_EQUAL(unkeyed.id(), operation.id());
        UNIT_ASSERT(!unkeyed.ready());

        const auto rejected = env.SetDataReadOnly(readOnly, nextKey);
        UNIT_ASSERT_C(rejected.ready(), rejected.DebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(rejected.status(), Ydb::StatusIds::UNAVAILABLE, rejected.DebugString());
        UNIT_ASSERT(rejected.id().empty());
        UNIT_ASSERT_VALUES_EQUAL(rejected.issues_size(), 1);
        UNIT_ASSERT_STRING_CONTAINS(rejected.issues(0).message(), "already in progress");
        UNIT_ASSERT(!env.Get(operation.id()).ready());
        UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation);
    }

    return generation;
}

void CheckCompletedTransitionIdempotency(TEnv& env, bool readOnly,
                                        const Ydb::Operations::Operation& operation,
                                        const TString& key, const TString& nextKey, ui64 generation)
{
    // Reuse the rejected key after completion: a new epoch must be accepted.
    const auto next = env.SetDataReadOnly(readOnly, nextKey);
    UNIT_ASSERT(!next.id().empty());
    UNIT_ASSERT(next.id() != operation.id());
    UNIT_ASSERT_VALUES_EQUAL(env.Wait(next.id()).status(), Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation + 1);
    UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(readOnly, nextKey).id(), next.id());
    UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(readOnly, key).id(), operation.id());
    UNIT_ASSERT_VALUES_EQUAL(env.Get(operation.id()).status(), Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation + 1);
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(ConsoleDatabaseReadOnly) {
    Y_UNIT_TEST(DataReadOnlyIsExclusiveIncludingFalse) {
        TEnv env;
        const auto* descriptor = Ydb::Cms::AlterDatabaseRequest::descriptor();
        for (const bool readOnly : {false, true}) {
            for (int i = 0; i < descriptor->field_count(); ++i) {
                const auto* field = descriptor->field(i);
                if (field->number() == 1 || field->number() == 7 || field->number() == 8 || field->number() == 10 || field->number() == 15)
                {
                    continue;
                }
                Ydb::Cms::AlterDatabaseRequest request;
                request.set_data_read_only(readOnly);
                const auto* reflection = request.GetReflection();
                UNIT_ASSERT_C(field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE, field->full_name());
                if (field->is_repeated()) {
                    reflection->AddMessage(&request, field);
                } else {
                    reflection->MutableMessage(&request, field);
                }
                const auto result = env.Alter(std::move(request));
                UNIT_ASSERT(result.ready());
                UNIT_ASSERT_VALUES_EQUAL_C(result.status(), Ydb::StatusIds::BAD_REQUEST, field->name());
            }
            Ydb::Cms::AlterDatabaseRequest request;
            request.set_data_read_only(readOnly);
            request.GetReflection()->MutableUnknownFields(&request)->AddVarint(100, 1);
            UNIT_ASSERT_VALUES_EQUAL(env.Alter(std::move(request)).status(), Ydb::StatusIds::BAD_REQUEST);
        }
    }

    Y_UNIT_TEST(InvalidDatabaseGenerationAndOperationParametersDoNotChangeDataReadOnly) {
        TEnv env;
        const auto generation = env.DatabaseStatus().generation();
        for (const bool readOnly : {false, true}) {
            Ydb::Cms::AlterDatabaseRequest missing;
            missing.set_path(Database + "/Missing");
            missing.set_data_read_only(readOnly);
            UNIT_ASSERT_VALUES_EQUAL(env.Alter(std::move(missing)).status(), Ydb::StatusIds::NOT_FOUND);

            Ydb::Cms::AlterDatabaseRequest stale;
            stale.set_data_read_only(readOnly);
            stale.set_generation(Max<ui64>());
            UNIT_ASSERT_VALUES_EQUAL(env.Alter(std::move(stale)).status(), Ydb::StatusIds::BAD_REQUEST);

            for (const auto mode : {TOperationParams::SYNC, TOperationParams::ASYNC}) {
                for (const bool cancel : {false, true}) {
                    Ydb::Cms::AlterDatabaseRequest request;
                    request.set_data_read_only(readOnly);
                    auto* params = request.mutable_operation_params();
                    params->set_operation_mode(mode);
                    if (cancel) {
                        params->mutable_cancel_after()->set_seconds(60);
                    } else {
                        params->mutable_forget_after()->set_seconds(60);
                    }
                    const auto rejected = env.Alter(std::move(request));
                    UNIT_ASSERT(rejected.ready());
                    UNIT_ASSERT_VALUES_EQUAL(rejected.status(), Ydb::StatusIds::UNSUPPORTED);
                }
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation);
        UNIT_ASSERT_VALUES_EQUAL(env.FreezeRequests + env.ThawRequests, 0);
    }

    Y_UNIT_TEST(PendingRequestIsDeduplicatedAndBlocksConflictingChanges) {
        TEnv env;
        env.FreezeStatus.reset();
        const auto readOnly = env.SetDataReadOnly(true);
        UNIT_ASSERT(!readOnly.ready());
        UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(true).id(), readOnly.id());

        Ydb::Cms::AlterDatabaseRequest attributes;
        (*attributes.mutable_alter_attributes())["blocked"] = "value";
        UNIT_ASSERT_VALUES_EQUAL(env.Alter(std::move(attributes)).status(), Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(env.Remove().status(), Ydb::StatusIds::UNAVAILABLE);
        env.FreezeStatus = TStatus::SUCCESS;
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(env.Remove().status(), Ydb::StatusIds::PRECONDITION_FAILED);
        const auto readWrite = env.SetDataReadOnly(false);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        env.AssertAlterStatus(TStatus::SUCCESS);
    }

    Y_UNIT_TEST(PendingMetadataReportsSchemeShardProgressAndRecoversAfterConsoleRestart) {
        TEnv env;
        env.FreezeStatus.reset();
        const auto pending = env.SetDataReadOnly(true, "pending-progress");
        UNIT_ASSERT(!pending.ready());
        UNIT_ASSERT_VALUES_EQUAL(env.WaitProgress(pending.id(), "DRAIN_CDC"), env.FreezeProgress);
        const auto workerBeforeRestart = env.FreezeWorker;

        env.FreezeProgress = "DRAIN_CDC: still waiting after Console restart";
        env.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(true, "pending-progress").id(), pending.id());
        UNIT_ASSERT_VALUES_EQUAL(env.WaitProgress(pending.id(), "after Console restart"), env.FreezeProgress);
        UNIT_ASSERT(env.FreezeWorker != workerBeforeRestart);

        env.FreezeStatus = TStatus::SUCCESS;
        const auto completed = env.Wait(pending.id());
        UNIT_ASSERT_VALUES_EQUAL(completed.status(), TStatus::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(completed.issues_size(), 0);
        UNIT_ASSERT(!completed.has_metadata());
    }

    Y_UNIT_TEST(SupersededWorkerCannotOverwritePendingMetadata) {
        TEnv env;
        env.FreezeStatus.reset();
        env.ThawStatus.reset();
        const auto readOnly = env.SetDataReadOnly(true);
        env.WaitProgress(readOnly.id(), "DRAIN_CDC");
        const auto oldWorker = env.FreezeWorker;

        // Hold the real worker's forwarded result so we have Console's actor ID.
        TBlockEvents<TFreezeResult> oldProgress(env.Runtime, [&](const auto& ev) {
            return ev->Sender == oldWorker;
        });
        env.Runtime.WaitFor("old worker progress", [&] { return !oldProgress.empty(); }, TDuration::Seconds(30));
        const auto console = oldProgress.front()->GetRecipientRewrite();
        oldProgress.Stop();
        const auto readWrite = env.SetDataReadOnly(false);
        env.WaitProgress(readWrite.id(), "OPEN");
        UNIT_ASSERT_VALUES_EQUAL(env.Get(readOnly.id()).status(), TStatus::CANCELLED);

        // Use the new epoch with the retired worker's ID. Checking only the epoch
        // would allow this message to overwrite the active operation's metadata.
        TBlockEvents<TFreezeResult> freshProgress(env.Runtime, [&](const auto& ev) {
            return ev->Sender == env.ThawWorker && ev->Get()->Record.GetIssue() == env.ThawProgress;
        });
        auto stale = MakeHolder<TFreezeResult>();
        stale->Record.CopyFrom(oldProgress.front()->Get()->Record);
        const NOperationId::TOperationId id(readWrite.id());
        const auto epoch = id.GetValue("txid");
        UNIT_ASSERT_VALUES_EQUAL(epoch.size(), 1);
        stale->Record.SetEpoch(FromString<ui64>(*epoch.front()));
        const TString injectedProgress = "Injected progress";
        stale->Record.SetIssue(injectedProgress);
        auto current = MakeHolder<TFreezeResult>();
        current->Record.CopyFrom(stale->Record);
        env.Runtime.Send(new IEventHandle(console, oldWorker, stale.Release()), 0, /* viaActorSystem */ true);
        env.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        const auto pending = env.Get(readWrite.id());
        UNIT_ASSERT(!pending.ready());
        Ydb::Cms::DatabaseReadOnlyMetadata metadata;
        UNIT_ASSERT(pending.has_metadata() && pending.metadata().UnpackTo(&metadata));
        UNIT_ASSERT_VALUES_EQUAL(metadata.details(), env.ThawProgress);

        env.Runtime.Send(new IEventHandle(console, env.ThawWorker, current.Release()), 0, /* viaActorSystem */ true);
        env.WaitProgress(readWrite.id(), injectedProgress);

        env.ThawStatus = TStatus::SUCCESS;
        freshProgress.Stop().Unblock();
        const auto completed = env.Wait(readWrite.id());
        UNIT_ASSERT_VALUES_EQUAL(completed.status(), TStatus::SUCCESS);
        UNIT_ASSERT(!completed.has_metadata());
        oldProgress.Unblock();
        UNIT_ASSERT_VALUES_EQUAL(env.Get(readOnly.id()).status(), TStatus::CANCELLED);
    }

    Y_UNIT_TEST(HistoricalIdempotencyKeysSurviveConsoleRestart) {
        TEnv env;
        struct TRecorded {
            bool DataReadOnly;
            TString Key;
            TString Id;
        };
        TVector<TRecorded> history;
        for (ui32 cycle = 0; cycle < 3; ++cycle) {
            for (const bool readOnly : {true, false}) {
                const TString key = TStringBuilder() << "history-" << cycle << "-" << readOnly;
                const auto operation = env.SetDataReadOnly(readOnly, key);
                UNIT_ASSERT_VALUES_EQUAL(env.Wait(operation.id()).status(), Ydb::StatusIds::SUCCESS);
                history.push_back({readOnly, key, operation.id()});
            }
        }
        env.Reboot();
        const auto navigationRequests = env.NavigationRequests;
        for (const auto& item : history) {
            const auto repeated = env.SetDataReadOnly(item.DataReadOnly, item.Key);
            UNIT_ASSERT_VALUES_EQUAL(repeated.id(), item.Id);
            UNIT_ASSERT(repeated.ready());
            UNIT_ASSERT_VALUES_EQUAL(repeated.status(), Ydb::StatusIds::SUCCESS);
            const auto conflict = env.SetDataReadOnly(!item.DataReadOnly, item.Key);
            UNIT_ASSERT(conflict.ready());
            UNIT_ASSERT_VALUES_EQUAL(conflict.status(), Ydb::StatusIds::BAD_REQUEST);
        }
        // Replaying a historical read-only must not install a new fence.
        env.AssertNoNewNavigation(navigationRequests);
        const auto active = env.SetDataReadOnly(true, "active-read-only");
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(active.id()).status(), Ydb::StatusIds::SUCCESS);
        const auto navigationBeforeReplay = env.NavigationRequests;
        const auto& oldReadWrite = history[1];
        UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(false, oldReadWrite.Key).id(), oldReadWrite.Id);
        env.AssertAlterStatus(TStatus::PRECONDITION_FAILED);
        env.AssertNoNewNavigation(navigationBeforeReplay);
        const auto readWrite = env.SetDataReadOnly(false, "active-read-write");
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(ReadWriteIdempotencyKeyReturnsSavedResultDuringDatabaseRemoval) {
        TEnv env;
        const auto readOnly = env.SetDataReadOnly(true);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);

        Ydb::Cms::AlterDatabaseRequest thaw;
        thaw.set_data_read_only(false);
        thaw.set_idempotency_key("thaw-before-removal");
        thaw.set_generation(env.DatabaseStatus().generation());
        const auto readWrite = env.Alter(thaw);
        UNIT_ASSERT(!readWrite.id().empty());
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);

        TBlockEvents<TEvTxUserProxy::TEvProposeTransaction> drop(env.Runtime, [](const auto& ev) {
            const auto& transaction = ev->Get()->Record.GetTransaction().GetModifyScheme();
            const auto type = transaction.GetOperationType();
            return (type == NKikimrSchemeOp::ESchemeOpForceDropSubDomain
                    || type == NKikimrSchemeOp::ESchemeOpForceDropExtSubDomain)
                && transaction.GetWorkingDir() + "/" + transaction.GetDrop().GetName() == Database;
        });
        const auto removal = env.Remove();
        UNIT_ASSERT(!removal.id().empty());
        env.Runtime.WaitFor("subdomain removal request", [&] { return !drop.empty(); }, TDuration::Seconds(30));
        const auto removing = env.DatabaseStatus();
        UNIT_ASSERT_VALUES_EQUAL(removing.state(), Ydb::Cms::GetDatabaseStatusResult::REMOVING);
        UNIT_ASSERT(removing.generation() > thaw.generation());
        UNIT_ASSERT_VALUES_EQUAL(env.Get(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);

        const auto repeated = env.Alter(thaw);
        UNIT_ASSERT(repeated.ready());
        UNIT_ASSERT_VALUES_EQUAL_C(repeated.status(), Ydb::StatusIds::SUCCESS, repeated.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(repeated.id(), readWrite.id());

        auto conflicting = thaw;
        conflicting.set_data_read_only(true);
        UNIT_ASSERT_VALUES_EQUAL(env.Alter(conflicting).status(), Ydb::StatusIds::BAD_REQUEST);

        auto fresh = thaw;
        fresh.set_idempotency_key("thaw-during-removal");
        fresh.set_generation(removing.generation());
        const auto rejected = env.Alter(fresh);
        UNIT_ASSERT(rejected.ready());
        UNIT_ASSERT_VALUES_EQUAL(rejected.status(), Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT(rejected.id().empty());
        UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), removing.generation());

        drop.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(removal.id()).status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(env.Alter(thaw).status(), Ydb::StatusIds::NOT_FOUND);
    }

    Y_UNIT_TEST(CancelledDataReadOnlyIdempotencyKeySurvivesConsoleRestart) {
        TEnv env;
        env.FreezeStatus.reset();
        const auto readOnly = env.SetDataReadOnly(true, "cancelled-key");
        env.WaitProgress(readOnly.id(), "DRAIN_CDC");
        const auto rejected = env.SetDataReadOnly(true, "cancelling-read-write");
        UNIT_ASSERT(rejected.ready());
        UNIT_ASSERT_VALUES_EQUAL_C(rejected.status(), Ydb::StatusIds::UNAVAILABLE, rejected.DebugString());
        UNIT_ASSERT(rejected.id().empty());
        UNIT_ASSERT(!env.Get(readOnly.id()).ready());
        // A rejected request must not reserve its key: it can be used for read-write.
        const auto readWrite = env.SetDataReadOnly(false, "cancelling-read-write");
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        env.Reboot();
        const auto repeated = env.SetDataReadOnly(true, "cancelled-key");
        UNIT_ASSERT_VALUES_EQUAL(repeated.id(), readOnly.id());
        UNIT_ASSERT(repeated.ready());
        UNIT_ASSERT_VALUES_EQUAL(repeated.status(), Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(false, "cancelled-key").status(), Ydb::StatusIds::BAD_REQUEST);
        const auto repeatedReadWrite = env.SetDataReadOnly(false, "cancelling-read-write");
        UNIT_ASSERT_VALUES_EQUAL(repeatedReadWrite.id(), readWrite.id());
        UNIT_ASSERT(repeatedReadWrite.ready());
        UNIT_ASSERT_VALUES_EQUAL(repeatedReadWrite.status(), Ydb::StatusIds::SUCCESS);
        env.AssertAlterStatus(TStatus::SUCCESS);
    }

    Y_UNIT_TEST(DifferentDatabasesHaveIndependentIdempotencyKeys) {
        TEnv env;
        const TString otherDatabase = TENANT1_2_NAME;
        env.CreateDatabase(otherDatabase, "hdd-1");
        auto describePathId = [&](const TString& path) {
            auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeScheme>(path);
            env.Runtime.SendToPipe(env.SchemeShard, env.Sender, request.Release(), 0, GetPipeConfigWithRetries());
            const auto response = env.Receive<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>();
            const auto& description = response->Get()->GetRecord();
            UNIT_ASSERT_C(description.GetStatus() == NKikimrScheme::StatusSuccess, description.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(description.GetPathOwnerId(), env.SchemeShard);
            UNIT_ASSERT_C(description.GetPathId(), description.ShortDebugString());
            return description.GetPathId();
        };
        const auto firstPathId = describePathId(Database);
        const auto secondPathId = describePathId(otherDatabase);
        UNIT_ASSERT(firstPathId != secondPathId);
        auto checkPath = [&](const TOperation& operation, ui64 expectedPathId) {
            const NOperationId::TOperationId id(operation.id());
            const auto& epochs = id.GetValue("txid");
            UNIT_ASSERT_VALUES_EQUAL(epochs.size(), 1);
            const auto& paths = env.RequestedPathIds.at(FromString<ui64>(*epochs.front()));
            UNIT_ASSERT_VALUES_EQUAL(paths.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(*paths.begin(), expectedPathId);
        };
        auto setOtherDataReadOnly = [&](bool readOnly, const TString& key) {
            Ydb::Cms::AlterDatabaseRequest request;
            request.set_path(otherDatabase);
            request.set_data_read_only(readOnly);
            request.set_idempotency_key(key);
            request.mutable_operation_params()->set_operation_mode(TOperationParams::ASYNC);
            return env.Alter(std::move(request));
        };
        const auto first = env.SetDataReadOnly(true, "shared-key");
        const auto second = setOtherDataReadOnly(true, "shared-key");
        UNIT_ASSERT(first.id() != second.id());
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(first.id()).status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(second.id()).status(), Ydb::StatusIds::SUCCESS);
        checkPath(first, firstPathId);
        checkPath(second, secondPathId);
        env.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(true, "shared-key").id(), first.id());
        UNIT_ASSERT_VALUES_EQUAL(setOtherDataReadOnly(true, "shared-key").id(), second.id());
        UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(false, "shared-key").status(), Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(setOtherDataReadOnly(false, "shared-key").status(), Ydb::StatusIds::BAD_REQUEST);
        const auto readWriteFirst = env.SetDataReadOnly(false, "shared-read-write-key");
        const auto readWriteSecond = setOtherDataReadOnly(false, "shared-read-write-key");
        UNIT_ASSERT(readWriteFirst.id() != readWriteSecond.id());
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWriteFirst.id()).status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWriteSecond.id()).status(), Ydb::StatusIds::SUCCESS);
        checkPath(readWriteFirst, firstPathId);
        checkPath(readWriteSecond, secondPathId);
    }

    Y_UNIT_TEST(RecreatedDatabaseHasIndependentIdempotencyKeys) {
        TEnv env;
        const auto oldDataReadOnly = env.SetDataReadOnly(true, "incarnation-key");
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(oldDataReadOnly.id()).status(), Ydb::StatusIds::SUCCESS);
        const auto oldReadWrite = env.SetDataReadOnly(false, "incarnation-read-write-key");
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(oldReadWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        const auto removal = env.Remove();
        UNIT_ASSERT(!removal.id().empty());
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(removal.id()).status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(env.Get(oldDataReadOnly.id()).status(), Ydb::StatusIds::NOT_FOUND);
        UNIT_ASSERT_VALUES_EQUAL(env.Get(oldReadWrite.id()).status(), Ydb::StatusIds::NOT_FOUND);
        // No mode-operation rows remain. The persisted counter must still
        // prevent reusing their epochs after recovery and recreation.
        env.Reboot();
        env.CreateDatabase(Database);
        const auto newDataReadOnly = env.SetDataReadOnly(true, "incarnation-key");
        UNIT_ASSERT(!newDataReadOnly.id().empty());
        UNIT_ASSERT(newDataReadOnly.id() != oldDataReadOnly.id());
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(newDataReadOnly.id()).status(), Ydb::StatusIds::SUCCESS);
        env.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(true, "incarnation-key").id(), newDataReadOnly.id());
        UNIT_ASSERT_VALUES_EQUAL(env.Get(oldDataReadOnly.id()).status(), Ydb::StatusIds::NOT_FOUND);
        const auto newReadWrite = env.SetDataReadOnly(false, "incarnation-read-write-key");
        UNIT_ASSERT(newReadWrite.id() != oldReadWrite.id());
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(newReadWrite.id()).status(), Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(DataReadOnlyAfterFailedRemovalSurvivesConsoleRestart) {
        TEnv env;
        {
            ui32 failedRemovals = 0;
            auto failure = env.Runtime.AddObserver<TEvTxUserProxy::TEvProposeTransaction>([&](auto& ev) {
                const auto& transaction = ev->Get()->Record.GetTransaction().GetModifyScheme();
                const auto type = transaction.GetOperationType();
                if ((type != NKikimrSchemeOp::ESchemeOpForceDropSubDomain
                     && type != NKikimrSchemeOp::ESchemeOpForceDropExtSubDomain)
                    || transaction.GetWorkingDir() + "/" + transaction.GetDrop().GetName() != Database)
                {
                    return;
                }
                // Fail before the subdomain is dropped, but let Console run
                // its normal removal-failure transaction and return to RUNNING.
                ++failedRemovals;
                auto response = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>(NTxProxy::TResultStatus::ExecError);
                response->Record.SetSchemeShardStatus(NKikimrScheme::StatusPreconditionFailed);
                response->Record.SetSchemeShardReason("Injected subdomain removal failure");
                env.Runtime.Send(new IEventHandle(ev->Sender, ev->Recipient, response.Release(), 0, ev->Cookie));
                ev.Reset();
            });
            const auto removal = env.Remove();
            UNIT_ASSERT(!removal.id().empty());
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(removal.id()).status(), Ydb::StatusIds::GENERIC_ERROR);
            UNIT_ASSERT_VALUES_EQUAL(failedRemovals, 1);
        }

        // Keep the SchemeShard operation pending across the Console reboot.
        env.FreezeStatus.reset();
        const auto readOnly = env.SetDataReadOnly(true, "after-failed-removal");
        UNIT_ASSERT(!readOnly.id().empty());
        UNIT_ASSERT(!env.Get(readOnly.id()).ready());
        UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(true, "after-failed-removal").id(), readOnly.id());

        auto checkPendingGuards = [&] {
            Ydb::Cms::AlterDatabaseRequest attributes;
            (*attributes.mutable_alter_attributes())["blocked"] = "value";
            UNIT_ASSERT_VALUES_EQUAL(env.Alter(std::move(attributes)).status(), Ydb::StatusIds::UNAVAILABLE);
            UNIT_ASSERT_VALUES_EQUAL(env.Remove().status(), Ydb::StatusIds::UNAVAILABLE);
        };
        checkPendingGuards();

        // Removal failure resets TxId only in memory. After reboot the
        // persisted removal TxId must not change the database's identity.
        env.Reboot();
        UNIT_ASSERT(!env.Get(readOnly.id()).ready());
        const auto repeated = env.SetDataReadOnly(true, "after-failed-removal");
        UNIT_ASSERT_VALUES_EQUAL_C(repeated.id(), readOnly.id(), "Console must recover the same read-only operation after a failed removal");
        UNIT_ASSERT(!repeated.ready());
        checkPendingGuards();

        env.FreezeStatus = TStatus::SUCCESS;
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);

        // A completed read-only must also remain associated with the tenant:
        // Console must reject removal until an explicit read-write succeeds.
        env.Reboot();
        const auto completed = env.SetDataReadOnly(true, "after-failed-removal");
        UNIT_ASSERT_VALUES_EQUAL(completed.id(), readOnly.id());
        UNIT_ASSERT(completed.ready());
        UNIT_ASSERT_VALUES_EQUAL(completed.status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(env.Remove().status(), Ydb::StatusIds::PRECONDITION_FAILED);
        env.AssertAlterStatus(TStatus::PRECONDITION_FAILED);

        const auto readWrite = env.SetDataReadOnly(false);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        env.AssertAlterStatus(TStatus::SUCCESS);
    }

    Y_UNIT_TEST(CancellationIsPublishedOnlyAfterCommit) {
        TEnv env;
        env.FreezeStatus.reset();
        const auto readOnly = env.SetDataReadOnly(true);
        UNIT_ASSERT(!env.Get(readOnly.id()).ready());
        const auto subscriber = env.Subscribe(readOnly.id());
        const auto subscription = env.Receive<TEvConsole::TEvNotifyOperationCompletionResponse>(subscriber);
        UNIT_ASSERT(!subscription->Get()->Record.GetResponse().operation().ready());

        TBlockEvents<TEvBlobStorage::TEvPut> commits(env.Runtime, [](const auto& ev) {
            return ev->Get()->Id.TabletID() == MakeConsoleID() && ev->Get()->Id.Channel() == 0;
        });
        Ydb::Cms::AlterDatabaseRequest request;
        request.set_path(Database);
        request.set_data_read_only(false);
        request.mutable_operation_params()->set_operation_mode(TOperationParams::ASYNC);
        const auto sender = env.StartAlter(std::move(request));
        env.Runtime.WaitFor("Console cancellation awaiting commit", [&] { return !commits.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT(!env.Get(readOnly.id()).ready());
        env.AssertNoReply<TEvConsole::TEvAlterTenantResponse>(sender);
        env.AssertNoReply<TEvConsole::TEvOperationCompletionNotification>(subscriber);

        commits.Stop().Unblock();
        const auto readWrite = env.FinishAlter(sender);
        const auto cancellation = env.Receive<TEvConsole::TEvOperationCompletionNotification>(subscriber);
        const auto& cancelled = cancellation->Get()->Record.GetResponse().operation();
        UNIT_ASSERT(cancelled.ready());
        UNIT_ASSERT_VALUES_EQUAL(cancelled.id(), readOnly.id());
        UNIT_ASSERT_VALUES_EQUAL(cancelled.status(), TStatus::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(env.Get(readOnly.id()).status(), Ydb::StatusIds::CANCELLED);
        env.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(env.Get(readOnly.id()).status(), Ydb::StatusIds::CANCELLED);
        env.AssertAlterStatus(TStatus::SUCCESS);
    }

    Y_UNIT_TEST(FailedReadWriteTransitionBlocksAlterUntilSuccessfulRetry) {
        TEnv env;
        const auto readOnly = env.SetDataReadOnly(true);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);
        env.ThawStatus = TStatus::UNAVAILABLE;
        env.TransitionError = "SchemeShard could not apply thaw";
        const auto failed = env.SetDataReadOnly(false);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(failed.id()).status(), Ydb::StatusIds::UNAVAILABLE);
        Ydb::Cms::AlterDatabaseRequest attributes;
        (*attributes.mutable_alter_attributes())["after-read-write"] = "value";
        const auto generation = env.DatabaseStatus().generation();
        for (const bool reboot : {false, true}) {
            if (reboot) {
                env.Reboot();
            }
            const auto result = env.Get(failed.id());
            UNIT_ASSERT(result.ready());
            UNIT_ASSERT_VALUES_EQUAL(result.status(), TStatus::UNAVAILABLE);
            UNIT_ASSERT_VALUES_EQUAL(result.issues_size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(result.issues(0).message(), env.TransitionError);
            UNIT_ASSERT_VALUES_EQUAL(env.Alter(attributes).status(), Ydb::StatusIds::PRECONDITION_FAILED);
            const auto state = env.DatabaseStatus();
            UNIT_ASSERT_VALUES_EQUAL(state.generation(), generation);
            UNIT_ASSERT(!state.attributes().contains("after-read-write"));
        }
        env.ThawStatus = TStatus::SUCCESS;
        const auto readWrite = env.SetDataReadOnly(false);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(env.Alter(attributes).status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().attributes().at("after-read-write"), "value");
    }

    Y_UNIT_TEST(FailedFreezeBlocksAlterUntilSuccessfulThaw) {
        TEnv env;
        env.FreezeStatus = TStatus::UNSUPPORTED;
        const auto readOnly = env.SetDataReadOnly(true);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::UNSUPPORTED);
        Ydb::Cms::AlterDatabaseRequest attributes;
        (*attributes.mutable_alter_attributes())["after-read-write"] = "value";
        UNIT_ASSERT_VALUES_EQUAL(env.Alter(attributes).status(), Ydb::StatusIds::PRECONDITION_FAILED);
        const auto readWrite = env.SetDataReadOnly(false);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(env.Alter(attributes).status(), Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(PendingReadOnlyTransitionRejectsNewIdempotencyKey) {
        TEnv env;
        env.FreezeStatus.reset();
        const auto readOnly = env.SetDataReadOnly(true, "pending-read-only");
        UNIT_ASSERT(!readOnly.id().empty());
        UNIT_ASSERT(!readOnly.ready());
        const auto generation = CheckPendingTransitionIdempotency(env, true, readOnly,
            "pending-read-only", "next-read-only", "DRAIN_CDC");
        env.FreezeStatus = TStatus::SUCCESS;
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);
        CheckCompletedTransitionIdempotency(env, true, readOnly,
            "pending-read-only", "next-read-only", generation);
        const auto readWrite = env.SetDataReadOnly(false);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(PendingReadWriteTransitionRejectsNewIdempotencyKey) {
        TEnv env;
        const auto readOnly = env.SetDataReadOnly(true);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);
        env.ThawStatus.reset();
        const auto readWrite = env.SetDataReadOnly(false, "pending-read-write");
        UNIT_ASSERT(!readWrite.id().empty());
        UNIT_ASSERT(!readWrite.ready());
        env.WaitProgress(readWrite.id(), "OPEN");
        const auto generation = CheckPendingTransitionIdempotency(env, false, readWrite,
            "pending-read-write", "next-read-write");
        env.ThawStatus = TStatus::SUCCESS;
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        CheckCompletedTransitionIdempotency(env, false, readWrite,
            "pending-read-write", "next-read-write", generation);
        env.AssertAlterStatus(TStatus::SUCCESS);
    }

    Y_UNIT_TEST(UidAndExplicitIdempotencyKeysMustAgree) {
        TEnv env;
        const auto initialGeneration = env.DatabaseStatus().generation();
        Ydb::Cms::AlterDatabaseRequest request;
        request.set_idempotency_key("explicit-key");
        request.mutable_operation_params()->set_operation_mode(TOperationParams::ASYNC);
        (*request.mutable_operation_params()->mutable_labels())["uid"] = "different-key";
        for (const bool readOnly : {true, false}) {
            request.set_data_read_only(readOnly);
            const auto rejected = env.Alter(request);
            UNIT_ASSERT_C(rejected.ready(), rejected.DebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(rejected.status(), Ydb::StatusIds::BAD_REQUEST, rejected.DebugString());
            UNIT_ASSERT(rejected.id().empty());
            UNIT_ASSERT_VALUES_EQUAL(rejected.issues_size(), 1);
            UNIT_ASSERT_STRING_CONTAINS(rejected.issues(0).message(), "must match");
            UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), initialGeneration);
        }

        request.set_data_read_only(true);
        (*request.mutable_operation_params()->mutable_labels())["uid"] = "explicit-key";
        const auto readOnly = env.Alter(request);
        UNIT_ASSERT(!readOnly.id().empty());
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);
        const auto readWrite = env.SetDataReadOnly(false, "explicit-read-write");
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        const auto generation = env.DatabaseStatus().generation();
        for (const bool reboot : {false, true}) {
            if (reboot) {
                env.Reboot();
            }
            const auto both = env.Alter(request);
            UNIT_ASSERT(both.ready());
            UNIT_ASSERT_VALUES_EQUAL(both.status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(both.id(), readOnly.id());
            auto uidOnly = request;
            uidOnly.clear_idempotency_key();
            const auto fromUid = env.Alter(uidOnly);
            UNIT_ASSERT_VALUES_EQUAL(fromUid.id(), readOnly.id());
            (*uidOnly.mutable_operation_params()->mutable_labels())["uid"] = "explicit-read-write";
            uidOnly.set_data_read_only(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Alter(uidOnly).id(), readWrite.id());
            auto explicitOnly = request;
            // An empty uid is absent, just like an empty idempotency_key.
            (*explicitOnly.mutable_operation_params()->mutable_labels())["uid"] = "";
            UNIT_ASSERT_VALUES_EQUAL(env.Alter(explicitOnly).id(), readOnly.id());
            UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation);
        }
    }

    Y_UNIT_TEST(PendingModeTransitionsUseUidIdempotencyKeys) {
        TEnv env;
        for (const bool readOnly : {true, false}) {
            auto& status = readOnly ? env.FreezeStatus : env.ThawStatus;
            status.reset();
            const TString uid = readOnly ? "pending-read-only-uid" : "pending-read-write-uid";
            Ydb::Cms::AlterDatabaseRequest request;
            request.set_data_read_only(readOnly);
            request.mutable_operation_params()->set_operation_mode(TOperationParams::ASYNC);
            (*request.mutable_operation_params()->mutable_labels())["uid"] = uid;
            const auto pending = env.Alter(request);
            UNIT_ASSERT(!pending.id().empty());
            UNIT_ASSERT(!pending.ready());
            env.WaitProgress(pending.id(), readOnly ? "DRAIN_CDC" : "OPEN");
            const auto generation = env.DatabaseStatus().generation();

            for (const bool reboot : {false, true}) {
                if (reboot) {
                    env.Reboot();
                }
                const auto repeated = env.Alter(request);
                UNIT_ASSERT_VALUES_EQUAL(repeated.id(), pending.id());
                UNIT_ASSERT(!repeated.ready());
                UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(readOnly).id(), pending.id());
                UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(readOnly, uid).id(), pending.id());

                auto other = request;
                (*other.mutable_operation_params()->mutable_labels())["uid"] = "new-uid";
                const auto rejected = env.Alter(other);
                UNIT_ASSERT(rejected.ready());
                UNIT_ASSERT_VALUES_EQUAL_C(rejected.status(), Ydb::StatusIds::UNAVAILABLE, rejected.DebugString());
                UNIT_ASSERT(rejected.id().empty());
                other = request;
                other.set_idempotency_key("different-key");
                UNIT_ASSERT_VALUES_EQUAL(env.Alter(other).status(), Ydb::StatusIds::BAD_REQUEST);
                other = request;
                other.set_data_read_only(!readOnly);
                UNIT_ASSERT_VALUES_EQUAL(env.Alter(other).status(), Ydb::StatusIds::BAD_REQUEST);
                UNIT_ASSERT(!env.Get(pending.id()).ready());
                UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation);
            }
            status = TStatus::SUCCESS;
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(pending.id()).status(), Ydb::StatusIds::SUCCESS);
            env.AssertAlterStatus(readOnly ? TStatus::PRECONDITION_FAILED : TStatus::SUCCESS);
        }
    }

    Y_UNIT_TEST(PendingOperationRecoversAfterSchemeShardPipeRetryExhaustion) {
        TEnv env;
        env.FreezeStatus.reset();

        TActorId worker;
        ui64 epoch = 0;
        THashSet<TActorId> workerPipes;
        // Capture the worker's send to the pipe client before it connects.
        // On the local client-to-server hop, Recipient holds the original sender.
        auto requests = env.Runtime.AddObserver<IEventHandle>([&](IEventHandle::TPtr& ev) {
            if (ev->Type != NSchemeShard::TEvSchemeShard::TEvDatabaseFreeze::EventType
                || ev->GetTypeRewrite() != TEvTabletPipe::EvSend
                || ev->Recipient != ev->GetRecipientRewrite())
            {
                return;
            }
            const auto& request = ev->Get<NSchemeShard::TEvSchemeShard::TEvDatabaseFreeze>()->Record;
            if (!request.GetFreeze()) {
                return;
            }
            if (!worker) {
                worker = ev->Sender;
                epoch = request.GetEpoch();
            }
            UNIT_ASSERT_VALUES_EQUAL(ev->Sender, worker);
            UNIT_ASSERT_VALUES_EQUAL(request.GetEpoch(), epoch);
            workerPipes.insert(ev->GetRecipientRewrite());
            env.Runtime.EnableScheduleForActor(ev->GetRecipientRewrite());
        });
        TActorId connectedPipe;
        TActorId failedPipe;
        auto connections = env.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](auto& ev) {
            if (ev->GetRecipientRewrite() != worker || ev->Get()->TabletId != env.SchemeShard) {
                return;
            }
            if (ev->Get()->Status == NKikimrProto::OK) {
                connectedPipe = ev->Get()->ClientId;
            } else {
                failedPipe = ev->Get()->ClientId;
            }
        });

        const TString key = "scheme-shard-pipe-recovery";
        const auto readOnly = env.SetDataReadOnly(true, key);
        UNIT_ASSERT(!readOnly.id().empty());
        UNIT_ASSERT(!readOnly.ready());
        env.WaitProgress(readOnly.id(), "DRAIN_CDC");
        UNIT_ASSERT(worker);
        UNIT_ASSERT(epoch);
        UNIT_ASSERT(connectedPipe);
        UNIT_ASSERT(env.FreezeRequests);
        const auto initialPipe = connectedPipe;
        const auto generation = env.DatabaseStatus().generation();

        bool disconnected = false;
        auto disconnects = env.Runtime.AddObserver<TEvTabletPipe::TEvClientDestroyed>([&](auto& ev) {
            if (ev->GetRecipientRewrite() == worker && ev->Get()->ClientId == initialPipe) {
                disconnected = true;
            }
        });
        THashMap<TActorId, ui32> rejectedConnections;
        auto rejectConnect = env.Runtime.AddObserver<TEvTabletPipe::TEvConnect>([&](auto& ev) {
            if (ev->Get()->Record.GetTabletId() == env.SchemeShard && workerPipes.contains(ev->Sender)) {
                ++rejectedConnections[ev->Sender];
                const ui32 nodeIndex = ev->GetRecipientRewrite().NodeId() - env.Runtime.GetFirstNodeId();
                env.Runtime.Send(new IEventHandle(ev->Sender, ev->GetRecipientRewrite(),
                    new TEvTabletPipe::TEvConnectResult(NKikimrProto::ERROR,
                        env.SchemeShard, ev->Sender, {}, true, 0, {}), 0, ev->Cookie), nodeIndex, true);
                ev.Reset();
            }
        });
        // Keep Console and SchemeShard alive. Only the worker's transport
        // fails, so recovery cannot be attributed to restarting the worker.
        env.Runtime.Send(new IEventHandle(initialPipe, env.Sender, new TEvents::TEvPoisonPill));
        env.Runtime.WaitFor("SchemeShard pipe disconnect", [&] { return disconnected; }, TDuration::Seconds(30));
        env.Runtime.WaitFor("SchemeShard pipe retry exhaustion", [&] { return bool(failedPipe); }, TDuration::Seconds(30));
        UNIT_ASSERT(failedPipe != initialPipe);
        // The worker configures three retries after the first connection attempt.
        UNIT_ASSERT_C(rejectedConnections.at(failedPipe) >= 4, "Pipe failed without exhausting connection retries");
        UNIT_ASSERT(!env.Get(readOnly.id()).ready());

        const auto requestsBeforeRecovery = env.FreezeRequests;
        rejectConnect.Remove();
        env.Runtime.WaitFor("new SchemeShard pipe delivers the same operation", [&] {
            return connectedPipe != initialPipe && connectedPipe != failedPipe
                && env.FreezeRequests > requestsBeforeRecovery;
        }, TDuration::Seconds(30));
        const auto retried = env.SetDataReadOnly(true, key);
        UNIT_ASSERT_VALUES_EQUAL(retried.id(), readOnly.id());
        UNIT_ASSERT(!retried.ready());
        UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation);
        UNIT_ASSERT(!env.Get(readOnly.id()).ready());
        env.AssertAlterStatus(TStatus::UNAVAILABLE);

        env.FreezeStatus = TStatus::SUCCESS;
        const auto done = env.Wait(readOnly.id());
        UNIT_ASSERT_VALUES_EQUAL(done.id(), readOnly.id());
        UNIT_ASSERT_VALUES_EQUAL_C(done.status(), Ydb::StatusIds::SUCCESS, done.DebugString());
        env.AssertAlterStatus(TStatus::PRECONDITION_FAILED);
        const auto readWrite = env.SetDataReadOnly(false);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        env.AssertAlterStatus(TStatus::SUCCESS);
    }

    Y_UNIT_TEST(NewOperationAndGenerationArePublishedOnlyAfterCommit) {
        TEnv env;
        auto previous = env.SetDataReadOnly(false, "before-commit-seed");
        previous = env.Wait(previous.id());
        UNIT_ASSERT_VALUES_EQUAL(previous.status(), Ydb::StatusIds::SUCCESS);

        for (const bool readOnly : {true, false}) {
            // This isolated Console only allocates epochs for this test.
            // Derive the next id to query it before AlterDatabase replies.
            const NOperationId::TOperationId previousId(previous.id());
            NOperationId::TOperationId nextId;
            nextId.SetKind(previousId.GetKind());
            for (auto data : previousId.GetData()) {
                if (data.Key == "txid") {
                    data.Value = std::to_string(FromString<ui64>(data.Value) + 1);
                }
                nextId.AddOptionalValue(data.Key, data.Value);
            }
            const TString expectedId = nextId.ToString();
            const auto generation = env.DatabaseStatus().generation();
            const TString key = readOnly ? "committed-read-only" : "committed-read-write";
            auto& status = readOnly ? env.FreezeStatus : env.ThawStatus;
            status.reset();
            const auto requestsBeforeCommit = env.FreezeRequests + env.ThawRequests;
            TBlockEvents<TEvBlobStorage::TEvPut> commits(env.Runtime, [](const auto& ev) {
                return ev->Get()->Id.TabletID() == MakeConsoleID() && ev->Get()->Id.Channel() == 0;
            });
            Ydb::Cms::AlterDatabaseRequest request;
            request.set_path(Database);
            request.set_data_read_only(readOnly);
            request.set_idempotency_key(key);
            request.set_generation(generation);
            request.mutable_operation_params()->set_operation_mode(TOperationParams::ASYNC);
            const auto sender = env.StartAlter(std::move(request));
            env.Runtime.WaitFor("new Console operation awaiting commit", [&] { return !commits.empty(); }, TDuration::Seconds(30));
            const auto unpublished = env.Get(expectedId);
            UNIT_ASSERT_C(unpublished.ready(), unpublished.DebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(unpublished.status(), Ydb::StatusIds::NOT_FOUND, unpublished.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation);
            UNIT_ASSERT_VALUES_EQUAL(env.Get(previous.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.FreezeRequests + env.ThawRequests, requestsBeforeCommit);
            env.AssertNoReply<TEvConsole::TEvAlterTenantResponse>(sender);

            commits.Stop().Unblock();
            const auto accepted = env.FinishAlter(sender);
            // Parsing canonicalizes query parameter order in OperationId.
            UNIT_ASSERT_VALUES_EQUAL(NOperationId::TOperationId(accepted.id()).ToString(), expectedId);
            UNIT_ASSERT(!accepted.ready());
            env.WaitProgress(accepted.id(), readOnly ? "DRAIN_CDC" : "OPEN");
            UNIT_ASSERT(!env.Get(expectedId).ready());
            UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation + 1);
            const auto repeated = env.SetDataReadOnly(readOnly, key);
            UNIT_ASSERT_VALUES_EQUAL(repeated.id(), accepted.id());
            UNIT_ASSERT(!repeated.ready());
            UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation + 1);

            status = TStatus::SUCCESS;
            previous = env.Wait(expectedId);
            UNIT_ASSERT_VALUES_EQUAL(previous.status(), Ydb::StatusIds::SUCCESS);
            env.Reboot();
            const auto restored = env.SetDataReadOnly(readOnly, key);
            UNIT_ASSERT_VALUES_EQUAL(restored.id(), accepted.id());
            UNIT_ASSERT(restored.ready());
            UNIT_ASSERT_VALUES_EQUAL(restored.status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation + 1);
            env.AssertAlterStatus(readOnly ? TStatus::PRECONDITION_FAILED : TStatus::SUCCESS);
        }
    }

    Y_UNIT_TEST(HistoryRetainsLastTwentyOperationsPerDatabase) {
        TEnv env;
        const TString otherDatabase = TENANT1_2_NAME;
        env.CreateDatabase(otherDatabase, "hdd-1");
        Ydb::Cms::AlterDatabaseRequest otherRequest;
        otherRequest.set_path(otherDatabase);
        otherRequest.set_data_read_only(false);
        otherRequest.set_idempotency_key("history-0");
        otherRequest.mutable_operation_params()->set_operation_mode(TOperationParams::ASYNC);
        const auto other = env.Alter(otherRequest);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(other.id()).status(), Ydb::StatusIds::SUCCESS);

        const auto seed = env.SetDataReadOnly(false);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(seed.id()).status(), Ydb::StatusIds::SUCCESS);
        Ydb::Cms::AlterDatabaseRequest expiredRetry;
        expiredRetry.set_data_read_only(true);
        expiredRetry.set_idempotency_key("history-0");
        expiredRetry.set_generation(env.DatabaseStatus().generation());
        UNIT_ASSERT(expiredRetry.generation() > 0);
        TVector<Ydb::Operations::Operation> operations;
        for (ui32 i = 0; i < 22; ++i) {
            const auto operation = i == 0 ? env.Alter(expiredRetry)
                : env.SetDataReadOnly(i % 2 == 0, TStringBuilder() << "history-" << i);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(operation.id()).status(), Ydb::StatusIds::SUCCESS);
            operations.push_back(operation);
            // The twentieth entry still retains the first operation.
            if (i == 19) {
                UNIT_ASSERT_VALUES_EQUAL(env.Get(operations.front().id()).status(), Ydb::StatusIds::SUCCESS);
            }
            if (i >= 20) {
                UNIT_ASSERT_VALUES_EQUAL(env.Get(operations[i - 20].id()).status(), Ydb::StatusIds::NOT_FOUND);
                UNIT_ASSERT_VALUES_EQUAL(env.Get(operations[i - 19].id()).status(), Ydb::StatusIds::SUCCESS);
            }
        }
        const auto generation = env.DatabaseStatus().generation();
        for (const bool reboot : {false, true}) {
            if (reboot) {
                env.Reboot();
            }
            for (ui32 i = 0; i < operations.size(); ++i) {
                const auto status = i < 2 ? Ydb::StatusIds::NOT_FOUND : Ydb::StatusIds::SUCCESS;
                UNIT_ASSERT_VALUES_EQUAL_C(env.Get(operations[i].id()).status(), status, "Operation " << i);
            }
            // Retention is scoped to the database incarnation, not Console.
            UNIT_ASSERT_VALUES_EQUAL(env.Get(other.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.Alter(otherRequest).id(), other.id());
            // Replaying a retained read-only key must not undo the latest read-write.
            const auto navigationRequests = env.NavigationRequests;
            const auto retained = env.SetDataReadOnly(true, "history-2");
            UNIT_ASSERT_VALUES_EQUAL(retained.id(), operations[2].id());
            UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation);
            env.AssertNoNewNavigation(navigationRequests);
        }
        const auto rejected = env.Alter(expiredRetry);
        UNIT_ASSERT(rejected.ready());
        UNIT_ASSERT_VALUES_EQUAL(rejected.status(), Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT(rejected.id().empty());
        UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation);

        // An expired key can start a fresh operation when no generation is specified.
        expiredRetry.clear_generation();
        const auto thawRequests = env.ThawRequests;
        env.FreezeStatus.reset();
        const auto reused = env.Alter(expiredRetry);
        UNIT_ASSERT(reused.id() != operations.front().id());
        UNIT_ASSERT(!reused.ready());
        // The fixture only reports FreezeProgress for GetFreeze() == true in this epoch.
        UNIT_ASSERT_VALUES_EQUAL(env.WaitProgress(reused.id(), env.FreezeProgress), env.FreezeProgress);
        UNIT_ASSERT_VALUES_EQUAL(env.ThawRequests, thawRequests);
        env.FreezeStatus = TStatus::SUCCESS;
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(reused.id()).status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation + 1);
        UNIT_ASSERT_VALUES_EQUAL(env.Get(operations[2].id()).status(), Ydb::StatusIds::NOT_FOUND);
        env.AssertAlterStatus(TStatus::PRECONDITION_FAILED);
        const auto readWrite = env.SetDataReadOnly(false);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(HistoryPruningIsPublishedOnlyAfterCommit) {
        TEnv env;
        TVector<Ydb::Operations::Operation> operations;
        for (ui32 i = 0; i < 20; ++i) {
            const auto operation = env.SetDataReadOnly(false, TStringBuilder() << "commit-history-" << i);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(operation.id()).status(), Ydb::StatusIds::SUCCESS);
            operations.push_back(operation);
        }
        const auto generation = env.DatabaseStatus().generation();
        TBlockEvents<TEvBlobStorage::TEvPut> commits(env.Runtime, [](const auto& ev) {
            return ev->Get()->Id.TabletID() == MakeConsoleID() && ev->Get()->Id.Channel() == 0;
        });
        Ydb::Cms::AlterDatabaseRequest request;
        request.set_path(Database);
        request.set_data_read_only(false);
        request.set_idempotency_key("commit-history-20");
        request.mutable_operation_params()->set_operation_mode(TOperationParams::ASYNC);
        const auto sender = env.StartAlter(std::move(request));
        env.Runtime.WaitFor("history pruning awaiting commit", [&] { return !commits.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(env.Get(operations.front().id()).status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation);
        env.AssertNoReply<TEvConsole::TEvAlterTenantResponse>(sender);

        commits.Stop().Unblock();
        const auto accepted = env.FinishAlter(sender);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(accepted.id()).status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(env.Get(operations.front().id()).status(), Ydb::StatusIds::NOT_FOUND);
        UNIT_ASSERT_VALUES_EQUAL(env.Get(operations[1].id()).status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation + 1);
        env.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(env.Get(operations.front().id()).status(), Ydb::StatusIds::NOT_FOUND);
        UNIT_ASSERT_VALUES_EQUAL(env.Get(accepted.id()).status(), Ydb::StatusIds::SUCCESS);
        const auto reused = env.SetDataReadOnly(false, "commit-history-0");
        UNIT_ASSERT(reused.id() != operations.front().id());
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(reused.id()).status(), Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(HistoryRetentionPreservesPendingAndCancelledOperations) {
        TEnv env;
        TVector<Ydb::Operations::Operation> history;
        for (ui32 i = 0; i < 20; ++i) {
            const auto operation = env.SetDataReadOnly(false, TStringBuilder() << "pending-history-" << i);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(operation.id()).status(), Ydb::StatusIds::SUCCESS);
            history.push_back(operation);
        }
        env.FreezeStatus.reset();
        const auto pending = env.SetDataReadOnly(true, "retained-pending");
        env.WaitProgress(pending.id(), "DRAIN_CDC");
        UNIT_ASSERT_VALUES_EQUAL(env.Get(history[0].id()).status(), Ydb::StatusIds::NOT_FOUND);
        UNIT_ASSERT_VALUES_EQUAL(env.Get(history[1].id()).status(), Ydb::StatusIds::SUCCESS);
        env.Reboot();
        const auto repeated = env.SetDataReadOnly(true, "retained-pending");
        UNIT_ASSERT_VALUES_EQUAL(repeated.id(), pending.id());
        UNIT_ASSERT(!repeated.ready());
        UNIT_ASSERT(!env.Get(pending.id()).ready());
        const auto readWrite = env.SetDataReadOnly(false, "retained-cancellation");
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(env.Get(pending.id()).status(), Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(env.Get(history[1].id()).status(), Ydb::StatusIds::NOT_FOUND);
        UNIT_ASSERT_VALUES_EQUAL(env.Get(history[2].id()).status(), Ydb::StatusIds::SUCCESS);
        env.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(env.Get(pending.id()).status(), Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(true, "retained-pending").id(), pending.id());
        UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(false, "retained-cancellation").id(), readWrite.id());
        env.AssertAlterStatus(TStatus::SUCCESS);
    }

    Y_UNIT_TEST(OperationPollingAndCompletionSubscriptionRequireAdministrator) {
        TEnv env;
        env.FreezeStatus.reset();
        const TString adminSid = "read-only-admin";
        const TString adminToken = NACLib::TUserToken(adminSid, {}).SerializeAsString();
        const TString userToken = NACLib::TUserToken("read-only-user", {}).SerializeAsString();
        for (ui32 node = 0; node < env.Runtime.GetNodeCount(); ++node) {
            env.Runtime.GetAppData(node).AdministrationAllowedSIDs = {adminSid};
        }
        const auto pending = env.SetDataReadOnly(true, "authorized-read-only", adminToken);
        UNIT_ASSERT(!pending.ready());
        env.WaitProgress(pending.id(), "DRAIN_CDC", adminToken);
        auto checkPolls = [&](bool ready) {
            const auto authorized = env.Get(pending.id(), adminToken);
            UNIT_ASSERT_VALUES_EQUAL(authorized.id(), pending.id());
            UNIT_ASSERT_VALUES_EQUAL(authorized.ready(), ready);
            if (ready) {
                UNIT_ASSERT_VALUES_EQUAL(authorized.status(), TStatus::SUCCESS);
            }
            for (const auto& token : {userToken, TString()}) {
                const auto denied = env.Get(pending.id(), token);
                UNIT_ASSERT(denied.ready());
                UNIT_ASSERT_VALUES_EQUAL(denied.status(), TStatus::UNAUTHORIZED);
                UNIT_ASSERT(!denied.has_metadata());
                UNIT_ASSERT(!denied.has_result());
            }
        };
        checkPolls(false);
        TVector<TActorId> deniedSubscribers;
        for (const auto& token : {userToken, TString()}) {
            const auto subscriber = env.Subscribe(pending.id(), token);
            deniedSubscribers.push_back(subscriber);
            const auto result = env.Receive<TEvConsole::TEvOperationCompletionNotification>(subscriber);
            const auto& denied = result->Get()->Record.GetResponse().operation();
            UNIT_ASSERT(denied.ready());
            UNIT_ASSERT_VALUES_EQUAL(denied.status(), TStatus::UNAUTHORIZED);
            UNIT_ASSERT(!denied.has_metadata());
        }
        const auto subscriber = env.Subscribe(pending.id(), adminToken);
        const auto response = env.Receive<TEvConsole::TEvNotifyOperationCompletionResponse>(subscriber);
        UNIT_ASSERT(!response->Get()->Record.GetResponse().operation().ready());
        env.FreezeStatus = TStatus::SUCCESS;
        const auto notification = env.Receive<TEvConsole::TEvOperationCompletionNotification>(subscriber);
        const auto& completed = notification->Get()->Record.GetResponse().operation();
        UNIT_ASSERT(completed.ready());
        UNIT_ASSERT_VALUES_EQUAL(completed.id(), pending.id());
        UNIT_ASSERT_VALUES_EQUAL(completed.status(), TStatus::SUCCESS);
        checkPolls(true);
        for (const auto& deniedSubscriber : deniedSubscribers) {
            env.AssertNoReply<TEvConsole::TEvOperationCompletionNotification>(deniedSubscriber);
        }
    }

    Y_UNIT_TEST(DataReadOnlyResponseCounters) {
        TEnv env;
        // Use the same Console counter hierarchy as console_ut_tenants.cpp.
        ::NMonitoring::TDynamicCounterPtr consoleCounters;
        for (ui32 node = 0; node < env.Runtime.GetNodeCount() && !consoleCounters; ++node) {
            const auto tablets = GetServiceCounters(env.Runtime.GetDynamicCounters(node), "tablets");
            consoleCounters = tablets->FindSubgroup("type", "CONSOLE");
        }
        UNIT_ASSERT(consoleCounters);
        const auto requestCounter = consoleCounters->GetCounter("AlterDatabaseRequests", true);
        auto responses = [&](const TString& status) {
            return consoleCounters->GetSubgroup("status", status)->GetCounter("AlterDatabaseResponses", true)->Val();
        };
        auto expectedRequests = requestCounter->Val();
        THashMap<TString, ui64> expectedResponses;
        const auto* statusCodes = TStatus::StatusCode_descriptor();
        for (int i = 0; i < statusCodes->value_count(); ++i) {
            const TString status(statusCodes->value(i)->name());
            expectedResponses[status] = responses(status);
        }
        auto checkCounters = [&] {
            UNIT_ASSERT_VALUES_EQUAL(requestCounter->Val(), expectedRequests);
            for (const auto& [status, count] : expectedResponses) {
                UNIT_ASSERT_VALUES_EQUAL_C(responses(status), count, status);
            }
        };

        Ydb::Cms::AlterDatabaseRequest missing;
        missing.set_path(Database + "/Missing");
        missing.set_data_read_only(true);
        UNIT_ASSERT_VALUES_EQUAL(env.Alter(std::move(missing)).status(), Ydb::StatusIds::NOT_FOUND);
        ++expectedRequests;
        ++expectedResponses["NOT_FOUND"];
        Ydb::Cms::AlterDatabaseRequest stale;
        stale.set_data_read_only(true);
        stale.set_generation(Max<ui64>());
        UNIT_ASSERT_VALUES_EQUAL(env.Alter(std::move(stale)).status(), Ydb::StatusIds::BAD_REQUEST);
        ++expectedRequests;
        ++expectedResponses["BAD_REQUEST"];
        checkCounters();

        env.FreezeStatus.reset();
        const auto pending = env.SetDataReadOnly(true, "counter-pending");
        ++expectedRequests;
        env.WaitProgress(pending.id(), "DRAIN_CDC");
        checkCounters(); // Pending is not a successful final response.
        const auto repeatedPending = env.SetDataReadOnly(true, "counter-pending");
        ++expectedRequests;
        UNIT_ASSERT_VALUES_EQUAL(repeatedPending.id(), pending.id());
        UNIT_ASSERT(!repeatedPending.ready());
        checkCounters();

        const auto readWrite = env.SetDataReadOnly(false, "counter-read-write");
        ++expectedRequests;
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(env.Get(pending.id()).status(), Ydb::StatusIds::CANCELLED);
        ++expectedResponses["SUCCESS"];
        ++expectedResponses["CANCELLED"];
        checkCounters();
        const auto repeatedCancelled = env.SetDataReadOnly(true, "counter-pending");
        ++expectedRequests;
        UNIT_ASSERT_VALUES_EQUAL(repeatedCancelled.id(), pending.id());
        UNIT_ASSERT_VALUES_EQUAL(repeatedCancelled.status(), Ydb::StatusIds::CANCELLED);
        ++expectedResponses["CANCELLED"];
        const auto repeatedReadWrite = env.SetDataReadOnly(false, "counter-read-write");
        ++expectedRequests;
        UNIT_ASSERT_VALUES_EQUAL(repeatedReadWrite.id(), readWrite.id());
        UNIT_ASSERT_VALUES_EQUAL(repeatedReadWrite.status(), Ydb::StatusIds::SUCCESS);
        ++expectedResponses["SUCCESS"];
        checkCounters();

        env.FreezeStatus = TStatus::PRECONDITION_FAILED;
        const auto failed = env.SetDataReadOnly(true, "counter-failure");
        ++expectedRequests;
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(failed.id()).status(), Ydb::StatusIds::PRECONDITION_FAILED);
        ++expectedResponses["PRECONDITION_FAILED"];
        checkCounters();
        const auto repeatedFailure = env.SetDataReadOnly(true, "counter-failure");
        ++expectedRequests;
        UNIT_ASSERT_VALUES_EQUAL(repeatedFailure.id(), failed.id());
        UNIT_ASSERT_VALUES_EQUAL(repeatedFailure.status(), Ydb::StatusIds::PRECONDITION_FAILED);
        ++expectedResponses["PRECONDITION_FAILED"];
        const auto recovery = env.SetDataReadOnly(false, "counter-recovery");
        ++expectedRequests;
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(recovery.id()).status(), Ydb::StatusIds::SUCCESS);
        ++expectedResponses["SUCCESS"];
        checkCounters();

        env.FreezeStatus = TStatus::SUCCESS;
        const auto completed = env.SetDataReadOnly(true, "counter-completed");
        ++expectedRequests;
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(completed.id()).status(), Ydb::StatusIds::SUCCESS);
        ++expectedResponses["SUCCESS"];
        checkCounters();
        const auto repeatedCompleted = env.SetDataReadOnly(true, "counter-completed");
        ++expectedRequests;
        UNIT_ASSERT_VALUES_EQUAL(repeatedCompleted.id(), completed.id());
        UNIT_ASSERT_VALUES_EQUAL(repeatedCompleted.status(), Ydb::StatusIds::SUCCESS);
        ++expectedResponses["SUCCESS"];
        const auto resumed = env.SetDataReadOnly(false);
        ++expectedRequests;
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(resumed.id()).status(), Ydb::StatusIds::SUCCESS);
        ++expectedResponses["SUCCESS"];
        checkCounters();
    }

    Y_UNIT_TEST(CompletionAndCancellationNotifySubscribers) {
        TEnv env;
        env.FreezeStatus.reset();
        env.ThawStatus.reset();
        const auto readOnly = env.SetDataReadOnly(true);
        env.WaitProgress(readOnly.id(), "DRAIN_CDC");
        const TVector<TActorId> freezeSubscribers{env.Subscribe(readOnly.id()), env.Subscribe(readOnly.id())};
        for (const auto& freezeSubscriber : freezeSubscribers) {
            const auto subscribed = env.Receive<TEvConsole::TEvNotifyOperationCompletionResponse>(freezeSubscriber);
            UNIT_ASSERT(!subscribed->Get()->Record.GetResponse().operation().ready());
        }

        const auto readWrite = env.SetDataReadOnly(false);
        env.WaitProgress(readWrite.id(), "OPEN");
        const auto thawSubscriber = env.Subscribe(readWrite.id());
        const auto thawSubscribed = env.Receive<TEvConsole::TEvNotifyOperationCompletionResponse>(thawSubscriber);
        UNIT_ASSERT(!thawSubscribed->Get()->Record.GetResponse().operation().ready());
        for (const auto& freezeSubscriber : freezeSubscribers) {
            const auto cancellation = env.Receive<TEvConsole::TEvOperationCompletionNotification>(freezeSubscriber);
            const auto& cancelled = cancellation->Get()->Record.GetResponse().operation();
            UNIT_ASSERT(cancelled.ready());
            UNIT_ASSERT_VALUES_EQUAL(cancelled.id(), readOnly.id());
            UNIT_ASSERT_VALUES_EQUAL(cancelled.status(), TStatus::CANCELLED);
        }
        UNIT_ASSERT_VALUES_EQUAL(env.Get(readOnly.id()).status(), TStatus::CANCELLED);
        UNIT_ASSERT(!env.Get(readWrite.id()).ready());

        env.ThawStatus = TStatus::SUCCESS;
        const auto completion = env.Receive<TEvConsole::TEvOperationCompletionNotification>(thawSubscriber);
        const auto& completed = completion->Get()->Record.GetResponse().operation();
        UNIT_ASSERT(completed.ready());
        UNIT_ASSERT_VALUES_EQUAL(completed.id(), readWrite.id());
        UNIT_ASSERT_VALUES_EQUAL(completed.status(), TStatus::SUCCESS);
        env.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(env.Get(readOnly.id()).status(), TStatus::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(env.Get(readWrite.id()).status(), TStatus::SUCCESS);
    }

    Y_UNIT_TEST(ReadOnlyNavigationWaitsForOutstandingResponse) {
        TEnv env;
        TActorId worker;
        ui32 navigationRequests = 0;
        auto requests = env.Runtime.AddObserver<TNavigate>([&](auto& ev) {
            const auto& navigation = *ev->Get()->Request;
            if (navigation.DatabaseName != Database || navigation.ResultSet.size() != 1
                || navigation.ResultSet.front().Path != NKikimr::SplitPath(Database)
                || !navigation.ResultSet.front().SyncVersion)
            {
                return;
            }
            if (!worker) {
                worker = ev->Sender;
                env.Runtime.EnableScheduleForActor(worker);
            }
            UNIT_ASSERT_VALUES_EQUAL(ev->Sender, worker);
            ++navigationRequests;
        });
        TBlockEvents<TNavigateResult> replies(env.Runtime, [&](const auto& ev) {
            return worker && ev->GetRecipientRewrite() == worker;
        });
        ui32 wakeups = 0;
        auto ticks = env.Runtime.AddObserver<TEvents::TEvWakeup>([&](auto& ev) {
            if (worker && ev->GetRecipientRewrite() == worker) {
                ++wakeups;
            }
        });

        const auto operation = env.SetDataReadOnly(true);
        UNIT_ASSERT(!operation.id().empty());
        UNIT_ASSERT(!operation.ready());
        env.Runtime.WaitFor("read-only navigation reply blocked", [&] { return !replies.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(navigationRequests, 1);
        const auto initialWakeups = wakeups;
        env.Runtime.SimulateSleep(TDuration::Seconds(5));
        UNIT_ASSERT_C(wakeups >= initialWakeups + 3, "Worker retry timer did not run");
        UNIT_ASSERT_VALUES_EQUAL(navigationRequests, 1);
        UNIT_ASSERT_VALUES_EQUAL(replies.size(), 1);
        UNIT_ASSERT(!env.Get(operation.id()).ready());

        replies.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(operation.id()).status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(navigationRequests, 1);
    }

    Y_UNIT_TEST(ReadOnlyNavigationRetriesUndeliveredAndFailedRequests) {
        TEnv env;
        TActorId worker;
        ui32 navigationRequests = 0;
        TBlockEvents<TNavigate> requests(env.Runtime, [&](const auto& ev) {
            const auto& navigation = *ev->Get()->Request;
            if (navigation.DatabaseName != Database || navigation.ResultSet.size() != 1
                || navigation.ResultSet.front().Path != NKikimr::SplitPath(Database)
                || !navigation.ResultSet.front().SyncVersion)
            {
                return false;
            }
            if (!worker) {
                worker = ev->Sender;
                env.Runtime.EnableScheduleForActor(worker);
            }
            UNIT_ASSERT_VALUES_EQUAL(ev->Sender, worker);
            ++navigationRequests;
            return true;
        });

        const auto operation = env.SetDataReadOnly(true);
        UNIT_ASSERT(!operation.id().empty());
        UNIT_ASSERT(!operation.ready());
        env.Runtime.WaitFor("initial read-only navigation blocked", [&] { return !requests.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(navigationRequests, 1);
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1);
        auto lost = std::move(requests.front());
        requests.pop_front();
        UNIT_ASSERT(lost->Flags & IEventHandle::FlagTrackDelivery);
        const ui32 nodeIndex = worker.NodeId() - env.Runtime.GetFirstNodeId();
        env.Runtime.Send(new IEventHandle(worker, lost->GetRecipientRewrite(),
            new TEvents::TEvUndelivered(TNavigate::EventType,
                TEvents::TEvUndelivered::ReasonActorUnknown), 0, lost->Cookie), nodeIndex, true);

        env.Runtime.WaitFor("navigation retry after undelivered request", [&] { return !requests.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(navigationRequests, 2);
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1);
        auto failed = std::move(requests.front());
        requests.pop_front();
        auto response = MakeHolder<TNavigateResult>(failed->Get()->Request.Release());
        response->Request->ErrorCount = 1;
        response->Request->ResultSet.front().Status = NSchemeCache::TSchemeCacheNavigate::EStatus::LookupError;
        env.Runtime.Send(new IEventHandle(worker, failed->GetRecipientRewrite(), response.Release(), 0, failed->Cookie), nodeIndex, true);

        env.Runtime.WaitFor("navigation retry after temporary lookup error", [&] { return !requests.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(navigationRequests, 3);
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1);
        UNIT_ASSERT(!env.Get(operation.id()).ready());
        requests.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(operation.id()).status(), Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(ReadOnlyNavigationRejectsChangedDomainKey) {
        TEnv env;
        const auto path = NKikimr::SplitPath(Database);
        TBlockEvents<TNavigateResult> replies(env.Runtime, [&](const auto& ev) {
            const auto& navigation = *ev->Get()->Request;
            return navigation.DatabaseName == Database && navigation.ResultSet.size() == 1
                && navigation.ResultSet.front().Path == path && navigation.ResultSet.front().SyncVersion;
        });

        const auto operation = env.SetDataReadOnly(true);
        UNIT_ASSERT(!operation.id().empty());
        UNIT_ASSERT(!operation.ready());
        env.Runtime.WaitFor("read-only navigation reply", [&] { return !replies.empty(); }, TDuration::Seconds(30));
        auto& navigation = *replies.front()->Get()->Request;
        UNIT_ASSERT_VALUES_EQUAL(navigation.ErrorCount, 0);
        auto& entry = navigation.ResultSet.front();
        UNIT_ASSERT(entry.DomainInfo);

        // Keep the requested path and SchemeShard, but return a different database incarnation.
        const auto& original = *entry.DomainInfo;
        const TPathId replacementKey(original.DomainKey.OwnerId, original.DomainKey.LocalPathId + 1);
        auto replacement = MakeIntrusive<NSchemeCache::TDomainInfo>(replacementKey, replacementKey);
        replacement->Params = original.Params;
        entry.DomainInfo = std::move(replacement);
        replies.Stop().Unblock();

        const auto result = env.Wait(operation.id());
        UNIT_ASSERT_VALUES_EQUAL(result.status(), TStatus::ABORTED);
        UNIT_ASSERT_VALUES_EQUAL(env.FreezeRequests, 0);
    }
}

} // namespace NKikimr::NConsole
