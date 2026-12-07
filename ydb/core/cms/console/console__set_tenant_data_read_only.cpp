#include "console_tenants_manager.h"
#include "console_impl.h"

#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <google/protobuf/descriptor.h>
#include <google/protobuf/unknown_field_set.h>

namespace NKikimr::NConsole {

    namespace {

        class TDatabaseReadOnlyRequest: public TActorBootstrapped<TDatabaseReadOnlyRequest> {
            const TActorId Owner;
            const NKikimrConsole::TDatabaseReadOnlyOperation Operation;
            ui64 SchemeShardId = 0;
            ui64 PathId = 0;
            TActorId Pipe;
            bool Resolving = false;

            void Fail(ui32 status, const TString& issue) {
                auto result = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDatabaseFreezeResult>();
                result->Record.SetEpoch(Operation.GetEpoch());
                result->Record.SetReady(true);
                result->Record.SetStatus(status);
                result->Record.SetIssue(issue);
                Send(Owner, result.Release());
                PassAway();
            }

            void Progress() {
                if (!SchemeShardId) {
                    if (!Resolving) {
                        Resolving = true;
                        auto request = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
                        request->DatabaseName = Operation.GetPath();
                        auto& entry = request->ResultSet.emplace_back();
                        entry.Path = SplitPath(Operation.GetPath());
                        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
                        entry.SyncVersion = true;
                        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()));
                    }
                    return;
                }
                if (!Pipe) {
                    NTabletPipe::TClientConfig config;
                    config.RetryPolicy = {.RetryLimitCount = 3};
                    Pipe = Register(NTabletPipe::CreateClient(SelfId(), SchemeShardId, config));
                }
                auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDatabaseFreeze>();
                request->Record.SetPathId(PathId);
                request->Record.SetEpoch(Operation.GetEpoch());
                // Map the mode to the existing SchemeShard freeze protocol.
                request->Record.SetFreeze(Operation.GetDataReadOnly());
                NTabletPipe::SendData(SelfId(), Pipe, request.Release());
            }

            void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
                Resolving = false;
                const auto& navigation = *ev->Get()->Request;
                if (navigation.ResultSet.size() == 1 && navigation.ResultSet.front().Status == NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown)
                {
                    return Fail(Ydb::StatusIds::NOT_FOUND, "Database disappeared while applying data_read_only");
                }
                if (navigation.ErrorCount || navigation.ResultSet.size() != 1 || !navigation.ResultSet.front().DomainInfo)
                {
                    return; // Resolution can be temporarily unavailable during restart.
                }
                const auto& domain = *navigation.ResultSet.front().DomainInfo;
                if (domain.DomainKey != TPathId(Operation.GetDomainOwnerId(), Operation.GetDomainLocalPathId())) {
                    return Fail(Ydb::StatusIds::ABORTED, "Database incarnation changed while applying data_read_only");
                }
                SchemeShardId = domain.Params.HasSchemeShard()
                                    ? domain.Params.GetSchemeShard()
                                    : domain.DomainKey.OwnerId;
                PathId = SchemeShardId == domain.DomainKey.OwnerId
                             ? ui64(domain.DomainKey.LocalPathId)
                             : NSchemeShard::RootPathId;
                Progress();
            }

            void Handle(NSchemeShard::TEvSchemeShard::TEvDatabaseFreezeResult::TPtr& ev) {
                const auto& result = ev->Get()->Record;
                if (result.GetEpoch() != Operation.GetEpoch()) {
                    return;
                }
                auto resultEvent = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDatabaseFreezeResult>();
                resultEvent->Record.CopyFrom(result);
                Send(Owner, resultEvent.Release());
                if (result.GetReady()) {
                    PassAway();
                }
            }

            void Reconnect() {
                NTabletPipe::CloseAndForgetClient(SelfId(), Pipe);
            }

            void Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
                if (ev->Get()->Status != NKikimrProto::OK && ev->Get()->ClientId == Pipe) {
                    Reconnect();
                }
            }

            void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev) {
                if (ev->Get()->ClientId == Pipe) {
                    Reconnect();
                }
            }

            void Wakeup() {
                // Navigation may have been lost while a local service was restarting.
                Resolving = false;
                Progress();
                Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup);
            }

            void PassAway() override {
                Reconnect();
                TActorBootstrapped::PassAway();
            }

        public:
            TDatabaseReadOnlyRequest(TActorId owner, NKikimrConsole::TDatabaseReadOnlyOperation operation)
                : Owner(owner)
                , Operation(std::move(operation))
            {
            }

            void Bootstrap() {
                Become(&TThis::StateWork);
                Wakeup();
            }

            STATEFN(StateWork) {
                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
                    hFunc(NSchemeShard::TEvSchemeShard::TEvDatabaseFreezeResult, Handle);
                    hFunc(TEvTabletPipe::TEvClientConnected, Handle);
                    hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
                    cFunc(TEvents::TEvWakeup::EventType, Wakeup);
                    cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
                }
            }
        };

    } // anonymous namespace

    bool TTenantsManager::IsDatabaseReadOnlyPending(TTenant::TPtr tenant) const {
        auto it = DatabaseReadOnlyOperations.find(tenant->DataReadOnlyEpoch);
        return it != DatabaseReadOnlyOperations.end() && !it->second.GetReady();
    }

    void TTenantsManager::IndexDatabaseReadOnlyOperation(const NKikimrConsole::TDatabaseReadOnlyOperation& operation) {
        const TDomainId domainId(operation.GetDomainOwnerId(), operation.GetDomainLocalPathId());
        DatabaseReadOnlyHistory[domainId].insert(operation.GetEpoch());
        if (operation.GetIdempotencyKey()) {
            DatabaseReadOnlyIdempotencyKeys.emplace(std::make_pair(domainId, operation.GetIdempotencyKey()), operation.GetEpoch());
        }
    }

    TVector<ui64> TTenantsManager::DbPruneDatabaseReadOnlyOperations(const TDomainId& domainId, size_t keepCount,
                                                                    TTransactionContext& txc) const
    {
        TVector<ui64> removed;
        const auto history = DatabaseReadOnlyHistory.find(domainId);
        if (history == DatabaseReadOnlyHistory.end()) {
            return removed;
        }
        const auto tenant = GetTenant(domainId);
        size_t remaining = history->second.size();
        for (const auto epoch : history->second) {
            if (remaining <= keepCount) {
                break;
            }
            // Keep running operations and the state used to restore a live database.
            if (!DatabaseReadOnlyOperations.at(epoch).GetReady()
                || (keepCount && tenant && tenant->DataReadOnlyEpoch == epoch))
            {
                continue;
            }
            NIceDb::TNiceDb(txc.DB).Table<Schema::DatabaseReadOnlyOperations>().Key(epoch).Delete();
            removed.push_back(epoch);
            --remaining;
        }
        return removed;
    }

    void TTenantsManager::RemoveDatabaseReadOnlyOperations(const TVector<ui64>& epochs) {
        for (const auto epoch : epochs) {
            const auto operation = DatabaseReadOnlyOperations.find(epoch);
            Y_ENSURE(operation != DatabaseReadOnlyOperations.end());
            const TDomainId domainId(operation->second.GetDomainOwnerId(), operation->second.GetDomainLocalPathId());
            if (operation->second.GetIdempotencyKey()) {
                const auto key = DatabaseReadOnlyIdempotencyKeys.find(std::make_pair(domainId, operation->second.GetIdempotencyKey()));
                if (key != DatabaseReadOnlyIdempotencyKeys.end() && key->second == epoch) {
                    DatabaseReadOnlyIdempotencyKeys.erase(key);
                }
            }
            auto history = DatabaseReadOnlyHistory.find(domainId);
            Y_ENSURE(history != DatabaseReadOnlyHistory.end());
            history->second.erase(epoch);
            if (history->second.empty()) {
                DatabaseReadOnlyHistory.erase(history);
            }
            DatabaseReadOnlyProgress.erase(epoch);
            DatabaseReadOnlySubscribers.erase(epoch);
            DatabaseReadOnlyOperations.erase(operation);
        }
    }

    void TTenantsManager::FillDatabaseReadOnlyOperation(ui64 epoch, Ydb::Operations::Operation& result) {
        const auto& operation = DatabaseReadOnlyOperations.at(epoch);
        result.set_id(NOperationId::ProtoToString(MakeOperationId(operation.GetPath(), epoch, TTenant::SET_DATA_READ_ONLY)));
        result.set_ready(operation.GetReady());
        if (operation.GetReady()) {
            result.set_status(static_cast<Ydb::StatusIds::StatusCode>(operation.GetStatus()));
            if (operation.GetIssue()) {
                auto* issue = result.add_issues();
                issue->set_message(operation.GetIssue());
                issue->set_severity(NYql::TSeverityIds::S_ERROR);
            }
        } else if (const auto progress = DatabaseReadOnlyProgress.find(epoch); progress != DatabaseReadOnlyProgress.end()) {
            result.mutable_metadata()->PackFrom(progress->second);
        }
    }

    void TTenantsManager::NotifyDatabaseReadOnly(ui64 epoch, const TActorContext& ctx) {
        auto it = DatabaseReadOnlySubscribers.find(epoch);
        if (it == DatabaseReadOnlySubscribers.end()) {
            return;
        }
        for (const auto subscriber : it->second) {
            auto notification = MakeHolder<TEvConsole::TEvOperationCompletionNotification>();
            FillDatabaseReadOnlyOperation(epoch, *notification->Record.MutableResponse()->mutable_operation());
            ctx.Send(subscriber, notification.Release());
        }
        DatabaseReadOnlySubscribers.erase(it);
    }

    void TTenantsManager::StartDatabaseReadOnly(ui64 epoch, const TActorContext& ctx) {
        const auto& operation = DatabaseReadOnlyOperations.at(epoch);
        if (!operation.GetReady() && !DatabaseReadOnlyWorkers.contains(epoch)) {
            DatabaseReadOnlyWorkers[epoch] = ctx.Register(new TDatabaseReadOnlyRequest(SelfId(), operation));
        }
    }

    class TTenantsManager::TTxSetTenantDataReadOnly: public TTransactionBase<TTenantsManager> {
        TEvConsole::TEvAlterTenantRequest::TPtr Request;
        THolder<TEvConsole::TEvAlterTenantResponse> Response;
        ui64 Epoch = 0;
        ui64 CancelledEpoch = 0;
        NKikimrConsole::TDatabaseReadOnlyOperation Cancelled;
        NKikimrConsole::TDatabaseReadOnlyOperation NewOperation;
        TTenant::TPtr Tenant;
        ui64 NewGeneration = 0;
        TVector<ui64> RemovedOperations;
        bool Start = false;

    public:
        TTxSetTenantDataReadOnly(TTenantsManager* self, TEvConsole::TEvAlterTenantRequest::TPtr ev)
            : TBase(self)
            , Request(std::move(ev))
        {
        }

        bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
            Response = MakeHolder<TEvConsole::TEvAlterTenantResponse>();
            auto& result = *Response->Record.MutableResponse()->mutable_operation();
            auto fail = [&](Ydb::StatusIds::StatusCode code, const TString& issue) {
                result.set_ready(true);
                result.set_status(code);
                result.add_issues()->set_message(issue);
                return true;
            };
            Ydb::StatusIds::StatusCode status;
            TString issue;
            if (!Self->CheckAccess(Request->Get()->Record.GetUserToken(), status, issue, ctx)) {
                return fail(status, issue);
            }
            const auto& request = Request->Get()->Record.GetRequest();
            // A whitelist makes a future AlterDatabase field incompatible with
            // data_read_only by default, including explicitly present false-valued fields.
            std::vector<const google::protobuf::FieldDescriptor*> fields;
            if (!request.GetReflection()->GetUnknownFields(request).empty()) {
                return fail(Ydb::StatusIds::BAD_REQUEST, "data_read_only cannot be combined with unknown database settings");
            }
            request.GetReflection()->ListFields(request, &fields);
            for (const auto* field : fields) {
                switch (field->number()) {
                    case 1:
                    case 7:
                    case 8:
                    case 10:
                    case 15:
                        break;
                    default:
                        return fail(Ydb::StatusIds::BAD_REQUEST, "data_read_only cannot be combined with other database changes");
                }
            }
            if (request.operation_params().has_cancel_after() || request.operation_params().has_forget_after()) {
                return fail(Ydb::StatusIds::UNSUPPORTED, "cancel_after and forget_after are not supported for data_read_only");
            }
            // The C++ SDK carries its idempotency key in the operation's uid label.
            const auto& labels = request.operation_params().labels();
            const auto uid = labels.find("uid");
            const TString uidKey = uid == labels.end() ? TString() : TString(uid->second);
            const TString idempotencyKey = request.idempotency_key()
                ? TString(request.idempotency_key())
                : uidKey;
            if (request.idempotency_key() && uidKey && idempotencyKey != uidKey) {
                return fail(Ydb::StatusIds::BAD_REQUEST,
                            "idempotency_key and operation_params.labels[uid] must match");
            }
            auto tenant = Self->GetTenant(CanonizePath(request.path()));
            if (!tenant) {
                return fail(Ydb::StatusIds::NOT_FOUND, "Database does not exist");
            }
            if (!tenant->IsRunning() || !tenant->HasSubDomainKey()) {
                return fail(Ydb::StatusIds::UNAVAILABLE, "Database is not running");
            }
            if (idempotencyKey) {
                const auto key = std::make_pair(tenant->DomainId, idempotencyKey);
                if (const auto found = Self->DatabaseReadOnlyIdempotencyKeys.find(key); found != Self->DatabaseReadOnlyIdempotencyKeys.end()) {
                    const auto& operation = Self->DatabaseReadOnlyOperations.at(found->second);
                    if (operation.GetDataReadOnly() != request.data_read_only()) {
                        return fail(Ydb::StatusIds::BAD_REQUEST, "Idempotency key has a different data_read_only value");
                    }
                    Self->FillDatabaseReadOnlyOperation(found->second, result);
                    return true;
                }
            }
            if (request.generation() && request.generation() != tenant->Generation) {
                return fail(Ydb::StatusIds::BAD_REQUEST, "Tenant generation does not match requested generation");
            }
            if (Self->IsDatabaseReadOnlyPending(tenant)
                && Self->DatabaseReadOnlyOperations.at(tenant->DataReadOnlyEpoch).GetDataReadOnly() == request.data_read_only())
            {
                if (idempotencyKey) {
                    return fail(Ydb::StatusIds::UNAVAILABLE,
                                "A data_read_only operation for this state is already in progress");
                }
                Self->FillDatabaseReadOnlyOperation(tenant->DataReadOnlyEpoch, result);
                return true;
            }

            NIceDb::TNiceDb db(txc.DB);
            if (Self->IsDatabaseReadOnlyPending(tenant)) {
                CancelledEpoch = tenant->DataReadOnlyEpoch;
                Cancelled.CopyFrom(Self->DatabaseReadOnlyOperations.at(CancelledEpoch));
                Cancelled.SetReady(true);
                Cancelled.SetStatus(Ydb::StatusIds::CANCELLED);
                Cancelled.SetIssue("Superseded by another data_read_only request");
                db.Table<Schema::DatabaseReadOnlyOperations>().Key(CancelledEpoch).Update<Schema::DatabaseReadOnlyOperations::State>(Cancelled.SerializeAsString());
            }
            // TxProcessor serializes tenant transactions through Complete(),
            // so the epoch counter can also be advanced only after commit.
            Epoch = Self->NextDatabaseReadOnlyEpoch;
            Y_ENSURE(Epoch && Epoch < Max<ui64>());
            NewOperation.SetPath(tenant->Path);
            NewOperation.SetDomainOwnerId(tenant->DomainId.OwnerId);
            NewOperation.SetDomainLocalPathId(tenant->DomainId.LocalPathId);
            NewOperation.SetEpoch(Epoch);
            NewOperation.SetDataReadOnly(request.data_read_only());
            NewOperation.SetIdempotencyKey(idempotencyKey);
            db.Table<Schema::DatabaseReadOnlyOperations>().Key(Epoch).Update<Schema::DatabaseReadOnlyOperations::State>(NewOperation.SerializeAsString());
            // Persist the high-water mark independently of rows that may be pruned.
            db.Table<Schema::Config>().Key(TConsole::ConfigKeyNextDatabaseReadOnlyEpoch)
                .Update<Schema::Config::Value>(ToString(Epoch + 1));
            RemovedOperations = Self->DbPruneDatabaseReadOnlyOperations(tenant->DomainId, DatabaseReadOnlyHistoryLimit - 1, txc);
            Tenant = tenant;
            NewGeneration = tenant->Generation + 1;
            Self->DbUpdateTenantGeneration(tenant, NewGeneration, txc, ctx);
            Start = true;
            return true;
        }

        void Complete(const TActorContext& executorCtx) override {
            const auto ctx = executorCtx.MakeFor(Self->SelfId());
            if (CancelledEpoch) {
                // GetOperation reads this map directly, so publish cancellation
                // only after its result has been committed.
                Self->DatabaseReadOnlyOperations.at(CancelledEpoch).CopyFrom(Cancelled);
                Self->Counters.Inc(Ydb::StatusIds::CANCELLED, COUNTER_ALTER_RESPONSES);
                auto it = Self->DatabaseReadOnlyWorkers.find(CancelledEpoch);
                if (it != Self->DatabaseReadOnlyWorkers.end()) {
                    ctx.Send(it->second, new TEvents::TEvPoisonPill);
                    Self->DatabaseReadOnlyWorkers.erase(it);
                }
                Self->DatabaseReadOnlyProgress.erase(CancelledEpoch);
                Self->NotifyDatabaseReadOnly(CancelledEpoch, ctx);
            }
            if (Start) {
                // GetOperation and GetDatabaseStatus must only expose committed state.
                auto [it, inserted] = Self->DatabaseReadOnlyOperations.emplace(Epoch, std::move(NewOperation));
                Y_ENSURE(inserted);
                Self->NextDatabaseReadOnlyEpoch = Epoch + 1;
                Tenant->DataReadOnlyEpoch = Epoch;
                Tenant->Generation = NewGeneration;
                Self->IndexDatabaseReadOnlyOperation(it->second);
                Self->RemoveDatabaseReadOnlyOperations(RemovedOperations);
                Self->FillDatabaseReadOnlyOperation(Epoch, *Response->Record.MutableResponse()->mutable_operation());
                Self->StartDatabaseReadOnly(Epoch, ctx);
            }
            const auto status = Response->Record.GetResponse().operation().status();
            // Pending replies have no final status; count their outcome on completion.
            if (status) {
                Self->Counters.Inc(status, COUNTER_ALTER_RESPONSES);
            }
            ctx.Send(Request->Sender, Response.Release(), 0, Request->Cookie);
            Self->TxProcessor->TxCompleted(this, ctx);
        }
    };

    class TTenantsManager::TTxSetTenantDataReadOnlyDone: public TTransactionBase<TTenantsManager> {
        const ui64 Epoch;
        const ui32 Status;
        const TString Issue;
        NKikimrConsole::TDatabaseReadOnlyOperation Completed;
        bool Changed = false;

    public:
        TTxSetTenantDataReadOnlyDone(TTenantsManager* self, ui64 epoch, ui32 status, TString issue)
            : TBase(self)
            , Epoch(epoch)
            , Status(status)
            , Issue(std::move(issue))
        {
        }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            const auto operation = Self->DatabaseReadOnlyOperations.find(Epoch);
            // A delayed completion may belong to a superseded operation whose
            // history has already expired.
            if (operation != Self->DatabaseReadOnlyOperations.end() && !operation->second.GetReady()) {
                Completed.CopyFrom(operation->second);
                Completed.SetReady(true);
                Completed.SetStatus(Status);
                Completed.SetIssue(Issue);
                NIceDb::TNiceDb(txc.DB).Table<Schema::DatabaseReadOnlyOperations>().Key(Epoch).Update<Schema::DatabaseReadOnlyOperations::State>(Completed.SerializeAsString());
                Changed = true;
            }
            return true;
        }

        void Complete(const TActorContext& executorCtx) override {
            const auto ctx = executorCtx.MakeFor(Self->SelfId());
            const auto operation = Self->DatabaseReadOnlyOperations.find(Epoch);
            if (operation != Self->DatabaseReadOnlyOperations.end()) {
                if (Changed && !operation->second.GetReady()) {
                    operation->second.CopyFrom(Completed);
                    Self->Counters.Inc(static_cast<Ydb::StatusIds::StatusCode>(Status), COUNTER_ALTER_RESPONSES);
                }
                Self->NotifyDatabaseReadOnly(Epoch, ctx);
            }
            Self->DatabaseReadOnlyWorkers.erase(Epoch);
            Self->DatabaseReadOnlyProgress.erase(Epoch);
            Self->TxProcessor->TxCompleted(this, ctx);
        }
    };

    ITransaction* TTenantsManager::CreateTxSetTenantDataReadOnly(TEvConsole::TEvAlterTenantRequest::TPtr& ev) {
        return new TTxSetTenantDataReadOnly(this, ev);
    }

    ITransaction* TTenantsManager::CreateTxSetTenantDataReadOnlyDone(ui64 epoch, ui32 status, const TString& issue) {
        return new TTxSetTenantDataReadOnlyDone(this, epoch, status, issue);
    }

    void TTenantsManager::Handle(NSchemeShard::TEvSchemeShard::TEvDatabaseFreezeResult::TPtr& ev, const TActorContext& ctx) {
        const auto epoch = ev->Get()->Record.GetEpoch();
        auto worker = DatabaseReadOnlyWorkers.find(epoch);
        if (worker == DatabaseReadOnlyWorkers.end() || worker->second != ev->Sender
            || DatabaseReadOnlyOperations.at(epoch).GetReady())
        {
            return;
        }
        const auto& result = ev->Get()->Record;
        if (result.GetReady()) {
            TxProcessor->ProcessTx(CreateTxSetTenantDataReadOnlyDone(epoch, result.GetStatus(), result.GetIssue()), ctx);
        } else {
            // Progress is disposable. Persist only the final result, and rebuild
            // diagnostics from SchemeShard after a Console restart.
            auto& progress = DatabaseReadOnlyProgress[epoch];
            progress.set_details(result.GetIssue());
        }
    }

} // namespace NKikimr::NConsole
