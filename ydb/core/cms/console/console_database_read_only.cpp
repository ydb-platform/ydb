#include "console_database_read_only.h"
#include "console_impl.h"
#include "console_tenants_manager.h"

#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <util/string/cast.h>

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
                        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()),
                            IEventHandle::FlagTrackDelivery);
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

            void Handle(TEvents::TEvUndelivered::TPtr& ev) {
                if (ev->Get()->SourceType == TEvTxProxySchemeCache::TEvNavigateKeySet::EventType) {
                    Resolving = false;
                }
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
                // An outstanding navigation stays in flight until a reply or delivery failure.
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
                    hFunc(TEvents::TEvUndelivered, Handle);
                    hFunc(NSchemeShard::TEvSchemeShard::TEvDatabaseFreezeResult, Handle);
                    hFunc(TEvTabletPipe::TEvClientConnected, Handle);
                    hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
                    cFunc(TEvents::TEvWakeup::EventType, Wakeup);
                    cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
                }
            }
        };

    } // anonymous namespace

    TDatabaseReadOnlyOperations::TDatabaseReadOnlyOperations(TTenantsManager& owner)
        : Owner(owner)
    {}

    void TDatabaseReadOnlyOperations::ClearState() {
        Operations.clear();
        History.clear();
        IdempotencyKeys.clear();
        ActiveOperations.clear();
        NextEpoch = 1;
    }

    void TDatabaseReadOnlyOperations::Detach() {
        for (const auto& [_, active] : ActiveOperations) {
            if (active.Worker) {
                Owner.Send(active.Worker, new TEvents::TEvPoisonPill);
            }
        }
        ActiveOperations.clear();
    }

    const TDatabaseReadOnlyOperations::TOperation& TDatabaseReadOnlyOperations::Get(ui64 epoch) const {
        return Operations.at(epoch);
    }

    const TDatabaseReadOnlyOperations::TOperation* TDatabaseReadOnlyOperations::Find(ui64 epoch) const {
        const auto it = Operations.find(epoch);
        return it == Operations.end() ? nullptr : &it->second;
    }

    const TDatabaseReadOnlyOperations::TOperation* TDatabaseReadOnlyOperations::FindByIdempotencyKey(
        const TPathId& domainId, const TString& key) const
    {
        const auto found = IdempotencyKeys.find(std::make_pair(domainId, key));
        return found == IdempotencyKeys.end() ? nullptr : &Operations.at(found->second);
    }

    bool TDatabaseReadOnlyOperations::IsPending(ui64 epoch) const {
        const auto* operation = Find(epoch);
        return operation && !operation->GetReady();
    }

    bool TDatabaseReadOnlyOperations::BlocksModifications(ui64 epoch) const {
        if (!epoch) {
            return false;
        }
        // Retention pins the current epoch; do not silently open a database
        // if its current operation is unexpectedly missing.
        const auto& operation = Operations.at(epoch);
        return operation.GetDataReadOnly() || operation.GetStatus() != Ydb::StatusIds::SUCCESS;
    }

    void TDatabaseReadOnlyOperations::Index(const TOperation& operation) {
        const TPathId domainId(operation.GetDomainOwnerId(), operation.GetDomainLocalPathId());
        History[domainId].insert(operation.GetEpoch());
        if (operation.GetIdempotencyKey()) {
            IdempotencyKeys.emplace(std::make_pair(domainId, operation.GetIdempotencyKey()), operation.GetEpoch());
        }
    }

    void TDatabaseReadOnlyOperations::DbStore(const TOperation& operation, TTransactionContext& txc) const {
        NIceDb::TNiceDb(txc.DB).Table<Schema::DatabaseReadOnlyOperations>().Key(operation.GetEpoch())
            .Update<Schema::DatabaseReadOnlyOperations::State>(operation.SerializeAsString());
    }

    void TDatabaseReadOnlyOperations::DbStoreNew(const TOperation& operation, TTransactionContext& txc) const {
        DbStore(operation, txc);
        // The high-water mark survives pruning and database removal.
        NIceDb::TNiceDb(txc.DB).Table<Schema::Config>().Key(TConsole::ConfigKeyNextDatabaseReadOnlyEpoch)
            .Update<Schema::Config::Value>(ToString(operation.GetEpoch() + 1));
    }

    TVector<ui64> TDatabaseReadOnlyOperations::DbPrune(const TPathId& domainId, size_t keepCount,
        TTransactionContext& txc) const
    {
        TVector<ui64> removed;
        const auto history = History.find(domainId);
        if (history == History.end()) {
            return removed;
        }
        const auto tenant = Owner.GetTenant(domainId);
        size_t remaining = history->second.size();
        for (const auto epoch : history->second) {
            if (remaining <= keepCount) {
                break;
            }
            // Keep running operations and the state used to restore a live database.
            if (!Operations.at(epoch).GetReady()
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

    void TDatabaseReadOnlyOperations::RemoveOperations(const TVector<ui64>& epochs) {
        for (const auto epoch : epochs) {
            const auto operation = Operations.find(epoch);
            Y_ENSURE(operation != Operations.end());
            const TPathId domainId(operation->second.GetDomainOwnerId(), operation->second.GetDomainLocalPathId());
            if (operation->second.GetIdempotencyKey()) {
                const auto key = IdempotencyKeys.find(std::make_pair(domainId, operation->second.GetIdempotencyKey()));
                if (key != IdempotencyKeys.end() && key->second == epoch) {
                    IdempotencyKeys.erase(key);
                }
            }
            auto history = History.find(domainId);
            Y_ENSURE(history != History.end());
            history->second.erase(epoch);
            if (history->second.empty()) {
                History.erase(history);
            }
            ActiveOperations.erase(epoch);
            Operations.erase(operation);
        }
    }

    void TDatabaseReadOnlyOperations::FillOperation(ui64 epoch, Ydb::Operations::Operation& result) const {
        const auto& operation = Operations.at(epoch);
        result.set_id(NOperationId::ProtoToString(Owner.MakeOperationId(operation.GetPath(), epoch,
            TTenantsManager::TTenant::SET_DATA_READ_ONLY)));
        result.set_ready(operation.GetReady());
        if (operation.GetReady()) {
            result.set_status(static_cast<Ydb::StatusIds::StatusCode>(operation.GetStatus()));
            if (operation.GetIssue()) {
                auto* issue = result.add_issues();
                issue->set_message(operation.GetIssue());
                issue->set_severity(NYql::TSeverityIds::S_ERROR);
            }
        } else if (const auto active = ActiveOperations.find(epoch);
            active != ActiveOperations.end() && active->second.Progress)
        {
            result.mutable_metadata()->PackFrom(*active->second.Progress);
        }
    }

    void TDatabaseReadOnlyOperations::Subscribe(ui64 epoch, const TActorId& subscriber) {
        ActiveOperations[epoch].Subscribers.push_back(subscriber);
    }

    void TDatabaseReadOnlyOperations::Start(ui64 epoch, const TActorContext& ctx) {
        const auto& operation = Operations.at(epoch);
        if (!operation.GetReady()) {
            auto& active = ActiveOperations[epoch];
            if (!active.Worker) {
                active.Worker = ctx.Register(new TDatabaseReadOnlyRequest(Owner.SelfId(), operation));
            }
        }
    }

    void TDatabaseReadOnlyOperations::Resume(const TActorContext& ctx) {
        for (const auto& [epoch, operation] : Operations) {
            if (!operation.GetReady()) {
                Start(epoch, ctx);
            }
        }
    }

    void TDatabaseReadOnlyOperations::PublishNew(TOperation operation, const TVector<ui64>& removed,
        const TActorContext& ctx)
    {
        const auto epoch = operation.GetEpoch();
        auto [it, inserted] = Operations.emplace(epoch, std::move(operation));
        Y_ENSURE(inserted);
        NextEpoch = epoch + 1;
        Index(it->second);
        RemoveOperations(removed);
        Start(epoch, ctx);
    }

    void TDatabaseReadOnlyOperations::PublishFinished(const TOperation& completed, const TActorContext& ctx) {
        const auto operation = Operations.find(completed.GetEpoch());
        if (operation != Operations.end() && !operation->second.GetReady()) {
            operation->second.CopyFrom(completed);
            Owner.Counters.Inc(static_cast<Ydb::StatusIds::StatusCode>(completed.GetStatus()),
                TTenantsManager::COUNTER_ALTER_RESPONSES);
        }
        FinishActive(completed.GetEpoch(), ctx);
    }

    void TDatabaseReadOnlyOperations::FinishActive(ui64 epoch, const TActorContext& ctx) {
        const auto active = ActiveOperations.find(epoch);
        if (active == ActiveOperations.end()) {
            return;
        }
        if (active->second.Worker) {
            ctx.Send(active->second.Worker, new TEvents::TEvPoisonPill);
        }
        if (Operations.contains(epoch)) {
            for (const auto subscriber : active->second.Subscribers) {
                auto notification = MakeHolder<TEvConsole::TEvOperationCompletionNotification>();
                FillOperation(epoch, *notification->Record.MutableResponse()->mutable_operation());
                ctx.Send(subscriber, notification.Release());
            }
        }
        // Completion and cancellation both stop the worker and discard progress
        // and subscriptions together, after publishing the committed result.
        ActiveOperations.erase(active);
    }

    bool TDatabaseReadOnlyOperations::DbLoadState(TTransactionContext& txc) {
        NIceDb::TNiceDb db(txc.DB);
        auto rows = db.Table<Schema::DatabaseReadOnlyOperations>().Range().Select();
        auto next = db.Table<Schema::Config>().Key(TConsole::ConfigKeyNextDatabaseReadOnlyEpoch).Select<Schema::Config::Value>();
        if (!rows.IsReady() || !next.IsReady()) {
            return false;
        }
        if (next.IsValid()) {
            NextEpoch = FromString<ui64>(next.GetValue<Schema::Config::Value>());
            Y_ENSURE(NextEpoch);
        }
        while (!rows.EndOfSet()) {
            TOperation operation;
            Y_ENSURE(operation.ParseFromString(rows.GetValue<Schema::DatabaseReadOnlyOperations::State>()));
            const auto epoch = rows.GetValue<Schema::DatabaseReadOnlyOperations::Epoch>();
            Y_ENSURE(operation.GetEpoch() == epoch && epoch < Max<ui64>());
            NextEpoch = Max(NextEpoch, epoch + 1);
            if (auto tenant = Owner.GetTenant(operation.GetPath()); tenant
                && tenant->DomainId.OwnerId == operation.GetDomainOwnerId()
                && tenant->DomainId.LocalPathId == operation.GetDomainLocalPathId())
            {
                tenant->DataReadOnlyEpoch = Max(tenant->DataReadOnlyEpoch, epoch);
            }
            Index(operation);
            Operations[epoch] = std::move(operation);
            if (!rows.Next()) {
                return false;
            }
        }
        // Loading is private until the enclosing Console transaction commits.
        TVector<ui64> removed;
        for (const auto& [domainId, history] : History) {
            if (Owner.GetTenant(domainId)) {
                const auto pruned = DbPrune(domainId, HistoryLimit, txc);
                removed.insert(removed.end(), pruned.begin(), pruned.end());
            } else {
                for (const auto epoch : history) {
                    db.Table<Schema::DatabaseReadOnlyOperations>().Key(epoch).Delete();
                    removed.push_back(epoch);
                }
            }
        }
        RemoveOperations(removed);
        db.Table<Schema::Config>().Key(TConsole::ConfigKeyNextDatabaseReadOnlyEpoch)
            .Update<Schema::Config::Value>(ToString(NextEpoch));
        return true;
    }

    class TDatabaseReadOnlyOperations::TTxFinish : public TTransactionBase<TDatabaseReadOnlyOperations> {
        const ui64 Epoch;
        const ui32 Status;
        const TString Issue;
        TOperation Completed;
        bool Changed = false;

    public:
        TTxFinish(TDatabaseReadOnlyOperations* self, ui64 epoch, ui32 status, TString issue)
            : TBase(self)
            , Epoch(epoch)
            , Status(status)
            , Issue(std::move(issue))
        {}

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            const auto* operation = Self->Find(Epoch);
            // A queued completion may outlive a superseded, pruned operation.
            if (operation && !operation->GetReady()) {
                Completed.CopyFrom(*operation);
                Completed.SetReady(true);
                Completed.SetStatus(Status);
                Completed.SetIssue(Issue);
                Self->DbStore(Completed, txc);
                Changed = true;
            }
            return true;
        }

        void Complete(const TActorContext& executorCtx) override {
            const auto ctx = executorCtx.MakeFor(Self->Owner.SelfId());
            if (Changed) {
                Self->PublishFinished(Completed, ctx);
            } else {
                Self->FinishActive(Epoch, ctx);
            }
            Self->Owner.TxProcessor->TxCompleted(this, ctx);
        }
    };

    void TDatabaseReadOnlyOperations::Handle(NSchemeShard::TEvSchemeShard::TEvDatabaseFreezeResult::TPtr& ev,
        const TActorContext& ctx)
    {
        const auto epoch = ev->Get()->Record.GetEpoch();
        const auto active = ActiveOperations.find(epoch);
        const auto* operation = Find(epoch);
        if (active == ActiveOperations.end() || active->second.Worker != ev->Sender
            || !operation || operation->GetReady())
        {
            return;
        }
        const auto& result = ev->Get()->Record;
        if (result.GetReady()) {
            Owner.TxProcessor->ProcessTx(new TTxFinish(this, epoch, result.GetStatus(), result.GetIssue()), ctx);
        } else {
            // Rebuilt from SchemeShard after restart, never persisted as a result.
            if (!active->second.Progress) {
                active->second.Progress.emplace();
            }
            active->second.Progress->set_details(result.GetIssue());
        }
    }

} // namespace NKikimr::NConsole
