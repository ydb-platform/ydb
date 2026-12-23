#include "console_tenants_manager.h"

#include <google/protobuf/descriptor.h>
#include <google/protobuf/unknown_field_set.h>

namespace NKikimr::NConsole {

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
            // Accept the operation's uid label as an alternative idempotency key.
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
            if (!tenant->HasSubDomainKey()) {
                return fail(Ydb::StatusIds::UNAVAILABLE, "Database is not running");
            }
            if (idempotencyKey) {
                if (const auto* found = Self->ReadOnlyOperations.FindByIdempotencyKey(tenant->DomainId, idempotencyKey)) {
                    const auto& operation = *found;
                    if (operation.GetDataReadOnly() != request.data_read_only()) {
                        return fail(Ydb::StatusIds::BAD_REQUEST, "Idempotency key has a different data_read_only value");
                    }
                    Self->ReadOnlyOperations.FillOperation(operation.GetEpoch(), result);
                    return true;
                }
            }
            // A saved operation can be returned even while the database is being removed or reconfigured.
            if (!tenant->IsRunning()) {
                return fail(Ydb::StatusIds::UNAVAILABLE, "Database is not running");
            }
            if (request.generation() && request.generation() != tenant->Generation) {
                return fail(Ydb::StatusIds::BAD_REQUEST, "Tenant generation does not match requested generation");
            }
            if (Self->ReadOnlyOperations.IsPending(tenant->DataReadOnlyEpoch)
                && Self->ReadOnlyOperations.Get(tenant->DataReadOnlyEpoch).GetDataReadOnly() == request.data_read_only())
            {
                if (idempotencyKey) {
                    return fail(Ydb::StatusIds::UNAVAILABLE,
                                "A data_read_only operation for this state is already in progress");
                }
                Self->ReadOnlyOperations.FillOperation(tenant->DataReadOnlyEpoch, result);
                return true;
            }

            if (Self->ReadOnlyOperations.IsPending(tenant->DataReadOnlyEpoch)) {
                CancelledEpoch = tenant->DataReadOnlyEpoch;
                Cancelled.CopyFrom(Self->ReadOnlyOperations.Get(CancelledEpoch));
                Cancelled.SetReady(true);
                Cancelled.SetStatus(Ydb::StatusIds::CANCELLED);
                Cancelled.SetIssue("Superseded by another data_read_only request");
                Self->ReadOnlyOperations.DbStore(Cancelled, txc);
            }
            // TxProcessor serializes tenant transactions through Complete(),
            // so the epoch counter can also be advanced only after commit.
            Epoch = Self->ReadOnlyOperations.GetNextEpoch();
            Y_ENSURE(Epoch && Epoch < Max<ui64>());
            NewOperation.SetPath(tenant->Path);
            NewOperation.SetDomainOwnerId(tenant->DomainId.OwnerId);
            NewOperation.SetDomainLocalPathId(tenant->DomainId.LocalPathId);
            NewOperation.SetEpoch(Epoch);
            NewOperation.SetDataReadOnly(request.data_read_only());
            NewOperation.SetIdempotencyKey(idempotencyKey);
            Self->ReadOnlyOperations.DbStoreNew(NewOperation, txc);
            RemovedOperations = Self->ReadOnlyOperations.DbPrune(tenant->DomainId,
                TDatabaseReadOnlyOperations::HistoryLimit - 1, txc);
            Tenant = tenant;
            NewGeneration = tenant->Generation + 1;
            Self->DbUpdateTenantGeneration(tenant, NewGeneration, txc, ctx);
            Start = true;
            return true;
        }

        void Complete(const TActorContext& executorCtx) override {
            const auto ctx = executorCtx.MakeFor(Self->SelfId());
            if (CancelledEpoch) {
                Self->ReadOnlyOperations.PublishFinished(Cancelled, ctx);
            }
            if (Start) {
                // Publish the database generation and operation only after commit.
                Tenant->DataReadOnlyEpoch = Epoch;
                Tenant->Generation = NewGeneration;
                Self->ReadOnlyOperations.PublishNew(std::move(NewOperation), RemovedOperations, ctx);
                Self->ReadOnlyOperations.FillOperation(Epoch, *Response->Record.MutableResponse()->mutable_operation());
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

    ITransaction* TTenantsManager::CreateTxSetTenantDataReadOnly(TEvConsole::TEvAlterTenantRequest::TPtr& ev) {
        return new TTxSetTenantDataReadOnly(this, ev);
    }

    void TTenantsManager::Handle(NSchemeShard::TEvSchemeShard::TEvDatabaseFreezeResult::TPtr& ev, const TActorContext& ctx) {
        ReadOnlyOperations.Handle(ev, ctx);
    }

} // namespace NKikimr::NConsole
