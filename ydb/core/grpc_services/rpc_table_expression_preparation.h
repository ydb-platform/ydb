#pragma once

#include "defs.h"
#include "rpc_deferrable.h"

#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

namespace NKikimr::NGRpcService {

struct TEvTableExpressionsPrepared : TEventLocal<TEvTableExpressionsPrepared, EventSpaceBegin(TEvents::ES_PRIVATE)> {
    std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> Proposal;
    Ydb::StatusIds::StatusCode Status;
    NYql::TIssues Issues;
    const TInstant Deadline;

    TEvTableExpressionsPrepared(std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> proposal,
        Ydb::StatusIds::StatusCode status, NYql::TIssues issues, TInstant deadline)
        : Proposal(std::move(proposal))
        , Status(status)
        , Issues(std::move(issues))
        , Deadline(deadline)
    {}
};

bool TableProposalHasExpressions(const TEvTxUserProxy::TEvProposeTransaction& proposal);

IActor* CreateTableExpressionPreparation(const TActorId& replyTo,
    std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> proposal,
    TIntrusiveConstPtr<NACLib::TUserToken> userToken, TInstant deadline);

template <typename TDerived, typename TRequest>
class TRpcTableOperationRequestActor : public TRpcOperationRequestActor<TDerived, TRequest> {
    using TBase = TRpcOperationRequestActor<TDerived, TRequest>;

protected:
    using TBase::TBase;

    void Bootstrap(const TActorContext& ctx) {
        // The operation timer also covers the wait for table profiles.
        if (this->GetOperationTimeout()) {
            OperationStart = ctx.Now();
        }
        TBase::Bootstrap(ctx);
    }

    void ProposeTransaction(std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> proposal, const TActorContext& ctx) {
        if (!TableProposalHasExpressions(*proposal)) {
            ctx.Send(MakeTxProxyID(), proposal.release());
            return;
        }

        auto deadline = ctx.Now() + MaxValidationDuration;
        if (const auto clientDeadline = this->Request_->GetDeadline()) {
            deadline = Min(deadline, clientDeadline);
        }
        if (const auto timeout = this->GetOperationTimeout()) {
            deadline = Min(deadline, OperationStart + timeout);
        }
        Preparation = ctx.Register(CreateTableExpressionPreparation(this->SelfId(),
            std::move(proposal), this->Request_->GetInternalToken(), deadline));
    }

    void StateFuncBase(TAutoPtr<IEventHandle>& ev) {
        if (ev->GetTypeRewrite() != TEvTableExpressionsPrepared::EventType) {
            return TBase::StateFuncBase(ev);
        }
        if (!Preparation || ev->Sender != Preparation) {
            return;
        }

        Preparation = {};
        const auto& ctx = TActivationContext::AsActorContext();
        auto& result = *ev->Get<TEvTableExpressionsPrepared>();
        if (result.Status != Ydb::StatusIds::SUCCESS) {
            return this->Reply(result.Status, result.Issues, ctx);
        }
        if (ctx.Now() >= result.Deadline) {
            YDB_LOG_WARN_CTX_COMP(ctx, NKikimrServices::GRPC_SERVER, "Discarding validated table proposal at deadline",
                {"actor", this->SelfId()}, {"preparation", ev->Sender}, {"deadline", result.Deadline});
            return this->Reply(Ydb::StatusIds::TIMEOUT, "Column expression validation timed out",
                NKikimrIssues::TIssuesIds::DEFAULT_ERROR, ctx);
        }
        ctx.Send(MakeTxProxyID(), result.Proposal.release());
    }

    void PassAway() override {
        if (Preparation) {
            this->Send(Preparation, new TEvents::TEvPoisonPill());
        }
        TBase::PassAway();
    }

private:
    static constexpr auto MaxValidationDuration = TDuration::Minutes(1);

    TActorId Preparation;
    TInstant OperationStart;
};

} // namespace NKikimr::NGRpcService
