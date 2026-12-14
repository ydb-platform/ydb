#pragma once

#include "rpc_scheme_base.h"

namespace NKikimr::NGRpcService {

struct TEvTableExpressionsPrepared : TEventLocal<TEvTableExpressionsPrepared, EventSpaceBegin(TEvents::ES_PRIVATE)> {
    std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> Proposal;
    Ydb::StatusIds::StatusCode Status;
    TString Error;

    TEvTableExpressionsPrepared(std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> proposal,
        Ydb::StatusIds::StatusCode status, TString error)
        : Proposal(std::move(proposal))
        , Status(status)
        , Error(std::move(error))
    {}
};

bool TableProposalHasExpressions(const TEvTxUserProxy::TEvProposeTransaction& proposal);

IActor* CreateTableExpressionPreparation(const TActorId& replyTo,
    std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> proposal, TString tablePath,
    TIntrusiveConstPtr<NACLib::TUserToken> userToken, TInstant deadline);

template <typename TDerived, typename TRequest>
class TRpcTableSchemeRequestActor : public TRpcSchemeRequestActor<TDerived, TRequest> {
    using TBase = TRpcSchemeRequestActor<TDerived, TRequest>;

protected:
    using TBase::TBase;

    void ProposeTableTransaction(std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> proposal,
        const TActorContext& ctx, TString tablePath = {})
    {
        if (!TableProposalHasExpressions(*proposal)) {
            ctx.Send(MakeTxProxyID(), proposal.release());
            return;
        }

        auto deadline = ctx.Now() + TDuration::Minutes(1);
        if (auto rpcDeadline = this->Request_->GetDeadline(); rpcDeadline && rpcDeadline < deadline) {
            deadline = rpcDeadline;
        }
        Preparation = ctx.Register(CreateTableExpressionPreparation(this->SelfId(), std::move(proposal),
            std::move(tablePath), this->Request_->GetInternalToken(), deadline));
    }

    void StateWork(TAutoPtr<IEventHandle>& ev) {
        if (ev->GetTypeRewrite() != TEvTableExpressionsPrepared::EventType) {
            return TBase::StateWork(ev);
        }
        if (ev->Sender != Preparation) {
            return;
        }

        Preparation = {};
        auto& ctx = TActivationContext::AsActorContext();
        auto& result = *ev->Get<TEvTableExpressionsPrepared>();
        if (result.Status != Ydb::StatusIds::SUCCESS) {
            return this->Reply(result.Status, result.Error, NKikimrIssues::TIssuesIds::DEFAULT_ERROR, ctx);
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
    TActorId Preparation;
};

} // namespace NKikimr::NGRpcService
