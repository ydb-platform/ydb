#pragma once

#include "rpc_scheme_base.h"

#include <type_traits>

namespace NKikimr::NGRpcService {

struct TEvTableExpressionsPrepared : TEventLocal<TEvTableExpressionsPrepared, EventSpaceBegin(TEvents::ES_PRIVATE)> {
    std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> Proposal;
    Ydb::StatusIds::StatusCode Status;
    NYql::TIssues Issues;

    TEvTableExpressionsPrepared(std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> proposal,
        Ydb::StatusIds::StatusCode status, NYql::TIssues issues)
        : Proposal(std::move(proposal))
        , Status(status)
        , Issues(std::move(issues))
    {}
};

IActor* CreateTableExpressionPreparation(const TActorId& replyTo,
    std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> proposal, TString tablePath,
    TIntrusiveConstPtr<NACLib::TUserToken> userToken, TInstant deadline);

template <typename TDerived, typename TRequest>
class TRpcTableWithExpressionsActor : public TRpcSchemeRequestActor<TDerived, TRequest> {
    using TBase = TRpcSchemeRequestActor<TDerived, TRequest>;

protected:
    using TBase::TBase;

    void Bootstrap(const TActorContext& ctx) {
        TBase::Bootstrap(ctx);
        if (const auto deadline = this->Request_->GetDeadline()) {
            ValidationDeadline = deadline;
        }
        if (const auto timeout = this->GetOperationTimeout()) {
            ValidationDeadline = Min(ValidationDeadline, ctx.Now() + timeout);
        }
    }

    void PrepareTableExpressions(std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> proposal,
        const TActorContext& ctx, TString tablePath = {})
    {
        // Expression validation has its own server cap. Earlier client deadlines still apply.
        ValidationDeadline = Min(ValidationDeadline, ctx.Now() + MaxValidationDuration);
        Preparation = ctx.Register(CreateTableExpressionPreparation(this->SelfId(), std::move(proposal),
            std::move(tablePath), this->Request_->GetInternalToken(), ValidationDeadline));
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
            return this->Reply(result.Status, result.Issues, ctx);
        }
        if (ctx.Now() >= ValidationDeadline) {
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
    TInstant ValidationDeadline = TInstant::Max();
};

// The operation timeout starts before table profiles arrive. Select the base
// before Bootstrap so only RPCs with expressions track a validation deadline.
template <bool WithExpressions, typename TDerived, typename TRequest>
using TTableRpcBase = std::conditional_t<WithExpressions,
    TRpcTableWithExpressionsActor<TDerived, TRequest>, TRpcSchemeRequestActor<TDerived, TRequest>>;

} // namespace NKikimr::NGRpcService
