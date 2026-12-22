#include "schemeshard_import_column_expression_validator.h"

#include "schemeshard_private.h"

#include <ydb/core/kqp/common/column_expression_validation/client.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <util/string/builder.h>

#include <utility>

namespace NKikimr::NSchemeShard {
namespace {

class TImportColumnExpressionValidator : public TActorBootstrapped<TImportColumnExpressionValidator> {
    using TValidationClient = NKqp::TColumnExpressionValidationClient;

    struct TEvAttemptTimeout : TEventLocal<TEvAttemptTimeout, EventSpaceBegin(TEvents::ES_PRIVATE)> {
        explicit TEvAttemptTimeout(ui64 cookie)
            : Cookie(cookie)
        {}

        const ui64 Cookie;
    };

    static constexpr auto ValidationTimeout = TDuration::Minutes(3);
    static constexpr auto AttemptTimeout = TDuration::Minutes(1);
    static constexpr auto RetryDelay = TDuration::Seconds(3);

public:
    TImportColumnExpressionValidator(TActorId replyTo, ui64 importId, ui32 itemIdx, TString database,
        NKikimrSchemeOp::TTableDescription schema)
        : ReplyTo(replyTo)
        , ImportId(importId)
        , ItemIdx(itemIdx)
        , Database(std::move(database))
        , Schema(std::move(schema))
    {}

    void Bootstrap() {
        Deadline = TActivationContext::Now() + ValidationTimeout;
        Become(&TThis::StateWork);
        StartAttempt();
    }

    void PassAway() override {
        Validation.Stop(TActivationContext::AsActorContext());
        TActorBootstrapped<TThis>::PassAway();
    }

private:
    void StartAttempt() {
        if (Validation.IsActive()) {
            return;
        }
        const auto now = TActivationContext::Now();
        if (now >= Deadline) {
            return Finish(Ydb::StatusIds::TIMEOUT, "Column expression validation ran out of time");
        }

        const auto attemptDeadline = Min(Deadline, now + AttemptTimeout);
        const auto cookie = ++AttemptCookie;
        Schedule(attemptDeadline - now, new TEvAttemptTimeout(cookie));

        using EMode = TValidationClient::ERouteMode;
        const auto mode = std::exchange(ForceBoardLookupOnRetry, false) ? EMode::BoardOnly : EMode::PreferLocal;
        const auto& ctx = TActivationContext::AsActorContext();
        HandleStep(ctx, Validation.Begin(ctx, {Database, attemptDeadline, cookie, mode}, Schema));
    }

    void HandleAttemptTimeout(TEvAttemptTimeout::TPtr& ev) {
        const auto& ctx = TActivationContext::AsActorContext();
        HandleStep(ctx, Validation.OnTimeout(ctx, ev->Get()->Cookie));
    }

    void HandleStep(const TActorContext& ctx, TValidationClient::TStep step) {
        if (std::holds_alternative<TValidationClient::TReadyToSend>(step)) {
            step = Validation.Dispatch(ctx);
        }

        if (auto* failure = std::get_if<TValidationClient::TFailure>(&step)) {
            const auto error = failure->Kind == TValidationClient::EFailure::EmptyBoard
                ? TString("No KQP node found for import database") : failure->GetErrorMessage();
            if (!NKqp::IsRetryableColumnExpressionValidationStatus(failure->Status)) {
                return Finish(failure->Status, error);
            }
            if (ctx.Now() + RetryDelay < Deadline) {
                ForceBoardLookupOnRetry = failure->IsLocalKqpUnavailable();
                Schedule(RetryDelay, new TEvents::TEvWakeup());
                return;
            }
            return Finish(failure->Status, TStringBuilder() << "Column expression validation ran out of time: " << error);
        }

        if (auto* success = std::get_if<TValidationClient::TSuccess>(&step)) {
            Finish(Ydb::StatusIds::SUCCESS, {}, std::move(success->Columns));
        }
    }

    STATEFN(StateWork) {
        const auto& ctx = TActivationContext::AsActorContext();
        auto step = Validation.Handle(ctx, *ev);
        if (!std::holds_alternative<TValidationClient::TNotHandled>(step)) {
            return HandleStep(ctx, std::move(step));
        }

        switch (ev->GetTypeRewrite()) {
            hFunc(TEvAttemptTimeout, HandleAttemptTimeout);
            sFunc(TEvents::TEvWakeup, StartAttempt);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    void Finish(Ydb::StatusIds::StatusCode status, TString error, NKikimrSchemeOp::TTableDescription columns = {}) {
        Send(ReplyTo, new TEvPrivate::TEvImportColumnExpressionValidationResult(
            ImportId, ItemIdx, status, std::move(error), std::move(columns)));
        PassAway();
    }

    const TActorId ReplyTo;
    const ui64 ImportId;
    const ui32 ItemIdx;
    const TString Database;
    const NKikimrSchemeOp::TTableDescription Schema;
    TValidationClient Validation;
    TInstant Deadline;
    ui64 AttemptCookie = 0;
    bool ForceBoardLookupOnRetry = false;
};

} // namespace

IActor* CreateImportColumnExpressionValidator(TActorId replyTo, ui64 importId, ui32 itemIdx, TString database,
    NKikimrSchemeOp::TTableDescription schema)
{
    return new TImportColumnExpressionValidator(replyTo, importId, itemIdx, std::move(database), std::move(schema));
}

} // namespace NKikimr::NSchemeShard
