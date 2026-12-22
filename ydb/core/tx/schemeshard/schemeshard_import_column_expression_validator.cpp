#include "schemeshard_import_column_expression_validator.h"

#include "schemeshard_private.h"

#include <ydb/core/kqp/common/column_expression_validation/client.h>
#include <ydb/core/util/backoff.h>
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

public:
    TImportColumnExpressionValidator(TActorId replyTo, ui64 importId, ui32 itemIdx, TString database,
        NKikimrSchemeOp::TTableDescription schema, TMonotonic startedAt)
        : ReplyTo(replyTo)
        , ImportId(importId)
        , ItemIdx(itemIdx)
        , Database(std::move(database))
        , Schema(std::move(schema))
        , Deadline(startedAt + ValidationTimeout)
    {}

    void Bootstrap() {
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
        const auto& ctx = TActivationContext::AsActorContext();
        const auto now = ctx.Monotonic();
        if (now >= Deadline) {
            return Finish(Ydb::StatusIds::TIMEOUT, "Column expression validation ran out of time");
        }

        AttemptDeadline = Min(Deadline, now + AttemptTimeout);
        const auto cookie = ++AttemptCookie;
        Schedule(AttemptDeadline, new TEvAttemptTimeout(cookie));

        using EMode = TValidationClient::ERouteMode;
        const auto mode = std::exchange(ForceBoardLookupOnRetry, false) ? EMode::BoardOnly : EMode::PreferLocal;
        // KQP uses a wall deadline. Monotonic time bounds the budget on this node.
        HandleStep(ctx, Validation.Begin(ctx, {Database, ctx.Now() + (AttemptDeadline - now), cookie, mode}, Schema));
    }

    void HandleAttemptTimeout(TEvAttemptTimeout::TPtr& ev) {
        const auto& ctx = TActivationContext::AsActorContext();
        HandleStep(ctx, Validation.OnTimeout(ctx, ev->Get()->Cookie));
    }

    void HandleStep(const TActorContext& ctx, TValidationClient::TStep step) {
        if (std::holds_alternative<TValidationClient::TReadyToSend>(step)) {
            step = ctx.Monotonic() < AttemptDeadline
                ? Validation.Dispatch(ctx)
                : Validation.OnTimeout(ctx, AttemptCookie);
        }

        if (auto* failure = std::get_if<TValidationClient::TFailure>(&step)) {
            if (failure->Kind == TValidationClient::EFailure::MissingResult) {
                return Finish(Ydb::StatusIds::INTERNAL_ERROR, "KQP returned no column expression validation result");
            }
            const auto error = failure->Kind == TValidationClient::EFailure::EmptyBoard
                ? TString("No KQP node found for import database") : failure->GetErrorMessage();
            if (!NKqp::IsRetryableColumnExpressionValidationStatus(failure->Status)) {
                return Finish(failure->Status, error);
            }
            return Retry(ctx, error, failure->IsLocalKqpUnavailable());
        }

        if (auto* success = std::get_if<TValidationClient::TSuccess>(&step)) {
            if (ctx.Monotonic() >= AttemptDeadline) {
                return Retry(ctx, "No validation result before the deadline");
            }
            Finish(Ydb::StatusIds::SUCCESS, {}, std::move(success->Columns));
        }
    }

    void Retry(const TActorContext& ctx, TStringBuf error, bool forceBoardLookup = false) {
        const auto retryAt = ctx.Monotonic() + Backoff.Next();
        if (retryAt >= Deadline) {
            return Finish(Ydb::StatusIds::TIMEOUT, TStringBuilder() << "Column expression validation ran out of time: " << error);
        }
        ForceBoardLookupOnRetry = forceBoardLookup;
        Schedule(retryAt, new TEvents::TEvWakeup());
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
            ImportId, ItemIdx, Deadline, status, std::move(error), std::move(columns)));
        PassAway();
    }

    const TActorId ReplyTo;
    const ui64 ImportId;
    const ui32 ItemIdx;
    const TString Database;
    const NKikimrSchemeOp::TTableDescription Schema;
    const TMonotonic Deadline;
    TValidationClient Validation;
    TMonotonic AttemptDeadline;
    TBackoff Backoff{TDuration::Seconds(3), TDuration::Seconds(15)};
    ui64 AttemptCookie = 0;
    bool ForceBoardLookupOnRetry = false;
};

} // namespace

IActor* CreateImportColumnExpressionValidator(TActorId replyTo, ui64 importId, ui32 itemIdx, TString database,
    NKikimrSchemeOp::TTableDescription schema, TMonotonic startedAt)
{
    return new TImportColumnExpressionValidator(replyTo, importId, itemIdx, std::move(database), std::move(schema), startedAt);
}

} // namespace NKikimr::NSchemeShard
