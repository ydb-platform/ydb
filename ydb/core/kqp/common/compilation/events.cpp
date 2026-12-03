#include "events.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <library/cpp/time_provider/time_provider.h>

namespace NKikimr::NKqp {

namespace {

using namespace NActors;
using namespace NPrivateEvents;

class TCompileTableExpressions : public TActorBootstrapped<TCompileTableExpressions> {
public:
    TCompileTableExpressions(TActorId replyTo, NKikimrSchemeOp::TTableDescription table)
        : ReplyTo(replyTo)
        , Table(std::move(table))
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
        const auto timeout = TDuration::Minutes(1);
        Deadline = TAppData::TimeProvider->Now() + timeout;
        Schedule(timeout, new TEvents::TEvWakeup());
        SendRequest();
    }

private:
    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvCompileTableExpressionsResponse, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
        }
    }

    void SendRequest() {
        RetryScheduled = false;
        ++Attempt;
        if (!Send(MakeKqpCompileServiceID(SelfId().NodeId()), new TEvCompileTableExpressionsRequest(Table, Deadline),
                IEventHandle::FlagTrackDelivery, Attempt)) {
            Unavailable();
        }
    }

    bool ScheduleRetry() {
        if (Attempt >= 3) {
            return false;
        }
        RetryScheduled = true;
        Schedule(TDuration::Seconds(Attempt), new TEvents::TEvWakeup(Attempt));
        return true;
    }

    void Handle(TEvCompileTableExpressionsResponse::TPtr& ev) {
        if (ev->Cookie != Attempt || RetryScheduled) {
            return;
        }
        const auto status = ev->Get()->Status;
        if ((status == Ydb::StatusIds::UNAVAILABLE || status == Ydb::StatusIds::OVERLOADED) && ScheduleRetry()) {
            return;
        }
        Send(ReplyTo, ev->Release().Release());
        PassAway();
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        if (ev->Cookie == Attempt && !RetryScheduled) {
            Unavailable();
        }
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Get()->Tag == 0) {
            ReplyError(Ydb::StatusIds::TIMEOUT, "Timed out compiling column expressions");
        } else {
            SendRequest();
        }
    }

    void Unavailable() {
        if (!ScheduleRetry()) {
            ReplyError(Ydb::StatusIds::UNAVAILABLE, "KQP compilation service is unavailable for column expressions");
        }
    }

    void ReplyError(Ydb::StatusIds::StatusCode status, TString error) {
        NYql::TIssues issues;
        issues.AddIssue(NYql::TIssue(std::move(error)));
        Send(ReplyTo, new TEvCompileTableExpressionsResponse(status, std::move(issues)));
        PassAway();
    }

    const TActorId ReplyTo;
    NKikimrSchemeOp::TTableDescription Table;
    TInstant Deadline;
    ui64 Attempt = 0;
    bool RetryScheduled = false;
};

} // namespace

bool HasUncompiledTableExpressions(const NKikimrSchemeOp::TTableDescription& table) {
    for (const auto& column : table.GetColumns()) {
        if (column.GetDefaultFromExpression().GetNeedsValidation()) {
            return true;
        }
    }
    return false;
}

void CompileTableExpressions(const NActors::TActorContext& ctx, NKikimrSchemeOp::TTableDescription table) {
    ctx.Register(new TCompileTableExpressions(ctx.SelfID, std::move(table)));
}

} // namespace NKikimr::NKqp
