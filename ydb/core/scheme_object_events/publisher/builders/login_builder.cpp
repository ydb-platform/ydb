#include "login_builder.h"

#include <ydb/core/scheme_object_events/external/coro/schemeshard/actions.h>

#include <algorithm>

namespace NKikimr::NSchemeObjectEvents {

TBuildResult TLoginBuilder::BuildEvent(
    const TSchemeTxCompletion& completion,
    TCoroContext& context) const
{
    const ui64 tabletId = completion.Target.PathId.OwnerId;
    if (tabletId == InvalidOwnerId || tabletId == 0) {
        return TError{
            .Reason = "AlterLogin completion requires valid SchemeShard OwnerId",
            .Retriable = false,
        };
    }

    auto describeResult = context.Await<NCoro::TSchemeShard::TDescribeLogin>({
        .TabletId = tabletId,
    });

    if (const auto* notFound = std::get_if<TNotFound>(&describeResult)) {
        return TSkip{.Reason = notFound->Reason};
    }
    if (const auto* timeout = std::get_if<TTimeout>(&describeResult)) {
        return *timeout;
    }
    if (const auto* error = std::get_if<TError>(&describeResult)) {
        return *error;
    }

    auto users = std::move(std::get<NCoro::TSchemeShard::TDescribeLogin::TResponse>(describeResult).Users);
    std::sort(
        users.begin(),
        users.end(),
        [](const auto& leftUser, const auto& rightUser) {
            return leftUser.Name < rightUser.Name;
        });

    NKikimrSchemeObjectEvents::TLoginAltered payload;
    for (const auto& snapshot : users) {
        auto* protoUser = payload.AddUsers();
        protoUser->SetName(snapshot.Name);
        protoUser->SetIsEnabled(snapshot.IsEnabled);
        protoUser->SetIsLockedOut(snapshot.IsLockedOut);
        protoUser->SetPasswordHashes(snapshot.PasswordHashes);
    }

    return BuildEventEnvelope(completion, std::move(payload));
}

}
