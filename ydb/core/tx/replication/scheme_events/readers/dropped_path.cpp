#include "dropped_path.h"

#include <util/string/builder.h>

namespace NKikimr::NReplication::NSchemeEvents {

NActors::async<TResponse> ConfirmPathDropped(TPathId pathId, const THandleContext& ctx) {
    const auto result = co_await ctx.SchemeShard->FindPath(pathId);
    if (const auto* timeout = std::get_if<TTimeout>(&result)) {
        co_return *timeout;
    }
    if (const auto* error = std::get_if<TError>(&result)) {
        co_return *error;
    }
    if (std::get<bool>(result)) {
        co_return TError{
            Ydb::StatusIds::UNAVAILABLE,
            TStringBuilder() << "SchemeCache does not know path " << pathId << " yet",
        };
    }
    co_return TOk{};
}

}
