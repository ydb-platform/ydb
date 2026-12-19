#pragma once

#include "result.h"
#include "retry_policy.h"

#include <ydb/library/actors/async/async.h>

#include <util/generic/strbuf.h>

#include <concepts>
#include <optional>
#include <utility>

namespace NKikimr::NReplication::NSchemeEvents {

template <typename TAction>
concept CAsyncAction = requires(
    typename TAction::TRequest request,
    TRetryPolicy retryPolicy)
{
    typename TAction::TRequest;
    typename TAction::TResponse;
    typename TAction::TResult;
    { TAction::Name } -> std::convertible_to<TStringBuf>;
    { TAction::ExecuteAction(std::move(request), retryPolicy) }
        -> std::same_as<NActors::async<typename TAction::TResult>>;
};

class TAsyncContext {
public:
    explicit TAsyncContext(TRetryPolicy defaultRetryPolicy = {}) noexcept
        : DefaultRetryPolicy(defaultRetryPolicy)
    {
    }

    template <CAsyncAction TAction>
    [[nodiscard]] NActors::async<typename TAction::TResult> Call(
        typename TAction::TRequest request,
        std::optional<TRetryPolicy> retryPolicy = std::nullopt) const
    {
        return TAction::ExecuteAction(
            std::move(request),
            retryPolicy.value_or(DefaultRetryPolicy));
    }

private:
    TRetryPolicy DefaultRetryPolicy;
};

}
