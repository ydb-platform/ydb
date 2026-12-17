#pragma once

#include <ydb/core/scheme_object_events/external/coro/coro_context.h>

#include <functional>
#include <optional>
#include <typeindex>
#include <typeinfo>
#include <unordered_map>

namespace NKikimr::NSchemeObjectEvents {

class TFakeCoroContext final : private ICoroAwaitOverride, public TCoroContext {
public:
    explicit TFakeCoroContext(
        TInstant fixedNow = TInstant::Zero(),
        TMonotonic fixedMonotonic = TMonotonic::Zero());

    template <CCoroAction TAction>
    void RegisterHandler(
        std::function<typename TAction::TResult(const typename TAction::TRequest&)> handler)
    {
        Handlers[std::type_index(typeid(TAction))] =
            [movedHandler = std::move(handler)](const void* requestPtr, void* optionalResultOut) {
                const auto& typedRequest = *static_cast<const typename TAction::TRequest*>(requestPtr);
                auto& typedResultOut = *static_cast<std::optional<typename TAction::TResult>*>(optionalResultOut);
                typedResultOut.emplace(movedHandler(typedRequest));
            };
    }

    size_t GetCallCount() const;

private:
    bool TryExecuteAction(
        std::type_index actionType,
        const void* requestPtr,
        void* optionalResultOut) override;

    using TTypeErasedHandler = std::function<void(const void*, void*)>;
    std::unordered_map<std::type_index, TTypeErasedHandler> Handlers;
    size_t CallCount = 0;
};

}
