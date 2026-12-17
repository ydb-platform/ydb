#include "fake_coro_context.h"

namespace NKikimr::NSchemeObjectEvents {

TFakeCoroContext::TFakeCoroContext(TInstant fixedNow, TMonotonic fixedMonotonic)
    : TCoroContext(*this, fixedNow, fixedMonotonic)
{
}

size_t TFakeCoroContext::GetCallCount() const {
    return CallCount;
}

bool TFakeCoroContext::TryExecuteAction(
    std::type_index actionType,
    const void* requestPtr,
    void* optionalResultOut)
{
    ++CallCount;
    const auto found = Handlers.find(actionType);
    if (found == Handlers.end()) {
        return false;
    }
    found->second(requestPtr, optionalResultOut);
    return true;
}

}
