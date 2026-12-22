#include "tvm_service.h"

#include "config.h"

namespace NYT::NAuth {

using namespace NProfiling;

////////////////////////////////////////////////////////////////////////////////

Y_WEAK ITvmServicePtr TryCreateTvmService(
    TTvmServiceConfigPtr config,
    TProfiler /*profiler*/)
{
    if (!config) {
        return nullptr;
    }

    THROW_ERROR_EXCEPTION("Not implemented");
}

Y_WEAK IDynamicTvmServicePtr TryCreateDynamicTvmService(
    TTvmServiceConfigPtr config,
    TProfiler /*profiler*/)
{
    if (!config) {
        return nullptr;
    }

    THROW_ERROR_EXCEPTION("Not implemented");
}

////////////////////////////////////////////////////////////////////////////////

Y_WEAK TStringBuf RemoveTicketSignature(TStringBuf /*ticketBody*/)
{
    THROW_ERROR_EXCEPTION("Not implemented");
}

////////////////////////////////////////////////////////////////////////////////

Y_WEAK bool IsDummyTvmServiceImplementation()
{
    return true;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NAuth
