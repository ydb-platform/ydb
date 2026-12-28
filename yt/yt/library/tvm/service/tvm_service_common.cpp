#include "tvm_service.h"

#include <yt/yt/library/tvm/tvm_base.h>

#include <yt/yt/core/misc/error.h>

#include <library/cpp/yt/memory/new.h>

namespace NYT::NAuth {

////////////////////////////////////////////////////////////////////////////////

ITvmServicePtr CreateTvmService(
    TTvmServiceConfigPtr config,
    NProfiling::TProfiler profiler)
{
    auto service = TryCreateTvmService(std::move(config), std::move(profiler));
    THROW_ERROR_EXCEPTION_UNLESS(service, "TVM service configuration is not provided");
    return service;
}

IDynamicTvmServicePtr CreateDynamicTvmService(
    TTvmServiceConfigPtr config,
    NProfiling::TProfiler profiler)
{
    auto service = TryCreateDynamicTvmService(std::move(config), std::move(profiler));
    THROW_ERROR_EXCEPTION_UNLESS(service, "TVM service configuration is not provided");
    return service;
}

////////////////////////////////////////////////////////////////////////////////

template <typename TId>
class TServiceTicketAuth
    : public IServiceTicketAuth
{
public:
    TServiceTicketAuth(
        ITvmServicePtr tvmService,
        TId destServiceId)
        : TvmService_(std::move(tvmService))
        , DstServiceId_(std::move(destServiceId))
    { }

    std::string IssueServiceTicket() override
    {
        return TvmService_->GetServiceTicket(DstServiceId_);
    }

private:
    const ITvmServicePtr TvmService_;
    const TId DstServiceId_;
};

////////////////////////////////////////////////////////////////////////////////

IServiceTicketAuthPtr CreateServiceTicketAuth(
    ITvmServicePtr tvmService,
    TTvmId dstServiceId)
{
    YT_VERIFY(tvmService);

    return New<TServiceTicketAuth<TTvmId>>(std::move(tvmService), dstServiceId);
}

IServiceTicketAuthPtr CreateServiceTicketAuth(
    ITvmServicePtr tvmService,
    std::string dstServiceAlias)
{
    YT_VERIFY(tvmService);

    return New<TServiceTicketAuth<std::string>>(std::move(tvmService), std::move(dstServiceAlias));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NAuth
