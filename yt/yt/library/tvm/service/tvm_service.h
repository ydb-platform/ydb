#pragma once

#include "public.h"

#include <yt/yt/library/tvm/public.h>

#include <yt/yt/library/profiling/sensor.h>

namespace NYT::NAuth {

////////////////////////////////////////////////////////////////////////////////

struct ITvmService
    : public virtual TRefCounted
{
    virtual const TTvmServiceConfigPtr& GetConfig() = 0;

    //! Our TVM id.
    virtual std::optional<TTvmId> TryGetSelfTvmId() = 0;
    virtual TTvmId GetSelfTvmIdOrThrow() = 0;

    //! Get TVM service ticket from us to serviceAlias. Service mapping must be in config.
    //! Throws on failure.
    virtual std::string GetServiceTicket(const std::string& serviceAlias) = 0;

    //! Get TVM service ticket from us to serviceId. Service ID must be known (either during
    //! construction or explicitly added in dynamic service).
    //! Throws on failure.
    virtual std::string GetServiceTicket(TTvmId serviceId) = 0;

    //! Decode user ticket contents. Throws on failure.
    virtual TParsedTicket ParseUserTicket(const std::string& ticket) = 0;

    //! Decode service ticket contents. Throws on failure.
    virtual TParsedServiceTicket ParseServiceTicket(const std::string& ticket) = 0;
};

struct IDynamicTvmService
    : public virtual ITvmService
{
    //! Add destination service IDs to fetch. It is possible to add the same ID multiple
    //! times, though it will be added only once really.
    virtual void AddDestinationServiceIds(const std::vector<TTvmId>& serviceIds) = 0;
};

DEFINE_REFCOUNTED_TYPE(ITvmService)
DEFINE_REFCOUNTED_TYPE(IDynamicTvmService)

////////////////////////////////////////////////////////////////////////////////

//! Creates a local service, or returns null if config is not provided.
ITvmServicePtr TryCreateTvmService(
    TTvmServiceConfigPtr config,
    NProfiling::TProfiler profiler = {});

//! Creates a local service; throws if config is not provided.
ITvmServicePtr CreateTvmService(
    TTvmServiceConfigPtr config,
    NProfiling::TProfiler profiler = {});

//! Creates a local dynamic service, or returns null if config is not provided.
IDynamicTvmServicePtr TryCreateDynamicTvmService(
    TTvmServiceConfigPtr config,
    NProfiling::TProfiler profiler = {});

//! Creates a local dynamic service; throws if config is not provided.
IDynamicTvmServicePtr CreateDynamicTvmService(
    TTvmServiceConfigPtr config,
    NProfiling::TProfiler profiler = {});

////////////////////////////////////////////////////////////////////////////////

IServiceTicketAuthPtr CreateServiceTicketAuth(
    ITvmServicePtr tvmService,
    TTvmId dstServiceId);

IServiceTicketAuthPtr CreateServiceTicketAuth(
    ITvmServicePtr tvmService,
    std::string dstServiceAlias);

////////////////////////////////////////////////////////////////////////////////

TStringBuf RemoveTicketSignature(TStringBuf ticketBody);

////////////////////////////////////////////////////////////////////////////////

bool IsDummyTvmServiceImplementation();

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NAuth
