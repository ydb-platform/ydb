#pragma once

#include <yt/yt/library/tvm/public.h>

#include <yt/yt/core/misc/configurable_singleton_decl.h>

#include <library/cpp/yt/memory/ref_counted.h>

#include <util/generic/hash_set.h>
#include <util/generic/string.h>

namespace NYT::NAuth {

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TUserTicketAuthenticationConfig)
DECLARE_REFCOUNTED_STRUCT(TTvmManagerConfig)
DECLARE_REFCOUNTED_STRUCT(TTvmServiceConfig)
DECLARE_REFCOUNTED_STRUCT(TTvmServiceDynamicConfig)
DECLARE_REFCOUNTED_STRUCT(ITvmService)
DECLARE_REFCOUNTED_STRUCT(IDynamicTvmService)

YT_DECLARE_CONFIGURABLE_SINGLETON(TTvmManagerConfig);

////////////////////////////////////////////////////////////////////////////////

struct TParsedTicket
{
    TUid DefaultUid;
    THashSet<std::string> Scopes;
};

struct TParsedServiceTicket
{
    TTvmId TvmId;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NAuth
