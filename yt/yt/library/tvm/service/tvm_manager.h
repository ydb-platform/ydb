#pragma once

#include "public.h"

#include <util/generic/singleton.h>

#include <memory>

namespace NYT::NAuth {

////////////////////////////////////////////////////////////////////////////////

class TTvmManager
{
public:
    ~TTvmManager();

    void Configure(const TTvmManagerConfigPtr& config);

    ITvmServicePtr TryGetTvmService() const;
    IDynamicTvmServicePtr TryGetDynamicTvmService() const;

    static TTvmManager* Get();

private:
    struct TImpl;
    const std::unique_ptr<TImpl> Impl_;

    TTvmManager();

    Y_DECLARE_SINGLETON_FRIEND()
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NAuth
