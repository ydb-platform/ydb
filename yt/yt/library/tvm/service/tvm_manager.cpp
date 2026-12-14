#include "tvm_manager.h"

#include "config.h"
#include "tvm_service.h"

#include <library/cpp/yt/memory/atomic_intrusive_ptr.h>

namespace NYT::NAuth {

////////////////////////////////////////////////////////////////////////////////

struct TTvmManager::TImpl
{
    TAtomicIntrusivePtr<ITvmService> TvmService;
};

////////////////////////////////////////////////////////////////////////////////

TTvmManager::TTvmManager()
    : Impl_(std::make_unique<TImpl>())
{ }

TTvmManager::~TTvmManager() = default;

TTvmManager* TTvmManager::Get()
{
    return Singleton<TTvmManager>();
}

void TTvmManager::Configure(const TTvmManagerConfigPtr& config)
{
    ITvmServicePtr service;
    if (config) {
        auto profiler = NProfiling::TProfiler("/auth/tvm/global");
        service = config->UseTvmTool
            ? CreateTvmService(config, profiler)
            : CreateDynamicTvmService(config, profiler);
    }

    Impl_->TvmService.Store(std::move(service));
}

ITvmServicePtr TTvmManager::TryGetTvmService() const
{
    return Impl_->TvmService.Acquire();
}

IDynamicTvmServicePtr TTvmManager::TryGetDynamicTvmService() const
{
    auto service = TryGetTvmService();
    if (!service) {
        return nullptr;
    }

    auto dynamicService = DynamicPointerCast<IDynamicTvmService>(service);
    THROW_ERROR_EXCEPTION_UNLESS(dynamicService, "TVM tool is not supported for dynamic client");
    return dynamicService;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NAuth
