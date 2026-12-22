#include "tvm_manager.h"

#include "config.h"

#include <yt/yt/core/misc/configurable_singleton_def.h>

namespace NYT::NAuth {

using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

void SetupSingletonConfigParameter(TYsonStructParameter<TTvmManagerConfigPtr>& parameter)
{
    parameter.Default();
}

void ConfigureSingleton(const TTvmManagerConfigPtr& config)
{
    TTvmManager::Get()->Configure(config);
}

YT_DEFINE_CONFIGURABLE_SINGLETON("tvm_manager", TTvmManagerConfig);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NAuth
