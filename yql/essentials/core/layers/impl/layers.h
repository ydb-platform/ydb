#pragma once

#include <yql/essentials/core/layers/layers.h>

namespace NYql::NLayers {

ILayersRegistryPtr MakeLayersRegistry(const THashMap<TString, IRemoteLayerProviderPtr>& remoteProviders, const THashMap<TString, ILayersIntegrationPtr>& integrations);

} // namespace NYql::NLayers
