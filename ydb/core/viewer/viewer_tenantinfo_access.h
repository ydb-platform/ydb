#pragma once

#include <ydb/library/actors/http/http_proxy.h>
#include <contrib/libs/yaml-cpp/include/yaml-cpp/yaml.h>

namespace NKikimr::NViewer {

NActors::IActor* CreateTenantInfoAccessActor(NHttp::TEvHttpProxy::TEvHttpIncomingRequest::TPtr& ev,
                                            const TVector<TString>& viewerAllowedSIDs);
YAML::Node GetTenantInfoAccessSwagger();

}
