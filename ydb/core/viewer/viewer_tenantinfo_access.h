#pragma once

#include <ydb/library/actors/http/http_proxy.h>
#include <ydb/library/actors/wilson/wilson_span.h>
#include <library/cpp/json/json_value.h>
#include <contrib/libs/yaml-cpp/include/yaml-cpp/yaml.h>

namespace NKikimr::NViewer {

NActors::IActor* CreateTenantInfoAccessActor(NHttp::TEvHttpProxy::TEvHttpIncomingRequest::TPtr& ev,
                                            NJson::TJsonValue&& postData, NWilson::TSpan&& span);
YAML::Node GetTenantInfoAccessSwagger();

}
