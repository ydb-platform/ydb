#pragma once

#include <ydb/core/driver_lib/service_initializer/factory.h>
#include <ydb/library/folder_service/proto/config.pb.h>
#include <ydb/library/yql/providers/pq/cm_client/client.h>
#include <yql/essentials/minikql/computation/mkql_computation_node.h>

#include <functional>
#include <vector>

namespace NActors {
    class IActor;
} // namespace NActors

namespace NKikimr {

    struct TFederatedQueryDependencies {
        NPq::NConfigurationManager::IConnections::TPtr PqCmConnections;
        std::function<NActors::IActor*(const NKikimrProto::NFolderService::TFolderServiceConfig&)> FolderServiceFactory;
        std::vector<NMiniKQL::TComputationNodeFactory> AdditionalComputationNodeFactories;
    };

    TServiceInitializersFactory CreateFederatedQueryServiceInitializerFactory(TFederatedQueryDependencies dependencies);

} // namespace NKikimr
