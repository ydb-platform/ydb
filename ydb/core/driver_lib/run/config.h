#pragma once

#include <ydb/core/driver_lib/service_initializer/service_mask.h>

#include <ydb/core/protos/blobstorage_distributed_config.pb.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/base/bridge_failover_on_startup.h>
#include <ydb/core/base/event_filter.h>
#include <ydb/core/config/init/init.h>
#include <ydb/core/driver_lib/cli_config_base/config_base.h>
#include <ydb/library/global_plugins/abstract.h>

#include <util/generic/hash.h>

#include <google/protobuf/text_format.h>

#include <memory>
#include <optional>

namespace NKikimr {

struct TKikimrRunConfig {
    NKikimrConfig::TAppConfig& AppConfig;
    ui32 NodeId;
    TKikimrScopeId ScopeId;

    TString PathToConfigCacheFile;

    TString TenantName;
    TBasicKikimrServicesMask ServicesMask;
    bool TinyMode = false;

    TString ClusterName;

    std::optional<TBridgeFailoverOnStartup> BridgeFailoverOnStartup;
    std::shared_ptr<const NKikimrBlobStorage::TEvNodeConfigInvokeOnRoot::TReplaceStorageConfig> ReplaceConfigOnStartup;

    NConfig::TConfigsDispatcherInitInfo ConfigsDispatcherInitInfo;

    TVector<TAtomicSharedPtr<NYdb::NGlobalPlugins::IPluginInitilizer>> Plugins;

    TKikimrRunConfig(NKikimrConfig::TAppConfig& appConfig,
                     ui32 nodeId = 0, const TKikimrScopeId& scopeId = {});
};

}
