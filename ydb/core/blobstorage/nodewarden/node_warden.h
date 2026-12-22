#pragma once

#include <ydb/core/base/bridge_failover_on_startup.h>
#include <ydb/core/blobstorage/base/utility.h>
#include <ydb/core/blobstorage/crypto/default.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_config.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_drivemodel_db.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_factory.h>
#include <ydb/core/nbs/cloud/blockstore/config/protos/ddisk_config.pb.h>
#include <ydb/core/protos/blobstorage_distributed_config.pb.h>
#include <ydb/library/pdisk_io/sector_map.h>

#include <functional>
#include <util/folder/path.h>
#include <util/generic/vector.h>

namespace NKikimrConfig {

    class TBlobStorageConfig;
    class TStaticNameserviceConfig;
    class TDomainsConfig;
    class TSelfManagementConfig;
    class TBridgeConfig;
    class TDynamicNodeConfig;
    class TFeatureFlags;

} // NKikimrConfig

namespace NKikimr {
    struct ICacheAccessor {
        virtual ~ICacheAccessor() = default;
        virtual TString Read() = 0;
        virtual void Update(std::function<TString(TString)> processor) = 0;
    };

    struct TNodeWardenConfig : public TThrRefBase {
        std::unique_ptr<NKikimrConfig::TBlobStorageConfig> BlobStorageConfig;
        std::unique_ptr<NKikimrConfig::TStaticNameserviceConfig> NameserviceConfig;
        std::unique_ptr<NKikimrConfig::TDomainsConfig> DomainsConfig;
        std::unique_ptr<NKikimrConfig::TSelfManagementConfig> SelfManagementConfig;
        std::unique_ptr<NKikimrConfig::TBridgeConfig> BridgeConfig;
        std::optional<TBridgeFailoverOnStartup> BridgeFailoverOnStartup;
        std::shared_ptr<const NKikimrBlobStorage::TEvNodeConfigInvokeOnRoot::TReplaceStorageConfig> ReplaceConfigOnStartup;
        std::unique_ptr<NKikimrConfig::TDynamicNodeConfig> DynamicNodeConfig;
        TString ConfigDirPath;
        std::optional<NKikimrBlobStorage::TYamlConfig> YamlConfig;
        TString StartupConfigYaml;
        TIntrusivePtr<TAllVDiskKinds> AllVDiskKinds;
        TIntrusivePtr<NPDisk::TDriveModelDb> AllDriveModels;
        NKikimrBlobStorage::TPDiskConfig PDiskConfigOverlay;
        std::unique_ptr<NKikimrConfig::TFeatureFlags> FeatureFlags;
        NKikimrBlobStorage::TIncrHugeConfig IncrHugeConfig;
        THashMap<TString, TIntrusivePtr<NPDisk::TSectorMap>> SectorMaps;
        std::unique_ptr<ICacheAccessor> CacheAccessor;
        TEncryptionKey TenantKey;
        TEncryptionKey StaticKey;
        NPDisk::TMainKey PDiskKey;
        bool CachePDisks = false;
        bool CacheVDisks = false;
        bool EnableVDiskCooldownTimeout = false;
        TDuration RequestReportingThrottlerDelay = TDuration::Seconds(60);
        TDuration LongRequestThreshold = TDuration::Seconds(50);
        TDuration SelfHealStateRequestTimeout;

        // debugging options
        bool VDiskReplPausedAtStart = false;
        bool UseActorSystemTimeInBSQueue = false;
        std::optional<ui32> ReplMaxQuantumBytes = std::nullopt;
        std::optional<ui32> ReplMaxDonorNotReadyCount = std::nullopt;
        bool TinySyncLog = false;

        std::optional<NYdb::NBS::NProto::TDDiskConfig> DDiskConfig;
        std::optional<NYdb::NBS::NProto::TPBufferConfig> PBufferConfig;
        TVector<ui32> BlobStorageExecutorPoolIds;

        std::function<void(TVDiskConfig&)> VDiskConfigPreprocessor;

        TNodeWardenConfig();
        ~TNodeWardenConfig();

        bool IsCacheEnabled() const {
            return static_cast<bool>(CacheAccessor);
        }
    };

    IActor* CreateBSNodeWarden(const TIntrusivePtr<TNodeWardenConfig> &cfg);

    bool ObtainTenantKey(TEncryptionKey *key, const NKikimrProto::TKeyConfig& keyConfig);
    bool ObtainStaticKey(TEncryptionKey *key);
    bool ObtainPDiskKey(NPDisk::TMainKey *key, const NKikimrProto::TKeyConfig& keyConfig);

    std::unique_ptr<ICacheAccessor> CreateFileCacheAccessor(const TString& templ, const std::unordered_map<char, TString>& vars);

    inline TActorId MakeDistconfBridgeConnectionCheckerActorId() {
        return TActorId(0, TStringBuf("DistConfCCkr", 12));
    }

    // selfBridgePileId is the pile id resolved against local bridge config (it is used until the storage config is
    // received), selfBridgePileName is the pile name from node's location
    IActor *CreateDistconfBridgeConnectionCheckerActor(TBridgePileId selfBridgePileId,
        std::optional<TString> selfBridgePileName);

} // NKikimr
