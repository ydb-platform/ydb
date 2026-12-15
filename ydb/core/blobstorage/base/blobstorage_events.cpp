#include "blobstorage_events.h"
#include <ydb/core/protos/blobstorage_distributed_config.pb.h>

#include <ydb/library/protobuf_printer/security_printer.h>

namespace NKikimr {

    NKikimrBlobStorage::TConfigRequest RedactConfigRequest(NKikimrBlobStorage::TConfigRequest request) {
        ClearSensitiveFields(request, true);
        return request;
    }

    TString TEvBlobStorage::TEvControllerConfigRequest::ToString() const {
        return EventPBBaseToString(ToStringHeader(), RedactConfigRequest(Record.GetRequest()).ShortDebugString());
    }


    TEvNodeWardenStorageConfig::TEvNodeWardenStorageConfig(std::shared_ptr<const NKikimrBlobStorage::TStorageConfig> config,
            bool selfManagementEnabled, TBridgeInfo::TPtr bridgeInfo,
            std::shared_ptr<const NKikimrBlobStorage::TStorageConfig> committedConfig)
        : Config(std::move(config))
        , SelfManagementEnabled(selfManagementEnabled)
        , BridgeInfo(std::move(bridgeInfo))
        , CommittedConfig(std::move(committedConfig))
    {}

    TEvNodeWardenStorageConfig::~TEvNodeWardenStorageConfig()
    {}

} // NKikimr
