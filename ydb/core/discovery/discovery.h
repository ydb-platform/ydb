#pragma once

#include <tuple>

#include <ydb/core/base/events.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/bridge.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/interconnect/interconnect.h>

namespace NKikimr {

struct TEvDiscovery {

    enum EEv {
        EvError = EventSpaceBegin(TKikimrEvents::ES_DISCOVERY),
        EvDiscoveryData,
        EvCancelPoll,
        EvEnd
    };

    struct TEvCancelPoll : TEventLocal<TEvCancelPoll, EvCancelPoll> {
        TString Path;
        explicit TEvCancelPoll(const TString& path) : Path(path) {}
    };

    struct TEvError: public TEventLocal<TEvError, EvError> {
        enum EStatus {
            KEY_PARSE_ERROR,
            RESOLVE_ERROR,
            DATABASE_NOT_EXIST,
            ACCESS_DENIED,
            OVERLOADED,
        };

        EStatus Status;
        TString Error;

        explicit TEvError(EStatus status, const TString& error)
            : Status(status)
            , Error(error)
        {
        }
    };

    struct TEvDiscoveryData : public TEventLocal<TEvDiscoveryData, EvDiscoveryData> {
        TString CachedMessage;
        TString CachedMessageSsl;

        TMap<TActorId, TEvStateStorage::TBoardInfoEntry> InfoEntries; // OwnerId -> Payload
        TBridgeInfo::TPtr BridgeInfo;
        TEvStateStorage::TEvBoardInfo::EStatus Status;
    };
};

namespace NDiscovery {

struct TListEndpointsOptions {
    TString SnapshotHash;
    TString EndpointId;
    TSet<TString> Services;
    bool Ssl = false;
    bool AllowWait = true;

    bool HasFilter() const {
        return !EndpointId.empty() || !Services.empty();
    }

    auto FilterKey() const {
        return std::tie(EndpointId, Services);
    }
};

struct TFilteredSnapshot;

class TCachedMessageData {
public:
    TString CachedMessage;
    TString CachedMessageSsl;

    TMap<TActorId, TEvStateStorage::TBoardInfoEntry> InfoEntries; // OwnerId -> Payload
    TBridgeInfo::TPtr BridgeInfo;
    TEvStateStorage::TEvBoardInfo::EStatus Status;
    TString SnapshotHash;
    TString SnapshotHashSsl;
    std::shared_ptr<TFilteredSnapshot> FilteredView;

public:
    TCachedMessageData(const TString& cachedMessage, const TString& cachedMessageSsl,
                        const TMap<TActorId, TEvStateStorage::TBoardInfoEntry>& infoEntries,
                        const TBridgeInfo::TPtr& bridgeInfo = nullptr,
                        TEvStateStorage::TEvBoardInfo::EStatus status = TEvStateStorage::TEvBoardInfo::EStatus::Ok)
        : CachedMessage(cachedMessage)
        , CachedMessageSsl(cachedMessageSsl)
        , InfoEntries(infoEntries)
        , BridgeInfo(bridgeInfo)
        , Status(status)
    {}

    TCachedMessageData(TMap<TActorId, TEvStateStorage::TBoardInfoEntry> infoEntries,
                        const THolder<TEvInterconnect::TEvNodeInfo>& nameserviceResponse,
                        const TBridgeInfo::TPtr& bridgeInfo,
                        const TString& endpointId = {},
                        const TSet<TString>& services = {},
                        TEvStateStorage::TEvBoardInfo::EStatus status = TEvStateStorage::TEvBoardInfo::EStatus::Ok,
                        bool longPolling = false)
        : InfoEntries(std::move(infoEntries))
        , BridgeInfo(bridgeInfo)
        , Status(status)
    {
        UpdateCache(InfoEntries, nameserviceResponse, bridgeInfo, endpointId, services, longPolling);
    }

    bool UpdateEntries(TMap<TActorId, TEvStateStorage::TBoardInfoEntry>&& newInfoEntries);

    void UpdateCache(const TMap<TActorId, TEvStateStorage::TBoardInfoEntry>& entries,
                        const THolder<TEvInterconnect::TEvNodeInfo>& nameserviceResponse,
                        const TBridgeInfo::TPtr& bridgeInfo,
                        const TString& endpointId = {},
                        const TSet<TString>& services = {}, bool longPolling = false);

    TEvDiscovery::TEvDiscoveryData* ToEvent(bool returnSerializedMessage, bool allowEmpty = false) const;
};

}

using TLookupPathFunc = std::function<TString(const TString&)>;

// Reply with:
// - in case of success: TEvStateStorage::TEvBoardInfo
// - otherwise: TEvDiscovery::TEvError
IActor* CreateDiscoverer(
    TLookupPathFunc f,
    const TString& database,
    bool returnSerializedMessage,
    const TActorId& replyTo,
    const TActorId& cacheId, std::shared_ptr<const NDiscovery::TListEndpointsOptions> options = {});

// Used to reduce number of requests to Board
IActor* CreateDiscoveryCache(const TString& endpointId = {}, const TMaybe<TActorId>& nameserviceActorId = {}, bool longPolling = false);

}
