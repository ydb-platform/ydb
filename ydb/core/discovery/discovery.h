#pragma once

#include <ydb/core/base/events.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/bridge.h>
#include <ydb/core/scheme/scheme_pathid.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/interconnect/interconnect.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

namespace NKikimr {

struct TEvDiscovery {

    enum EEv {
        EvError = EventSpaceBegin(TKikimrEvents::ES_DISCOVERY),
        EvDiscoveryData,
        EvTriggerRediscovery,
        EvRediscoveryComplete,
        EvEnd
    };

    struct TEvError: public TEventLocal<TEvError, EvError> {
        enum EStatus {
            KEY_PARSE_ERROR,
            RESOLVE_ERROR,
            DATABASE_NOT_EXIST,
            ACCESS_DENIED,
            REDISCOVERY_REQUESTED,
        };

        EStatus Status;
        TString Error;

        explicit TEvError(EStatus status, const TString& error)
            : Status(status)
            , Error(error)
        {
        }
    };

    struct TEvTriggerRediscovery : public TEventLocal<TEvTriggerRediscovery, EvTriggerRediscovery> {
        explicit TEvTriggerRediscovery(TPathId databaseId)
            : DatabaseId(databaseId)
        {}

        const TPathId DatabaseId;
    };

    struct TEvRediscoveryComplete : public TEventLocal<TEvRediscoveryComplete, EvRediscoveryComplete> {};

    struct TEvDiscoveryData : public TEventLocal<TEvDiscoveryData, EvDiscoveryData> {
        TString CachedMessage;
        TString CachedMessageSsl;

        // The selected compute database, which can be a shared resources database.
        TString Database;
        TMap<TActorId, TEvStateStorage::TBoardInfoEntry> InfoEntries; // OwnerId -> Payload
        TBridgeInfo::TPtr BridgeInfo;
        TEvStateStorage::TEvBoardInfo::EStatus Status;
        ui32 LocalNodeId = 0;
    };
};

namespace NDiscovery {

Ydb::StatusIds::StatusCode ErrorToStatusCode(TEvDiscovery::TEvError::EStatus status);

struct TDiscoveryPoll {
    TString SnapshotHash;
    bool Ssl = false;
    TPathId DatabaseId = {};
};

class TCachedMessageData {
public:
    bool LongPollingEnabled = false;
    TString SnapshotHash;
    TString SnapshotHashSsl;
    TString CachedMessage;
    TString CachedMessageSsl;

    TMap<TActorId, TEvStateStorage::TBoardInfoEntry> InfoEntries; // OwnerId -> Payload
    TBridgeInfo::TPtr BridgeInfo;
    TEvStateStorage::TEvBoardInfo::EStatus Status;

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
        UpdateCache(nameserviceResponse, bridgeInfo, endpointId, services, longPolling);
    }

    void UpdateEntries(TMap<TActorId, TEvStateStorage::TBoardInfoEntry>&& newInfoEntries);

    void UpdateCache(const THolder<TEvInterconnect::TEvNodeInfo>& nameserviceResponse,
                        const TBridgeInfo::TPtr& bridgeInfo,
                        const TString& endpointId = {},
                        const TSet<TString>& services = {}, bool longPolling = false);

    TEvDiscovery::TEvDiscoveryData* ToEvent(bool returnSerializedMessage, bool allowEmpty = false) const;
};

}

using TLookupPathFunc = std::function<TString(const TString&)>;

// Reply with:
// - in case of success: TEvDiscovery::TEvDiscoveryData
// - otherwise: TEvDiscovery::TEvError
IActor* CreateDiscoverer(
    TLookupPathFunc f,
    const TString& database,
    bool returnSerializedMessage,
    const TActorId& replyTo,
    const TActorId& cacheId, NDiscovery::TDiscoveryPoll poll = {});

// One-shot node lookup using the same board mode as a discovery cache snapshot.
// Legacy subdomains use their own board to preserve database settings and require
// local publishers for remote delivery. An unavailable board returns retryable
// RESOLVE_ERROR naming the selected database.
IActor* CreateDiscoverer(TLookupPathFunc f, const TString& database, const TActorId& replyTo);

// Prefer a local service when its tenant is the compute database for a serverless request.
// The local route returns LocalNodeId and the compute database in TEvDiscoveryData.
IActor* CreateDiscoverer(TLookupPathFunc f, const TString& database, const TActorId& replyTo,
    const TActorId& preferredLocalService);

bool IsDiscoveryLongPollingEnabled();

// Used to reduce number of requests to Board
IActor* CreateDiscoveryCache(const TString& endpointId = {}, const TMaybe<TActorId>& nameserviceActorId = {});

}
