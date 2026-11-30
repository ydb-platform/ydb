#pragma once

#include <ydb/core/persqueue/events/events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/actors/core/actorsystem_fwd.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <library/cpp/containers/absl/flat_hash_map.h>
#include <library/cpp/containers/absl/flat_hash_set.h>
#include <util/generic/vector.h>

namespace NKikimr::NPQ::NDescriber {

enum class EEv : ui32 {
    EvDescribeTopicsResponse = InternalEventSpaceBegin(NPQ::NEvents::EServices::DESCRIBER_SERVICE),
    EvDatabaseReadOnlyCheckResult,
    EvEnd
};

struct TEvDatabaseReadOnlyCheckResult : public NActors::TEventLocal<TEvDatabaseReadOnlyCheckResult,
    static_cast<ui32>(EEv::EvDatabaseReadOnlyCheckResult)>
{
    Ydb::StatusIds::StatusCode Status = Ydb::StatusIds::SUCCESS;
    bool ReadOnly = false;
    TString Issue;
};

// Query the owning SchemeShard, rather than a possibly stale proxy cache.
NActors::IActor* CreateDatabaseReadOnlyChecker(const TString& database,
    const NActors::TActorId& owner, ui64 cookie = 0,
    TVector<TString> topics = {}, bool resolvedPaths = false);

enum class EStatus {
    Success,
    NotFound,
    NotTopic,
    Unauthorized,
    UnauthorizedWithDescribeAccess,
    BadRequest,
    UnknownError
};


struct TAccessRights {
    TAccessRights() = default;

    TAccessRights(ui32 access)
        : Access(access)
    {
    }

    TAccessRights(ui32 access, ui32 accessOr)
        : Access(access)
        , AccessOr(accessOr)
    {
    }

   ui32 Access = NACLib::DescribeSchema;
   std::optional<ui32> AccessOr;
};

struct TTopicInfo {
    EStatus Status = EStatus::NotFound;

    // Real topic path. If original topic path is CDC than real path is different.
    TString RealPath;
    bool CdcStream = false;
    TString CdcStreamName;

    ui64 CreateStep = 0;
    bool IsServerless = false;
    bool IsAsyncReplication = false;
    TIntrusiveConstPtr<NSchemeCache::TSchemeCacheNavigate::TPQGroupInfo> Info;
    TIntrusiveConstPtr<NSchemeCache::TSchemeCacheNavigate::TDirEntryInfo> Self;
    TIntrusivePtr<TSecurityObject> SecurityObject;
};

struct TEvDescribeTopicsResponse : public NActors::TEventLocal<TEvDescribeTopicsResponse, static_cast<ui32>(EEv::EvDescribeTopicsResponse)> {

    TEvDescribeTopicsResponse(absl::flat_hash_map<TString, TTopicInfo>&& topics, bool usedSyncVersion)
        : Topics(std::move(topics))
        , UsedSyncVersion(usedSyncVersion)
    {
    }

    // The original topic path (from request) -> TopicInfo
    absl::flat_hash_map<TString, TTopicInfo> Topics;
    bool UsedSyncVersion = false;
};

struct TDescribeSettings {
    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    TAccessRights AccessRights;
    bool ForceSyncVersion = false;
    // Legacy callers opt out; the resolver still checks the global feature flag.
    bool EnableRelativePaths = true;
    // Topic strings are already scheme paths (discovery primary/secondary).
    // Do not run ResolveName, which rewrites legacy paths under LbUserDatabaseRoot.
    bool ResolvedPaths = false;
};

NActors::IActor* CreateDescriberActor(const NActors::TActorId& parent,
                                      const TString& databasePath,
                                      absl::flat_hash_set<TString>&& topicPaths,
                                      const TDescribeSettings& settings = {});

Ydb::StatusIds::StatusCode Convert(const EStatus status);
TString Description(const TString& topicPath, const EStatus status);

} // namespace NKikimr::NPQ::NDescriber
