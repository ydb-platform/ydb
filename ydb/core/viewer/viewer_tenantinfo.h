#pragma once
#include "json_handlers.h"
#include "json_pipe_req.h"
#include "log.h"
#include "viewer.h"
#include "viewer_bridge_storage.h"
#include "viewer_request.h"
#include "viewer_tabletinfo.h"
#include "wb_aggregate.h"
#include "wb_merge.h"
#include <ydb/core/base/memory_stats.h>
#include <ydb/core/base/ticket_parser.h>
#include <ydb/core/blobstorage/base/bridge_events.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_config.h>
#include <ydb/core/mon/audit/audit.h>
#include <ydb/library/ycloud/api/access_service.h>
#include <library/cpp/json/json_reader.h>
#include <util/generic/guid.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/string/strip.h>

namespace NKikimr::NViewer {

using namespace NActors;

NKikimrViewer::EFlag GetViewerFlag(Ydb::Monitoring::StatusFlag::Status flag);

class TJsonTenantInfo : public TViewerPipeClient {
    using TThis = TJsonTenantInfo;
    using TBase = TViewerPipeClient;
    using TBase::ReplyAndPassAway;
    using TEvAccessService = NCloud::TEvAccessService;
    using TPDiskId = std::pair<TNodeId, ui32>;
    using TGroupId = ui32;
    using TStoragePoolId = ui64;

    std::optional<TRequestResponse<NConsole::TEvConsole::TEvListTenantsResponse>> ListTenantsResponse;
    std::unordered_map<TString, TRequestResponse<NConsole::TEvConsole::TEvGetTenantStatusResponse>> TenantStatusResponses;
    std::unordered_map<TString, TRequestResponse<TEvTxProxySchemeCache::TEvNavigateKeySetResult>> NavigateKeySetResult;
    std::unordered_map<TString, TRequestResponse<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>> DescribeSchemeResult;
    std::unordered_map<TTabletId, std::vector<TString>> DescribesBySchemeShard;
    std::unordered_map<TTabletId, TRequestResponse<TEvHive::TEvResponseHiveDomainStats>> HiveDomainStats;
    std::unordered_map<TNodeId, TRequestResponse<TEvWhiteboard::TEvSystemStateResponse>> SystemStateResponse;
    std::unordered_map<TNodeId, TRequestResponse<TEvWhiteboard::TEvTabletStateResponse>> TabletStateResponse;
    std::unordered_map<TNodeId, TRequestResponse<TEvViewer::TEvViewerResponse>> OffloadedSystemStateResponse;
    std::unordered_map<TNodeId, TRequestResponse<TEvViewer::TEvViewerResponse>> OffloadedTabletStateResponse;
    std::unordered_map<TNodeId, TRequestResponse<NHealthCheck::TEvSelfCheckResultProto>> SelfCheckResults;
    std::unordered_map<TString, TRequestResponse<TEvStateStorage::TEvBoardInfo>> MetadataCacheEndpointsLookup;
    std::optional<TRequestResponse<NSysView::TEvSysView::TEvGetPDisksResponse>> PDisksResponse;
    std::optional<TRequestResponse<NSysView::TEvSysView::TEvGetVSlotsResponse>> VSlotsResponse;
    std::optional<TRequestResponse<NSysView::TEvSysView::TEvGetGroupsResponse>> GroupsResponse;
    std::optional<TRequestResponse<NSysView::TEvSysView::TEvGetStoragePoolsResponse>> PoolsResponse;
    std::optional<TRequestResponse<TEvBlobStorage::TEvControllerQueryBridgeStorageResult>> BridgeStorageResponse;
    THashMap<TPathId, TRequestResponse<TEvTxProxySchemeCache::TEvNavigateKeySetResult>> BridgeResourceNavigateResults;
    TVector<TPathId> BridgeResourceNavigateKeys;
    static constexpr ui64 BridgeResourceNavigateCookie = ui64(1) << 63;

    THashMap<TString, NKikimrViewer::TTenant> TenantByPath;
    THashMap<TPathId, NKikimrViewer::TTenant> TenantBySubDomainKey;
    THashMap<TString, NKikimrViewer::EFlag> HcOverallByTenantPath;
    THashSet<TNodeId> Subscribers;
    THashSet<TNodeId> WhiteboardNodesRequested;
    THashSet<TString> OffloadTenantsRequested;
    THashSet<TString> MetadataCacheRequested;
    THashMap<TNodeId, TString> NodeIdsToTenant; // for tablet info
    TString User;
    TString DomainPath;
    bool Tablets = false;
    bool SystemTablets = false;
    bool Storage = false;
    bool MemoryStats = false;
    bool Nodes = false;
    bool Users = false;
    bool OffloadMerge = false;
    bool MetadataCache = true;
    bool ShowAllDatabases = false;
    THashMap<TString, std::vector<TNodeId>> TenantNodes;
    TTabletId RootHiveId = 0;
    TTabletId RootSchemeShardId = 0;
    TString RootId; // id of root domain (tenant)
    NKikimrViewer::TTenantInfo Result;

    static constexpr size_t MaxDatabases = 1000;
    static constexpr auto MetadataPermission = "ydb.schemas.getMetadata";
    static constexpr auto DatabaseResourceType = "ydb.database";
    static constexpr auto FolderResourceType = "resource-manager.folder";
    THashMap<std::pair<TString, TString>, size_t> DatabaseIndex;
    std::vector<TString> DatabaseIds;

    struct TStorageQuota {
        uint64 SoftQuota = 0;
        uint64 HardQuota = 0;
    };

public:
    TJsonTenantInfo(IViewer* viewer, NHttp::TEvHttpProxy::TEvHttpIncomingRequest::TPtr& ev)
        : TBase(viewer, ev)
    {
        if (Database.empty()) {
            Database = Params.Get("path");
        }
    }

    TString GetLogPrefix() {
        static TString prefix = "json/tenantinfo ";
        return prefix;
    }

    TString GetDomainId(TPathId pathId) {
        if (RootSchemeShardId == pathId.OwnerId) {
            return TStringBuilder() << pathId.LocalPathId;
        }
        return TStringBuilder() << pathId.OwnerId << '-' << pathId.LocalPathId;
    }

    bool IsValidTenant(const TString& path) {
        return Database.empty() || Database == path;
    }

    bool IsFilterByOwner() {
        return !User.empty();
    }

    bool IsValidOwner(const std::unordered_set<TString>& users) {
        return !IsFilterByOwner() || users.count(User) != 0;
    }

    void RequestMetadataCacheHealthCheck(const TString& path) {
        if (AppData()->FeatureFlags.GetEnableDbMetadataCache() && MetadataCache && MetadataCacheEndpointsLookup.count(path) == 0) {
            MetadataCacheEndpointsLookup[path] = MakeRequestStateStorageMetadataCacheEndpointsLookup(path);
        }
    }

    TRequestResponse<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult> MakeRequestSchemeShardDescribe(TTabletId schemeShardId, const TString& path) {
        NKikimrSchemeOp::TDescribeOptions options;
        options.SetReturnPartitioningInfo(false);
        options.SetReturnPartitionConfig(false);
        options.SetReturnChildren(false);
        options.SetReturnRangeKey(false);
        return TBase::MakeRequestSchemeShardDescribe(schemeShardId, path, options);
    }

private:
    THolder<TEvAccessService::TEvBulkAuthorizeRequest> MakeAccessRequest(TStringBuf subjectToken) {
        // TViewerPipeClient populates PostData only for application/json.
        auto postData = std::move(PostData);
        if (!postData.IsDefined() && !NJson::ReadJsonTree(HttpEvent->Get()->Request->Body, &postData)) {
            return {};
        }
        const auto& databases = postData["databases"].GetArray();
        if (databases.empty() || databases.size() > MaxDatabases) {
            return {};
        }

        auto request = MakeHolder<TEvAccessService::TEvBulkAuthorizeRequest>();
        request->Request.set_iam_token(TString(subjectToken));
        request->Request.set_result_filter(yandex::cloud::priv::accessservice::v2::BulkAuthorizeRequest::ALL_FAILED);
        auto* actions = request->Request.mutable_actions();
        DatabaseIds.reserve(databases.size());
        for (const auto& database : databases) {
            const auto& databaseId = database["database_id"].GetString();
            const auto& folderId = database["folder_id"].GetString();
            if (StripString(databaseId).empty() || StripString(folderId).empty()) {
                return {};
            }
            if (!DatabaseIndex.emplace(std::make_pair(databaseId, folderId), DatabaseIds.size()).second) {
                continue;
            }
            DatabaseIds.push_back(databaseId);
            auto* action = actions->add_items();
            action->set_permission(MetadataPermission);
            auto* db = action->add_resource_path();
            db->set_type(DatabaseResourceType);
            db->set_id(databaseId);
            auto* folder = action->add_resource_path();
            folder->set_type(FolderResourceType);
            folder->set_id(folderId);
        }
        return request;
    }

    std::optional<NJson::TJsonValue> MakeAccessResponse(const TEvAccessService::TEvBulkAuthorizeResponse& result) {
        const auto& response = result.Response;
        if (!result.Status.Ok() || response.has_unauthenticated_error()) {
            return std::nullopt;
        }

        // ALL_FAILED returns only denials, in no particular order. A denial
        // that cannot be matched to a requested resource invalidates the batch.
        for (const auto& denial : response.results().items()) {
            if (!denial.has_permission_denied_error() || denial.permission() != MetadataPermission
                || denial.resource_path_size() < 2 || denial.resource_path(0).type() != DatabaseResourceType
                || denial.resource_path(1).type() != FolderResourceType) {
                return std::nullopt;
            }
            auto it = DatabaseIndex.find(std::make_pair(denial.resource_path(0).id(), denial.resource_path(1).id()));
            if (it == DatabaseIndex.end()) {
                return std::nullopt;
            }
            DatabaseIds[it->second].clear();
            DatabaseIndex.erase(it);
        }
        if (!DatabaseIndex.empty() && response.subject().user_account().id().empty()
            && response.subject().service_account().id().empty()) {
            return std::nullopt;
        }

        NJson::TJsonValue json;
        auto& allowed = json["allowed_database_ids"];
        allowed.SetType(NJson::JSON_ARRAY);
        THashSet<TString> emitted;
        for (const auto& id : DatabaseIds) {
            if (!id.empty() && emitted.insert(id).second) {
                allowed.AppendValue(id);
            }
        }
        return json;
    }

    void ReplyAccessError(TStringBuf status, TStringBuf reason, TStringBuf body = {}) {
        Error = reason;
        auto response = HttpEvent->Get()->Request->CreateResponse(status, reason, "text/plain", body);
        Send(HttpEvent->Sender, new NHttp::TEvHttpProxy::TEvHttpOutgoingResponse(std::move(response)));
        PassAway();
    }

    void CheckDatabaseAccess() {
        const auto& http = *HttpEvent->Get()->Request;
        const NHttp::THeaders headers(http.Headers);
        auto authorization = headers.Get("Authorization");
        if (authorization.empty()) {
            return ReplyAccessError("401", "Unauthorized");
        }
        if (!authorization.SkipPrefix("Bearer ") || StripString(authorization).empty()
            || HttpEvent->Get()->UserToken.empty() || !Viewer->CheckViewerAllowedSIDs(GetRequest())) {
            return ReplyAccessError("403", "Forbidden");
        }
        const auto subjectToken = StripString(headers.Get("X-YaCloud-SubjectToken"));
        if (subjectToken.empty() || subjectToken.find_first_of(" \t") != TStringBuf::npos) {
            return ReplyAndPassAway(GetHTTPBADREQUEST("text/plain", "Expected X-YaCloud-SubjectToken without Bearer"));
        }

        auto request = MakeAccessRequest(subjectToken);
        if (!request) {
            return ReplyAndPassAway(GetHTTPBADREQUEST("text/plain", "Expected 1 to 1000 databases with database_id and folder_id"));
        }
        request->RequestId = headers.Get("X-Request-Id");
        if (request->RequestId.empty()) {
            request->RequestId = CreateGuidAsString();
        }
        request->PeerName = NMonitoring::NAudit::ExtractRemoteAddress(&http);
        Send(HttpEvent->Sender, new NHttp::TEvHttpProxy::TEvSubscribeForCancel(), IEventHandle::FlagTrackDelivery);
        Send(MakeTicketParserID(), request.Release(), IEventHandle::FlagTrackDelivery);
        Become(&TThis::StateCheckingAccess, TDuration::Seconds(10), new TEvents::TEvWakeup());
    }

    STATEFN(StateCheckingAccess) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvAccessService::TEvBulkAuthorizeResponse, Handle);
            hFunc(TEvents::TEvUndelivered, HandleAccessUndelivered);
            cFunc(TEvents::TSystem::Wakeup, HandleAccessTimeout);
            default:
                return TBase::StateWork(ev);
        }
    }

    void Handle(TEvAccessService::TEvBulkAuthorizeResponse::TPtr& ev) {
        if (ev->Get()->Status.GRpcStatusCode == grpc::StatusCode::DEADLINE_EXCEEDED) {
            return HandleAccessTimeout();
        }
        auto response = MakeAccessResponse(*ev->Get());
        if (!response) {
            return ReplyAccessError("502", "Bad Gateway", "IAM authorization failed");
        }
        ReplyAndPassAway(GetHTTPOKJSON(*response));
    }

    void HandleAccessUndelivered(TEvents::TEvUndelivered::TPtr& ev) {
        if (ev->Get()->SourceType == TEvAccessService::EvBulkAuthorizeRequest) {
            return ReplyAccessError("502", "Bad Gateway", "IAM authorization failed");
        }
        TBase::Undelivered(ev);
    }

    void HandleAccessTimeout() {
        ReplyAndPassAway(GetHTTPGATEWAYTIMEOUT("text/plain", "IAM authorization timed out"));
    }

public:
    void Bootstrap() override {
        const auto& http = *HttpEvent->Get()->Request;
        if (http.Method == "POST") {
            // A batch can span several databases. Never redirect it to a single database.
            return CheckDatabaseAccess();
        }
        // Database also accepts tenant and path, but database-only callers must specify database explicitly.
        if (AppData()->FeatureFlags.GetEnableExtraSidsControlForHttpViewer() && IsStrictDatabaseOnlyRequest()
            && TCgiParameters(http.URL.After('?')).Get("database").empty()) {
            return ReplyAndPassAway(GetHTTPBADREQUEST("text/plain",
                TStringBuilder() << "`database` is required for " << http.GetURI()));
        }
        if (NeedToRedirect()) {
            return;
        }
        Followers = false;
        Metrics = true;
        Tablets = FromStringWithDefault<bool>(Params.Get("tablets"), Tablets);
        SystemTablets = FromStringWithDefault<bool>(Params.Get("system_tablets"), Tablets); // Tablets here is by design
        Storage = FromStringWithDefault<bool>(Params.Get("storage"), Storage);
        MemoryStats = FromStringWithDefault<bool>(Params.Get("memory"), MemoryStats);
        Nodes = FromStringWithDefault<bool>(Params.Get("nodes"), Nodes);
        Users = FromStringWithDefault<bool>(Params.Get("users"), Users);
        User = Params.Get("user");
        OffloadMerge = FromStringWithDefault<bool>(Params.Get("offload_merge"), OffloadMerge);
        MetadataCache = FromStringWithDefault<bool>(Params.Get("metadata_cache"), MetadataCache);
        ShowAllDatabases = FromStringWithDefault<bool>(Params.Get("show_all_databases"), ShowAllDatabases);
        if (ShowAllDatabases && IsStrictDatabaseOnlyRequest()) {
            YDB_LOG_NOTICE_COMP(NKikimrServices::VIEWER, "Access denied: `show_all_databases` is not allowed for database-scoped access",
                {"logPrefix", GetLogPrefix()},
                {"user", GetUserSID()},
                {"database", Database});
            ReplyAndPassAway(
                GETHTTPACCESSDENIED("text/plain", "`show_all_databases` is not allowed for database-scoped access"),
                "Access denied");
            return;
        }

        TIntrusivePtr<TDomainsInfo> domains = AppData()->DomainsInfo;
        auto* domain = domains->GetDomain();
        DomainPath = "/" + domain->Name;
        RootSchemeShardId = domain->SchemeRoot;
        TPathId rootPathId(domain->SchemeRoot, 1);
        RootId = GetDomainId(rootPathId);
        RootHiveId = domains->GetHive();

        if (Database.empty()) {
            ListTenantsResponse = MakeRequestConsoleListTenants();
            NavigateKeySetResult[DomainPath] = MakeRequestSchemeCacheNavigate(DomainPath);
        } else {
            NavigateKeySetResult[Database] = MakeRequestSchemeCacheNavigate(Database);
        }

        HiveDomainStats[RootHiveId] = MakeRequestHiveDomainStats(RootHiveId);
        if (AppData()->BridgeModeEnabled) {
            if (Database.empty()) {
                RequestBridgeStorage();
            } else if (Database != DomainPath) {
                PoolsResponse = MakeCachedRequestBSControllerPools();
            }
        }
        if (Storage) {
            DescribeSchemeResult[DomainPath] = MakeRequestSchemeShardDescribe(RootSchemeShardId, DomainPath);
            DescribesBySchemeShard[RootSchemeShardId].emplace_back(DomainPath);
            PDisksResponse = MakeCachedRequestBSControllerPDisks();
            VSlotsResponse = MakeCachedRequestBSControllerVSlots();
            GroupsResponse = MakeCachedRequestBSControllerGroups();
            if (!PoolsResponse) {
                PoolsResponse = MakeCachedRequestBSControllerPools();
            }
        }

        Become(&TThis::StateCollectingInfo, Timeout, new TEvents::TEvWakeup());
    }

    void Handle(NSysView::TEvSysView::TEvGetPDisksResponse::TPtr& ev) {
        if (PDisksResponse->Set(std::move(ev))) {
            RequestDone();
        }
    }

    void Handle(NSysView::TEvSysView::TEvGetVSlotsResponse::TPtr& ev) {
        if (VSlotsResponse->Set(std::move(ev))) {
            RequestDone();
        }
    }

    void Handle(NSysView::TEvSysView::TEvGetGroupsResponse::TPtr& ev) {
        if (GroupsResponse->Set(std::move(ev))) {
            RequestDone();
        }
    }

    void Handle(NSysView::TEvSysView::TEvGetStoragePoolsResponse::TPtr& ev) {
        if (PoolsResponse->Set(std::move(ev))) {
            MaybeRequestBridgeStorage();
            RequestDone();
        }
    }

    void Handle(TEvBlobStorage::TEvControllerQueryBridgeStorageResult::TPtr& ev) {
        if (BridgeStorageResponse && BridgeStorageResponse->Set(std::move(ev))) {
            RequestDone();
        }
    }

    void PassAway() override {
        for (const TNodeId nodeId : Subscribers) {
            if (nodeId != SelfId().NodeId()) {
                Send(TActivationContext::InterconnectProxy(nodeId), new TEvents::TEvUnsubscribe());
            }
        }
        TBase::PassAway();
    }

    STATEFN(StateCollectingInfo) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NConsole::TEvConsole::TEvListTenantsResponse, Handle);
            hFunc(NConsole::TEvConsole::TEvGetTenantStatusResponse, Handle);
            hFunc(TEvHive::TEvResponseHiveDomainStats, Handle);
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(TEvWhiteboard::TEvSystemStateResponse, Handle);
            hFunc(TEvWhiteboard::TEvTabletStateResponse, Handle);
            hFunc(TEvViewer::TEvViewerResponse, Handle);
            hFunc(TEvents::TEvUndelivered, Undelivered);
            hFunc(TEvInterconnect::TEvNodeDisconnected, Disconnected);
            hFunc(TEvTabletPipe::TEvClientConnected, Handle);
            hFunc(TEvStateStorage::TEvBoardInfo, Handle);
            hFunc(NHealthCheck::TEvSelfCheckResultProto, Handle);
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            hFunc(NSysView::TEvSysView::TEvGetPDisksResponse, Handle);
            hFunc(NSysView::TEvSysView::TEvGetVSlotsResponse, Handle);
            hFunc(NSysView::TEvSysView::TEvGetGroupsResponse, Handle);
            hFunc(NSysView::TEvSysView::TEvGetStoragePoolsResponse, Handle);
            hFunc(TEvBlobStorage::TEvControllerQueryBridgeStorageResult, Handle);
            cFunc(TEvents::TSystem::Wakeup, HandleTimeout);
            default:
                return TBase::StateWork(ev);
        }
    }

    bool OnBscError(const TString& error) {
        bool result = false;
        if (PDisksResponse && PDisksResponse->Error(error)) {
            result = true;
        }
        if (VSlotsResponse && VSlotsResponse->Error(error)) {
            result = true;
        }
        if (GroupsResponse && GroupsResponse->Error(error)) {
            result = true;
        }
        if (PoolsResponse && PoolsResponse->Error(error)) {
            result = true;
        }
        if (BridgeStorageResponse && BridgeStorageResponse->Error(error)) {
            result = true;
        }
        return result;
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
        if (ev->Get()->Status != NKikimrProto::OK) {
            TString error = TStringBuilder() << "Failed to establish pipe: " << NKikimrProto::EReplyStatus_Name(ev->Get()->Status);
            if (ev->Get()->TabletId == GetBSControllerId()) {
                OnBscError(error);
            }
            if (ev->Get()->TabletId == GetConsoleId()) {
                if (ListTenantsResponse) {
                    ListTenantsResponse->Error(error);
                }
                for (auto& [path, response] : TenantStatusResponses) {
                    response.Error(error);
                }
            }
            {
                auto it = HiveDomainStats.find(ev->Get()->TabletId);
                if (it != HiveDomainStats.end()) {
                    it->second.Error(error);
                }
            }
            auto itDescribes = DescribesBySchemeShard.find(ev->Get()->TabletId);
            if (itDescribes != DescribesBySchemeShard.end()) {
                for (const TString& path : itDescribes->second) {
                    DescribeSchemeResult[path].Error(error);
                }
            }
        }
        TBase::Handle(ev); // all RequestDone() are handled by base handler
    }

    void Handle(NConsole::TEvConsole::TEvListTenantsResponse::TPtr& ev) {
        if (ListTenantsResponse->Set(std::move(ev))) {
            Ydb::Cms::ListDatabasesResult listTenantsResult;
            ListTenantsResponse->Get()->Record.GetResponse().operation().result().UnpackTo(&listTenantsResult);
            for (const TString& path : listTenantsResult.paths()) {
                NavigateKeySetResult[path] = MakeRequestSchemeCacheNavigate(path);
            }
            RequestDone();
        }
    }

    void Handle(NConsole::TEvConsole::TEvGetTenantStatusResponse::TPtr& ev) {
        Ydb::Cms::GetDatabaseStatusResult getTenantStatusResult;
        ev->Get()->Record.GetResponse().operation().result().UnpackTo(&getTenantStatusResult);
        TString path = getTenantStatusResult.path();
        if (TenantStatusResponses[path].Set(std::move(ev))) {
            NKikimrViewer::TTenant& tenant = TenantByPath[path];
            tenant.SetName(path);
            tenant.SetState(getTenantStatusResult.state());
            if (getTenantStatusResult.has_required_shared_resources()) {
                tenant.SetType(NKikimrViewer::Shared);
                if (NavigateKeySetResult.count(path) == 0) {
                    NavigateKeySetResult[path] = MakeRequestSchemeCacheNavigate(path);
                }
            }
            if (getTenantStatusResult.has_serverless_resources()) {
                tenant.SetType(NKikimrViewer::Serverless);
                TString sharedPath = getTenantStatusResult.serverless_resources().shared_database_path();
                if (NavigateKeySetResult.count(sharedPath) == 0) {
                    NavigateKeySetResult[sharedPath] = MakeRequestSchemeCacheNavigate(sharedPath);
                }
            }
            for (const Ydb::Cms::StorageUnits& unit : getTenantStatusResult.allocated_resources().storage_units()) {
                NKikimrViewer::TTenantResource& resource = *tenant.MutableResources()->AddAllocated();
                resource.SetType("storage");
                resource.SetKind(unit.unit_kind());
                resource.SetCount(unit.count());
            }
            for (const Ydb::Cms::StorageUnits& unit : getTenantStatusResult.required_resources().storage_units()) {
                NKikimrViewer::TTenantResource& resource = *tenant.MutableResources()->AddRequired();
                resource.SetType("storage");
                resource.SetKind(unit.unit_kind());
                resource.SetCount(unit.count());
            }
            for (const Ydb::Cms::ComputationalUnits& unit : getTenantStatusResult.allocated_resources().computational_units()) {
                NKikimrViewer::TTenantResource& resource = *tenant.MutableResources()->AddAllocated();
                resource.SetType("compute");
                resource.SetZone(unit.availability_zone());
                resource.SetKind(unit.unit_kind());
                resource.SetCount(unit.count());
            }
            for (const Ydb::Cms::ComputationalUnits& unit : getTenantStatusResult.required_resources().computational_units()) {
                NKikimrViewer::TTenantResource& resource = *tenant.MutableResources()->AddRequired();
                resource.SetType("compute");
                resource.SetZone(unit.availability_zone());
                resource.SetKind(unit.unit_kind());
                resource.SetCount(unit.count());
            }
            Ydb::Cms::DatabaseQuotas& quotas = *tenant.MutableDatabaseQuotas();
            quotas.MergeFrom(getTenantStatusResult.database_quotas());

            RequestDone();
        }
    }

    void InitSystemStateRequest(NKikimrWhiteboard::TEvSystemStateRequest& request) {
        request.MutableFieldsRequired()->CopyFrom(GetDefaultWhiteboardFields<NKikimrWhiteboard::TSystemStateInfo>());
        request.AddFieldsRequired(NKikimrWhiteboard::TSystemStateInfo::kCoresUsedFieldNumber);
        request.AddFieldsRequired(NKikimrWhiteboard::TSystemStateInfo::kCoresTotalFieldNumber);
        if (MemoryStats) {
            request.AddFieldsRequired(NKikimrWhiteboard::TSystemStateInfo::kMemoryStatsFieldNumber);
        }
        request.AddFieldsRequired(NKikimrWhiteboard::TSystemStateInfo::kNetworkUtilizationFieldNumber);
        request.AddFieldsRequired(NKikimrWhiteboard::TSystemStateInfo::kNetworkWriteThroughputFieldNumber);
        request.AddFieldsRequired(NKikimrWhiteboard::TSystemStateInfo::kRealNumberOfCpusFieldNumber);
        request.AddFieldsRequired(NKikimrWhiteboard::TSystemStateInfo::kGrpcRequestBytesFieldNumber);
        request.AddFieldsRequired(NKikimrWhiteboard::TSystemStateInfo::kGrpcResponseBytesFieldNumber);
    }

    void SendWhiteboardSystemStateRequest(const TNodeId nodeId) {
        Subscribers.insert(nodeId);
        if (SystemStateResponse.count(nodeId) == 0) {
            auto request = std::make_unique<NNodeWhiteboard::TEvWhiteboard::TEvSystemStateRequest>();
            InitSystemStateRequest(request->Record);
            SystemStateResponse.emplace(nodeId, MakeWhiteboardRequest(nodeId, request.release()));
        }
    }

    void SendWhiteboardTabletStateRequest(const TNodeId nodeId) {
        Subscribers.insert(nodeId);
        if (TabletStateResponse.count(nodeId) == 0) {
            auto request = std::make_unique<NNodeWhiteboard::TEvWhiteboard::TEvTabletStateRequest>();
            request->Record.SetFormat("packed5");
            TabletStateResponse.emplace(nodeId, MakeWhiteboardRequest(nodeId, request.release()));
        }
    }

    void SendWhiteboardRequests(const TNodeId nodeId) {
        if (WhiteboardNodesRequested.insert(nodeId).second) {
            SendWhiteboardSystemStateRequest(nodeId);
            if (Tablets) {
                SendWhiteboardTabletStateRequest(nodeId);
            }
        }
    }

    void SendOffloadRequests(const TString& tenantId) {
        std::vector<TNodeId>& nodesIds = TenantNodes[tenantId];
        if (!nodesIds.empty() && OffloadTenantsRequested.insert(tenantId).second) {
            ui64 hash = std::hash<TString>()(Event->Get()->Request.GetRemoteAddr());
            auto itPos = std::next(nodesIds.begin(), hash % nodesIds.size());
            std::nth_element(nodesIds.begin(), itPos, nodesIds.end());
            TNodeId nodeId = *itPos;
            Subscribers.insert(nodeId);
            THolder<TEvViewer::TEvViewerRequest> sysRequest = MakeHolder<TEvViewer::TEvViewerRequest>();
            InitSystemStateRequest(*sysRequest->Record.MutableSystemRequest());
            sysRequest->Record.SetTimeout(Timeout.MilliSeconds() / 3);
            for (auto nodeId : nodesIds) {
                sysRequest->Record.MutableLocation()->AddNodeId(nodeId);
            }
            OffloadedSystemStateResponse[nodeId] = MakeRequestViewer(nodeId, sysRequest.Release(), IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession);

            if (Tablets) {
                THolder<TEvViewer::TEvViewerRequest> tblRequest = MakeHolder<TEvViewer::TEvViewerRequest>();
                tblRequest->Record.MutableTabletRequest()->SetFormat("packed5");
                tblRequest->Record.SetTimeout(Timeout.MilliSeconds() / 3);
                for (auto nodeId : nodesIds) {
                    tblRequest->Record.MutableLocation()->AddNodeId(nodeId);
                }
                OffloadedTabletStateResponse[nodeId] = MakeRequestViewer(nodeId, tblRequest.Release(), IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession);
            }
        }
    }

    void Handle(TEvHive::TEvResponseHiveDomainStats::TPtr& ev) {
        auto& response = HiveDomainStats[ev->Cookie];
        if (response.Set(std::move(ev))) {
            for (const NKikimrHive::THiveDomainStats& hiveStat : response.Get()->Record.GetDomainStats()) {
                TPathId subDomainKey({hiveStat.GetShardId(), hiveStat.GetPathId()});
                auto itTenant = TenantBySubDomainKey.find(subDomainKey);
                if (itTenant == TenantBySubDomainKey.end()) {
                    continue;
                }
                NKikimrViewer::TTenant& tenant = itTenant->second;
                TString tenantId = GetDomainId({hiveStat.GetShardId(), hiveStat.GetPathId()});
                tenant.SetId(tenantId);
                if (ev->Cookie != RootHiveId || tenant.GetId() == RootId) {
                    if (!tenant.HasMetrics()) {
                        tenant.MutableMetrics()->CopyFrom(hiveStat.GetMetrics());
                    }
                    if (tenant.StateStatsSize() == 0) {
                        tenant.MutableStateStats()->CopyFrom(hiveStat.GetStateStats());
                    }
                    if (tenant.NodeIdsSize() == 0) {
                        tenant.MutableNodeIds()->CopyFrom(hiveStat.GetNodeIds());
                    }
                    if (tenant.GetAliveNodes() == 0) {
                        tenant.SetAliveNodes(hiveStat.GetAliveNodes());
                    }
                }

                std::vector<TNodeId> nodesIds;
                nodesIds.reserve(hiveStat.NodeIdsSize());
                for (auto nodeId : hiveStat.GetNodeIds()) {
                    nodesIds.push_back(nodeId);
                    NodeIdsToTenant.insert({nodeId, tenantId});
                }
                TenantNodes[tenantId] = nodesIds;

                if (Database.empty() || Database == tenant.GetName()) {
                    if (OffloadMerge) {
                        SendOffloadRequests(tenantId);
                    } else {
                        for (TNodeId nodeId : hiveStat.GetNodeIds()) {
                            SendWhiteboardRequests(nodeId);
                        }
                    }
                }
            }

            RequestDone();
        }
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        if (ev->Cookie >= BridgeResourceNavigateCookie) {
            const ui64 index = ev->Cookie - BridgeResourceNavigateCookie;
            if (index < BridgeResourceNavigateKeys.size()) {
                auto& response = BridgeResourceNavigateResults.at(BridgeResourceNavigateKeys[index]);
                if (response.Set(std::move(ev))) {
                    RequestDone();
                }
            }
            return;
        }
        TString path = GetPath(ev);
        auto& result(NavigateKeySetResult[path]);
        if (result.Set(std::move(ev))) {
            if (result.IsOk()) {
                auto domainInfo = result.Get()->Request->ResultSet.begin()->DomainInfo;
                TTabletId hiveId = domainInfo->Params.GetHive();
                // a subdomain without its own schemeshard is described by the schemeshard that owns its path
                TTabletId schemeShardId = domainInfo->ExtractSchemeShard();
                if (hiveId) {
                    if (HiveDomainStats.count(hiveId) == 0) {
                        HiveDomainStats[hiveId] = MakeRequestHiveDomainStats(hiveId);
                    }
                }
                if (Storage) {
                    if (schemeShardId && DescribeSchemeResult.count(path) == 0) {
                        DescribeSchemeResult[path] = MakeRequestSchemeShardDescribe(schemeShardId, path);
                        DescribesBySchemeShard[schemeShardId].emplace_back(path);
                    }
                }
                NKikimrViewer::TTenant& tenant = TenantBySubDomainKey[domainInfo->DomainKey];
                if (domainInfo->ResourcesDomainKey != domainInfo->DomainKey) {
                    tenant.SetType(NKikimrViewer::Serverless);
                    tenant.SetResourceId(GetDomainId(domainInfo->ResourcesDomainKey));
                    if (AppData()->BridgeModeEnabled && Database.empty() && domainInfo->ResourcesDomainKey &&
                            !BridgeResourceNavigateResults.contains(domainInfo->ResourcesDomainKey)) {
                        const auto cookie = BridgeResourceNavigateCookie + BridgeResourceNavigateKeys.size();
                        BridgeResourceNavigateKeys.push_back(domainInfo->ResourcesDomainKey);
                        BridgeResourceNavigateResults.emplace(domainInfo->ResourcesDomainKey,
                            MakeRequestSchemeCacheNavigateWithoutToken(domainInfo->ResourcesDomainKey, cookie));
                    }
                } else {
                    RequestMetadataCacheHealthCheck(path);
                }
                TString id = GetDomainId(domainInfo->DomainKey);
                tenant.SetId(id);
                tenant.SetName(path);
                if (id == RootId) {
                    tenant.SetState(Ydb::Cms::GetDatabaseStatusResult::RUNNING);
                    tenant.SetType(NKikimrViewer::Domain);
                } else {
                    TenantStatusResponses[path] = MakeRequestConsoleGetTenantStatus(path);
                    if (tenant.GetType() == NKikimrViewer::UnknownTenantType) {
                        tenant.SetType(NKikimrViewer::Dedicated);
                    }
                }
            } else {
                if (ShowAllDatabases) {
                    NKikimrViewer::TTenant& tenant = TenantByPath[path];
                    tenant.SetName(path);
                    TenantStatusResponses[path] = MakeRequestConsoleGetTenantStatus(path);
                }
            }
            MaybeRequestBridgeStorage();
            RequestDone();
        }
    }

    void Handle(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        TString path = ev->Get()->GetRecord().GetPath();
        if (DescribeSchemeResult[path].Set(std::move(ev))) {
            RequestDone();
        }
    }

    void Handle(NNodeWhiteboard::TEvWhiteboard::TEvSystemStateResponse::TPtr& ev) {
        ui32 nodeId = ev.Get()->Cookie;
        if (SystemStateResponse[nodeId].Set(std::move(ev))) {
            RequestDone();
        }
    }

    void Handle(NNodeWhiteboard::TEvWhiteboard::TEvTabletStateResponse::TPtr& ev) {
        ui32 nodeId = ev.Get()->Cookie;
        if (TabletStateResponse[nodeId].Set(std::move(ev))) {
            RequestDone();
        }
    }

    static NKikimrViewer::EFlag GetDatabaseStatusFromSelfCheck(const Ydb::Monitoring::SelfCheckResult& result) {
        switch (result.self_check_result()) {
            case Ydb::Monitoring::SelfCheck::GOOD:
                return NKikimrViewer::EFlag::Green;
            case Ydb::Monitoring::SelfCheck::DEGRADED:
                return NKikimrViewer::EFlag::Yellow;
            case Ydb::Monitoring::SelfCheck::MAINTENANCE_REQUIRED:
                return NKikimrViewer::EFlag::Red;
            case Ydb::Monitoring::SelfCheck::EMERGENCY:
                return NKikimrViewer::EFlag::Red;
            default:
                return NKikimrViewer::EFlag::Grey;
        }
    }

    void Handle(NHealthCheck::TEvSelfCheckResultProto::TPtr& ev) {
        TNodeId nodeId = ev->Cookie;
        auto& selfCheckResult(SelfCheckResults[nodeId]);
        if (selfCheckResult.Set(std::move(ev))) {
            auto& result(selfCheckResult.Get()->Record);
            auto status = GetDatabaseStatusFromSelfCheck(result);
            if (status != NKikimrViewer::EFlag::Grey && result.database_status_size() == 1) {
                HcOverallByTenantPath.emplace(result.database_status(0).name(), status);
            }
            RequestDone();
        }
    }

    static TString GetDatabaseFromEndpointsBoardPath(const TString& path) {
        TStringBuf db(path);
        db.SkipPrefix("metadatacache+");
        return TString(db);
    }

    void Handle(TEvStateStorage::TEvBoardInfo::TPtr& ev) {
        TString path = GetDatabaseFromEndpointsBoardPath(ev->Get()->Path);
        auto& result(MetadataCacheEndpointsLookup[path]);
        if (result.Set(std::move(ev))) {
            if (result.IsOk()) {
                auto activeNode = TDatabaseMetadataCache::PickActiveNode(result->InfoEntries);
                if (activeNode) {
                    Subscribers.insert(activeNode);
                    std::optional<TActorId> cache = MakeDatabaseMetadataCacheId(activeNode);
                    if (MetadataCacheRequested.insert(path).second) {
                        if (SelfCheckResults.count(activeNode) == 0) {
                            SelfCheckResults[activeNode] = MakeRequest<NHealthCheck::TEvSelfCheckResultProto>(*cache, new NHealthCheck::TEvSelfCheckRequestProto,
                                IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession, activeNode);
                            if (SelfCheckResults[activeNode].Span) {
                                SelfCheckResults[activeNode].Span.Attribute("path", path);
                                SelfCheckResults[activeNode].Span.Attribute("target_node_id", activeNode);
                            }
                        }
                    }
                }
            }
            RequestDone();
        }
    }

    void Handle(TEvViewer::TEvViewerResponse::TPtr& ev) {
        ui32 nodeId = ev.Get()->Cookie;
        auto tenantId = NodeIdsToTenant[nodeId];
        switch (ev->Get()->Record.GetResponseCase()) {
            case NKikimrViewer::TEvViewerResponse::kTabletResponse:
                if (OffloadedTabletStateResponse[nodeId].Set(std::move(ev))) {
                    RequestDone();
                }
                break;
            case NKikimrViewer::TEvViewerResponse::kSystemResponse:
                if (OffloadedSystemStateResponse[nodeId].Set(std::move(ev))) {
                    RequestDone();
                }
                break;
            default:
                break;
        }
    }

    template<typename TRequestResponse>
    bool HasUnfinishedRequest(std::unordered_map<TNodeId, TRequestResponse>& responses, TNodeId nodeId) {
        auto itRequest = responses.find(nodeId);
        if (itRequest != responses.end()) {
            return !itRequest->second.IsDone();
        }
        return false;
    }

    template<typename TRequestResponse>
    void ErrorRequest(std::unordered_map<TNodeId, TRequestResponse>& responses, TNodeId nodeId, const TString& error) {
        auto itRequest = responses.find(nodeId);
        if (itRequest != responses.end()) {
            if (itRequest->second.Error(error)) {
                RequestDone();
            }
        }
    }

    void ErrorRequests(TNodeId nodeId, const TString& error) {
        if (HasUnfinishedRequest(OffloadedSystemStateResponse, nodeId)) {
            // fallback
            for (TNodeId nodeId : TenantNodes[NodeIdsToTenant[nodeId]]) {
                SendWhiteboardSystemStateRequest(nodeId);
            }
        }
        if (HasUnfinishedRequest(OffloadedTabletStateResponse, nodeId)) {
            // fallback
            for (TNodeId nodeId : TenantNodes[NodeIdsToTenant[nodeId]]) {
                SendWhiteboardTabletStateRequest(nodeId);
            }
        }
        ErrorRequest(SelfCheckResults, nodeId, error);
        ErrorRequest(SystemStateResponse, nodeId, error);
        ErrorRequest(TabletStateResponse, nodeId, error);
        ErrorRequest(OffloadedSystemStateResponse, nodeId, error);
        ErrorRequest(OffloadedTabletStateResponse, nodeId, error);
    }

    void Undelivered(TEvents::TEvUndelivered::TPtr &ev) {
        ui32 nodeId = ev.Get()->Cookie;
        ErrorRequests(nodeId, "undelivered");
    }

    void Disconnected(TEvInterconnect::TEvNodeDisconnected::TPtr& ev) {
        TNodeId nodeId = ev->Get()->NodeId;
        ErrorRequests(nodeId, "disconnected");
    }

    NKikimrViewer::TStorageUsage::EType GetStorageType(const TString& poolKind) {
        auto kind = to_lower(poolKind);
        if (kind.StartsWith("ssd") || kind.StartsWith("nvme")) {
            return NKikimrViewer::TStorageUsage::SSD;
        }
        if (kind.StartsWith("hdd") || kind.StartsWith("rot")) {
            return NKikimrViewer::TStorageUsage::HDD;
        }
        return NKikimrViewer::TStorageUsage::None;
    }

    NKikimrViewer::TStorageUsage::EType GuessStorageType(const NKikimrSubDomains::TDomainDescription& domainDescription) {
        NKikimrViewer::TStorageUsage::EType type = NKikimrViewer::TStorageUsage::SSD;
        for (const auto& pool : domainDescription.GetStoragePools()) {
            auto poolType = GetStorageType(pool.GetKind());
            if (poolType != NKikimrViewer::TStorageUsage::None) {
                type = poolType;
                break;
            }
        }
        return type;
    }

    std::vector<TString> Problems;

    void AddProblem(const TString& problem) {
        for (const auto& p : Problems) {
            if (p == problem) {
                return;
            }
        }
        Problems.push_back(problem);
    }

    static ui64 GetSlotSize(const NKikimrSysView::TPDiskInfo& pdiskInfo, ui32 groupSizeInUnits) {
        ui64 slotSize = pdiskInfo.GetEnforcedDynamicSlotSize();
        if (!slotSize) {
            slotSize = pdiskInfo.GetExpectedSlotSize();
        }
        if (!slotSize) {
            const ui32 slotCount = pdiskInfo.GetExpectedSlotCount() ? pdiskInfo.GetExpectedSlotCount() : 16;
            slotSize = pdiskInfo.GetTotalSize() / slotCount;
        }
        return TPDiskConfig::GetOwnerQuota(
            slotSize, groupSizeInUnits, pdiskInfo.GetSlotSizeInUnits(), pdiskInfo.GetExpectedSlotSize(),
            pdiskInfo.HasUserChunkPoolSize() ? std::make_optional(pdiskInfo.GetUserChunkPoolSize()) : std::nullopt);
    }

    struct TStoragePoolStats {
        NKikimrViewer::TStorageUsage::EType Kind;
        ui64 Size = 0;
        ui64 Limit = 0;
        ui64 Groups = 0;
    };

    struct TDatabaseStorageStats {
        ui64 Size = 0;
        ui64 Limit = 0;
        ui64 Groups = 0;
    };

    void MaybeRequestBridgeStorage() {
        if (!AppData()->BridgeModeEnabled || Database.empty() || BridgeStorageResponse) {
            return;
        }
        const auto it = NavigateKeySetResult.find(Database);
        if (it == NavigateKeySetResult.end() || !it->second.IsOk()) {
            return;
        }
        const auto& entry = it->second.Get()->Request->ResultSet.front();
        const auto* resource = ResourceNavigateResponse && ResourceNavigateResponse->IsOk()
            ? &ResourceNavigateResponse->Get()->Request->ResultSet.front() : nullptr;
        const auto poolNames = GetBridgeDatabaseStoragePools(entry, resource);
        if (!poolNames) {
            return;
        }
        if (poolNames->empty()) {
            if (Database == DomainPath) {
                RequestBridgeStorage();
            }
            return;
        }
        if (!PoolsResponse) {
            PoolsResponse = MakeCachedRequestBSControllerPools();
        }
        if (!PoolsResponse->IsOk()) {
            return;
        }
        if (const auto pools = FindBridgeDatabasePoolEntries(*poolNames, PoolsResponse->Get()->Record)) {
            RequestBridgeStorage(*pools);
        }
    }

    void RequestBridgeStorage(const THashMap<TString, const NKikimrSysView::TStoragePoolEntry*>& pools = {}) {
        auto request = std::make_unique<TEvBlobStorage::TEvControllerQueryBridgeStorage>();
        auto& query = request->Record;
        query.SetView(NKikimrBridge::TStorageQuery::DATABASES);
        query.SetGroupByStoragePool(true);
        query.SetIncludeSyncMetrics(true);
        query.SetFilterPools(!Database.empty());
        query.SetIncludeStaticStorageMode(Database.empty() || (Database == DomainPath && pools.empty()));
        for (const auto& [_, pool] : pools) {
            auto* id = query.AddStoragePoolIds();
            id->set_box_id(pool->GetKey().GetBoxId());
            id->set_pool_id(pool->GetKey().GetStoragePoolId());
        }
        BridgeStorageResponse = MakeRequestToTablet<TEvBlobStorage::TEvControllerQueryBridgeStorageResult>(
            GetBSControllerId(), request.release());
    }

    static void FillBridgeSync(const TBridgeGroupSyncStats& groups, NKikimrViewer::TBridgeDatabaseSyncInfo& sync) {
        auto& counts = *sync.MutableGroupCountsBySyncStatus();
        counts[NKikimrBridge::ESynchronizationStatus_Name(NKikimrBridge::SYNCED)] = groups.Synced;
        counts[NKikimrBridge::ESynchronizationStatus_Name(NKikimrBridge::SYNCING)] = groups.Syncing;
        counts[NKikimrBridge::ESynchronizationStatus_Name(NKikimrBridge::PENDING)] = groups.Pending;
        counts[NKikimrBridge::ESynchronizationStatus_Name(NKikimrBridge::UNKNOWN)] = groups.Unknown;
        if (groups.BytesRemaining || (groups.Required && groups.Synced == groups.Required && groups.BytesRemainingComplete)) {
            sync.SetBytesRemaining(groups.BytesRemaining.value_or(0));
            sync.SetBytesRemainingComplete(groups.BytesRemainingComplete);
        }
        if (groups.Required && groups.BytesPerSecond) {
            sync.SetBytesPerSecond(*groups.BytesPerSecond);
            if (groups.BytesRemainingComplete && groups.BytesRemaining && *groups.BytesPerSecond) {
                sync.SetSecondsLeft(*groups.BytesRemaining / *groups.BytesPerSecond);
            }
        }
    }

    THashMap<TPathId, TBridgeDatabaseStats> GetBridgeDatabaseStats() const {
        THashMap<TPathId, TBridgeDatabaseStats> stats;
        if (!BridgeStorageResponse || !BridgeStorageResponse->IsOk()) {
            return stats;
        }
        const auto& record = BridgeStorageResponse->Get()->Record;
        const TBridgeStorageSnapshot snapshot(record);
        if (!snapshot.IsValid()) {
            return stats;
        }
        using TEntry = NSchemeCache::TSchemeCacheNavigate::TEntry;
        THashMap<TPathId, const TEntry*> byId;
        const auto addEntry = [&](const auto& response) {
            if (response.IsOk()) {
                const auto& entry = response.Get()->Request->ResultSet.front();
                if (entry.DomainInfo) {
                    byId[entry.DomainInfo->DomainKey] = &entry;
                }
            }
        };
        for (const auto& [_, response] : NavigateKeySetResult) {
            addEntry(response);
        }
        if (ResourceNavigateResponse) {
            addEntry(*ResourceNavigateResponse);
        }
        for (const auto& [_, response] : BridgeResourceNavigateResults) {
            addEntry(response);
        }
        for (const auto& [_, response] : NavigateKeySetResult) {
            if (!response.IsOk()) {
                continue;
            }
            const auto& entry = response.Get()->Request->ResultSet.front();
            if (!entry.DomainInfo) {
                continue;
            }
            const auto resource = byId.find(entry.DomainInfo->ResourcesDomainKey);
            const auto pools = GetBridgeDatabaseStoragePools(entry, resource != byId.end() ? resource->second : nullptr);
            if (pools) {
                if (auto database = snapshot.Resolve(*pools)) {
                    stats[entry.DomainInfo->DomainKey] = std::move(*database);
                }
            }
        }
        return stats;
    }

    void ReplyAndPassAway() override {
        Result.SetVersion(Viewer->GetCapabilityVersion("/viewer/tenantinfo"));
        const auto bridgeStats = GetBridgeDatabaseStats();
        THashMap<TString, NKikimrViewer::EFlag> OverallByDomainId;
        std::unordered_map<TNodeId, const NKikimrWhiteboard::TSystemStateInfo*> nodeSystemStateInfo;

        for (const auto& [nodeId, request] : OffloadedSystemStateResponse) {
            if (request.IsOk()) {
                for (const auto& systemState : request.Get()->Record.GetSystemResponse().GetSystemStateInfo()) {
                    nodeSystemStateInfo[systemState.GetNodeId()] = &systemState;
                }
            }
        }

        for (const auto& [nodeId, request] : SystemStateResponse) {
            if (request.IsOk()) {
                nodeSystemStateInfo[nodeId] = &(request.Get()->Record.GetSystemStateInfo(0));
            }
        }

        std::unordered_map<TString, TStoragePoolStats> poolByName;

        if (Storage) {
            std::unordered_map<TPDiskId, const NKikimrSysView::TPDiskInfo&> pDisksIndex;
            std::unordered_map<TStoragePoolId, TString> poolIdToName;
            std::unordered_map<TGroupId, const NKikimrSysView::TGroupInfo&> groupsIndex;

            if (PDisksResponse && PDisksResponse->IsOk()) {
                for (const NKikimrSysView::TPDiskEntry& entry : PDisksResponse->Get()->Record.GetEntries()) {
                    const NKikimrSysView::TPDiskKey& key = entry.GetKey();
                    const NKikimrSysView::TPDiskInfo& info = entry.GetInfo();
                    pDisksIndex.emplace(std::make_pair(key.GetNodeId(), key.GetPDiskId()), info);
                }
            } else {
                AddProblem("no-pdisks-info");
            }

            if (PoolsResponse && PoolsResponse->IsOk()) {
                for (const NKikimrSysView::TStoragePoolEntry& entry : PoolsResponse->Get()->Record.GetEntries()) {
                    const NKikimrSysView::TStoragePoolKey& key = entry.GetKey();
                    const NKikimrSysView::TStoragePoolInfo& info = entry.GetInfo();
                    poolIdToName.emplace(key.GetStoragePoolId(), info.GetName());
                    poolByName[info.GetName()].Kind = GetStorageType(info.GetKind());
                }
            } else {
                AddProblem("no-pools-info");
            }

            if (GroupsResponse && GroupsResponse->IsOk()) {
                for (const NKikimrSysView::TGroupEntry& entry : GroupsResponse->Get()->Record.GetEntries()) {
                    const NKikimrSysView::TGroupKey& key = entry.GetKey();
                    const NKikimrSysView::TGroupInfo& info = entry.GetInfo();
                    groupsIndex.emplace(key.GetGroupId(), info);
                    auto itPoolName = poolIdToName.find(info.GetStoragePoolId());
                    if (itPoolName != poolIdToName.end()) {
                        poolByName[itPoolName->second].Groups++;
                    }
                }
            } else {
                AddProblem("no-groups-info");
            }

            if (VSlotsResponse && VSlotsResponse->IsOk()) {
                for (const NKikimrSysView::TVSlotEntry& entry : VSlotsResponse->Get()->Record.GetEntries()) {
                    const NKikimrSysView::TVSlotKey& key = entry.GetKey();
                    const NKikimrSysView::TVSlotInfo& info = entry.GetInfo();
                    auto itPDisk = pDisksIndex.find(std::make_pair(key.GetNodeId(), key.GetPDiskId()));
                    if (itPDisk != pDisksIndex.end()) {
                        ui64 allocated = info.GetAllocatedSize();
                        auto itGroup = groupsIndex.find(info.GetGroupId());
                        if (itGroup != groupsIndex.end()) {
                            ui64 slotSize = GetSlotSize(itPDisk->second, itGroup->second.GetGroupSizeInUnits());
                            auto itPoolName = poolIdToName.find(itGroup->second.GetStoragePoolId());
                            if (itPoolName != poolIdToName.end()) {
                                auto& poolStats = poolByName[itPoolName->second];
                                poolStats.Size += allocated;
                                poolStats.Limit += Min(slotSize, Max<ui64>() - poolStats.Limit);
                            }
                        }
                    }
                }
            } else {
                AddProblem("no-vslots-info");
            }
        }

        for (const auto& [subDomainKey, tenantBySubDomainKey] : TenantBySubDomainKey) {
            TString name(tenantBySubDomainKey.GetName());
            if (!IsValidTenant(name)) {
                continue;
            }
            TString id(GetDomainId(subDomainKey));
            NKikimrWhiteboard::TEvTabletStateResponse tabletInfo;
            THashMap<TTabletId, const NKikimrWhiteboard::TTabletStateInfo*> tabletInfoIndex;

            if (Tablets) {
                const auto& tenantNodes(TenantNodes[id]);
                bool hasTabletInfo = false;
                for (TNodeId nodeId : tenantNodes) {
                    auto it = OffloadedTabletStateResponse.find(nodeId);
                    if (it != OffloadedTabletStateResponse.end() && it->second.IsOk()) {
                        tabletInfo = std::move(*(it->second.Get()->Record.MutableTabletResponse()));
                        hasTabletInfo = true;
                        break;
                    }
                }

                if (!hasTabletInfo) {
                    TMap<TNodeId, NKikimrWhiteboard::TEvTabletStateResponse> tabletInfoForMerge;
                    for (TNodeId nodeId : tenantNodes) {
                        auto it = TabletStateResponse.find(nodeId);
                        if (it != TabletStateResponse.end() && it->second.IsOk()) {
                            tabletInfoForMerge.emplace(nodeId, std::move(it->second.Get()->Record));
                        }
                    }
                    TWhiteboardInfo<NKikimrWhiteboard::TEvTabletStateResponse>::MergeResponses(tabletInfo, tabletInfoForMerge);
                }

                if (SystemTablets) {
                    for (const auto& info : TWhiteboardInfo<NKikimrWhiteboard::TEvTabletStateResponse>::GetElementsField(tabletInfo)) {
                        tabletInfoIndex[info.GetTabletId()] = &info;
                    }
                }
            }

            NKikimrViewer::EFlag overall = NKikimrViewer::EFlag::Grey;
            auto itNavigate = NavigateKeySetResult.find(name);
            if (itNavigate != NavigateKeySetResult.end() && itNavigate->second.IsOk()) {
                NSchemeCache::TSchemeCacheNavigate::TEntry entry = itNavigate->second.Get()->Request->ResultSet.front();
                std::unordered_set<TString> users;
                if(!User.empty() || Users) {
                    if (entry.SecurityObject) {
                        users.emplace(entry.SecurityObject->GetOwnerSID());
                        for (const NACLibProto::TACE& ace : entry.SecurityObject->GetACL().GetACE()) {
                            if (ace.GetAccessType() == (ui32)NACLib::EAccessType::Allow) {
                                users.emplace(ace.GetSID());
                            }
                        }
                    }
                    if (!IsValidOwner(users)) {
                        continue;
                    }
                }
                NKikimrViewer::TTenant& tenant = *Result.AddTenantInfo();
                auto itTenantByPath = TenantByPath.find(name);
                if (itTenantByPath != TenantByPath.end()) {
                    tenant = std::move(itTenantByPath->second);
                    TenantByPath.erase(itTenantByPath);
                }
                if (tenant.GetType() == NKikimrViewer::UnknownTenantType) {
                    tenant.MergeFrom(tenantBySubDomainKey);
                } else {
                    auto oldType = tenant.GetType();
                    tenant.MergeFrom(tenantBySubDomainKey);
                    tenant.SetType(oldType);
                }
                if (!tenant.GetId()) {
                    tenant.SetId(GetDomainId(subDomainKey));
                }
                if (tenant.GetType() == NKikimrViewer::UnknownTenantType) {
                    tenant.SetType(NKikimrViewer::Dedicated);
                }
                auto storageMode = NKikimrBridge::STORAGE_MODE_UNSPECIFIED;
                if (const auto it = bridgeStats.find(subDomainKey); it != bridgeStats.end()) {
                    const auto& stats = it->second;
                    storageMode = stats.Mode;
                    tenant.SetBridgeSyncStatus(stats.GetStatus());
                    if (stats.Mode != NKikimrBridge::ORDINARY) {
                        FillBridgeSync(stats.Groups, *tenant.MutableBridgeSync());
                    }
                } else if (id == RootId && entry.DomainDescription && entry.DomainDescription->Description.GetStoragePools().empty() &&
                        BridgeStorageResponse && BridgeStorageResponse->IsOk()) {
                    storageMode = BridgeStorageResponse->Get()->Record.GetStaticStorageMode();
                }
                if (storageMode == NKikimrBridge::BRIDGED || storageMode == NKikimrBridge::ORDINARY) {
                    tenant.SetBridgeMode(storageMode == NKikimrBridge::BRIDGED);
                }
                tenant.SetCreateTime(TInstant::MicroSeconds(entry.CreateStep).MilliSeconds());
                if (entry.SecurityObject) {
                    tenant.SetOwner(entry.SecurityObject->GetOwnerSID());
                }
                for (const TString& user : users) {
                    tenant.AddUsers(user);
                }
                for (const auto& userAttribute : entry.Attributes) {
                    tenant.MutableUserAttributes()->insert({userAttribute.first, userAttribute.second});
                }

                TIntrusivePtr<TDomainsInfo> domains = AppData()->DomainsInfo;
                auto* domain = domains->GetDomain();
                TStackVec<TTabletId, 64> tablets;
                TTabletId hiveId = {};
                if (entry.DomainInfo) {
                    for (TTabletId tabletId : entry.DomainInfo->Params.GetCoordinators()) {
                        tablets.emplace_back(tabletId);
                    }
                    for (TTabletId tabletId : entry.DomainInfo->Params.GetMediators()) {
                        tablets.emplace_back(tabletId);
                    }
                    if (entry.DomainInfo->Params.HasSchemeShard()) {
                        tablets.emplace_back(entry.DomainInfo->Params.GetSchemeShard());
                    } else {
                        tablets.emplace_back(domain->SchemeRoot);
                    }
                    if (entry.DomainInfo->Params.HasHive()) {
                        tablets.emplace_back(hiveId = entry.DomainInfo->Params.GetHive());
                    } else {
                        if (tenant.GetType() == NKikimrViewer::Serverless) {
                            auto itResourceNavigate = NavigateKeySetResult.find(tenant.GetResourceId());
                            if (itResourceNavigate != NavigateKeySetResult.end() && itResourceNavigate->second.IsOk()) {
                                NSchemeCache::TSchemeCacheNavigate::TEntry entry = itResourceNavigate->second.Get()->Request->ResultSet.front();
                                if (entry.DomainInfo->Params.HasHive()) {
                                    tablets.emplace_back(hiveId = entry.DomainInfo->Params.GetHive());
                                }
                            }
                        } else {
                            tablets.emplace_back(hiveId = domains->GetHive());
                        }
                    }
                } else {
                    tablets.emplace_back(domain->SchemeRoot);
                    tablets.emplace_back(hiveId = domains->GetHive());
                }

                if (SystemTablets) {
                    for (TTabletId tabletId : tablets) {
                        auto it = tabletInfoIndex.find(tabletId);
                        if (it != tabletInfoIndex.end()) {
                            NKikimrWhiteboard::TTabletStateInfo* tabletInfo = tenant.AddSystemTablets();
                            tabletInfo->CopyFrom(*it->second);
                            NKikimrViewer::EFlag flag = GetFlagFromTabletState(tabletInfo->GetState());
                            tabletInfo->SetOverall(GetWhiteboardFlag(flag));
                            overall = Max(overall, flag);
                        }
                    }
                }

                if (Storage) {
                    THashMap<NKikimrViewer::TStorageUsage::EType, TDatabaseStorageStats> databaseStorageByType;

                    auto itDescribeScheme = DescribeSchemeResult.find(name);
                    if (itDescribeScheme != DescribeSchemeResult.end() && itDescribeScheme->second.IsOk()) {
                        const auto& record = itDescribeScheme->second.Get()->GetRecord();
                        const auto& domainDescription(record.GetPathDescription().GetDomainDescription());
                        ui64 storageSize = 0;
                        ui64 storageLimit = 0;
                        ui64 storageGroups = 0;

                        for (const auto& pool : domainDescription.GetStoragePools()) {
                            auto poolType = GetStorageType(pool.GetKind());
                            auto itPoolStats = poolByName.find(pool.GetName());
                            if (itPoolStats != poolByName.end()) {
                                const auto& poolStats = itPoolStats->second;
                                auto& databaseStats = databaseStorageByType[poolType];
                                databaseStats.Size += poolStats.Size;
                                databaseStats.Limit += Min(poolStats.Limit, Max<ui64>() - databaseStats.Limit);
                                databaseStats.Groups += poolStats.Groups;
                                storageGroups += poolStats.Groups;
                                storageSize += poolStats.Size;
                                storageLimit += Min(poolStats.Limit, Max<ui64>() - storageLimit);
                            }
                        }

                        tenant.SetStorageGroups(storageGroups);
                        tenant.SetStorageAllocatedSize(storageSize);
                        tenant.SetStorageAllocatedLimit(storageLimit);

                        for (const auto& [type, ds] : databaseStorageByType) {
                            auto& databaseStorage = *tenant.AddDatabaseStorage();
                            databaseStorage.SetType(type);
                            databaseStorage.SetSize(ds.Size);
                            databaseStorage.SetLimit(ds.Limit);
                            databaseStorage.SetGroups(ds.Groups);
                        }

                        THashMap<NKikimrViewer::TStorageUsage::EType, ui64> tablesStorageByType;
                        const auto guessedStorageType = GuessStorageType(domainDescription);

                        for (const auto& poolUsage : domainDescription.GetDiskSpaceUsage().GetStoragePoolsUsage()) {
                            auto type = GetStorageType(poolUsage.GetPoolKind());
                            tablesStorageByType[type] += poolUsage.GetTotalSize();
                        }

                        if (tablesStorageByType.empty() && domainDescription.HasDiskSpaceUsage()) {
                            tablesStorageByType[guessedStorageType] =
                                domainDescription.GetDiskSpaceUsage().GetTables().GetTotalSize();
                        }

                        if (domainDescription.HasDiskSpaceUsage()) {
                            tablesStorageByType[guessedStorageType] +=
                                domainDescription.GetDiskSpaceUsage().GetTopics().GetDataSize();
                        }

                        // the raw configured database quotas on the guessed type;
                        // the quotas SchemeShard actually enforces are in DiskSpaceQuotaUsage
                        THashMap<NKikimrViewer::TStorageUsage::EType, TStorageQuota> storageQuotasByType;
                        auto& quotas = storageQuotasByType[guessedStorageType];
                        quotas.HardQuota = domainDescription.GetDatabaseQuotas().data_size_hard_quota();
                        quotas.SoftQuota = domainDescription.GetDatabaseQuotas().data_size_soft_quota();

                        for (const auto& [type, size] : tablesStorageByType) {
                            auto it = storageQuotasByType.find(type);
                            auto& tablesStorage = *tenant.AddTablesStorage();
                            tablesStorage.SetType(type);
                            tablesStorage.SetSize(size);
                            if (it != storageQuotasByType.end()) {
                                tablesStorage.SetLimit(it->second.SoftQuota);
                                tablesStorage.SetSoftQuota(it->second.SoftQuota);
                                tablesStorage.SetHardQuota(it->second.HardQuota);
                            }
                        }

                        if (domainDescription.HasDomainState()) {
                            tenant.MutableDomainState()->CopyFrom(domainDescription.GetDomainState());
                        }
                        if (domainDescription.HasDiskSpaceQuotaUsage()) {
                            tenant.MutableDiskSpaceQuotaUsage()->CopyFrom(domainDescription.GetDiskSpaceQuotaUsage());
                        }
                    }
                }

                THashSet<TNodeId> tenantNodes;
                NMemory::TMemoryStatsAggregator tenantMemoryStats;
                int nodesWithNetworkUtilization = 0;

                for (TNodeId nodeId : tenant.GetNodeIds()) {
                    auto itNodeInfo = nodeSystemStateInfo.find(nodeId);
                    if (itNodeInfo != nodeSystemStateInfo.end()) {
                        const auto& nodeInfo(*(itNodeInfo->second));
                        if (Nodes) {
                            tenant.AddNodes()->CopyFrom(nodeInfo);
                        }
                        for (const auto& poolStat : nodeInfo.GetPoolStats()) {
                            TString poolName = poolStat.GetName();
                            NKikimrWhiteboard::TSystemStateInfo_TPoolStats* targetPoolStat = nullptr;
                            for (NKikimrWhiteboard::TSystemStateInfo_TPoolStats& ps : *tenant.MutablePoolStats()) {
                                if (ps.GetName() == poolName) {
                                    targetPoolStat = &ps;
                                    break;
                                }
                            }
                            if (targetPoolStat == nullptr) {
                                targetPoolStat = tenant.AddPoolStats();
                                targetPoolStat->SetName(poolName);
                            }
                            double poolUsage = targetPoolStat->GetUsage() * targetPoolStat->GetThreads();
                            ui32 usageThreads = poolStat.GetLimit() ? poolStat.GetLimit() : poolStat.GetThreads();
                            poolUsage += poolStat.GetUsage() * usageThreads;
                            ui32 poolThreads = targetPoolStat->GetThreads() + poolStat.GetThreads();
                            if (poolThreads != 0) {
                                double threadUsage = poolUsage / poolThreads;
                                targetPoolStat->SetUsage(threadUsage);
                                targetPoolStat->SetThreads(poolThreads);
                            }
                            if (nodeInfo.GetCoresTotal() == 0) {
                                tenant.SetCoresUsed(tenant.GetCoresUsed() + poolStat.GetUsage() * usageThreads);
                                if (poolStat.GetName() != "IO") {
                                    tenant.SetCoresTotal(tenant.GetCoresTotal() + poolStat.GetThreads());
                                }
                            }
                        }
                        if (nodeInfo.GetCoresTotal() > 0) {
                            tenant.SetCoresUsed(tenant.GetCoresUsed() + nodeInfo.GetCoresUsed());
                            tenant.SetCoresTotal(tenant.GetCoresTotal() + nodeInfo.GetCoresTotal());
                        }
                        if (nodeInfo.HasMemoryUsed()) {
                            tenant.SetMemoryUsed(tenant.GetMemoryUsed() + nodeInfo.GetMemoryUsed());
                        }
                        if (nodeInfo.HasMemoryLimit()) {
                            tenant.SetMemoryLimit(tenant.GetMemoryLimit() + nodeInfo.GetMemoryLimit());
                        }
                        if (nodeInfo.HasMemoryStats()) {
                            tenantMemoryStats.Add(nodeInfo.GetMemoryStats(), nodeInfo.GetHost());
                        }
                        if (nodeInfo.HasNetworkUtilization()) {
                            tenant.SetNetworkUtilization(tenant.GetNetworkUtilization() + nodeInfo.GetNetworkUtilization());
                            ++nodesWithNetworkUtilization;
                        }
                        if (nodeInfo.HasNetworkWriteThroughput()) {
                            tenant.SetNetworkWriteThroughput(tenant.GetNetworkWriteThroughput() + nodeInfo.GetNetworkWriteThroughput());
                        }
                        if (nodeInfo.HasGrpcRequestBytes()) {
                            tenant.SetGrpcRequestBytes(tenant.GetGrpcRequestBytes() + nodeInfo.GetGrpcRequestBytes());
                        }
                        if (nodeInfo.HasGrpcResponseBytes()) {
                            tenant.SetGrpcResponseBytes(tenant.GetGrpcResponseBytes() + nodeInfo.GetGrpcResponseBytes());
                        }
                        overall = Max(overall, GetViewerFlag(nodeInfo.GetSystemState()));
                    }
                    tenantNodes.emplace(nodeId);
                }
                if (nodesWithNetworkUtilization != 0) {
                    tenant.SetNetworkUtilization(tenant.GetNetworkUtilization() / nodesWithNetworkUtilization);
                }
                tenant.MutableMemoryStats()->CopyFrom(tenantMemoryStats.Aggregate());
                if (tenant.GetType() == NKikimrViewer::Serverless) {
                    tenant.SetStorageAllocatedSize(tenant.GetMetrics().GetStorage());
                    const bool noExclusiveNodes = tenantNodes.empty();
                    if (noExclusiveNodes) {
                        tenant.SetMemoryUsed(tenant.GetMetrics().GetMemory());
                        tenant.ClearMemoryLimit();
                        tenant.ClearMemoryStats();
                        tenant.SetCoresUsed(static_cast<double>(tenant.GetMetrics().GetCPU()) / 1000000);
                    }
                }

                if (Tablets) {
                    THashMap<std::pair<NKikimrTabletBase::TTabletTypes::EType, NKikimrViewer::EFlag>, ui32> tablets;
                    for (const auto& pbTablet : tabletInfo.GetTabletStateInfo()) {
                        if (tenantNodes.count(pbTablet.GetNodeId()) > 0) {
                            NKikimrViewer::EFlag state = GetFlagFromTabletState(pbTablet.GetState());
                            tablets[std::make_pair(pbTablet.GetType(), state)]++;
                        }
                    }

                    for (const auto& [prTypeState, prTabletCount] : tablets) {
                        NKikimrViewer::TTabletStateInfo& tablet = *tenant.AddTablets();
                        tablet.SetType(NKikimrTabletBase::TTabletTypes::EType_Name(prTypeState.first));
                        tablet.SetState(prTypeState.second);
                        tablet.SetCount(prTabletCount);
                    }
                }
                auto itOverall = HcOverallByTenantPath.find(name);
                if (itOverall != HcOverallByTenantPath.end()) {
                    tenant.SetOverall(itOverall->second);
                    OverallByDomainId[tenant.GetId()] = itOverall->second;
                } else {
                    tenant.SetOverall(overall);
                    OverallByDomainId[tenant.GetId()] = overall;
                }
            }
        }
        for (const std::pair<const TString, NKikimrViewer::TTenant>& prTenant : TenantByPath) {
            const TString& path(prTenant.first);
            if (!IsValidTenant(path)) {
                continue;
            }
            if (IsFilterByOwner()) {
                continue;
            }
            const NKikimrViewer::TTenant& tenantByPath(prTenant.second);
            NKikimrViewer::EFlag overall = NKikimrViewer::EFlag::Red;
            NKikimrViewer::TTenant& tenant = *Result.AddTenantInfo();
            tenant.MergeFrom(tenantByPath);
            tenant.SetName(path);
            tenant.SetOverall(overall);
            if (tenant.GetId()) {
                OverallByDomainId[tenant.GetId()] = overall;
            }
        }
        for (NKikimrViewer::TTenant& tenant: *Result.MutableTenantInfo()) {
            if (tenant.GetType() != NKikimrViewer::Serverless) {
                continue;
            }
            auto it = OverallByDomainId.find(tenant.GetResourceId());
            if (it != OverallByDomainId.end()) {
                tenant.SetOverall(it->second);
            }
        }
        TStringBuf sort = Params.Get("sort");
        const bool reverseSort = sort.StartsWith("-");
        if (reverseSort || sort.StartsWith("+")) {
            sort.Skip(1);
        }
        const auto sortKey = [sort](const NKikimrViewer::TTenant& tenant) -> std::optional<int> {
            if (sort == "BridgeMode" && tenant.HasBridgeMode()) {
                return tenant.GetBridgeMode();
            }
            if (sort == "BridgeSyncStatus" && tenant.HasBridgeSyncStatus()) {
                return tenant.GetBridgeSyncStatus();
            }
            return std::nullopt;
        };
        std::sort(Result.MutableTenantInfo()->begin(), Result.MutableTenantInfo()->end(),
            [&](const NKikimrViewer::TTenant& a, const NKikimrViewer::TTenant& b) {
                const auto left = sortKey(a);
                const auto right = sortKey(b);
                if (left.has_value() != right.has_value()) {
                    return left.has_value();
                }
                if (left != right) {
                    return reverseSort ? left > right : left < right;
                }
                return a.name() < b.name();
            });
        for (auto problem : Problems) {
            Result.AddProblems(problem);
        }
        for (auto& tenant : *Result.MutableTenantInfo()) {
            tenant.SetName(RestorePath(tenant.GetName(), "database"));
        }
        ReplyAndPassAway(GetHTTPOKJSON(Result));
    }

    void HandleTimeout() {
        TString error = "Timeout";
        if (ListTenantsResponse) {
            ListTenantsResponse->Error(error);
        }
        if (BridgeStorageResponse) {
            BridgeStorageResponse->Error(error);
        }
        for (auto& [_, request] : TenantStatusResponses) {
            request.Error(error);
        }
        for (auto& [_, request] : NavigateKeySetResult) {
            request.Error(error);
        }
        for (auto& [_, request] : BridgeResourceNavigateResults) {
            request.Error(error);
        }
        for (auto& [_, request] : DescribeSchemeResult) {
            request.Error(error);
        }
        for (auto& [_, request] : HiveDomainStats) {
            request.Error(error);
        }
        for (auto& [_, request] : SystemStateResponse) {
            request.Error(error);
        }
        for (auto& [_, request] : TabletStateResponse) {
            request.Error(error);
        }
        for (auto& [_, request] : OffloadedSystemStateResponse) {
            request.Error(error);
        }
        for (auto& [_, request] : OffloadedTabletStateResponse) {
            request.Error(error);
        }
        for (auto& [_, request] : SelfCheckResults) {
            request.Error(error);
        }
        for (auto& [_, request] : MetadataCacheEndpointsLookup) {
            request.Error(error);
        }
        ReplyAndPassAway();
    }

    static YAML::Node GetSwagger() {
        TSimpleYamlBuilder yaml({
            .Method = "get",
            .Tag = "viewer",
            .Summary = "Tenant info (detailed)",
            .Description = "Returns information about tenants",
        });
        yaml.AddParameter({
            .Name = "path",
            .Description = "schema path",
            .Type = "string",
        });
        yaml.AddParameter({
            .Name = "user",
            .Description = "tenant owner",
            .Type = "string",
        });
        yaml.AddParameter({
            .Name = "sort",
            .Description = "Sort by BridgeMode or BridgeSyncStatus. Prefix with '-' for descending order. Missing values sort last.",
            .Type = "string",
        });
        yaml.AddParameter({
            .Name = "followers",
            .Description = "return followers",
            .Type = "boolean",
        });
        yaml.AddParameter({
            .Name = "metrics",
            .Description = "return tablet metrics",
            .Type = "boolean",
        });
        yaml.AddParameter({
            .Name = "enums",
            .Description = "convert enums to strings",
            .Type = "boolean",
        });
        yaml.AddParameter({
            .Name = "tablets",
            .Description = "return tablets",
            .Type = "boolean",
        });
        yaml.AddParameter({
            .Name = "system_tablets",
            .Description = "return system tablets",
            .Type = "boolean",
        });
        yaml.AddParameter({
            .Name = "offload_merge",
            .Description = "use offload merge",
            .Type = "boolean",
        });
        yaml.AddParameter({
            .Name = "storage",
            .Description = "return storage info",
            .Type = "boolean",
        });
        yaml.AddParameter({
            .Name = "memory",
            .Description = "return memory info",
            .Type = "boolean",
        });
        yaml.AddParameter({
            .Name = "nodes",
            .Description = "return nodes info",
            .Type = "boolean",
        });
        yaml.AddParameter({
            .Name = "ui64",
            .Description = "return ui64 as number",
            .Type = "boolean",
        });
        yaml.AddParameter({
            .Name = "timeout",
            .Description = "timeout in ms",
            .Type = "integer",
        });
        yaml.SetResponseSchema(TProtoToYaml::ProtoToYamlSchema<NKikimrViewer::TTenantInfo>());
        yaml.Root["post"] = YAML::Load(R"(
            tags: [viewer]
            summary: Check access to database metadata
            description: Requires a bearer token with viewer access or higher. Checks ydb.schemas.getMetadata for the subject.
            security:
              - bearerAuth: []
            parameters:
              - name: X-YaCloud-SubjectToken
                in: header
                required: true
                description: User IAM token without the Bearer prefix
                schema: {type: string}
            requestBody:
                required: true
                content:
                    application/json:
                        schema:
                            type: object
                            required: [databases]
                            properties:
                                databases:
                                    type: array
                                    minItems: 1
                                    maxItems: 1000
                                    items:
                                        type: object
                                        required: [database_id, folder_id]
                                        properties:
                                            database_id: {type: string, minLength: 1}
                                            folder_id: {type: string, minLength: 1}
            responses:
                200:
                    description: Databases accessible to the subject
                    content:
                        application/json:
                            schema:
                                type: object
                                required: [allowed_database_ids]
                                properties:
                                    allowed_database_ids:
                                        type: array
                                        uniqueItems: true
                                        items: {type: string}
                400: {description: Invalid batch or subject token header}
                401: {description: Missing Authorization header}
                403: {description: Caller lacks viewer access or supplied invalid credentials}
                502: {description: IAM authorization failed}
                504: {description: IAM authorization timed out}
        )");
        return yaml;
    }
};

}
