#include "viewer_tenantinfo_access.h"

#include <ydb/core/base/auth.h>
#include <ydb/core/base/ticket_parser.h>
#include <ydb/core/mon/audit/audit.h>
#include <ydb/library/ycloud/api/access_service.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <util/generic/guid.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/string/strip.h>

namespace NKikimr::NViewer {
namespace {

using namespace NActors;
using NCloud::TEvAccessService;
namespace NIam = yandex::cloud::priv::accessservice::v2;

class TTenantInfoAccess : public TActorBootstrapped<TTenantInfoAccess> {
    static constexpr size_t MaxDatabases = 1000;
    static constexpr auto Permission = "ydb.schemas.getMetadata";
    static constexpr auto DatabaseType = "ydb.database";
    static constexpr auto FolderType = "resource-manager.folder";

    NHttp::TEvHttpProxy::TEvHttpIncomingRequest::TPtr Event;
    const bool HasViewerAccess;
    THashMap<std::pair<TString, TString>, size_t> DatabaseIndex;
    std::vector<TString> DatabaseIds;

public:
    TTenantInfoAccess(NHttp::TEvHttpProxy::TEvHttpIncomingRequest::TPtr& ev, const TVector<TString>& viewerAllowedSIDs)
        : Event(std::move(ev))
        , HasViewerAccess(!Event->Get()->UserToken.empty() && IsTokenAllowed(Event->Get()->UserToken, viewerAllowedSIDs))
    {}

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::VIEWER_HANDLER;
    }

    void Bootstrap() {
        auto& http = *Event->Get()->Request;
        const NHttp::THeaders headers(http.Headers);
        auto authorization = headers.Get("Authorization");
        if (authorization.empty()) {
            return Reply(http.CreateResponse("401", "Unauthorized"));
        }
        if (!HasViewerAccess || !authorization.SkipPrefix("Bearer ") || StripString(authorization).empty()) {
            return Reply(http.CreateResponse("403", "Forbidden"));
        }

        const auto subjectToken = StripString(headers.Get("X-YaCloud-SubjectToken"));
        if (subjectToken.empty() || subjectToken.find_first_of(" \t") != TStringBuf::npos) {
            return Reply(http.CreateResponseBadRequest("Expected X-YaCloud-SubjectToken without Bearer", "text/plain"));
        }

        auto request = MakeHolder<TEvAccessService::TEvBulkAuthorizeRequest>();
        if (!AddDatabases(http.Body, request->Request)) {
            return Reply(http.CreateResponseBadRequest("Expected 1 to 1000 databases with database_id and folder_id", "text/plain"));
        }
        request->Request.set_iam_token(TString(subjectToken));
        request->Request.set_result_filter(NIam::BulkAuthorizeRequest::ALL_FAILED);
        request->RequestId = headers.Get("X-Request-Id");
        if (request->RequestId.empty()) {
            request->RequestId = CreateGuidAsString();
        }
        request->PeerName = NMonitoring::NAudit::ExtractRemoteAddress(&http);
        Send(MakeTicketParserID(), request.Release(), IEventHandle::FlagTrackDelivery);
        Become(&TTenantInfoAccess::StateWork, TDuration::Seconds(10), new TEvents::TEvWakeup());
    }

private:
    bool AddDatabases(TStringBuf body, NIam::BulkAuthorizeRequest& request) {
        NJson::TJsonValue json;
        if (!NJson::ReadJsonTree(body, &json)) {
            return false;
        }
        const auto& databases = json["databases"].GetArray();
        if (databases.empty() || databases.size() > MaxDatabases) {
            return false;
        }
        for (const auto& database : databases) {
            const auto& databaseId = database["database_id"].GetString();
            const auto& folderId = database["folder_id"].GetString();
            if (StripString(databaseId).empty() || StripString(folderId).empty()) {
                return false;
            }
            if (!DatabaseIndex.emplace(std::make_pair(databaseId, folderId), DatabaseIds.size()).second) {
                continue;
            }
            DatabaseIds.push_back(databaseId);
            auto* action = request.mutable_actions()->add_items();
            action->set_permission(Permission);
            auto* db = action->add_resource_path();
            db->set_type(DatabaseType);
            db->set_id(databaseId);
            auto* folder = action->add_resource_path();
            folder->set_type(FolderType);
            folder->set_id(folderId);
        }
        return true;
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvAccessService::TEvBulkAuthorizeResponse, Handle);
            cFunc(TEvents::TSystem::Undelivered, Failed);
            cFunc(TEvents::TSystem::Wakeup, Timeout);
        }
    }

    void Handle(TEvAccessService::TEvBulkAuthorizeResponse::TPtr& ev) {
        const auto& status = ev->Get()->Status;
        const auto& response = ev->Get()->Response;
        if (status.GRpcStatusCode == grpc::StatusCode::DEADLINE_EXCEEDED) {
            return Timeout();
        }
        if (!status.Ok() || response.has_unauthenticated_error()) {
            return Failed();
        }

        // ALL_FAILED returns only denials, in no particular order. A denial
        // that cannot be matched to a requested resource invalidates the batch.
        for (const auto& result : response.results().items()) {
            if (!result.has_permission_denied_error() || result.permission() != Permission
                || result.resource_path_size() < 2 || result.resource_path(0).type() != DatabaseType
                || result.resource_path(1).type() != FolderType) {
                return Failed();
            }
            auto it = DatabaseIndex.find(std::make_pair(result.resource_path(0).id(), result.resource_path(1).id()));
            if (it == DatabaseIndex.end()) {
                return Failed();
            }
            DatabaseIds[it->second].clear();
            DatabaseIndex.erase(it);
        }
        if (!DatabaseIndex.empty() && response.subject().user_account().id().empty()
            && response.subject().service_account().id().empty()) {
            return Failed();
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
        Reply(Event->Get()->Request->CreateResponseOK(NJson::WriteJson(json, false), "application/json"));
    }

    void Failed() {
        Reply(Event->Get()->Request->CreateResponse("502", "Bad Gateway", "text/plain", "IAM authorization failed"));
    }

    void Timeout() {
        Reply(Event->Get()->Request->CreateResponseGatewayTimeout("IAM authorization timed out", "text/plain"));
    }

    void Reply(NHttp::THttpOutgoingResponsePtr response) {
        Send(Event->Sender, new NHttp::TEvHttpProxy::TEvHttpOutgoingResponse(std::move(response)));
        PassAway();
    }
};

} // namespace

NActors::IActor* CreateTenantInfoAccessActor(NHttp::TEvHttpProxy::TEvHttpIncomingRequest::TPtr& ev,
                                            const TVector<TString>& viewerAllowedSIDs) {
    return new TTenantInfoAccess(ev, viewerAllowedSIDs);
}

YAML::Node GetTenantInfoAccessSwagger() {
    return YAML::Load(R"(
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
}

} // namespace NKikimr::NViewer
