#include "rpc_scheme_base.h"
#include "service_secret.h"

#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/public/api/protos/ydb_secret.pb.h>

namespace NKikimr::NGRpcService {

using TEvReadSecretRequest = TGrpcRequestOperationCall<::Ydb::Secret::ReadSecretRequest,
    ::Ydb::Secret::ReadSecretResponse>;

class TReadSecretRPC : public TRpcSchemeRequestActor<TReadSecretRPC, TEvReadSecretRequest> {
    using TBase = TRpcSchemeRequestActor<TReadSecretRPC, TEvReadSecretRequest>;

public:
    using TBase::TBase;

    void Bootstrap(const TActorContext& ctx) {
        if (!AppData(ctx)->FeatureFlags.GetEnableReadSecretRpcHandler()) {
            Request_->ReplyWithRpcStatus(grpc::StatusCode::FAILED_PRECONDITION, "ReadSecret is disabled");
            return PassAway();
        }

        auto request = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        request->DatabaseName = CanonizePath(Request_->GetDatabaseName().GetOrElse(""));
        request->UserToken = Request_->GetInternalToken();

        auto& root = request->ResultSet.emplace_back();
        root.Path = NKikimr::SplitPath(request->DatabaseName);
        // Approximate IsDatabaseAdmin with the CreateDatabase and DropDatabase permissions on the root.
        root.Access = NACLib::GenericManage;

        auto& secret = request->ResultSet.emplace_back();
        secret.Path = NKikimr::SplitPath(Request_->NormalizePath(GetProtoRequest()->path()));
        secret.Access = NACLib::DescribeSchema;

        for (auto& entry : request->ResultSet) {
            entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
            entry.SyncVersion = true;
        }
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()));

        Become(&TReadSecretRPC::StateCheckAccess);
    }

private:
    STATEFN(StateCheckAccess) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleAccess);
        default:
            return TBase::StateWork(ev);
        }
    }

    void HandleAccess(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev, const TActorContext& ctx) {
        const auto& request = *ev->Get()->Request;
        const auto& entries = request.ResultSet;
        if (entries.size() != 2) {
            Request_->RaiseIssue(NYql::TIssue("Unexpected scheme lookup response"));
            return Reply(Ydb::StatusIds::INTERNAL_ERROR, ctx);
        }

        bool isOwner = false;

        const auto& secret = entries[1];
        switch (secret.Status) {
            case NSchemeCache::TSchemeCacheNavigate::EStatus::Ok:
                if (secret.Kind != NSchemeCache::TSchemeCacheNavigate::KindSecret) {
                    Request_->RaiseIssue(NYql::TIssue("Expected a secret in the requested database"));
                    return Reply(Ydb::StatusIds::SCHEME_ERROR, ctx);
                }
                isOwner = request.UserToken && secret.SecurityObject
                    && request.UserToken->IsExist(secret.SecurityObject->GetOwnerSID());
                break;
            case NSchemeCache::TSchemeCacheNavigate::EStatus::LookupError:
            case NSchemeCache::TSchemeCacheNavigate::EStatus::RedirectLookupError:
            case NSchemeCache::TSchemeCacheNavigate::EStatus::TableCreationNotComplete:
                Request_->RaiseIssue(NYql::TIssue("Secret lookup is temporarily unavailable"));
                return Reply(Ydb::StatusIds::UNAVAILABLE, ctx);
            default:
                break;
        }

        if (!isOwner) {
            const auto& root = entries[0];
            switch (root.Status) {
                case NSchemeCache::TSchemeCacheNavigate::EStatus::Ok:
                    if (!root.DomainInfo || !root.DomainDescription) {
                        Request_->RaiseIssue(NYql::TIssue("Database name must refer to a database root"));
                        return Reply(Ydb::StatusIds::BAD_REQUEST, ctx);
                    }
                    if (!root.SecurityObject) {
                        Request_->RaiseIssue(NYql::TIssue("Database access information is unavailable"));
                        return Reply(Ydb::StatusIds::UNAVAILABLE, ctx);
                    }
                    break;
                case NSchemeCache::TSchemeCacheNavigate::EStatus::AccessDenied:
                case NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown:
                    Request_->RaiseIssue(NYql::TIssue("ReadSecret requires both ydb.database.create and "
                        "ydb.database.drop on the database root or ownership of the secret"));
                    return Reply(Ydb::StatusIds::UNAUTHORIZED, ctx);
                case NSchemeCache::TSchemeCacheNavigate::EStatus::LookupError:
                case NSchemeCache::TSchemeCacheNavigate::EStatus::RedirectLookupError:
                case NSchemeCache::TSchemeCacheNavigate::EStatus::TableCreationNotComplete:
                    Request_->RaiseIssue(NYql::TIssue("Database lookup is temporarily unavailable"));
                    return Reply(Ydb::StatusIds::UNAVAILABLE, ctx);
                default:
                    Request_->RaiseIssue(NYql::TIssue("Cannot resolve database"));
                    return Reply(Ydb::StatusIds::SCHEME_ERROR, ctx);
            }
        }

        // Linking grpc_services to scheme_secret would create a dependency cycle through metadata/secret.
        // The secret resolver checks SelectRow for operations that use a secret. ReadSecret returns the
        // value for replication after checking ownership or database management rights for authenticated callers.
        auto navigateRequest = std::make_unique<TEvTxUserProxy::TEvNavigate>();
        SetDatabase(navigateRequest.get(), *Request_);
        auto* describePath = navigateRequest->Record.MutableDescribePath();
        describePath->MutableOptions()->SetReturnSecretValue(true);
        describePath->SetPath(Request_->NormalizePath(GetProtoRequest()->path()));
        Send(MakeTxProxyID(), navigateRequest.release());

        Become(&TReadSecretRPC::StateDescribeScheme);
    }

    STATEFN(StateDescribeScheme) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, Handle);
        default:
            return TBase::StateWork(ev);
        }
    }

    void Handle(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev, const TActorContext& ctx) {
        const auto& record = ev->Get()->GetRecord();
        const auto& pathDescription = record.GetPathDescription();

        if (record.HasReason()) {
            Request_->RaiseIssue(NYql::TIssue(record.GetReason()));
        }

        switch (record.GetStatus()) {
            case NKikimrScheme::StatusSuccess: {
                if (pathDescription.GetSelf().GetPathType() != NKikimrSchemeOp::EPathTypeSecret) {
                    Request_->RaiseIssue(NYql::TIssue(
                        TStringBuilder() << "Unexpected path type: " << pathDescription.GetSelf().GetPathType()));
                    return Reply(Ydb::StatusIds::SCHEME_ERROR, ctx);
                }
                if (!pathDescription.HasSecretDescription()) {
                    Request_->RaiseIssue(NYql::TIssue("Secret description is missing"));
                    return Reply(Ydb::StatusIds::SCHEME_ERROR, ctx);
                }
                const auto& secret = pathDescription.GetSecretDescription();
                if (!secret.HasValue()) {
                    Request_->RaiseIssue(NYql::TIssue("Secret value is missing from the description"));
                    return Reply(Ydb::StatusIds::INTERNAL_ERROR, ctx);
                }

                ::Ydb::Secret::ReadSecretResult result;
                result.set_value(secret.GetValue());
                return ReplyWithResult(Ydb::StatusIds::SUCCESS, result, ctx);
            }
            case NKikimrScheme::StatusPathDoesNotExist:
            case NKikimrScheme::StatusSchemeError:
                return Reply(Ydb::StatusIds::SCHEME_ERROR, ctx);
            case NKikimrScheme::StatusAccessDenied:
                return Reply(Ydb::StatusIds::UNAUTHORIZED, ctx);
            case NKikimrScheme::StatusNotAvailable:
                return Reply(Ydb::StatusIds::UNAVAILABLE, ctx);
            default:
                return Reply(Ydb::StatusIds::GENERIC_ERROR, ctx);
        }
    }
};

void DoReadSecretRequest(std::unique_ptr<IRequestOpCtx> request, const IFacilityProvider& facility) {
    facility.RegisterActor(new TReadSecretRPC(request.release()));
}

}
