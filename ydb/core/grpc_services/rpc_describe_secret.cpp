#include "service_secret.h"
#include "rpc_scheme_base.h"

#include <ydb/core/grpc_services/base/base.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/ydb_convert/ydb_convert.h>
#include <ydb/public/api/protos/ydb_secret.pb.h>

namespace NKikimr::NGRpcService {

using namespace NActors;

using TEvDescribeSecretRequest = TGrpcRequestOperationCall<::Ydb::Secret::DescribeSecretRequest,
    ::Ydb::Secret::DescribeSecretResponse>;

class TDescribeSecretRPC : public TRpcSchemeRequestActor<TDescribeSecretRPC, TEvDescribeSecretRequest> {
    using TBase = TRpcSchemeRequestActor<TDescribeSecretRPC, TEvDescribeSecretRequest>;

public:
    using TBase::TBase;

    void Bootstrap(const TActorContext& ctx) {
        const auto secretPath = Request_->NormalizePath(GetProtoRequest()->path());

        if (!AppData()->FeatureFlags.GetEnableReadSecretRpcHandler()) {
            return DescribeSecret(secretPath, false);
        }

        auto request = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        request->DatabaseName = CanonizePath(Request_->GetDatabaseName().GetOrElse(""));
        request->UserToken = Request_->GetInternalToken();
        if (!request->UserToken) {
            Request_->RaiseIssue(NYql::TIssue("DescribeSecret requires an authenticated user"));
            return Reply(Ydb::StatusIds::UNAUTHORIZED, ctx);
        }

        auto& root = request->ResultSet.emplace_back();
        root.Path = NKikimr::SplitPath(request->DatabaseName);
        root.Access = NACLib::GenericManage;

        auto& secret = request->ResultSet.emplace_back();
        secret.Path = NKikimr::SplitPath(secretPath);
        secret.Access = NACLib::DescribeSchema;
        if (secret.Path.empty()) {
            return DescribeSecret(secretPath, false);
        }

        for (auto& entry : request->ResultSet) {
            entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
            entry.SyncVersion = true;
        }
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()));

        Become(&TDescribeSecretRPC::StateCheckAccess);
    }

private:
    void DescribeSecret(const TString& secretPath, bool authorizedByDatabase) {
        auto navigateRequest = std::make_unique<TEvTxUserProxy::TEvNavigate>();
        if (!authorizedByDatabase) {
            SetAuthToken(navigateRequest, *Request_);
        }
        SetDatabase(navigateRequest.get(), *Request_);
        navigateRequest->Record.MutableDescribePath()->SetPath(secretPath);
        Send(MakeTxProxyID(), navigateRequest.release());

        Become(&TDescribeSecretRPC::StateDescribeScheme);
    }

    STATEFN(StateCheckAccess) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleAccess);
        default:
            return TBase::StateWork(ev);
        }
    }

    void HandleAccess(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev, const TActorContext& ctx) {
        const auto& entries = ev->Get()->Request->ResultSet;
        if (entries.size() != 2) {
            Request_->RaiseIssue(NYql::TIssue("Unexpected database and secret lookup response"));
            return Reply(Ydb::StatusIds::INTERNAL_ERROR, ctx);
        }

        const auto& secret = entries[1];
        const auto secretPath = CanonizePath(secret.Path);
        switch (secret.Status) {
            case NSchemeCache::TSchemeCacheNavigate::EStatus::Ok:
                return DescribeSecret(secretPath, false);
            case NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown:
            case NSchemeCache::TSchemeCacheNavigate::EStatus::AccessDenied:
                break;
            case NSchemeCache::TSchemeCacheNavigate::EStatus::LookupError:
            case NSchemeCache::TSchemeCacheNavigate::EStatus::RedirectLookupError:
            case NSchemeCache::TSchemeCacheNavigate::EStatus::TableCreationNotComplete:
                Request_->RaiseIssue(NYql::TIssue("Secret lookup is temporarily unavailable"));
                return Reply(Ydb::StatusIds::UNAVAILABLE, ctx);
            default:
                return DescribeSecret(secretPath, false);
        }

        const auto& root = entries[0];
        switch (root.Status) {
            case NSchemeCache::TSchemeCacheNavigate::EStatus::Ok:
                break;
            case NSchemeCache::TSchemeCacheNavigate::EStatus::AccessDenied:
            case NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown:
                return DescribeSecret(secretPath, false);
            case NSchemeCache::TSchemeCacheNavigate::EStatus::LookupError:
            case NSchemeCache::TSchemeCacheNavigate::EStatus::RedirectLookupError:
            case NSchemeCache::TSchemeCacheNavigate::EStatus::TableCreationNotComplete:
                Request_->RaiseIssue(NYql::TIssue("Database lookup is temporarily unavailable"));
                return Reply(Ydb::StatusIds::UNAVAILABLE, ctx);
            default:
                Request_->RaiseIssue(NYql::TIssue("Cannot resolve database"));
                return Reply(Ydb::StatusIds::SCHEME_ERROR, ctx);
        }
        if (root.DomainDescription == nullptr || root.DomainInfo == nullptr) {
            Request_->RaiseIssue(NYql::TIssue("Database name must refer to a database root"));
            return Reply(Ydb::StatusIds::BAD_REQUEST, ctx);
        }

        if (root.SecurityObject == nullptr) {
            Request_->RaiseIssue(NYql::TIssue("Database access information is unavailable"));
            return Reply(Ydb::StatusIds::UNAVAILABLE, ctx);
        }

        DescribeSecret(secretPath, true);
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

                ::Ydb::Secret::DescribeSecretResult result;
                ConvertDirectoryEntry(pathDescription.GetSelf(), result.mutable_self(), true);
                result.set_version(pathDescription.GetSecretDescription().GetVersion());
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

void DoDescribeSecretRequest(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(new TDescribeSecretRPC(p.release()));
}

}
