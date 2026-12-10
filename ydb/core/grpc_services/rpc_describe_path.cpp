#include "service_scheme.h"
#include <ydb/core/grpc_services/base/base.h>

#include "rpc_scheme_base.h"
#include "rpc_common/rpc_common.h"
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/ydb_convert/ydb_convert.h>

#include <algorithm>

namespace NKikimr {
namespace NGRpcService {

using namespace NActors;
using namespace NSchemeCache;
using namespace Ydb;

using TEvListDirectoryRequest = TGrpcRequestOperationCall<Ydb::Scheme::ListDirectoryRequest,
    Ydb::Scheme::ListDirectoryResponse>;

using TEvDescribePathRequest = TGrpcRequestOperationCall<Ydb::Scheme::DescribePathRequest,
    Ydb::Scheme::DescribePathResponse>;

template <typename TDerived, typename TRequest, typename TResult, bool ListChildren = false>
class TBaseDescribe : public TRpcSchemeRequestActor<TDerived, TRequest> {
    using TBase = TRpcSchemeRequestActor<TDerived, TRequest>;

public:
    TBaseDescribe(IRequestOpCtx* msg)
        : TBase(msg) {}

    void Bootstrap(const TActorContext &ctx) {
        TBase::Bootstrap(ctx);
        Path = this->Request_->NormalizePath(this->GetProtoRequest()->path());
        ResolvePath(ctx);
    }

private:
    void ResolvePath(const TActorContext& ctx) {
        auto request = MakeHolder<TSchemeCacheNavigate>();
        request->DatabaseName = this->Request_->GetDatabaseName().GetOrElse("");

        auto& entry = request->ResultSet.emplace_back();
        entry.Operation = TSchemeCacheNavigate::OpList; // we need ListNodeEntry
        entry.Path = NKikimr::SplitPath(Path);

        ctx.Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()));
        this->Become(&TDerived::StateResolvePath);
    }

    void StateResolvePath(TAutoPtr<IEventHandle>& ev) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            default: TBase::StateWork(ev);
        }
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev, const TActorContext& ctx) {
        const auto& request = ev->Get()->Request;
        if (request->ResultSet.size() != 1) {
            return this->Reply(Ydb::StatusIds::INTERNAL_ERROR, ctx);
        }

        const auto& entry = request->ResultSet.front();
        if (entry.Status != TSchemeCacheNavigate::EStatus::Ok) {
            return SendProposeRequest(ctx, Path);
        }

        switch (entry.Kind) {
            case TSchemeCacheNavigate::EKind::KindCdcStream:
            case TSchemeCacheNavigate::EKind::KindIndex:
                break;
            default:
                return SendProposeRequest(ctx, Path);
        }

        if (!entry.Self || !entry.ListNodeEntry) {
            return SendProposeRequest(ctx, Path);
        }

        if (entry.ListNodeEntry->Children.size() != 1) {
            // not created yet
            return this->Reply(Ydb::StatusIds::SCHEME_ERROR, ctx);
        }

        OverrideName = entry.Self->Info.GetName();
        const auto& childName = entry.ListNodeEntry->Children.at(0).Name;

        return SendProposeRequest(ctx,
            NKikimr::JoinPath(NKikimr::ChildPath(NKikimr::SplitPath(Path), childName)));
    }

    void SendProposeRequest(const TActorContext& ctx, const TString& path) {
        std::unique_ptr<TEvTxUserProxy::TEvNavigate> navigateRequest(new TEvTxUserProxy::TEvNavigate());
        SetAuthToken(navigateRequest, *this->Request_);
        SetDatabase(navigateRequest.get(), *this->Request_);
        NKikimrSchemeOp::TDescribePath* record = navigateRequest->Record.MutableDescribePath();
        record->SetPath(path);
        record->MutableOptions()->SetShowPrivateTable(OverrideName.Defined());

        ctx.Send(MakeTxProxyID(), navigateRequest.release());
        this->Become(&TDerived::StateWork);
    }

    void StateWork(TAutoPtr<IEventHandle>& ev) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            default: TBase::StateWork(ev);
        }
    }

    void Handle(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev, const TActorContext& ctx) {
        const auto& record = ev->Get()->GetRecord();
        const auto status = record.GetStatus();

        if (record.HasReason()) {
            auto issue = NYql::TIssue(record.GetReason());
            this->Request_->RaiseIssue(issue);
        }

        TResult result;
        switch (status) {
            case NKikimrScheme::StatusSuccess: {
                const auto& pathDescription = record.GetPathDescription();
                ConvertDirectoryEntry(pathDescription, result.mutable_self(), true);
                if (OverrideName) {
                    result.mutable_self()->set_name(*OverrideName);
                }
                const auto& requestedPath = this->GetProtoRequest()->path();
                if (Path != requestedPath) {
                    const auto parts = NKikimr::SplitPath(TString{requestedPath});
                    result.mutable_self()->set_name(parts.empty() ? TString("/") : parts.back());
                }
                if constexpr (ListChildren) {
                    for (const auto& child : pathDescription.GetChildren()) {
                        ConvertDirectoryEntry(child, result.add_children(), false);
                    }
                    const auto header = this->Request_->GetPeerMetaValues(NYdb::YDB_DATABASE_HEADER);
                    const auto database = this->Request_->GetDatabaseName();
                    if (header && database) {
                        const TString rawDatabase = AppData()->FeatureFlags.GetEnableRelativePaths()
                            ? PrependDomainIfNeeded("/" + AppData()->DomainsInfo->Domain->Name, CGIUnescapeRet(*header))
                            : CGIUnescapeRet(*header);
                        const TString logicalDatabase = NKikimr::CanonizePath(rawDatabase);
                        const TString logicalName(NKikimr::ExtractBase(logicalDatabase));
                        const TString physicalName(NKikimr::ExtractBase(*database));
                        const TString logicalParent(NKikimr::ExtractParent(logicalDatabase));
                        const TString physicalParent(NKikimr::ExtractParent(*database));
                        const bool isActiveDatabaseAlias = rawDatabase.StartsWith("/") && Path.StartsWith("/")
                            && !logicalName.empty() && !physicalName.empty() && logicalName != physicalName
                            && this->Request_->NormalizePath(logicalDatabase) == *database;
                        const bool listsSharedParent = logicalParent == physicalParent
                            && NKikimr::CanonizePath(TString{requestedPath}) == logicalParent
                            && NKikimr::CanonizePath(Path) == physicalParent;
                        const bool hasChildNameCollision = isActiveDatabaseAlias && listsSharedParent
                            && std::any_of(result.children().begin(), result.children().end(),
                                [&](const auto& child) { return child.name() == logicalName; });
                        if (isActiveDatabaseAlias && listsSharedParent && !hasChildNameCollision) {
                            for (auto& child : *result.mutable_children()) {
                                if (child.name() == physicalName) {
                                    child.set_name(logicalName);
                                    break;
                                }
                            }
                        }
                    }
                }
                if (AppData()->FeatureFlags.GetEnableDirectoryExport()
                    && this->Request_->HasClientCapability(NYdb::YDB_CLIENT_CAPABILITY_DIRECTORY_EXPORT)) {
                    this->Request_->AddServerHint(NYdb::YDB_CLIENT_CAPABILITY_DIRECTORY_EXPORT);
                }
                if (AppData()->FeatureFlags.GetEnableDirectoryExport() && AppData()->FeatureFlags.GetEnableRelativePaths()
                    && this->Request_->HasClientCapability(NYdb::YDB_CLIENT_CAPABILITY_DIRECTORY_EXPORT_RELATIVE)) {
                    this->Request_->AddServerHint(NYdb::YDB_CLIENT_CAPABILITY_DIRECTORY_EXPORT_RELATIVE);
                }
                return this->ReplyWithResult(Ydb::StatusIds::SUCCESS, result, ctx);
            }
            case NKikimrScheme::StatusPathDoesNotExist:
            case NKikimrScheme::StatusSchemeError: {
                return this->Reply(Ydb::StatusIds::SCHEME_ERROR, ctx);
            }
            case NKikimrScheme::StatusAccessDenied: {
                return this->Reply(Ydb::StatusIds::UNAUTHORIZED, ctx);
            }
            case NKikimrScheme::StatusNotAvailable: {
                return this->Reply(Ydb::StatusIds::UNAVAILABLE, ctx);
            }
            default: {
                return this->Reply(Ydb::StatusIds::GENERIC_ERROR, ctx);
            }
        }
    }

private:
    TString Path;
    TMaybe<TString> OverrideName;
};

class TListDirectoryRPC : public TBaseDescribe<TListDirectoryRPC, TEvListDirectoryRequest, Ydb::Scheme::ListDirectoryResult, true> {
public:
    using TBaseDescribe<TListDirectoryRPC, TEvListDirectoryRequest, Ydb::Scheme::ListDirectoryResult, true>::TBaseDescribe;
};

class TDescribePathRPC : public TBaseDescribe<TDescribePathRPC, TEvDescribePathRequest, Ydb::Scheme::DescribePathResult> {
public:
    using TBaseDescribe<TDescribePathRPC, TEvDescribePathRequest, Ydb::Scheme::DescribePathResult>::TBaseDescribe;
};

void DoListDirectoryRequest(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(new TListDirectoryRPC(p.release()));
}

template<>
IActor* TEvListDirectoryRequest::CreateRpcActor(NKikimr::NGRpcService::IRequestOpCtx* msg) {
    return new TListDirectoryRPC(msg);
}

void DoDescribePathRequest(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(new TDescribePathRPC(p.release()));
}

} // namespace NKikimr
} // namespace NGRpcService
