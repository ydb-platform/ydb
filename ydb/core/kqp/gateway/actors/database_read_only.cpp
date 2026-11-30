#include "database_read_only.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <util/generic/guid.h>

namespace NKikimr::NKqp {
namespace {

class TDatabaseReadOnlyActor : public TActorBootstrapped<TDatabaseReadOnlyActor> {
    const TString Database;
    const TString Path;
    const bool ReadOnly;
    const TString UserToken;
    const TString RequestId = CreateGuidAsString();
    NThreading::TPromise<NYql::IKikimrGateway::TGenericResult> Promise;
    ui64 SchemeShardId = 0;
    ui64 LocalPathId = 0;
    TActorId Pipe;
    bool Accepted = false;

    void Finish(ui32 status, const TString& issue = {}) {
        NYql::IKikimrGateway::TGenericResult result;
        if (status == Ydb::StatusIds::SUCCESS) {
            result.SetSuccess();
        } else {
            result.SetStatus(NYql::YqlStatusFromYdbStatus(status));
            result.AddIssue(NYql::TIssue(issue));
        }
        Promise.SetValue(std::move(result));
        PassAway();
    }

    void PassAway() override {
        if (Pipe) {
            NTabletPipe::CloseClient(SelfId(), Pipe);
        }
        TActorBootstrapped::PassAway();
    }

    void SendRequest() {
        if (!Pipe) {
            NTabletPipe::TClientConfig config;
            config.RetryPolicy = {.RetryLimitCount = 3};
            Pipe = Register(NTabletPipe::CreateClient(SelfId(), SchemeShardId, config));
        }
        auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDatabaseFreeze>();
        request->Record.SetPathId(LocalPathId);
        request->Record.SetFreeze(ReadOnly);
        request->Record.SetRequestId(RequestId);
        request->Record.SetUserToken(UserToken);
        request->Record.SetGetOnly(Accepted);
        NTabletPipe::SendData(SelfId(), Pipe, request.Release());
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& entries = ev->Get()->Request->ResultSet;
        if (entries.size() != 1 || entries.front().Status != NSchemeCache::TSchemeCacheNavigate::Ok
            || !entries.front().DomainInfo)
        {
            return Finish(Ydb::StatusIds::SCHEME_ERROR, "Cannot resolve database for DATA_READ_ONLY");
        }
        const auto& entry = entries.front();
        if (entry.Kind != NSchemeCache::TSchemeCacheNavigate::KindSubdomain
            && entry.Kind != NSchemeCache::TSchemeCacheNavigate::KindExtSubdomain)
        {
            return Finish(Ydb::StatusIds::BAD_REQUEST, "DATA_READ_ONLY requires a database path");
        }
        const auto& domain = *entry.DomainInfo;
        SchemeShardId = domain.DomainKey.OwnerId;
        LocalPathId = domain.DomainKey.LocalPathId;
        SendRequest();
        Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup);
    }

    void Handle(NSchemeShard::TEvSchemeShard::TEvDatabaseFreezeResult::TPtr& ev) {
        const auto& result = ev->Get()->Record;
        if (result.GetReady()) {
            return Finish(result.GetStatus(), result.GetIssue());
        }
        Accepted = true;
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
        if (ev->Get()->ClientId == Pipe && ev->Get()->Status != NKikimrProto::OK) {
            NTabletPipe::CloseClient(SelfId(), Pipe);
            Pipe = {};
        }
    }

    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev) {
        if (ev->Get()->ClientId == Pipe) {
            Pipe = {};
        }
    }

    void Wakeup() {
        SendRequest();
        Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup);
    }

    void Handle(TEvKqp::TEvAbortExecution::TPtr&) {
        Finish(Ydb::StatusIds::CANCELLED, "Stopped waiting for DATA_READ_ONLY; an accepted transition continues");
    }

public:
    TDatabaseReadOnlyActor(const TString& database, const TString& path, bool readOnly,
        const TString& userToken, NThreading::TPromise<NYql::IKikimrGateway::TGenericResult> promise)
        : Database(database), Path(path), ReadOnly(readOnly), UserToken(userToken), Promise(std::move(promise))
    {}

    void Bootstrap() {
        auto navigate = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        navigate->DatabaseName = Database;
        auto& entry = navigate->ResultSet.emplace_back();
        entry.Path = SplitPath(Path);
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
        entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByPath;
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate.Release()));
        Become(&TThis::StateWork);
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(NSchemeShard::TEvSchemeShard::TEvDatabaseFreezeResult, Handle);
            hFunc(TEvTabletPipe::TEvClientConnected, Handle);
            hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
            hFunc(TEvKqp::TEvAbortExecution, Handle);
            cFunc(TEvents::TEvWakeup::EventType, Wakeup);
        }
    }
};

} // namespace

IActor* CreateDatabaseReadOnlyActor(const TString& database, const TString& path, bool readOnly,
    const TString& userToken, NThreading::TPromise<NYql::IKikimrGateway::TGenericResult> promise)
{
    return new TDatabaseReadOnlyActor(database, path, readOnly, userToken, std::move(promise));
}

} // namespace NKikimr::NKqp
