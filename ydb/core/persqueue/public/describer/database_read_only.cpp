#include "describer.h"

#include <ydb/core/base/path.h>
#include <ydb/core/persqueue/public/nameresolver/nameresolver.h>
#include <util/generic/hash_set.h>
#include <ydb/core/persqueue/common/actor.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>

namespace NKikimr::NPQ::NDescriber {
namespace {

class TDatabaseReadOnlyChecker : public TBaseActor<TDatabaseReadOnlyChecker> {
    const TString Database;
    const TActorId Owner;
    const ui64 Cookie;
    const TVector<TString> Topics;
    const bool ResolvedPaths;
    size_t NextTopic = 0;
    THashSet<TPathId> CheckedDomains;
    TActorId Pipe;
    ui64 ProbeCookie = 0;

    void SendResult(Ydb::StatusIds::StatusCode status, bool readOnly, const TString& issue = {}) {
        auto result = MakeHolder<TEvDatabaseReadOnlyCheckResult>();
        result->Status = status;
        result->ReadOnly = readOnly;
        result->Issue = issue;
        Send(Owner, result.Release(), 0, Cookie);
    }

    void Reply(Ydb::StatusIds::StatusCode status, bool readOnly, const TString& issue = {}) {
        SendResult(status, readOnly, issue);
        PassAway();
    }

    void PassAway() override {
        if (Pipe) {
            NTabletPipe::CloseClient(SelfId(), Pipe);
        }
        TBaseActor::PassAway();
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& entries = ev->Get()->Request->ResultSet;
        if (entries.size() != 1) {
            return Reply(Ydb::StatusIds::UNAVAILABLE, false, "Cannot resolve database read-only state");
        }
        const auto& entry = entries.front();
        if (entry.Status == NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown
            || entry.Status == NSchemeCache::TSchemeCacheNavigate::EStatus::RootUnknown
            || entry.Status == NSchemeCache::TSchemeCacheNavigate::EStatus::AccessDenied)
        {
            // Let the existing request handler report its normal path/ACL error.
            return Next();
        }
        if (entry.Status != NSchemeCache::TSchemeCacheNavigate::EStatus::Ok || !entry.DomainInfo) {
            return Reply(Ydb::StatusIds::UNAVAILABLE, false, "Cannot resolve database read-only state");
        }
        const auto& domain = *entries.front().DomainInfo;
        const auto schemeShard = domain.ExtractSchemeShard();
        const TPathId key(schemeShard, schemeShard == domain.DomainKey.OwnerId ? domain.DomainKey.LocalPathId : 1);
        if (!CheckedDomains.insert(key).second) {
            return Next();
        }
        NTabletPipe::TClientConfig config;
        config.RetryPolicy = {.RetryLimitCount = 3};
        Pipe = Register(NTabletPipe::CreateClient(SelfId(), schemeShard, config));
        auto request = MakeHolder<TEvPersQueue::TEvGetDatabaseReadOnly>();
        // A tenant SchemeShard stores its database at local root path 1;
        // a shared SchemeShard uses the selected logical domain's path id.
        request->Record.SetDomainPathId(schemeShard == domain.DomainKey.OwnerId
            ? domain.DomainKey.LocalPathId : 1);
        NTabletPipe::SendData(SelfId(), Pipe, request.Release(), ++ProbeCookie);
    }

    void Handle(TEvPersQueue::TEvDatabaseReadOnlyResult::TPtr& ev) {
        if (ev->Cookie != ProbeCookie) {
            return;
        }
        const auto& result = ev->Get()->Record;
        if (result.GetStatus() != Ydb::StatusIds::SUCCESS) {
            return Reply(static_cast<Ydb::StatusIds::StatusCode>(result.GetStatus()), false, result.GetIssue());
        }
        if (!result.HasReadOnly()) {
            return Reply(Ydb::StatusIds::UNAVAILABLE, false, "Incomplete database read-only response");
        }
        // An errored freeze remains fenced. A failed thaw can leave tablets
        // fenced too; callers must not interpret its target as an applied OPEN.
        if (result.GetReadOnly()) {
            return Reply(Ydb::StatusIds::SUCCESS, true);
        }
        NTabletPipe::CloseClient(SelfId(), Pipe);
        Pipe = {};
        Next();
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
        if (ev->Get()->ClientId == Pipe && ev->Get()->Status != NKikimrProto::OK) {
            Reply(Ydb::StatusIds::UNAVAILABLE, false, "Cannot connect to database SchemeShard");
        }
    }

    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev) {
        if (ev->Get()->ClientId == Pipe) {
            Reply(Ydb::StatusIds::UNAVAILABLE, false, "Database SchemeShard disconnected");
        }
    }

    void Next() {
        if (NextTopic == Max<size_t>()) {
            return Reply(Ydb::StatusIds::SUCCESS, false);
        }
        auto navigate = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        TString path;
        if (Topics.empty()) {
            path = Database;
            navigate->DatabaseName = Database;
            NextTopic = Max<size_t>();
        } else {
            if (NextTopic == Topics.size()) {
                return Reply(Ydb::StatusIds::SUCCESS, false);
            }
            const auto& topic = Topics[NextTopic++];
            if (ResolvedPaths) {
                const auto resolved = NNameResolver::ResolveSchemePath(Database, topic);
                path = resolved.Path;
                navigate->DatabaseName = resolved.NavigateDatabase;
            } else {
                const auto resolved = NNameResolver::ResolveName(Database, topic, {}, {}, true);
                if (!resolved) {
                    return Reply(Ydb::StatusIds::BAD_REQUEST, false, resolved.error());
                }
                path = resolved->Path;
                navigate->DatabaseName = resolved->NavigateDatabase;
            }
        }
        // Names are now absolute. Leave DatabaseName empty: restricting this
        // metadata probe to the connection's database would hide topics in a
        // different logical domain. Normal request authorization is unchanged.
        navigate->DatabaseName.clear();
        auto& entry = navigate->ResultSet.emplace_back();
        entry.Path = SplitPath(path);
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
        entry.ShowPrivatePath = true;
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate.Release()));
    }

    void Timeout() {
        Reply(Ydb::StatusIds::UNAVAILABLE, false, "Timed out checking database read-only state");
    }

public:
    TDatabaseReadOnlyChecker(const TString& database, TActorId owner, ui64 cookie, TVector<TString> topics, bool resolvedPaths)
        : TBaseActor(NKikimrServices::PQ_DESCRIBER)
        , Database(database)
        , Owner(owner)
        , Cookie(cookie)
        , Topics(std::move(topics))
        , ResolvedPaths(resolvedPaths)
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
        Schedule(TDuration::Seconds(5), new TEvents::TEvWakeup);
        Next();
    }

    void OnException(const std::exception&) override {
        // TBaseActor performs PassAway after this callback.
        SendResult(Ydb::StatusIds::UNAVAILABLE, false, "Cannot check database read-only state");
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(TEvPersQueue::TEvDatabaseReadOnlyResult, Handle);
            hFunc(TEvTabletPipe::TEvClientConnected, Handle);
            hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
            cFunc(TEvents::TEvWakeup::EventType, Timeout);
        }
    }
};

} // namespace

IActor* CreateDatabaseReadOnlyChecker(const TString& database, const TActorId& owner, ui64 cookie,
    TVector<TString> topics, bool resolvedPaths) {
    return new TDatabaseReadOnlyChecker(database, owner, cookie, std::move(topics), resolvedPaths);
}

} // namespace NKikimr::NPQ::NDescriber
