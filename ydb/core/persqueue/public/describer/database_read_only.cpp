#include "describer.h"

#include <ydb/core/base/path.h>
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
    TActorId Pipe;

    void Reply(Ydb::StatusIds::StatusCode status, bool readOnly, const TString& issue = {}) {
        auto result = MakeHolder<TEvDatabaseReadOnlyCheckResult>();
        result->Status = status;
        result->ReadOnly = readOnly;
        result->Issue = issue;
        Send(Owner, result.Release(), 0, Cookie);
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
        if (entries.size() != 1 || entries.front().Status != NSchemeCache::TSchemeCacheNavigate::Ok
            || !entries.front().DomainInfo)
        {
            return Reply(Ydb::StatusIds::UNAVAILABLE, false, "Cannot resolve database read-only state");
        }
        const auto& domain = *entries.front().DomainInfo;
        const auto schemeShard = domain.ExtractSchemeShard();
        NTabletPipe::TClientConfig config;
        config.RetryPolicy = {.RetryLimitCount = 3};
        Pipe = Register(NTabletPipe::CreateClient(SelfId(), schemeShard, config));
        auto request = MakeHolder<TEvPersQueue::TEvGetDatabaseReadOnly>();
        // A tenant SchemeShard stores its database at local root path 1;
        // a shared SchemeShard uses the selected logical domain's path id.
        request->Record.SetDomainPathId(schemeShard == domain.DomainKey.OwnerId
            ? domain.DomainKey.LocalPathId : 1);
        NTabletPipe::SendData(SelfId(), Pipe, request.Release());
    }

    void Handle(TEvPersQueue::TEvDatabaseReadOnlyResult::TPtr& ev) {
        const auto& result = ev->Get()->Record;
        if (!result.HasReadOnly()) {
            return Reply(static_cast<Ydb::StatusIds::StatusCode>(result.GetStatus()), false, result.GetIssue());
        }
        // An errored freeze remains fenced. A failed thaw can leave tablets
        // fenced too; callers must not interpret its target as an applied OPEN.
        Reply(Ydb::StatusIds::SUCCESS, result.GetReadOnly()
            || (result.GetReady() && result.GetStatus() != Ydb::StatusIds::SUCCESS));
    }

    void Timeout() {
        Reply(Ydb::StatusIds::UNAVAILABLE, false, "Timed out checking database read-only state");
    }

public:
    TDatabaseReadOnlyChecker(const TString& database, TActorId owner, ui64 cookie)
        : TBaseActor(NKikimrServices::PQ_DESCRIBER)
        , Database(database), Owner(owner), Cookie(cookie)
    {}

    void Bootstrap() {
        auto navigate = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        navigate->DatabaseName = Database;
        auto& entry = navigate->ResultSet.emplace_back();
        entry.Path = SplitPath(Database);
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate.Release()));
        Schedule(TDuration::Seconds(5), new TEvents::TEvWakeup);
        Become(&TThis::StateWork);
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(TEvPersQueue::TEvDatabaseReadOnlyResult, Handle);
            cFunc(TEvents::TEvWakeup::EventType, Timeout);
        }
    }
};

} // namespace

IActor* CreateDatabaseReadOnlyChecker(const TString& database, const TActorId& owner, ui64 cookie) {
    return new TDatabaseReadOnlyChecker(database, owner, cookie);
}

} // namespace NKikimr::NPQ::NDescriber
