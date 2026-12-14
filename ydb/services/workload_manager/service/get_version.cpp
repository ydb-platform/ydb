#include "get_version.h"

#include <ydb/core/base/path.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <ydb/library/query_actor/query_actor.h>
#include <ydb/library/sql_identifier/sql_identifier.h>
#include <ydb/services/metadata/service.h>
#include <ydb/services/workload_manager/metadata_subscription/resource_pool_classifier/behaviour.h>

namespace NKikimr::NWorkloadManager {
namespace {

using namespace NActors;
using TNavigate = NSchemeCache::TSchemeCacheNavigate;

class THistoryCount: public TQueryBase {
public:
    THistoryCount(TEvGetVersion::TPtr request, TString databaseId, const TString& metadataDatabase, TString history, TString pools)
        : TQueryBase(NKikimrServices::KQP_WORKLOAD_SERVICE, {}, metadataDatabase, true)
        , Request(std::move(request))
        , DatabaseId(std::move(databaseId))
        , History(std::move(history))
        , Pools(std::move(pools))
    {
    }

private:
    void OnRunQuery() override {
        NYdb::TParamsBuilder params;
        params.AddParam("$database").Utf8(DatabaseId).Build();
        RunDataQuery(TStringBuilder() << "DECLARE $database AS Utf8; SELECT COUNT(*) FROM " << QuoteYqlIdentifier(History)
                                      << " WHERE database = $database;", &params);
    }

    void OnQueryResult() override {
        Y_ENSURE(ResultSets.size() == 1, "Missing classifier history count");
        NYdb::TResultSetParser rows(ResultSets.front());
        Y_ENSURE(rows.TryNextRow(), "Missing classifier history count");
        Version = TStringBuilder() << Pools << '-' << rows.ColumnParser(0).GetUint64();
        Finish();
    }

    void OnFinish(Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues) override {
        Send(Request->Sender, new TEvGetVersionResponse(status, std::move(Version), std::move(issues)), 0, Request->Cookie);
    }

    TEvGetVersion::TPtr Request;
    const TString DatabaseId;
    const TString History;
    const TString Pools;
    TString Version;
};

class TGetVersion: public TActorBootstrapped<TGetVersion> {
public:
    explicit TGetVersion(TEvGetVersion::TPtr request)
        : Request(std::move(request))
    {
    }

    void Bootstrap() {
        const auto& database = Request->Get()->Database;
        if (!database || !NMetadata::NProvider::TServiceOperator::IsEnabled()) {
            return Reply(Ydb::StatusIds::PRECONDITION_FAILED, {}, "Database path and metadata service are required");
        }
        auto navigate = MakeHolder<TNavigate>();
        for (const TString& path : { database, database + "/.metadata/workload_manager/pools" }) {
            auto& entry = navigate->ResultSet.emplace_back();
            entry.Path = SplitPath(path);
            entry.Operation = TNavigate::OpPath;
            entry.ShowPrivatePath = true;
            entry.SyncVersion = true;
        }
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate.Release()));
        Become(&TGetVersion::State);
    }

private:
    STRICT_STFUNC(State, hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);)
    STRICT_STFUNC(StateResources, hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleResources);)
    STRICT_STFUNC(StateHistory, hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleHistory);)

    bool Check(const TNavigate::TEntry& entry) {
        if (entry.Status == TNavigate::EStatus::Ok) {
            return true;
        }
        Reply(entry.Status == TNavigate::EStatus::AccessDenied ? Ydb::StatusIds::UNAUTHORIZED : Ydb::StatusIds::UNAVAILABLE, {},
            TStringBuilder() << "Cannot resolve " << CanonizePath(entry.Path) << ": " << entry.Status);
        return false;
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& entries = ev->Get()->Request->ResultSet;
        const auto& db = entries.at(0);
        const auto& pools = entries.at(1);
        if (!Check(db) || (pools.Status != TNavigate::EStatus::PathErrorUnknown && !Check(pools))) {
            return;
        }
        if (!db.DomainInfo) {
            return Reply(Ydb::StatusIds::INTERNAL_ERROR, {}, "Missing workload database domain");
        }
        if (pools.Status == TNavigate::EStatus::Ok) {
            if (!pools.Self || !pools.Self->Info.GetVersion().HasChildrenVersion()) {
                return Reply(Ydb::StatusIds::INTERNAL_ERROR, {}, "Missing pools directory version");
            }
            const auto& id = pools.TableId.PathId;
            Pools = TStringBuilder() << id.OwnerId << ':' << id.LocalPathId << '-' << pools.Self->Info.GetVersion().GetChildrenVersion();
        }
        const auto& database = Request->Get()->Database;
        DatabaseId = CreateDatabaseId(database, db.DomainInfo->IsServerless(), db.DomainInfo->DomainKey);
        if (!db.DomainInfo->IsServerless()) {
            return ResolveHistory(database);
        }

        auto navigate = MakeHolder<TNavigate>();
        auto& resource = navigate->ResultSet.emplace_back();
        resource.RequestType = TNavigate::TEntry::ERequestType::ByTableId;
        resource.TableId = db.DomainInfo->ResourcesDomainKey;
        resource.Operation = TNavigate::OpPath;
        resource.RedirectRequired = false;
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate.Release()));
        Become(&TGetVersion::StateResources);
    }

    void HandleResources(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& resource = ev->Get()->Request->ResultSet.at(0);
        if (Check(resource)) {
            ResolveHistory(CanonizePath(resource.Path));
        }
    }

    void ResolveHistory(const TString& database) {
        MetadataDatabase = database;
        History = TResourcePoolClassifierConfig::GetBehaviour()->GetStorageHistoryTablePathForDatabase(database);
        auto navigate = MakeHolder<TNavigate>();
        auto& entry = navigate->ResultSet.emplace_back();
        entry.Path = SplitPath(History);
        entry.Operation = TNavigate::OpPath;
        entry.ShowPrivatePath = true;
        entry.SyncVersion = true;
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate.Release()));
        Become(&TGetVersion::StateHistory);
    }

    void HandleHistory(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& history = ev->Get()->Request->ResultSet.at(0);
        if (history.Status == TNavigate::EStatus::PathErrorUnknown) {
            return Reply(Ydb::StatusIds::SUCCESS, Pools + "-0");
        }
        if (Check(history)) {
            Register(new THistoryCount(std::move(Request), std::move(DatabaseId), MetadataDatabase, std::move(History), std::move(Pools)));
            PassAway();
        }
    }

    void Reply(Ydb::StatusIds::StatusCode status, TString version, const TString& error = {}) {
        NYql::TIssues issues;
        if (error) {
            issues.AddIssue(error);
        }
        Send(Request->Sender, new TEvGetVersionResponse(status, std::move(version), std::move(issues)), 0, Request->Cookie);
        PassAway();
    }

    TEvGetVersion::TPtr Request;
    TString History;
    TString MetadataDatabase;
    TString DatabaseId;
    TString Pools = "no-pools";
};

}   // namespace

IActor* CreateGetVersionActor(TEvGetVersion::TPtr request) {
    return new TGetVersion(std::move(request));
}

}   // namespace NKikimr::NWorkloadManager
