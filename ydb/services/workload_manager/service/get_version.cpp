#include "get_version.h"

#include <ydb/core/base/path.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/query_actor/query_actor.h>
#include <ydb/library/sql_identifier/sql_identifier.h>
#include <ydb/services/metadata/service.h>
#include <ydb/services/workload_manager/common/helpers.h>
#include <ydb/services/workload_manager/metadata_subscription/resource_pool_classifier/behaviour.h>

namespace NKikimr::NWorkloadManager {
namespace {

using namespace NActors;
using TNavigate = NSchemeCache::TSchemeCacheNavigate;

class THistoryCount : public TQueryBase {
public:
    THistoryCount(TEvGetVersion::TPtr request, TString history, TString pools)
        : TQueryBase(NKikimrServices::KQP_WORKLOAD_SERVICE, {}, {}, true)
        , Request(std::move(request))
        , History(std::move(history))
        , Pools(std::move(pools))
    {}

private:
    void OnRunQuery() override {
        NYdb::TParamsBuilder params;
        params.AddParam("$database").Utf8(Request->Get()->DatabaseId).Build();
        RunDataQuery(TStringBuilder() << "DECLARE $database AS Utf8; SELECT COUNT(*) FROM "
            << QuoteYqlIdentifier(History) << " WHERE database = $database;", &params);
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
    const TString History;
    const TString Pools;
    TString Version;
};

class TGetVersion : public TActorBootstrapped<TGetVersion> {
public:
    explicit TGetVersion(TEvGetVersion::TPtr request)
        : Request(std::move(request))
    {}

    void Bootstrap() {
        if (!Request->Get()->DatabaseId || !NMetadata::NProvider::TServiceOperator::IsEnabled()) {
            return Reply(Ydb::StatusIds::PRECONDITION_FAILED, {}, "Database id and metadata service are required");
        }
        History = CanonizePath(TResourcePoolClassifierConfig::GetBehaviour()->GetStorageHistoryTablePath());
        auto navigate = MakeHolder<TNavigate>();
        for (const TString& path : {DatabaseIdToDatabase(Request->Get()->DatabaseId) + "/.metadata/workload_manager/pools", History}) {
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

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& entries = ev->Get()->Request->ResultSet;
        for (const auto& entry : entries) {
            if (entry.Status != TNavigate::EStatus::Ok && entry.Status != TNavigate::EStatus::PathErrorUnknown) {
                return Reply(entry.Status == TNavigate::EStatus::AccessDenied ? Ydb::StatusIds::UNAUTHORIZED : Ydb::StatusIds::UNAVAILABLE,
                    {}, TStringBuilder() << "Cannot resolve " << CanonizePath(entry.Path) << ": " << entry.Status);
            }
        }
        const auto& pools = entries.at(0);
        TString version = "no-pools";
        if (pools.Status == TNavigate::EStatus::Ok) {
            if (!pools.Self || !pools.Self->Info.GetVersion().HasChildrenVersion()) {
                return Reply(Ydb::StatusIds::INTERNAL_ERROR, {}, "Missing pools directory version");
            }
            const auto& id = pools.TableId.PathId;
            version = TStringBuilder() << id.OwnerId << ':' << id.LocalPathId << '-' << pools.Self->Info.GetVersion().GetChildrenVersion();
        }
        if (entries.at(1).Status == TNavigate::EStatus::PathErrorUnknown) {
            return Reply(Ydb::StatusIds::SUCCESS, version + "-0");
        }
        Register(new THistoryCount(std::move(Request), std::move(History), std::move(version)));
        PassAway();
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
};

}

IActor* CreateGetVersionActor(TEvGetVersion::TPtr request) {
    return new TGetVersion(std::move(request));
}

}
