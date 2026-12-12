#pragma once

#include <ydb/core/kqp/query_data/kqp_query_data.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/tx_proxy.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/library/ydb_issue/proto/issue_id.pb.h>
#include <ydb/core/protos/data_events.pb.h>

#include <ydb/core/kqp/topics/kqp_topics.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/tx/long_tx_service/public/lock_handle.h>
#include <ydb/core/tx/long_tx_service/public/snapshot_handle.h>
#include <ydb/core/ydb_convert/table_profiles.h>
#include <ydb/library/accessor/accessor.h>
#include <yql/essentials/ast/yql_expr.h>

#include <ydb/library/actors/wilson/wilson_trace.h>
#include <ydb/library/actors/core/actorid.h>
#include <library/cpp/lwtrace/shuttle.h>
#include <library/cpp/protobuf/util/pb_io.h>

#include <functional>

namespace NKikimr::NGRpcService {

class IRequestCtxMtSafe;

}

namespace NKikimr::NKqp::NRm {
    class IKqpResourceManager;
}

namespace NKikimr::NKqp::NComputeActor {
    struct IKqpNodeComputeActorFactory;
}


namespace NKikimr::NKqp {

const TStringBuf ParamNamePrefix = "%kqp%";

struct TKqpSettings {
    using TConstPtr = std::shared_ptr<const TKqpSettings>;

    TKqpSettings(const TVector<NKikimrKqp::TKqpSetting>& settings)
        : Settings(settings)
    {
        auto defaultSettingsData = NResource::Find("kqp_default_settings.txt");
        TStringInput defaultSettingsStream(defaultSettingsData);
        Y_ABORT_UNLESS(TryParseFromTextFormat(defaultSettingsStream, DefaultSettings));
    }

    TKqpSettings()
        : Settings()
    {
        auto defaultSettingsData = NResource::Find("kqp_default_settings.txt");
        TStringInput defaultSettingsStream(defaultSettingsData);
        Y_ABORT_UNLESS(TryParseFromTextFormat(defaultSettingsStream, DefaultSettings));
    }

    NKikimrKqp::TKqpDefaultSettings DefaultSettings;
    TVector<NKikimrKqp::TKqpSetting> Settings;
};

struct TModuleResolverState : public TThrRefBase {
    NYql::TExprContext ExprCtx;
    NYql::IModuleResolver::TPtr ModuleResolver;
    THolder<NYql::TExprContext::TFreezeGuard> FreezeGuardHolder;
};

enum class ELocksOp {
    Unspecified = 0,
    Commit,
    Rollback
};

class IKqpGateway : public NYql::IKikimrGateway {
public:
    struct TPhysicalTxData : private TMoveOnly {
        TKqpPhyTxHolder::TConstPtr Body;
        NKikimr::NKqp::TQueryData::TPtr Params;
        ui64 QuerySpanId = 0;  // Original query's trace ID for lock-breaking attribution

        TPhysicalTxData(const TKqpPhyTxHolder::TConstPtr& body, const TQueryData::TPtr& params, ui64 querySpanId = 0)
            : Body(body)
            , Params(params)
            , QuerySpanId(querySpanId) {}
    };

    struct TKqpSnapshot {
        ui64 Step;
        ui64 TxId;

        constexpr TKqpSnapshot()
            : Step(0)
            , TxId(0)
        {}

        TKqpSnapshot(ui64 step, ui64 txId)
            : Step(step)
            , TxId(txId)
        {}

        bool IsValid() const {
            return Step != 0 || TxId != 0;
        }

        bool operator ==(const TKqpSnapshot &snapshot) const {
            return snapshot.Step == Step && snapshot.TxId == TxId;
        }

        size_t GetHash() const noexcept {
            auto tuple = std::make_tuple(Step, TxId);
            return THash<decltype(tuple)>()(tuple);
        }

        static const TKqpSnapshot InvalidSnapshot;
    };

    struct TKqpSnapshotHandle : public IKqpGateway::TGenericResult {
        TKqpSnapshot Snapshot;
        NKqp::TSnapshotHandle Handle;
        NActors::TActorId ManagingActor;
        NKikimrIssues::TStatusIds::EStatusCode Status =  NKikimrIssues::TStatusIds::UNKNOWN;
    };

    struct TKqpTableProfilesResult : public IKqpGateway::TGenericResult {
        TTableProfiles Profiles;
    };

    struct TExecPhysicalRequest : private TMoveOnly {
    public:

        TExecPhysicalRequest(NKikimr::NKqp::TTxAllocatorState::TPtr txAlloc)
            : TxAlloc(txAlloc)
        {}

        bool AllowTrailingResults = false;
        NKikimrKqp::EQueryType QueryType = NKikimrKqp::EQueryType::QUERY_TYPE_UNDEFINED;
        NKikimr::TControlWrapper PerRequestDataSizeLimit;
        NKikimr::TControlWrapper MaxShardCount;
        TVector<TPhysicalTxData> Transactions;
        NKikimr::NKqp::TTxAllocatorState::TPtr TxAlloc;
        ELocksOp LocksOp = ELocksOp::Unspecified;
        TMaybe<ui64> AcquireLocksTxId;
        TDuration Timeout;
        TMaybe<TDuration> CancelAfter;
        ui32 MaxComputeActors = 10'000;
        ui32 MaxAffectedShards = 0;
        ui64 TotalReadSizeLimitBytes = 0;
        ui64 MkqlMemoryLimit = 0; // old engine compatibility
        ui64 PerShardKeysSizeLimitBytes = 0;
        Ydb::Table::QueryStatsCollection::Mode StatsMode = Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE;
        bool CollectAffectedRows = false;
        TDuration ProgressStatsPeriod;
        TKqpSnapshot Snapshot = TKqpSnapshot();
        std::shared_ptr<NKikimr::NKqp::NRm::IKqpResourceManager> ResourceManager_;
        std::shared_ptr<NKikimr::NKqp::NComputeActor::IKqpNodeComputeActorFactory> CaFactory_;
        NKqpProto::EIsolationLevel IsolationLevel = NKqpProto::ISOLATION_LEVEL_UNDEFINED;
        TMaybe<NKikimrKqp::TRlPath> RlPath;
        bool NeedTxId = true;
        bool FlushEffects = false;
        bool DisablePessimisticLocks = false;
        bool SaveQueryPhysicalGraph = false;  // Used only in execute script queries
        bool CompiledWithPgCompatibilityDisabled = false;
        std::shared_ptr<const NKikimrKqp::TQueryPhysicalGraph> QueryPhysicalGraph;

        NLWTrace::TOrbit Orbit;
        NWilson::TTraceId TraceId;
        TString UserTraceId;
        ui64 QuerySpanId = 0;  // QuerySpanId of the current query being executed

        NTopic::TTopicOperations TopicOperations;

        ui64 OutputChunkMaxSize = 0;

        bool IsTrailingResultsAllowed() const {
            return AllowTrailingResults && (
                QueryType == NKikimrKqp::EQueryType::QUERY_TYPE_SQL_GENERIC_QUERY ||
                QueryType == NKikimrKqp::EQueryType::QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY
            );
        }
    };

    struct TExecPhysicalResult : public TGenericResult {
        NKikimrKqp::TExecuterTxResult ExecuterResult;
        NLongTxService::TLockHandle LockHandle;
        TVector<NKikimrMiniKQL::TResult> Results;
        TVector<TString> BinaryResults;
        bool ExpectBinaryResults = false;
    };

    struct TAstQuerySettings {
        bool IsInternalCall = false;
        Ydb::Table::QueryStatsCollection::Mode CollectStats = Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE;
    };

public:
    virtual TString GetDatabase() = 0;
    virtual TString GetDatabaseId() = 0;

    /* Scheme */
    virtual NThreading::TFuture<TKqpTableProfilesResult> GetTableProfiles() = 0;
    virtual NThreading::TFuture<TGenericResult> ModifyScheme(NKikimrSchemeOp::TModifyScheme&& modifyScheme) = 0;

    /* Compute */
    virtual NThreading::TFuture<TExecPhysicalResult> ExecuteLiteral(TExecPhysicalRequest&& request,
        TQueryData::TPtr params, ui32 txIndex) = 0;
    using NYql::IKikimrGateway::ExecuteLiteralInstant;

    /* Scripting */
    virtual NThreading::TFuture<TQueryResult> ExplainDataQueryAst(const TString& cluster, const TString& query) = 0;

    virtual NThreading::TFuture<TQueryResult> ExecDataQueryAst(const TString& cluster, const TString& query,
        TQueryData::TPtr params, const TAstQuerySettings& settings,
        const Ydb::Table::TransactionSettings& txSettings, const TMaybe<TString>& traceId) = 0;

    virtual NThreading::TFuture<TQueryResult> ExplainScanQueryAst(const TString& cluster, const TString& query) = 0;

    virtual NThreading::TFuture<TQueryResult> ExecScanQueryAst(const TString& cluster, const TString& query,
         TQueryData::TPtr params, const TAstQuerySettings& settings, ui64 rowsLimit) = 0;

    virtual NThreading::TFuture<TQueryResult> StreamExecDataQueryAst(const TString& cluster, const TString& query,
         TQueryData::TPtr, const TAstQuerySettings& settings,
        const Ydb::Table::TransactionSettings& txSettings, const NActors::TActorId& target, const TMaybe<TString>& traceId) = 0;

    virtual NThreading::TFuture<TQueryResult> StreamExecScanQueryAst(const TString& cluster, const TString& query,
         TQueryData::TPtr, const TAstQuerySettings& settings, const NActors::TActorId& target,
         std::shared_ptr<NGRpcService::IRequestCtxMtSafe> rpcCtx) = 0;

    virtual NThreading::TFuture<TQueryResult> ExecGenericQuery(const TString& cluster, const TString& query,
        TQueryData::TPtr params, const TAstQuerySettings& settings,
        const Ydb::Table::TransactionSettings& txSettings, const TMaybe<TString>& traceId) = 0;

    virtual NThreading::TFuture<TQueryResult> ExplainGenericQuery(const TString& cluster, const TString& query) = 0;

    virtual NThreading::TFuture<TQueryResult> StreamExecGenericQuery(const TString& cluster, const TString& query,
         TQueryData::TPtr params, const TAstQuerySettings& settings,
        const Ydb::Table::TransactionSettings& txSettings, const NActors::TActorId& target, const TMaybe<TString>& traceId) = 0;
};

// The optional provider overrides traceId, even when it returns empty.
// It must retain any captured context.
TIntrusivePtr<IKqpGateway> CreateKikimrIcGateway(const TString& cluster, NKikimrKqp::EQueryType queryType, const TString& database, const TString& databaseId,
    std::shared_ptr<IKqpGateway::IKqpTableMetadataLoader>&& metadataLoader, NActors::TActorSystem* actorSystem,
    ui32 nodeId, TKqpRequestCounters::TPtr counters, const NKikimrConfig::TQueryServiceConfig& queryServiceConfig = NKikimrConfig::TQueryServiceConfig(),
    NWilson::TTraceId traceId = {}, std::function<NWilson::TTraceId()> traceParentProvider = {});

} // namespace NKikimr::NKqp

template<>
struct THash<NKikimr::NKqp::IKqpGateway::TKqpSnapshot> {
    inline size_t operator()(const NKikimr::NKqp::IKqpGateway::TKqpSnapshot& snapshot) const {
        return snapshot.GetHash();
    }
};
