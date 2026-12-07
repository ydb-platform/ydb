#include "kqp_executer.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/request_types.h>
#include <ydb/core/grpc_services/cancelation/cancelation_event.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/mvcc_version.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/common/stats/query_stats.h>
#include <ydb/core/protos/kqp_stats.pb.h>
#include <ydb/core/tx/replication/checksum/checksum.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/public/api/protos/ydb_query_stats.pb.h>

#include <yql/essentials/minikql/mkql_string_util.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

namespace NKikimr::NKqp {
namespace {

class TPublishChecksumScan: public TActorBootstrapped<TPublishChecksumScan> {
public:
    TPublishChecksumScan(TActorId parent, const NReplication::NChecksum::TSettings& settings, TString sql, const TString& poolId,
        const std::optional<NResourcePool::TPoolSettings>& poolConfig)
        : Parent(parent)
        , Deadline(settings.Deadline)
        , Algorithm(settings.Algorithm)
    {
        Request->Record.SetUserToken(settings.UserToken ? *settings.UserToken : NACLib::TSystemUsers::Metadata().SerializeAsString());
        Request->Record.SetRequestType(TString(NRequestTypes::ChecksumTable));
        Request->SetPoolId(poolId);
        if (poolConfig) {
            Request->SetPoolConfig(*poolConfig);
        }
        auto& query = *Request->Record.MutableRequest();
        query.SetIsInternalCall(true);
        query.SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
        query.SetType(NKikimrKqp::QUERY_TYPE_SQL_DML);
        query.SetDatabase(settings.Database);
        query.SetQuery(std::move(sql));
        query.MutableQueryCachePolicy()->set_keep_in_cache(true);
        query.SetMvccVersion(FormatMvccVersion(settings.Snapshot));
        query.MutableTxControl()->mutable_begin_tx()->mutable_snapshot_read_only();
        query.MutableTxControl()->set_commit_tx(true);
        // RU accounting needs the scan metrics even when the caller omits query statistics.
        query.SetCollectStats(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_BASIC);
    }

    void Bootstrap() {
        const auto now = TActivationContext::Now();
        if (now >= Deadline) {
            auto result = MakeHolder<NReplication::NChecksum::TEvResult>();
            result->Status = Ydb::StatusIds::TIMEOUT;
            result->Issues.AddIssue("Checksum deadline expired");
            Send(Parent, result.Release());
            return PassAway();
        }
        Request->Record.MutableRequest()->SetTimeoutMs(Max<ui64>(1, (Deadline - now).MilliSeconds()));
        ActorIdToProto(SelfId(), Request->Record.MutableRequestActorId());
        ActorIdToProto(SelfId(), Request->Record.MutableCancelationActor());
        // A sessionless request to the local proxy keeps the inherited pool settings in memory.
        Send(MakeKqpProxyID(SelfId().NodeId()), Request.Release());
        Become(&TThis::StateWork);
    }

private:
    void Handle(TEvKqp::TEvQueryResponse::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        const auto& response = record.GetResponse();
        auto result = MakeHolder<NReplication::NChecksum::TEvResult>();
        result->Status = record.GetYdbStatus();
        NYql::IssuesFromMessage(response.GetQueryIssues(), result->Issues);
        if (result->Status == Ydb::StatusIds::SUCCESS) {
            result->ReadChecksumRow(response.YdbResultsSize() == 1 ? &response.GetYdbResults(0) : nullptr, Algorithm);
        }
        if (response.HasQueryStats()) {
            auto stats = std::make_unique<Ydb::TableStats::QueryStats>();
            FillQueryStats(*stats, response);
            result->ScanStats = std::move(stats);
        }
        Send(Parent, result.Release());
        PassAway();
    }

    void Handle(NGRpcService::TEvSubscribeGrpcCancel::TPtr& ev) {
        Session = ActorIdFromProto(ev->Get()->Record.GetSubscriber());
    }

    void Cancel() {
        if (Session) {
            Send(Session, new NGRpcService::TEvClientLost());
        }
        // A later cancellation subscription bounces to the session as undelivered.
        PassAway();
    }

    STRICT_STFUNC(StateWork,
        hFunc(TEvKqp::TEvQueryResponse, Handle);
        hFunc(NGRpcService::TEvSubscribeGrpcCancel, Handle);
        cFunc(TEvents::TEvPoison::EventType, Cancel);
    )

    const TActorId Parent;
    const TInstant Deadline;
    const TString Algorithm;
    THolder<TEvKqp::TEvQueryRequest> Request = MakeHolder<TEvKqp::TEvQueryRequest>();
    TActorId Session;
};

class TKqpPublishChecksumExecuter: public TActorBootstrapped<TKqpPublishChecksumExecuter> {
    using TResponse = TEvKqpExecuter::TEvTxResponse;

public:
    TKqpPublishChecksumExecuter(TKqpPhyTxHolder::TConstPtr tx, TActorId target, const TString& database,
        TIntrusiveConstPtr<NACLib::TUserToken> userToken, TInstant deadline, TTxAllocatorState::TPtr alloc, bool streamResult,
        NFormats::TFormatsSettings formats, const TUserRequestContext& requestContext)
        : Tx(std::move(tx))
        , Target(target)
        , StreamResult(streamResult)
        , Formats(std::move(formats))
        , Response(std::make_unique<TResponse>(std::move(alloc), TResponse::EExecutionType::Scheme))
    {
        const auto& publication = Tx->GetSchemeOperation().GetPublishChecksum();
        Settings.Database = database;
        Settings.Path = publication.GetTable();
        if (!Settings.Path.StartsWith('/')) {
            Settings.Path = database + "/" + Settings.Path;
        }
        Settings.Algorithm = publication.GetAlgorithm();
        Settings.CreateScan = [poolId = requestContext.PoolId, poolConfig = requestContext.PoolConfig](
                                  TActorId parent, const NReplication::NChecksum::TSettings& settings, TString sql) {
            return new TPublishChecksumScan(parent, settings, std::move(sql), poolId, poolConfig);
        };
        Settings.Deadline = deadline;
        if (userToken && !userToken->GetSerializedToken().empty()) {
            Settings.UserToken = userToken->GetSerializedToken();
        }
    }

    static constexpr auto ActorActivityType() {
        return NKikimrServices::TActivity::KQP_EXECUTER_ACTOR;
    }

    void Bootstrap() {
        if (!AppData()->FeatureFlags.GetEnableChecksumTable()) {
            return Finish(Ydb::StatusIds::PRECONDITION_FAILED, { NYql::TIssue("CHECKSUM TABLE is disabled") });
        }
        if (!AppData()->FeatureFlags.GetEnableAsyncReplicationChecksumCheck()) {
            return Finish(Ydb::StatusIds::PRECONDITION_FAILED, { NYql::TIssue("CDC checksums are disabled") });
        }

        Settings.Deadline = Min(Settings.Deadline, TActivationContext::Now() + TDuration::Hours(1));
        const auto& feeds = Tx->GetSchemeOperation().GetPublishChecksum().GetChangefeeds();
        Publisher = Register(NReplication::NChecksum::PublishChecksum(SelfId(), std::move(Settings), { feeds.begin(), feeds.end() }));
        Become(&TThis::StateWork);
    }

private:
    void Handle(NReplication::NChecksum::TEvResult::TPtr& ev) {
        if (ev->Sender != Publisher) {
            return;
        }
        Publisher = {};
        const auto& result = *ev->Get();
        if (result.ScanStats) {
            auto* stats = Response->Record.MutableResponse()->MutableResult()->MutableStats();
            stats->SetCpuTimeUs(result.ScanStats->total_cpu_time_us());
            stats->SetDurationUs(result.ScanStats->total_duration_us());
            NKqpProto::TKqpExecutionExtraStats extra;
            for (const auto& phase : result.ScanStats->query_phases()) {
                extra.SetAffectedShards(extra.GetAffectedShards() + phase.affected_shards());
                for (const auto& table : phase.table_access()) {
                    auto* reads = stats->AddTables();
                    reads->SetTablePath(table.name());
                    reads->SetReadRows(table.reads().rows());
                    reads->SetReadBytes(table.reads().bytes());
                    reads->SetAffectedPartitions(table.partitions_count());
                }
            }
            stats->MutableExtra()->PackFrom(extra);
        }
        if (result.Status != Ydb::StatusIds::SUCCESS) {
            return Finish(result.Status, result.Issues);
        }

        {
            auto guard = Response->AllocState->TypeEnv.BindAllocator();
            Response->InitTxResult(Tx);
            auto& output = Response->TxResults.front();
            const auto* type = static_cast<NMiniKQL::TStructType*>(output.MkqlItemType);
            NUdf::TUnboxedValue* items = nullptr;
            auto row = Response->AllocState->HolderFactory.CreateDirectArrayHolder(type->GetMembersCount(), items);
            const auto& algorithm = Tx->GetSchemeOperation().GetPublishChecksum().GetAlgorithm();
            const auto& hash = result.Checksum.Hash;
            items[type->GetMemberIndex("algorithm")] = NMiniKQL::MakeString(NUdf::TStringRef(algorithm.data(), algorithm.size()));
            items[type->GetMemberIndex("count")] = NUdf::TUnboxedValuePod(result.Checksum.RowCount);
            items[type->GetMemberIndex("hash")] = NMiniKQL::MakeString(NUdf::TStringRef(hash.data(), hash.size()));
            items[type->GetMemberIndex("version")] = NUdf::TUnboxedValuePod(ui32(1));
            output.Rows.emplace_back(std::move(row));
            Response->ResultRowsCount = 1;

            if (StreamResult) {
                auto data = MakeHolder<TEvKqpExecuter::TEvStreamData>();
                data->Record.SetSeqNo(1);
                data->Record.SetQueryResultIndex(*output.QueryResultIndex);
                data->Record.SetFinished(true);
                output.FillYdb(data->Record.MutableResultSet(), Formats, true, {});
                Send(Target, data.Release());
                return;
            }
        }
        Finish(Ydb::StatusIds::SUCCESS);
    }

    void Finish(Ydb::StatusIds::StatusCode status, const NYql::TIssues& issues = {}) {
        if (Publisher) {
            Send(Publisher, new TEvents::TEvPoison());
        }
        auto* response = Response->Record.MutableResponse();
        response->SetStatus(status);
        NYql::IssuesToMessage(issues, response->MutableIssues());
        Send(Target, Response.release());
        PassAway();
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NReplication::NChecksum::TEvResult, Handle);
            case TEvKqpExecuter::TEvStreamDataAck::EventType:
                if (!Publisher && StreamResult) {
                    Finish(Ydb::StatusIds::SUCCESS);
                }
                break;
            case TEvKqp::TEvAbortExecution::EventType: {
                auto* abort = ev->Get<TEvKqp::TEvAbortExecution>();
                Finish(NYql::NDq::DqStatusToYdbStatus(abort->Record.GetStatusCode()), abort->GetIssues());
                break;
            }
            case TEvKqpBuffer::TEvError::EventType: {
                auto* error = ev->Get<TEvKqpBuffer::TEvError>();
                Finish(NYql::NDq::DqStatusToYdbStatus(error->StatusCode), error->Issues);
                break;
            }
        }
    }

    const TKqpPhyTxHolder::TConstPtr Tx;
    const TActorId Target;
    const bool StreamResult;
    const NFormats::TFormatsSettings Formats;
    std::unique_ptr<TResponse> Response;
    NReplication::NChecksum::TSettings Settings;
    TActorId Publisher;
};

}   // namespace

IActor* CreateKqpPublishChecksumExecuter(TKqpPhyTxHolder::TConstPtr tx, const TActorId& target, const TString& database,
    TIntrusiveConstPtr<NACLib::TUserToken> userToken, TInstant deadline, TTxAllocatorState::TPtr alloc, bool streamResult,
    NFormats::TFormatsSettings formats, const TUserRequestContext& requestContext) {
    return new TKqpPublishChecksumExecuter(
        std::move(tx), target, database, std::move(userToken), deadline, std::move(alloc), streamResult, std::move(formats), requestContext);
}

}   // namespace NKikimr::NKqp
