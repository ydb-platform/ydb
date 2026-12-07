#include "kqp_executer.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/protos/kqp_stats.pb.h>
#include <ydb/core/tx/replication/checksum/checksum.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/public/api/protos/ydb_query_stats.pb.h>

#include <yql/essentials/minikql/mkql_string_util.h>

namespace NKikimr::NKqp {
namespace {

class TKqpPublishChecksumExecuter: public TActorBootstrapped<TKqpPublishChecksumExecuter> {
    using TResponse = TEvKqpExecuter::TEvTxResponse;

public:
    TKqpPublishChecksumExecuter(TKqpPhyTxHolder::TConstPtr tx, TActorId target, const TString& database,
        TIntrusiveConstPtr<NACLib::TUserToken> userToken, TInstant deadline, TTxAllocatorState::TPtr alloc, bool streamResult,
        NFormats::TFormatsSettings formats)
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
        // RU accounting needs the scan metrics even when the caller omits query statistics.
        Settings.CollectScanStats = true;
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
    NFormats::TFormatsSettings formats) {
    return new TKqpPublishChecksumExecuter(
        std::move(tx), target, database, std::move(userToken), deadline, std::move(alloc), streamResult, std::move(formats));
}

}   // namespace NKikimr::NKqp
