#include "rpc_scheme_base.h"
#include "service_table.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/grpc_services/base/base.h>
#include <ydb/core/grpc_services/rpc_common/rpc_common.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/sequenceproxy/public/events.h>
#include <ydb/core/kqp/executer_actor/shards_resolver/kqp_shards_resolver.h>
#include <ydb/core/kqp/executer_actor/shards_resolver/kqp_shards_resolver_events.h>
#include <ydb/core/ydb_convert/table_description.h>
#include <ydb/core/ydb_convert/ydb_convert.h>

#include <util/string/builder.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::GRPC_SERVER

namespace NKikimr {
namespace NGRpcService {

using namespace NActors;
using namespace Ydb;

using TEvDescribeTableRequest = TGrpcRequestOperationCall<Ydb::Table::DescribeTableRequest,
    Ydb::Table::DescribeTableResponse>;

class TDescribeTableRPC : public TRpcSchemeRequestActor<TDescribeTableRPC, TEvDescribeTableRequest> {
    using TBase = TRpcSchemeRequestActor<TDescribeTableRPC, TEvDescribeTableRequest>;

    const TString TablePath;
    TString OverrideName;
    NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr PendingDescribeResult;
    TActorId ShardsResolverId;
    bool NeedResolveShards = false;
    //ShardId -> NodeId
    TMap<ui64, ui64> ShardNodes;
    Ydb::Table::DescribeTableResult SequenceDescribeResult;
    TSet<ui64> PendingSequenceColumns;

    static bool ShowPrivatePath(const TString& path) {
        if (AppData()->AllowPrivateTableDescribeForTest) {
           return true;
        }

        auto pathElements = ::NKikimr::SplitPath(path);
        if (pathElements.size() != 0 && NTableIndex::IsImplTable(pathElements.back())) {
            return true;
        }

        return false;
    }

public:
    TDescribeTableRPC(IRequestOpCtx* msg)
        : TBase(msg)
        , TablePath(Request_->NormalizePath(GetProtoRequest()->path()))
    {}

    void Bootstrap(const TActorContext &ctx) {
        TBase::Bootstrap(ctx);

        const auto request = GetProtoRequest();
        const auto paths = NKikimr::SplitPath(TablePath);
        if (paths.empty()) {
            Request_->RaiseIssue(NYql::TIssue("Invalid path"));
            return Reply(Ydb::StatusIds::BAD_REQUEST, ctx);
        }

        auto navigate = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        navigate->DatabaseName = Request_->GetDatabaseName().GetOrElse("");
        auto& entry = navigate->ResultSet.emplace_back();
        entry.Path = paths;
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpList;
        entry.SyncVersion = true;
        entry.ShowPrivatePath = ShowPrivatePath(TablePath);
        NeedResolveShards = request->include_shard_nodes_info()
            && request->include_partition_stats()
            && request->include_table_stats();

        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate));
        Become(&TDescribeTableRPC::StateWork);
    }

private:
    void StateWork(TAutoPtr<IEventHandle>& ev) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            HFunc(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            HFunc(NKqp::NShardResolver::TEvShardsResolveStatus, Handle);
            HFunc(NSequenceProxy::TEvSequenceProxy::TEvGetSequenceResult, Handle);
            default: TBase::StateWork(ev);
        }
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev, const TActorContext& ctx) {
        auto* navigate = ev->Get()->Request.Get();

        Y_ABORT_UNLESS(navigate->ResultSet.size() == 1);
        const auto& entry = navigate->ResultSet.front();

        if (navigate->ErrorCount > 0) {
            switch (entry.Status) {
            case NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown:
            case NSchemeCache::TSchemeCacheNavigate::EStatus::RootUnknown:
                return Reply(Ydb::StatusIds::SCHEME_ERROR, ctx);
            default:
                return Reply(Ydb::StatusIds::UNAVAILABLE, ctx);
            }
        }

        if (entry.Kind == NSchemeCache::TSchemeCacheNavigate::KindIndex) {
            auto list = entry.ListNodeEntry;
            if (!list || list->Children.size() != 1) {
                return Reply(Ydb::StatusIds::SCHEME_ERROR, ctx);
            }

            OverrideName = entry.Path.back();
            SendProposeRequest(CanonizePath(ChildPath(entry.Path, list->Children.at(0).Name)), ctx);
        } else {
            SendProposeRequest(TablePath, ctx);
        }
    }

    void Handle(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev, const TActorContext& ctx) {
        const auto& record = ev->Get()->GetRecord();

        const auto partsNum = record.GetPathDescription().GetTablePartitions().size();
        if (record.GetStatus() == NKikimrScheme::StatusSuccess && NeedResolveShards && partsNum > 0) {
            PerformTabletResolve(ev);
        } else {
            ProcessDescribeSchemeResult(ev, ctx);
        }
    }

    void ProcessDescribeSchemeResult(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev, const TActorContext& ctx) {
        const auto& record = ev->Get()->GetRecord();
        const auto status = record.GetStatus();

        if (record.HasReason()) {
            auto issue = NYql::TIssue(record.GetReason());
            Request_->RaiseIssue(issue);
        }
        Ydb::Table::DescribeTableResult describeTableResult;
        switch (status) {
            case NKikimrScheme::StatusSuccess: {
                const auto& pathDescription = record.GetPathDescription();
                Ydb::Scheme::Entry* selfEntry = describeTableResult.mutable_self();
                ConvertDirectoryEntry(pathDescription.GetSelf(), selfEntry, true);
                if (OverrideName) {
                    selfEntry->set_name(OverrideName);
                }
                if (TablePath != GetProtoRequest()->path()) {
                    const auto parts = NKikimr::SplitPath(TString{GetProtoRequest()->path()});
                    selfEntry->set_name(parts.empty() ? TString("/") : parts.back());
                }

                FillAttributes(describeTableResult, pathDescription);

                if (pathDescription.HasColumnTableDescription()) {
                    const auto& tableDescription = pathDescription.GetColumnTableDescription();
                    FillColumnDescription(describeTableResult, tableDescription);

                    // The actual number of partitions is always available,
                    // no need to request shard boundaries or table stats
                    const auto shardCount = tableDescription.GetSharding().GetColumnShards().size();
                    describeTableResult.set_partition_count(shardCount);

                    try {
                        if (GetProtoRequest()->include_table_stats()) {
                            FillTableStats(describeTableResult, pathDescription, false, {});

                            describeTableResult.mutable_table_stats()->set_partitions(shardCount);
                        }
                    } catch (const std::exception& ex) {
                        return ReplyOnException(ex, "Unable to fill table stats");
                    }

                    return ReplyWithResult(Ydb::StatusIds::SUCCESS, describeTableResult, ctx);
                }

                const auto& tableDescription = pathDescription.GetTable();
                const TString requestType = Request_->GetRequestType().GetOrElse("");
                if (requestType == "dump" && HasDataTieringSettings(tableDescription)) {
                    Request_->RaiseIssue(NYql::TIssue(TStringBuilder()
                        << "Cannot dump table " << TablePath.Quote()
                        << ": exporting tables with data tiering settings is not supported"));
                    return Reply(Ydb::StatusIds::UNSUPPORTED, ctx);
                }
                // Neither the dump schema nor replication's public schema can represent expressions.
                if (requestType == "dump" || requestType == "replication") {
                    for (const auto& column : tableDescription.GetColumns()) {
                        if (column.HasDefaultFromExpression()) {
                            const bool replication = requestType == "replication";
                            Request_->RaiseIssue(NYql::TIssue(TStringBuilder()
                                << "Cannot " << (replication ? "replicate" : "dump") << " table " << TablePath.Quote()
                                << ": " << (replication ? "replicating" : "exporting") << " tables with "
                                << (column.GetDefaultFromExpression().GetWritable()
                                    ? "DEFAULT expressions" : "generated columns") << " is not supported"));
                            return Reply(replication ? Ydb::StatusIds::BAD_REQUEST : Ydb::StatusIds::UNSUPPORTED, ctx);
                        }
                    }
                }

                NKikimrMiniKQL::TType splitKeyType;

                try {
                    FillColumnDescription(describeTableResult, splitKeyType, tableDescription);
                } catch (const std::exception& ex) {
                    return ReplyOnException(ex, "Unable to fill column description");
                }

                StatusIds::StatusCode code = StatusIds::SUCCESS;
                TString error;
                if (!FillSequenceDescription(describeTableResult, tableDescription, code, error)) {
                    YDB_LOG_ERROR_CTX(ctx, "Unable to fill sequence description",
                        {"error", error});
                    Request_->RaiseIssue(NYql::TIssue(error));
                    return Reply(Ydb::StatusIds::INTERNAL_ERROR, ctx);
                }

                describeTableResult.mutable_primary_key()->CopyFrom(tableDescription.GetKeyColumnNames());

                // Fallback to the partitions list keeps compatibility
                // with an older schemeshard that does not fill the field yet.
                if (tableDescription.HasPartitionCount()) {
                    describeTableResult.set_partition_count(tableDescription.GetPartitionCount());
                } else {
                    describeTableResult.set_partition_count(pathDescription.TablePartitionsSize());
                }

                try {
                    FillTableBoundary(describeTableResult, tableDescription, splitKeyType);
                } catch (const std::exception& ex) {
                    return ReplyOnException(ex, "Unable to fill table boundary");
                }

                try {
                    FillIndexDescription(describeTableResult, tableDescription);
                } catch (const std::exception& ex) {
                    return ReplyOnException(ex, "Unable to fill index description");
                }

                try {
                    FillMultiColumnStatisticsDescription(describeTableResult, tableDescription);
                } catch (const std::exception& ex) {
                    return ReplyOnException(ex, "Unable to fill statistics description");
                }

                FillChangefeedDescription(describeTableResult, tableDescription);

                if (GetProtoRequest()->include_table_stats()) {
                    try {
                        FillTableStats(describeTableResult, pathDescription,
                            GetProtoRequest()->include_partition_stats(), ShardNodes);
                    } catch (const std::exception& ex) {
                        return ReplyOnException(ex, "Unable to fill table stats");
                    }
                }

                FillStorageSettings(describeTableResult, tableDescription);
                FillColumnFamilies(describeTableResult, tableDescription);
                FillPartitioningSettings(describeTableResult, tableDescription);
                FillKeyBloomFilter(describeTableResult, tableDescription);
                FillReadReplicasSettings(describeTableResult, tableDescription);
                FillMetricsSettings(describeTableResult, tableDescription);

                if (GetProtoRequest()->include_set_val()) {
                    for (int i = 0; i < describeTableResult.columns_size(); ++i) {
                        const auto& column = describeTableResult.columns(i);
                        if ((column.name() != NTableIndex::NFulltext::GenColumn
                            && column.name() != NTableIndex::NFulltext::RowIdColumn) || !column.has_from_sequence())
                        {
                            continue;
                        }
                        for (const auto& sequence : tableDescription.GetSequences()) {
                            if (sequence.GetName() != column.from_sequence().name()) {
                                continue;
                            }
                            auto request = MakeHolder<NSequenceProxy::TEvSequenceProxy::TEvGetSequence>(
                                Request_->GetDatabaseName().GetOrElse(""), TPathId::FromProto(sequence.GetPathId()));
                            if (Request_->GetInternalToken()) {
                                request->UserToken = new NACLib::TUserToken(Request_->GetSerializedToken());
                            }
                            PendingSequenceColumns.insert(i);
                            ctx.Send(NSequenceProxy::MakeSequenceProxyServiceID(), request.Release(), 0, i);
                            break;
                        }
                    }
                    if (!PendingSequenceColumns.empty()) {
                        SequenceDescribeResult = std::move(describeTableResult);
                        return;
                    }
                }
                return ReplyWithResult(Ydb::StatusIds::SUCCESS, describeTableResult, ctx);
            }

            case NKikimrScheme::StatusPathDoesNotExist:
            case NKikimrScheme::StatusSchemeError: {
                return Reply(Ydb::StatusIds::SCHEME_ERROR, ctx);
            }

            case NKikimrScheme::StatusAccessDenied: {
                return Reply(Ydb::StatusIds::UNAUTHORIZED, ctx);
            }

            case NKikimrScheme::StatusNotAvailable: {
                return Reply(Ydb::StatusIds::UNAVAILABLE, ctx);
            }

            default: {
                return Reply(Ydb::StatusIds::GENERIC_ERROR, ctx);
            }
        }
    }

    void Handle(NSequenceProxy::TEvSequenceProxy::TEvGetSequenceResult::TPtr& ev, const TActorContext& ctx) {
        if (!PendingSequenceColumns.erase(ev->Cookie)) {
            return;
        }
        const auto& result = *ev->Get();
        auto* sequence = SequenceDescribeResult.mutable_columns(ev->Cookie)->mutable_from_sequence();
        if (result.Status != Ydb::StatusIds::SUCCESS) {
            // The catalog value may be stale. Keep the schema available, but
            // omit the watermark so replication cannot use an unsafe fallback.
            sequence->clear_set_val();
            Request_->RaiseIssue(NYql::TIssue(TStringBuilder()
                << "Cannot read current value of sequence '" << sequence->name()
                << "': " << result.Issues.ToOneLineString())
                .SetCode(NKikimrIssues::TIssuesIds::WARNING, NYql::TSeverityIds::S_WARNING));
        } else {
            auto* watermark = sequence->mutable_set_val();
            watermark->set_next_value(result.NextValue);
            watermark->set_next_used(result.NextUsed);
        }
        if (PendingSequenceColumns.empty()) {
            ReplyWithResult(Ydb::StatusIds::SUCCESS, SequenceDescribeResult, ctx);
        }
    }

    void PerformTabletResolve(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        PendingDescribeResult = ev;
        const auto& record = PendingDescribeResult->Get()->GetRecord();
        const auto& parts = record.GetPathDescription().GetTablePartitions();

        TSet<ui64> shards;
        for (const auto& part : parts) {
            shards.insert(part.GetDatashardId());
        }

        auto shardsResolver = NKqp::CreateKqpShardsResolver(
                this->SelfId(), 0, false, std::move(shards));

        ShardsResolverId = this->RegisterWithSameMailbox(shardsResolver);
    }

    void Handle(NKqp::NShardResolver::TEvShardsResolveStatus::TPtr& ev, const TActorContext& ctx) {
        auto& reply = *ev->Get();
        if (reply.Status != Ydb::StatusIds::SUCCESS) {
            Request_->RaiseIssues(reply.Issues);
            return Reply(reply.Status, ctx);
        }

        if (reply.Unresolved != 0) {
            Request_->RaiseIssue(NYql::TIssue("Unable to resolve some tablets"));
            return Reply(Ydb::StatusIds::UNAVAILABLE, ctx);
        }

        ShardNodes = std::move(reply.ShardsToNodes);

        ProcessDescribeSchemeResult(PendingDescribeResult, ctx);
    }

    void SendProposeRequest(const TString& path, const TActorContext& ctx) {
        const auto req = GetProtoRequest();

        std::unique_ptr<TEvTxUserProxy::TEvNavigate> navigateRequest(new TEvTxUserProxy::TEvNavigate());
        SetAuthToken(navigateRequest, *Request_);
        SetDatabase(navigateRequest.get(), *Request_);
        NKikimrSchemeOp::TDescribePath* record = navigateRequest->Record.MutableDescribePath();
        record->SetPath(path);
        if (req->include_shard_key_bounds()) {
            record->MutableOptions()->SetReturnBoundaries(true);
        }

        if (req->include_partition_stats() && req->include_table_stats()) {
            record->MutableOptions()->SetReturnPartitionStats(true);
        }

        if (req->include_set_val()) {
            record->MutableOptions()->SetReturnSetVal(true);
        }

        record->MutableOptions()->SetShowPrivateTable(ShowPrivatePath(path));

        ctx.Send(MakeTxProxyID(), navigateRequest.release());
    }

    void ReplyOnException(const std::exception& ex, const char* logPrefix) noexcept {
        auto& ctx = TlsActivationContext->AsActorContext();
        YDB_LOG_ERROR_CTX(ctx, "Reply on exception",
            {"logPrefix", logPrefix},
            {"exception", ex.what()});
        Request_->RaiseIssue(NYql::ExceptionToIssue(ex));
        return Reply(Ydb::StatusIds::INTERNAL_ERROR, ctx);
    }
};

void DoDescribeTableRequest(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(new TDescribeTableRPC(p.release()));
}

template<>
IActor* TEvDescribeTableRequest::CreateRpcActor(NKikimr::NGRpcService::IRequestOpCtx* msg) {
    return new TDescribeTableRPC(msg);
}

} // namespace NKikimr
} // namespace NGRpcService
