#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_replication.h>

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/make_request/make.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/library/issue/yql_issue.h>
#include <ydb/public/sdk/cpp/src/library/issue/yql_issue_message.h>
#include <ydb/public/api/grpc/draft/ydb_replication_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/src/client/common_client/impl/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/accessor.h>

#include <google/protobuf/util/time_util.h>
#include <google/protobuf/repeated_field.h>

namespace NYdb::inline Dev {
namespace NReplication {

TConnectionParams::TConnectionParams(const Ydb::Replication::ConnectionParams& params) {
    DiscoveryEndpoint(params.endpoint());
    Database(params.database());
    SslCredentials(params.enable_ssl());

    switch (params.credentials_case()) {
    case Ydb::Replication::ConnectionParams::kStaticCredentials:
        Credentials_ = TStaticCredentials{
            .User = params.static_credentials().user(),
            .PasswordSecretName = params.static_credentials().password_secret_name(),
        };
        break;

    case Ydb::Replication::ConnectionParams::kOauth:
        Credentials_ = TOAuthCredentials{
            .TokenSecretName = params.oauth().token_secret_name(),
        };
        break;

    default:
        break;
    }
}

const std::string& TConnectionParams::GetDiscoveryEndpoint() const {
    return *DiscoveryEndpoint_;
}

const std::string& TConnectionParams::GetDatabase() const {
    return *Database_;
}

bool TConnectionParams::GetEnableSsl() const {
    return SslCredentials_->IsEnabled;
}

TConnectionParams::ECredentials TConnectionParams::GetCredentials() const {
    return static_cast<ECredentials>(Credentials_.index());
}

const TStaticCredentials& TConnectionParams::GetStaticCredentials() const {
    return std::get<TStaticCredentials>(Credentials_);
}

const TOAuthCredentials& TConnectionParams::GetOAuthCredentials() const {
    return std::get<TOAuthCredentials>(Credentials_);
}

static TDuration DurationToDuration(const google::protobuf::Duration& value) {
    return TDuration::MilliSeconds(google::protobuf::util::TimeUtil::DurationToMilliseconds(value));
}

TGlobalConsistency::TGlobalConsistency(const Ydb::Replication::ConsistencyLevelGlobal& proto)
    : CommitInterval_(DurationToDuration(proto.commit_interval()))
{
}

const TDuration& TGlobalConsistency::GetCommitInterval() const {
    return CommitInterval_;
}

TStats::TStats(const Ydb::Replication::DescribeReplicationResult_Stats& stats)
    : Lag_(stats.has_lag() ? std::make_optional(DurationToDuration(stats.lag())) : std::nullopt)
    , InitialScanProgress_(stats.has_initial_scan_progress() ? std::make_optional(stats.initial_scan_progress()) : std::nullopt)
{
}

const std::optional<TDuration>& TStats::GetLag() const {
    return Lag_;
}

const std::optional<float>& TStats::GetInitialScanProgress() const {
    return InitialScanProgress_;
}

TRunningState::TRunningState(const TStats& stats, NYdb::NIssue::TIssues&& issues)
    : Stats_(stats)
    , Issues_(std::move(issues))
{
}

const TStats& TRunningState::GetStats() const {
    return Stats_;
}

const NYdb::NIssue::TIssues& TRunningState::GetIssues() const {
    return Issues_;
}

class TErrorState::TImpl {
public:
    NYdb::NIssue::TIssues Issues;

    explicit TImpl(NYdb::NIssue::TIssues&& issues)
        : Issues(std::move(issues))
    {
    }
};

TErrorState::TErrorState(NYdb::NIssue::TIssues&& issues)
    : Impl_(std::make_shared<TImpl>(std::move(issues)))
{
}

const NYdb::NIssue::TIssues& TErrorState::GetIssues() const {
    return Impl_->Issues;
}

NYdb::NIssue::TIssues IssuesFromMessage(const ::google::protobuf::RepeatedPtrField<Ydb::Issue::IssueMessage>& message) {
    NYdb::NIssue::TIssues issues;
    NYdb::NIssue::IssuesFromMessage(message, issues);
    return issues;
}

TReplicationDescription::TReplicationDescription(const Ydb::Replication::DescribeReplicationResult& desc)
    : ConnectionParams_(desc.connection_params())
{
    if (desc.has_availability_period()) {
        const auto& period = desc.availability_period();
        AvailabilityPeriodKind_ = EAvailabilityPeriodKind::Invalid;
        if (period.has_unlimited()) {
            AvailabilityPeriodKind_ = EAvailabilityPeriodKind::Unlimited;
        } else if (period.has_duration()) {
            const auto& duration = period.duration();
            constexpr int nanosPerMillisecond = 1000000;
            constexpr auto maxSeconds = google::protobuf::util::TimeUtil::kDurationMaxSeconds;
            const bool roundingOverflows = duration.seconds() == maxSeconds
                && duration.nanos() > 1000000000 - nanosPerMillisecond;
            if (!roundingOverflows && google::protobuf::util::TimeUtil::IsDurationValid(duration)
                && duration.seconds() >= 0 && duration.nanos() >= 0
                && (duration.seconds() > 0 || duration.nanos() > 0))
            {
                AvailabilityPeriodKind_ = EAvailabilityPeriodKind::Finite;
                // The server reports the effective duration rounded up to milliseconds.
                const auto millis = duration.seconds() * 1000
                    + (duration.nanos() + nanosPerMillisecond - 1) / nanosPerMillisecond;
                AvailabilityPeriod_ = TDuration::MilliSeconds(millis);
            }
        }
    }

    if (desc.has_transactions()) {
        auto& transactions = Transactions_.emplace();
        transactions.Assigned.reserve(desc.transactions().assigned_size());
        for (const auto& item : desc.transactions().assigned()) {
            transactions.Assigned.push_back(TAssignedTransaction{
                .UpperBoundBarrier = NScheme::TVirtualTimestamp(item.upper_bound_barrier()),
                .WriteTxId = item.write_tx_id(),
            });
        }
        transactions.Pending.reserve(desc.transactions().pending_size());
        for (const auto& version : desc.transactions().pending()) {
            transactions.Pending.emplace_back(version);
        }
    }
    if (desc.has_schema_sync()) {
        const auto& from = desc.schema_sync();
        auto& schemaSync = SchemaSync_.emplace();
        schemaSync.InitialRoundDone = from.initial_round_done();
        if (from.has_last_round_time()) {
            schemaSync.LastRoundTime = TInstant::MicroSeconds(
                google::protobuf::util::TimeUtil::TimestampToMicroseconds(from.last_round_time()));
        }
        if (from.has_last_walk_time()) {
            schemaSync.LastWalkTime = TInstant::MicroSeconds(
                google::protobuf::util::TimeUtil::TimestampToMicroseconds(from.last_walk_time()));
        }
        schemaSync.RoundIssues = IssuesFromMessage(from.round_issues());
        schemaSync.ObjectCount = from.object_count();
        schemaSync.Objects.reserve(from.objects_size());
        for (const auto& object : from.objects()) {
            using EObjectState = TSchemaSyncObject::EState;
            EObjectState state = EObjectState::Unspecified;
            switch (object.state()) {
            case Ydb::Replication::DescribeReplicationResult::SchemaSync::Object::STATE_PENDING:
                state = EObjectState::Pending;
                break;
            case Ydb::Replication::DescribeReplicationResult::SchemaSync::Object::STATE_ACTIVE:
                state = EObjectState::Active;
                break;
            case Ydb::Replication::DescribeReplicationResult::SchemaSync::Object::STATE_BLOCKED:
                state = EObjectState::Blocked;
                break;
            case Ydb::Replication::DescribeReplicationResult::SchemaSync::Object::STATE_DROPPING:
                state = EObjectState::Dropping;
                break;
            default:
                break;
            }
            using EObjectKind = TSchemaSyncObject::EKind;
            EObjectKind kind = EObjectKind::Unspecified;
            switch (object.kind()) {
            case Ydb::Replication::DescribeReplicationResult::SchemaSync::Object::KIND_TABLE:
                kind = EObjectKind::Table;
                break;
            case Ydb::Replication::DescribeReplicationResult::SchemaSync::Object::KIND_TOPIC:
                kind = EObjectKind::Topic;
                break;
            default:
                break;
            }
            schemaSync.Objects.push_back(TSchemaSyncObject{
                .SrcPath = object.source_path(),
                .DstPath = object.destination_path(),
                .State = state,
                .Issues = IssuesFromMessage(object.issues()),
                .Kind = kind,
            });
        }
        schemaSync.NotReplicated.assign(from.not_replicated().begin(), from.not_replicated().end());
        for (const auto& details : from.not_replicated_details()) {
            schemaSync.NotReplicatedDetails.push_back({details.path(), details.reason()});
        }
        if (from.not_replicated_details().empty()) {
            for (const auto& path : from.not_replicated()) {
                schemaSync.NotReplicatedDetails.push_back({path, {}}); // an older server sends no reasons
            }
        }
    }

    Items_.reserve(desc.items_size());
    for (const auto& item : desc.items()) {
        Items_.push_back(TItem{
            .Id = item.id(),
            .SrcPath = item.source_path(),
            .DstPath = item.destination_path(),
            .Stats = TStats(item.stats()),
            .SrcChangefeedName = item.has_source_changefeed_name()
                ? std::make_optional(item.source_changefeed_name()) : std::nullopt,
            .Issues = IssuesFromMessage(item.issues()),
            .ChecksumStatus = item.has_checksum_status() ? std::make_optional(TChecksumStatus(item.checksum_status())) : std::nullopt,
        });
    }

    switch (desc.consistency_level_case()) {
    case Ydb::Replication::DescribeReplicationResult::kGlobalConsistency:
        ConsistencyLevel_ = TGlobalConsistency(desc.global_consistency());
        break;

    default:
        break;
    }

    switch (desc.state_case()) {
    case Ydb::Replication::DescribeReplicationResult::kRunning:
        State_ = TRunningState(desc.running().stats(), IssuesFromMessage(desc.running().issues()));
        break;

    case Ydb::Replication::DescribeReplicationResult::kError:
        State_ = TErrorState(IssuesFromMessage(desc.error().issues()));
        break;

    case Ydb::Replication::DescribeReplicationResult::kDone:
        State_ = TDoneState();
        break;

    case Ydb::Replication::DescribeReplicationResult::kPaused:
        State_ = TPausedState();
        break;

    default:
        break;
    }
}

const TConnectionParams& TReplicationDescription::GetConnectionParams() const {
    return ConnectionParams_;
}

const std::vector<TReplicationDescription::TItem> TReplicationDescription::GetItems() const {
    return Items_;
}

TReplicationDescription::EAvailabilityPeriodKind TReplicationDescription::GetAvailabilityPeriodKind() const {
    return AvailabilityPeriodKind_;
}

const std::optional<TDuration>& TReplicationDescription::GetAvailabilityPeriod() const {
    return AvailabilityPeriod_;
}

TReplicationDescription::EConsistencyLevel TReplicationDescription::GetConsistencyLevel() const {
    return static_cast<EConsistencyLevel>(ConsistencyLevel_.index());
}

const TGlobalConsistency& TReplicationDescription::GetGlobalConsistency() const {
    return std::get<TGlobalConsistency>(ConsistencyLevel_);
}


const std::optional<TReplicationDescription::TTransactions>& TReplicationDescription::GetTransactions() const {
    return Transactions_;
}

const std::optional<TReplicationDescription::TSchemaSync>& TReplicationDescription::GetSchemaSync() const {
    return SchemaSync_;
}

TReplicationDescription::EState TReplicationDescription::GetState() const {
    return static_cast<EState>(State_.index());
}

const TRunningState& TReplicationDescription::GetRunningState() const {
    return std::get<TRunningState>(State_);
}

const TErrorState& TReplicationDescription::GetErrorState() const {
    return std::get<TErrorState>(State_);
}

const TDoneState& TReplicationDescription::GetDoneState() const {
    return std::get<TDoneState>(State_);
}

const TPausedState& TReplicationDescription::GetPausedState() const {
    return std::get<TPausedState>(State_);
}

TDescribeReplicationResult::TDescribeReplicationResult(TStatus&& status, Ydb::Replication::DescribeReplicationResult&& desc)
    : NScheme::TDescribePathResult(std::move(status), desc.self())
    , ReplicationDescription_(desc)
    , Proto_(std::make_unique<Ydb::Replication::DescribeReplicationResult>())
{
    *Proto_ = std::move(desc);
}

const TReplicationDescription& TDescribeReplicationResult::GetReplicationDescription() const {
    return ReplicationDescription_;
}

const Ydb::Replication::DescribeReplicationResult& TDescribeReplicationResult::GetProto() const {
    return *Proto_;
}


TTransferDescription::TTransferDescription(const Ydb::Replication::DescribeTransferResult& desc)
    : ConnectionParams_(desc.connection_params())
{
    switch (desc.state_case()) {
    case Ydb::Replication::DescribeTransferResult::kRunning:
        State_ = TRunningState();
        break;

    case Ydb::Replication::DescribeTransferResult::kError:
        State_ = TErrorState(IssuesFromMessage(desc.error().issues()));
        break;

    case Ydb::Replication::DescribeTransferResult::kDone:
        State_ = TDoneState();
        break;

    case Ydb::Replication::DescribeTransferResult::kPaused:
        State_ = TPausedState();
        break;

    default:
        break;
    }

   SrcPath_ = desc.source_path();
   DstPath_ = desc.destination_path();
   TransformationLambda_ = desc.transformation_lambda();
   ConsumerName_ = desc.consumer_name();
   BatchingSettings_.SizeBytes = desc.batch_settings().size_bytes();
   BatchingSettings_.FlushInterval = TDuration::Seconds(desc.batch_settings().flush_interval().seconds());
}

const TTransferDescription& TDescribeTransferResult::GetTransferDescription() const {
    return TransferDescription_;
}

const Ydb::Replication::DescribeTransferResult& TDescribeTransferResult::GetProto() const {
    return *Proto_;
}

const TConnectionParams& TTransferDescription::GetConnectionParams() const {
    return ConnectionParams_;
}

const std::string& TTransferDescription::GetSrcPath() const {
    return SrcPath_;
}

const std::string& TTransferDescription::GetDstPath() const {
    return DstPath_;
}

const std::string& TTransferDescription::GetTransformationLambda() const {
    return TransformationLambda_;
}

const std::string& TTransferDescription::GetConsumerName() const {
    return ConsumerName_;
}

const TBatchingSettings& TTransferDescription::GetBatchingSettings() const {
    return BatchingSettings_;
}

TTransferDescription::EState TTransferDescription::GetState() const {
    return static_cast<EState>(State_.index());
}

const TRunningState& TTransferDescription::GetRunningState() const {
    return std::get<TRunningState>(State_);
}

const TErrorState& TTransferDescription::GetErrorState() const {
    return std::get<TErrorState>(State_);
}

const TDoneState& TTransferDescription::GetDoneState() const {
    return std::get<TDoneState>(State_);
}

const TPausedState& TTransferDescription::GetPausedState() const {
    return std::get<TPausedState>(State_);
}

const Ydb::Replication::DescribeTransferResult_Stats& TDescribeTransferResult::GetStats() const {
    return Proto_->stats();
}

TDescribeTransferResult::TDescribeTransferResult(TStatus&& status, Ydb::Replication::DescribeTransferResult&& desc)
    : NScheme::TDescribePathResult(std::move(status), desc.self())
    , TransferDescription_(desc)
    , Proto_(std::make_unique<Ydb::Replication::DescribeTransferResult>())
{
    *Proto_ = std::move(desc);
}

namespace {
TTableChecksum ReadChecksum(const Ydb::Replication::TableChecksum& value) {
    return { value.row_count(), value.hash() };
}
}   // namespace

TChecksumStatus::TChecksumStatus(const Ydb::Replication::DescribeReplicationResult_Item_ChecksumStatus& proto)
    : Status(static_cast<EStatus>(proto.status()))
    , Issues(IssuesFromMessage(proto.issues()))
    , FinishedAt(TInstant::MicroSeconds(google::protobuf::util::TimeUtil::TimestampToMicroseconds(proto.finished_at())))
{
    LastResults.reserve(proto.last_results_size());
    for (const auto& result : proto.last_results()) {
        LastResults.push_back(TResult{
            .Source = ReadChecksum(result.source()),
            .Destination = ReadChecksum(result.destination()),
            .Matches = result.matches(),
            .FinishedAt = TInstant::MicroSeconds(google::protobuf::util::TimeUtil::TimestampToMicroseconds(result.finished_at())),
            .SourceSnapshot = result.has_source_snapshot()
                ? std::make_optional(NScheme::TVirtualTimestamp(result.source_snapshot()))
                : std::nullopt,
            .DestinationSnapshot = result.has_destination_snapshot()
                ? std::make_optional(NScheme::TVirtualTimestamp(result.destination_snapshot()))
                : std::nullopt,
            .Algorithm = result.has_algorithm() ? std::make_optional(std::string(result.algorithm())) : std::nullopt,
        });
    }
}

class TReplicationClient::TImpl: public TClientImplCommon<TReplicationClient::TImpl> {
public:
    TImpl(std::shared_ptr<TGRpcConnectionsImpl>&& connections, const TCommonClientSettings& settings)
        : TClientImplCommon(std::move(connections), settings)
    {
    }

    TAsyncDescribeReplicationResult DescribeReplication(const std::string& path, const TDescribeReplicationSettings& settings) {
        using namespace Ydb::Replication;

        auto request = MakeOperationRequest<DescribeReplicationRequest>(settings);
        request.set_path(TStringType{path});
        request.set_include_stats(settings.IncludeStats_);

        auto promise = NThreading::NewPromise<TDescribeReplicationResult>();

        auto extractor = [promise]
            (google::protobuf::Any* any, TPlainStatus status) mutable {
                DescribeReplicationResult result;
                if (any) {
                    any->UnpackTo(&result);
                }

                TDescribeReplicationResult val(TStatus(std::move(status)), std::move(result));
                promise.SetValue(std::move(val));
            };

        Connections_->RunDeferred<V1::ReplicationService, DescribeReplicationRequest, DescribeReplicationResponse>(
            std::move(request),
            extractor,
            &V1::ReplicationService::Stub::AsyncDescribeReplication,
            DbDriverState_,
            INITIAL_DEFERRED_CALL_DELAY,
            TRpcRequestSettings::Make(settings));

        return promise.GetFuture();
    }

    TAsyncDescribeTransferResult DescribeTransfer(const std::string& path, const TDescribeTransferSettings& settings) {
        using namespace Ydb::Replication;

        auto request = MakeOperationRequest<DescribeTransferRequest>(settings);
        request.set_path(TStringType{path});
        request.set_include_stats(settings.IncludeStats_);

        auto promise = NThreading::NewPromise<TDescribeTransferResult>();

        auto extractor = [promise]
            (google::protobuf::Any* any, TPlainStatus status) mutable {
                DescribeTransferResult result;
                if (any) {
                    any->UnpackTo(&result);
                }

                TDescribeTransferResult val(TStatus(std::move(status)), std::move(result));
                promise.SetValue(std::move(val));
            };

        Connections_->RunDeferred<V1::ReplicationService, DescribeTransferRequest, DescribeTransferResponse>(
            std::move(request),
            extractor,
            &V1::ReplicationService::Stub::AsyncDescribeTransfer,
            DbDriverState_,
            INITIAL_DEFERRED_CALL_DELAY,
            TRpcRequestSettings::Make(settings));

        return promise.GetFuture();
    }

};

TReplicationClient::TReplicationClient(const TDriver& driver, const TCommonClientSettings& settings)
    : Impl_(std::make_shared<TImpl>(CreateInternalInterface(driver), settings))
{
}

TAsyncDescribeReplicationResult TReplicationClient::DescribeReplication(const std::string& path, const TDescribeReplicationSettings& settings) {
    return Impl_->DescribeReplication(path, settings);
}

TAsyncDescribeTransferResult TReplicationClient::DescribeTransfer(const std::string& path, const TDescribeTransferSettings& settings) {
    return Impl_->DescribeTransfer(path, settings);
}

} // NReplication

const Ydb::Replication::DescribeReplicationResult& NDraft::TProtoAccessor::GetProto(const NReplication::TDescribeReplicationResult& result) {
    return result.GetProto();
}

const Ydb::Replication::DescribeTransferResult& NDraft::TProtoAccessor::GetProto(const NReplication::TDescribeTransferResult& result) {
    return result.GetProto();
}

} // NYdb
