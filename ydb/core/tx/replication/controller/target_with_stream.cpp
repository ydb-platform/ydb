#include "event_util.h"
#include "logging.h"
#include "private_events.h"
#include "schema_sync.h"
#include "stream_creator.h"
#include "stream_remover.h"
#include "target_with_stream.h"
#include "target_cdc.h"
#include "util.h"

#include <ydb/core/base/path.h>
#include <ydb/core/tx/replication/ydb_proxy/authentication.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/protos/metrics_config.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>

#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

const TString ReplicationConsumerName = "replicationConsumer";

using TMetricsConfig = NKikimrProto::NMetricsConfig::TMetricsConfig;

namespace {

class TWorkerRegistar: public TActorBootstrapped<TWorkerRegistar> {
    void Handle(TEvYdbProxy::TEvDescribeTopicResponse::TPtr& ev) {
        const auto status = ev->Get()->Result.GetStatus();
        YDB_LOG_TRACE("Handle", {"status", status});

        const auto failure = ClassifyAuthFailure(status, GetAuthFailurePolicy(ConnectionParams));
        if (failure != EAuthFailure::None) {
            // Classify before logging the response: remote issues can contain credentials.
            if (failure == EAuthFailure::Stop) {
                YDB_LOG_ERROR("Source authentication failed during worker registration", {"status", status});
                Send(Parent, NActors::NewEvent<TEvPrivate::TEvWorkerRegistrationError>(ReplicationId, TargetId, status));
                return PassAway();
            }

            // IAM initialization may exhaust one retry budget and recover later.
            YDB_LOG_WARN("Source credentials initialization failed during worker registration",
                {"status", status}, {"outcome", "retry"});
            return Retry();
        }

        const auto& result = ev->Get()->Result;
        if (!result.IsSuccess()) {
            if (IsRetryableError(result)) {
                YDB_LOG_WARN("Error of resolving topic",
                    {"streamPath", SrcStreamPath},
                    {"ev", ev->Get()->ToString()},
                    {"outcome", "retry"});
                return Retry();
            }

            YDB_LOG_ERROR("Error of resolving topic",
                {"streamPath", SrcStreamPath},
                {"ev", ev->Get()->ToString()},
                {"outcome", "stop"});
            return; // TODO: hard error
        }

        for (const auto& partition : result.GetTopicDescription().GetPartitions()) {
            if (!partition.GetParentPartitionIds().empty()) {
                continue;
            }

            auto ev = MakeRunWorkerEv(
                ReplicationId, TargetId, Config, partition.GetPartitionId(),
                ConnectionParams, ConsistencySettings, SrcStreamPath, SrcStreamConsumerName, DstPathId,
                BatchingSettings, Database, MetricsLevel, Location);
            Send(Parent, std::move(ev));
        }

        auto complete = MakeHolder<TEvPrivate::TEvCompleteWorkerSet>(ReplicationId, TargetId);
        complete->StreamCreationStep = result.GetTopicDescription().GetCreationTimestamp().PlanStep;
        Send(Parent, std::move(complete));

        PassAway();
    }

    void Retry() {
        YDB_LOG_DEBUG("Retry");
        Schedule(TDuration::Seconds(10), NActors::NewEvent<TEvents::TEvWakeup>());
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_TABLE_WORKER_REGISTAR;
    }

    explicit TWorkerRegistar(
            const TActorId& parent,
            const TActorId& proxy,
            const NKikimrReplication::TConnectionParams& connectionParams,
            const NKikimrReplication::TConsistencySettings& consistencySettings,
            ui64 rid,
            ui64 tid,
            const TString& srcStreamPath,
            const TString& srcStreamConsumerName,
            const TPathId& dstPathId,
            const TReplication::ITarget::IConfig::TPtr& config,
            const NKikimrReplication::TBatchingSettings& batchingSettings,
            const TString& database,
            const TMetricsConfig& metricsConfig,
            const NKikimrReplication::TReplicationLocationConfig& location)
        : Parent(parent)
        , YdbProxy(proxy)
        , ConnectionParams(connectionParams)
        , ConsistencySettings(consistencySettings)
        , ReplicationId(rid)
        , TargetId(tid)
        , SrcStreamPath(srcStreamPath)
        , SrcStreamConsumerName(srcStreamConsumerName)
        , DstPathId(dstPathId)
        , LogPrefix(CreateActorLogPrefix("TableWorkerRegistar", ReplicationId, TargetId))
        , Config(config)
        , BatchingSettings(batchingSettings)
        , Database(database)
        , MetricsLevel(metricsConfig.GetLevel())
        , Location(location)
    {
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        Become(&TThis::StateWork);
        Send(YdbProxy, new TEvYdbProxy::TEvDescribeTopicRequest(SrcStreamPath, {}));
    }

    STATEFN(StateWork) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateWork"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribeTopicResponse, Handle);
            sFunc(TEvents::TEvWakeup, Bootstrap);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TActorId Parent;
    const TActorId YdbProxy;
    const NKikimrReplication::TConnectionParams ConnectionParams;
    const NKikimrReplication::TConsistencySettings ConsistencySettings;
    const ui64 ReplicationId;
    const ui64 TargetId;
    const TString SrcStreamPath;
    const TString SrcStreamConsumerName;
    const TPathId DstPathId;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;
    const TReplication::ITarget::IConfig::TPtr Config;
    const NKikimrReplication::TBatchingSettings BatchingSettings;
    const TString Database;
    TMetricsConfig::EMetricsLevel MetricsLevel;
    NKikimrReplication::TReplicationLocationConfig Location;

}; // TWorkerRegistar

} // namespace

TTargetWithStreamStats::TTargetWithStreamStats(TInstant startTime)
    : CollectionStartTime(startTime)
{
}

void TTargetWithStreamStats::RemoveWorker(ui64) {
    // nop
}

bool TTargetWithStreamStats::UpdateWithSingleStatsItem(ui64, ui64 key, i64 value) {
    switch (static_cast<NKikimrReplication::TWorkerStats::EStatsKeys>(key)) {
    case NKikimrReplication::TWorkerStats::READ_BYTES:
        ReadBytes.Add(value);
        break;
    case NKikimrReplication::TWorkerStats::READ_MESSAGES:
        ReadMessages.Add(value);
        break;
    case NKikimrReplication::TWorkerStats::WRITE_BYTES:
        WriteBytes.Add(value);
        break;
    case NKikimrReplication::TWorkerStats::WRITE_ROWS:
        WriteRows.Add(value);
        break;
    case NKikimrReplication::TWorkerStats::DECOMPRESS_ELAPSED_CPU:
        DecompressionCpuTime.Add(value);
        break;
    default:
        return false;
    }

    return true;
}

void TTargetWithStreamStats::Serialize(NKikimrReplication::TEvDescribeReplicationResult& destination, bool) const {
    auto& dstStats = *destination.MutableStats();
    ReadBytes.ToProto(*dstStats.MutableReadBytes(), 1);
    ReadMessages.ToProto(*dstStats.MutableReadMessages(), 1);
    WriteBytes.ToProto(*dstStats.MutableWriteBytes(), 1);
    WriteRows.ToProto(*dstStats.MutableWriteRows(), 1);
    DecompressionCpuTime.ToProto(*dstStats.MutableDecompressionCpuTime(), 1'000'000);
    dstStats.MutableStatsCollectionStart()->CopyFrom(NProtoInterop::CastToProto(CollectionStartTime));
}

bool TTargetWithStreamCounters::UpdateWithSingleStatsItem(ui64, ui64 key, i64 value) {
    if (!CountersGroup) {
        return false;
    }

    switch (static_cast<NKikimrReplication::TWorkerStats::EStatsKeys>(key)) {
    case NKikimrReplication::TWorkerStats::READ_TIME:
        ReadTime->Add(value);
        break;
    case NKikimrReplication::TWorkerStats::WRITE_TIME:
        WriteTime->Add(value);
        break;
    case NKikimrReplication::TWorkerStats::DECOMPRESS_ELAPSED_CPU:
        DecompressionCpuTime->Add(value);
        break;
    case NKikimrReplication::TWorkerStats::WRITE_BYTES:
        WriteBytes->Add(value);
        break;
    case NKikimrReplication::TWorkerStats::WRITE_ROWS:
        WriteRows->Add(value);
        break;
    case NKikimrReplication::TWorkerStats::WRITE_ERRORS:
        WriteErrors->Add(value);
        break;
    default:
        return false;
    }

    return true;
}

TString TTargetWithStream::GetCanonicalSourceTopicPath() const {
    const auto& path = GetSrcPath();
    return CanonizePath(IsStartWithSlash(path) ? path
        : GetReplication()->GetConfig().GetSrcConnectionParams().GetDatabase() + "/" + path);
}

IActor* TTargetWithStream::MakeStreamRemover(const TActorContext& ctx) const {
    return CreateStreamRemover(GetReplication(), GetId(), ctx);
}

bool TTargetWithStream::CanDetachWithoutStream() const {
    if (GetReplication()->GetDesiredState() != TReplication::EState::Done) {
        return false;
    }

    if (GetStreamState() == EStreamState::Removing) {
        return false;
    }

    switch (GetDstState()) {
    case EDstState::Attaching:
    case EDstState::Paused:
    case EDstState::Alter:
    case EDstState::Done:
        return true;
    default:
        return false;
    }
}

bool TTargetWithStream::ProgressRemoving(const TActorContext& ctx) {
    auto* replication = GetReplication();
    if (replication->GetState() != TReplication::EState::Removing) {
        return false;
    }

    const bool hasCdcChildren = GetKind() == ETargetKind::Table && !replication->GetCdcChildren(GetId()).empty();
    switch (GetDstState()) {
    case EDstState::Alter:
        if (CleansDstBeforeStream() || hasCdcChildren) {
            // Complete destination cleanup before removing the source consumer.
            TTargetBase::Progress(ctx);
            return true;
        }
        break;
    case EDstState::Removing:
        if (CleansDstBeforeStream()) {
            TTargetBase::Progress(ctx);
            return true;
        }
        break;
    default:
        break;
    }

    if (GetStreamState() != EStreamState::Removed) {
        return false;
    }

    Reset(StreamCreator);
    Reset(StreamRemover);
    if (EqualToOneOf(GetDstState(), EDstState::Removing, EDstState::Attaching)) {
        return false;
    }

    if (HasWorkers()) {
        RemoveWorkers(ctx);
    } else {
        ctx.Send(ctx.SelfID, new TEvPrivate::TEvDropStreamResult(
            replication->GetId(), GetId(), NYdb::TStatus(NYdb::EStatus::SUCCESS, {})));
    }
    return true;
}

bool TTargetWithStream::ShouldWaitForCdcBeforeStartingWorkers() const {
    if (GetKind() != ETargetKind::Table || HasWorkers()) {
        return false;
    }

    const bool resuming = GetDstState() == EDstState::Alter
        && GetReplication()->GetDesiredState() == TReplication::EState::Ready;
    if (!EqualToOneOf(GetDstState(), EDstState::Ready, EDstState::PreparingCdc) && !resuming) {
        return false;
    }

    return AnyOf(GetReplication()->GetCdcChildren(GetId()), [](const auto* child) {
        return child->GetDstState() != EDstState::Ready;
    });
}

void TTargetWithStream::Progress(const TActorContext& ctx) {
    if (ProgressRemoving(ctx)) {
        return;
    }

    auto* replication = GetReplication();
    if (CanDetachWithoutStream()) {
        Reset(StreamCreator);
        // Keep the stream metadata so a later DROP can clean up a stream whose
        // creation was already submitted when DONE was requested.
        TTargetBase::Progress(ctx);
        return;
    }

    const bool sourceUnverified = IsSchemaSync(replication->GetConfig()) && !replication->IsSourceVerified();
    if (GetStreamState() == EStreamState::Creating && sourceUnverified) {
        // A queued or retrying create must not reach a source no round has checked on this connection.
        Reset(StreamCreator);
    }
    // A drop, like a create, reaches only a source checked on this connection: stop it before the proxy refresh.
    const bool holdDrop = GetStreamState() == EStreamState::Removing && IsSchemaSync(replication->GetConfig())
        && replication->GetState() != TReplication::EState::Removing
        && (!replication->GetYdbProxy() || sourceUnverified);
    if (holdDrop) {
        Reset(StreamRemover);
    }

    // Source setup can return before destination progress, including while the
    // replication is initially PAUSED. Refresh retained source actors first.
    if (replication->GetYdbProxy()) {
        for (const auto& actor : {StreamCreator, StreamRemover}) {
            if (actor) {
                ctx.Send(actor, NActors::NewEvent<TEvPrivate::TEvUpdateYdbProxy>(replication->GetYdbProxy()));
            }
        }
    }

    switch (GetStreamState()) {
    case EStreamState::Creating:
        if (GetStreamName().empty()) {
            if (!NameAssignmentInProcess) {
                ctx.Send(ctx.SelfID, NActors::NewEvent<TEvPrivate::TEvAssignStreamName>(replication->GetId(), GetId()));
                NameAssignmentInProcess = true;
            }
            // TTxAssignStreamName progresses again once the name is set.
            return;
        }

        if (!StreamCreator && (!replication->GetYdbProxy() || (sourceUnverified && replication->IsSourceCheckFailed()))
            && IsSchemaSync(replication->GetConfig())
            && replication->GetDesiredState() == TReplication::EState::Done
            && replication->GetState() != TReplication::EState::Removing)
        {
            // DONE waits for the source check; without a connection, or when the check fails, the create is cancelled.
            if (!CreateCanceller) {
                YDB_LOG_WARN_CTX(ctx, "Source stream create cancelled: DONE has no verified source connection",
                    {"rid", replication->GetId()},
                    {"tid", GetId()},
                    {"srcPath", GetSrcPath()},
                    {"stream", GetStreamName()});
                CreateCanceller = ctx.SelfID;
                ctx.Send(ctx.SelfID, new TEvPrivate::TEvCreateStreamResult(
                    replication->GetId(), GetId(), NYdb::TStatus(NYdb::EStatus::CLIENT_CANCELLED, {})));
            }
        } else if (!StreamCreator && !sourceUnverified) {
            // Schema sync creates source streams once a round has checked the source on this connection.
            StreamCreator = ctx.Register(CreateStreamCreator(replication, GetId(), ctx));
        }
        return;
    case EStreamState::Removing:
        if (HasWorkers()) {
            RemoveWorkers(ctx);
        } else if (holdDrop) {
            if (replication->GetDesiredState() == TReplication::EState::Done
                && (!replication->GetYdbProxy() || replication->IsSourceCheckFailed()))
            {
                YDB_LOG_WARN_CTX(ctx, "Source stream left behind: DONE has no verified source connection",
                    {"rid", replication->GetId()},
                    {"tid", GetId()},
                    {"srcPath", GetSrcPath()},
                    {"stream", GetStreamName()});
                ctx.Send(ctx.SelfID, new TEvPrivate::TEvDropStreamResult(
                    replication->GetId(), GetId(), NYdb::TStatus(NYdb::EStatus::CLIENT_CANCELLED, {})));
            }
        } else if (!StreamRemover) {
            StreamRemover = ctx.Register(MakeStreamRemover(ctx));
        }
        return;
    case EStreamState::Ready:
        if (GetKind() == TReplication::ETargetKind::Table && !GetStreamSchemaChanges().has_value() && !StreamCreator
            && !AwaitsCatalog(*replication))
        {
            // Streams created before capability persistence need one read-only
            // description. Index workers wait until its result is durable.
            StreamCreator = ctx.Register(CreateStreamCreator(replication, GetId(), ctx, true));
        }

        break;
    case EStreamState::Removed:
    case EStreamState::Error:
        break;
    }

    if (ShouldWaitForCdcBeforeStartingWorkers()) {
        return;
    }

    TTargetBase::Progress(ctx);
}

// A legacy stream may be gone with a re-created source: its probe waits until the catalog has classified it.
bool TTargetWithStream::AwaitsCatalog(TReplication& replication) const {
    if (!IsSchemaSync(replication.GetConfig())) {
        return false;
    }
    const auto& state = replication.GetSchemaSync();
    return !state.Identified.contains(GetId()) && !state.Unadoptable.contains(GetId());
}

void TTargetWithStream::Shutdown(const TActorContext& ctx) {
    for (auto* x : TVector<TActorId*>{&StreamCreator, &StreamRemover}) {
        if (auto actorId = std::exchange(*x, {})) {
            ctx.Send(actorId, new TEvents::TEvPoison());
        }
    }
    CreateCanceller = {};

    TTargetBase::Shutdown(ctx);
}

void TTargetWithStream::SetStreamState(EStreamState value) {
    TTargetBase::SetStreamState(value);
    if (value != EStreamState::Removing) {
        // A drop that ended, even in a failure kept for a retry: the next Removing starts a new remover.
        Reset(StreamRemover);
    }
}

bool TTargetWithStream::IsExpectedStreamCreator(const TActorId& actorId) const {
    return actorId && (actorId == StreamCreator || actorId == CreateCanceller);
}

TString TTargetWithStream::BuildStreamConsumerName() const {
    const auto& config = GetReplication()->GetConfig();
    return config.HasConsumerName() ? config.GetConsumerName() : ReplicationConsumerName;
}

TString TTargetWithStream::GetStreamPath() const {
    return BuildStreamPath();
}

void TTargetWithStream::WorkerStatusChanged(ui64, ui64) {
    // nop
}

bool TTargetWithStream::UpdateStats(ui64 workerId, const NKikimrReplication::TWorkerStats& newStats) {
    auto* stats = GetStatsImpl();
    auto* counters = GetCountersImpl();
    if (!stats && !counters) {
        return false;
    }

    if (!HasWorker(workerId)) {
        if (stats) {
            stats->RemoveWorker(workerId);
        }

        return false;
    }

    for (const auto& item : newStats.GetValues()) {
        if (stats) {
            stats->UpdateWithSingleStatsItem(workerId, item.GetKey(), item.GetValue());
        }
        if (counters) {
            counters->UpdateWithSingleStatsItem(workerId, item.GetKey(), item.GetValue());
        }
    }

    return true;
}

const TReplication::ITargetStats* TTargetWithStream::GetStats() {
    return GetStatsImpl();
}

TTargetWithStreamStats* TTargetWithStream::GetStatsImpl() {
    return Stats.get();
}

TTargetWithStreamCounters* TTargetWithStream::GetCountersImpl() {
    return Counters.get();
}

IActor* TTargetWithStream::CreateWorkerRegistar(const TActorContext& ctx) const {
    auto replication = GetReplication();
    const auto& config = replication->GetConfig();

    return new TWorkerRegistar(ctx.SelfID, replication->GetYdbProxy(),
        config.GetSrcConnectionParams(), config.GetConsistencySettings(),
        replication->GetId(), GetId(), GetStreamPath(), GetStreamConsumerName(), GetDstPathId(), GetConfig(),
        config.GetTransferSpecific().GetBatching(), replication->GetDatabase(), config.GetMetricsConfig(),
        replication->GetLocation());
}

void TTargetWithStream::SetLocation() {
    if (!Location) {
        Location = MakeHolder<NKikimrReplication::TReplicationLocationConfig>();
        Location->CopyFrom(GetReplication()->GetLocation());
    }
}

}
