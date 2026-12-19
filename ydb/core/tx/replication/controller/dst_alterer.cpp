#include "dst_alterer.h"
#include "logging.h"
#include "private_events.h"
#include "schema_sync.h"
#include "topic_mirror.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

using namespace NSchemeShard;

class TDstAlterer: public TActorBootstrapped<TDstAlterer> {
    void AllocateTxId() {
        TxId = 0;
        WaitingForCompletion = false;
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
        Become(&TThis::StateAllocateTxId);
    }

    STATEFN(StateAllocateTxId) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState","StateAllocateTxId"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        TxId = ev->Get()->TxId;
        PipeCache = ev->Get()->Services.LeaderPipeCache;
        if (Kind == TReplication::ETargetKind::Topic) {
            DescribeTopic();
        } else {
            AlterDst();
        }
    }

    void SendTopicDescribe(THolder<TEvSchemeShard::TEvDescribeScheme> describe) {
        Send(PipeCache, new TEvPipeCache::TEvForward(describe.Release(), SchemeShardId), 0, ++DescribeCookie);
    }

    void DescribeTopic() {
        SendTopicDescribe(MakeHolder<TEvSchemeShard::TEvDescribeScheme>(DstPathId));
        Become(&TThis::StateDescribeTopic);
    }

    STATEFN(StateDescribeTopic) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, HandleTopic);
        default:
            return StateBase(ev);
        }
    }

    void HandleTopic(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        HandleTopicDescription(ev, false);
    }

    void DescribeSoleTopicReplication() {
        // A foreign marker can survive DROP or belong to a paused replication.
        // SchemeShard can distinguish them by checking the live destination mappings.
        auto describe = MakeHolder<TEvSchemeShard::TEvDescribeScheme>(DstPathId);
        describe->Record.MutableOptions()->SetReturnSoleTopicReplication(true);
        SendTopicDescribe(std::move(describe));
        Become(&TThis::StateDescribeSoleTopicReplication);
    }

    STATEFN(StateDescribeSoleTopicReplication) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, HandleTopicWithSoleReplication);
        default:
            return StateBase(ev);
        }
    }

    void HandleTopicWithSoleReplication(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        HandleTopicDescription(ev, true);
    }

    void HandleTopicDescription(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev, bool soleReplicationRequested) {
        if (ev->Cookie != DescribeCookie) {
            return;
        }

        const auto& record = ev->Get()->GetRecord();
        if (record.GetStatus() == NKikimrScheme::StatusPathDoesNotExist) {
            return DestinationMissing();
        } else if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
            return Error(record.GetStatus(), record.GetReason());
        }

        const auto& desc = record.GetPathDescription();
        if (!desc.HasPersQueueGroup()) {
            return Error(NKikimrScheme::StatusSchemeError, "Destination is not a topic");
        }

        const auto& config = desc.GetPersQueueGroup().GetPQTabletConfig();
        const auto& owner = config.GetReplicationSourceConsumer();
        const auto& consumer = TopicMirror.Config->GetConsumer();
        const bool owned = !consumer.empty() && owner == consumer;
        const bool detached = Switchover && !config.GetPartitionConfig().HasMirrorFrom();
        const bool startMirror = DesiredState == TReplication::EState::Ready;
        if (startMirror && TopicMirror.Error) {
            return Error(NKikimrScheme::StatusInvalidParameter, TopicMirror.Error);
        }

        if (!owned) {
            if (startMirror) {
                if (detached && !owner.empty() && !soleReplicationRequested) {
                    return DescribeSoleTopicReplication();
                }

                const bool soleTarget = desc.HasSoleTopicReplication()
                    && TPathId::FromProto(desc.GetSoleTopicReplication()) == ReplicationPathId;
                if (!detached || (!owner.empty() && !soleTarget)) {
                    return Error(NKikimrScheme::StatusPreconditionFailed,
                        "Destination topic is owned by another mirror");
                }
            } else if (!detached) {
                return Success();
            }
        }

        TopicTx.Clear();
        TopicTx.SetWorkingDir(TString(ExtractParent(record.GetPath())));
        TopicTx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterPersQueueGroup);

        auto& alter = *TopicTx.MutableAlterPersQueueGroup();
        alter.SetName(desc.GetSelf().GetName());
        alter.SetPathId(DstPathId.LocalPathId);
        auto& updated = *alter.MutablePQTabletConfig();
        updated.CopyFrom(config);
        if (startMirror && PartitionCount > desc.GetPersQueueGroup().GetTotalGroupCount()) {
            alter.SetTotalGroupCount(PartitionCount);
        }

        auto& partition = *updated.MutablePartitionConfig();
        if (startMirror) {
            updated.SetReplicationSourceConsumer(consumer);
            partition.MutableMirrorFrom()->CopyFrom(*TopicMirror.Config);
            ui32 rootPartitions = 0;
            for (const auto& p : desc.GetPersQueueGroup().GetPartitions()) {
                if (p.ParentPartitionIdsSize() == 0) {
                    ++rootPartitions;
                }
            }
            auto* strategy = updated.MutablePartitionStrategy();
            if (!strategy->HasPartitionStrategyType()) {
                strategy->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::DISABLED);
            }
            strategy->SetMinPartitionCount(rootPartitions);
            strategy->SetMaxPartitionCount(NPQ::MAX_TOPIC_PARTITIONS);
        } else if (owned) {
            partition.ClearMirrorFrom();
            if ((DesiredState == TReplication::EState::Done || DesiredState == TReplication::EState::Removing)
                && config.HasAfterReplicationConfig()) {
                const auto& after = config.GetAfterReplicationConfig();
                if (after.HasMirrorFrom()) {
                    partition.MutableMirrorFrom()->CopyFrom(after.GetMirrorFrom());
                }
                if (updated.HasPartitionStrategy() || after.HasMinPartitionCount() || after.HasMaxPartitionCount()) {
                    auto* strategy = updated.MutablePartitionStrategy();
                    if (!strategy->HasPartitionStrategyType()) {
                        strategy->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::DISABLED);
                    }
                    if (after.HasMinPartitionCount()) {
                        strategy->SetMinPartitionCount(after.GetMinPartitionCount());
                    } else {
                        strategy->ClearMinPartitionCount();
                    }
                    if (after.HasMaxPartitionCount()) {
                        strategy->SetMaxPartitionCount(after.GetMaxPartitionCount());
                    } else {
                        strategy->ClearMaxPartitionCount();
                    }
                }
                updated.ClearAfterReplicationConfig();
                updated.ClearReplicatedConfigVersion();
                // Later cleanup of this replication must not detach the restored mirror.
                updated.ClearReplicationSourceConsumer();
            }
            if (DesiredState == TReplication::EState::Removing) {
                updated.ClearReplicationSourceConsumer();
            }
        }

        // A stop also fences an in-flight claim of a detached topic while preserving any foreign marker.
        auto& condition = *TopicTx.AddApplyIf();
        condition.SetPathId(DstPathId.LocalPathId);
        condition.SetPathVersion(desc.GetSelf().GetPathVersion());

        AlterDst();
    }

    void AlterDst() {
        auto ev = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(TxId, SchemeShardId);
        auto& tx = *ev->Record.AddTransaction();
        tx.SetInternal(true);
        if (ReplicationPathId) {
            ReplicationPathId.ToProto(tx.MutableExpectedReplicationOwnerPathId());
        }

        switch (Kind) {
        case TReplication::ETargetKind::Table:
        case TReplication::ETargetKind::IndexTable:
            tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
            DstPathId.ToProto(tx.MutableAlterTable()->MutablePathId());
            tx.MutableAlterTable()->MutableReplicationConfig()->SetMode(
                NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);
            break;
        case TReplication::ETargetKind::Topic:
            tx.CopyFrom(TopicTx);
            tx.SetInternal(true);
            break;
        case TReplication::ETargetKind::Transfer:
            break;
        }

        Send(PipeCache, new TEvPipeCache::TEvForward(ev.Release(), SchemeShardId, true));
        Become(&TThis::StateAlterDst);
    }

    STATEFN(StateAlterDst) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateAlterDst"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvModifySchemeTransactionResult, Handle);
            hFunc(TEvSchemeShard::TEvNotifyTxCompletionResult, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        const auto& record = ev->Get()->Record;

        // A reply from a previous proposal can arrive after its retry started.
        if (record.GetTxId() != TxId) {
            return;
        }

        switch (record.GetStatus()) {
        case NKikimrScheme::StatusAccepted:
            WaitingForCompletion = true;
            return SubscribeTx(record.GetTxId());
        case NKikimrScheme::StatusResourceExhausted:
            // Partition, shard and storage quotas do not clear by waiting, unlike the in-flight operation limit.
            if (TopicTx.GetAlterPersQueueGroup().HasTotalGroupCount() && record.GetReason().Contains("limit exceeded")
                && ++ExhaustedRetries > MaxExhaustedRetries)
            {
                return Error(record.GetStatus(), record.GetReason());
            }
            [[fallthrough]];
        case NKikimrScheme::StatusPreconditionFailed:
        case NKikimrScheme::StatusMultipleModifications:
            // Concurrent DDL and SchemeShard in-flight limits are temporary.
            return Retry();
        case NKikimrScheme::StatusSuccess:
            // SchemeShard completed the conditional cleanup without changes.
            return Success();
        case NKikimrScheme::StatusPathDoesNotExist:
            return DestinationMissing();
        case NKikimrScheme::StatusNameConflict:
            // An already collected path id resolves to an empty path, which
            // ALTER reports as a name conflict. Confirm that it is absent.
            AlterError = record.GetReason();
            Send(PipeCache, new TEvPipeCache::TEvForward(
                new TEvSchemeShard::TEvDescribeScheme(DstPathId), SchemeShardId));
            return Become(&TThis::StateCheckDst);
        default:
            return Error(record.GetStatus(), record.GetReason());
        }
    }

    STATEFN(StateCheckDst) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateCheckDst"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        if (ev->Get()->GetRecord().GetStatus() == NKikimrScheme::StatusPathDoesNotExist) {
            return DestinationMissing();
        }

        return Error(NKikimrScheme::StatusNameConflict, AlterError);
    }

    void SubscribeTx(ui64 txId) {
        YDB_LOG_DEBUG("Subscribe tx",
            {"txId", txId});
        Send(PipeCache, new TEvPipeCache::TEvForward(new TEvSchemeShard::TEvNotifyTxCompletion(txId), SchemeShardId));
    }

    void Handle(TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        if (!WaitingForCompletion || ev->Get()->Record.GetTxId() != TxId) {
            return;
        }

        Success();
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        if (SchemeShardId != ev->Get()->TabletId) {
            return;
        }

        Retry();
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        Retry();
    }

    void DestinationMissing() {
        if (Kind == TReplication::ETargetKind::Topic && DesiredState == TReplication::EState::Ready) {
            return Error(NKikimrScheme::StatusPathDoesNotExist,
                "Cannot resume mirroring: destination topic does not exist");
        }
        // PAUSE, DONE and DROP have nothing left to detach.
        Success();
    }

    void Success() {
        YDB_LOG_INFO("Success");

        Send(Parent, new TEvPrivate::TEvAlterDstResult(ReplicationId, TargetId));
        PassAway();
    }

    void Error(NKikimrScheme::EStatus status, const TString& error) {
        YDB_LOG_ERROR("Error",
            {"status", status},
            {"reason", error});

        Send(Parent, new TEvPrivate::TEvAlterDstResult(ReplicationId, TargetId, status, error));
        PassAway();
    }

    void Retry() {
        YDB_LOG_DEBUG("Retry");
        WaitingForCompletion = false;
        Schedule(RetryInterval, new TEvents::TEvWakeup);
        Become(&TThis::StateRetry);
    }

    STATEFN(StateRetry) {
        // Retired proposals and duplicate delivery failures cannot complete the
        // operation or schedule additional retries while the backoff is pending.
        switch (ev->GetTypeRewrite()) {
            sFunc(TEvents::TEvWakeup, AllocateTxId);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    void PassAway() override {
        if (PipeCache) {
            Send(PipeCache, new TEvPipeCache::TEvUnlink(SchemeShardId));
        }
        TActorBootstrapped<TDstAlterer>::PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_DST_ALTERER;
    }

    explicit TDstAlterer(const TDstAltererSettings& settings)
        : TDstAlterer(settings, TTopicMirrorSettings(), false, 0)
    {
    }

    explicit TDstAlterer(const TDstTopicAltererSettings& settings, TTopicMirrorSettings&& topicMirror)
        : TDstAlterer(TDstAltererSettings{
                .Parent = settings.Parent,
                .SchemeShardId = settings.SchemeShardId,
                .ReplicationId = settings.ReplicationId,
                .TargetId = settings.TargetId,
                .Kind = TReplication::ETargetKind::Topic,
                .DstPathId = settings.DstPathId,
                .DesiredState = settings.DesiredState,
                .ReplicationPathId = settings.ReplicationPathId,
            }, std::move(topicMirror), settings.Switchover, settings.PartitionCount)
    {
    }

    TDstAlterer(const TDstAltererSettings& settings, TTopicMirrorSettings&& topicMirror, bool switchover, ui32 partitionCount)
        : Parent(settings.Parent)
        , SchemeShardId(settings.SchemeShardId)
        , ReplicationId(settings.ReplicationId)
        , TargetId(settings.TargetId)
        , Kind(settings.Kind)
        , DstPathId(settings.DstPathId)
        , ReplicationPathId(settings.ReplicationPathId)
        , DesiredState(settings.DesiredState)
        , TopicMirror(std::move(topicMirror))
        , Switchover(switchover)
        , PartitionCount(partitionCount)
        , LogPrefix(CreateActorLogPrefix("DstAlterer", ReplicationId, TargetId))
    {
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        if (Kind == TReplication::ETargetKind::Topic) {
            return DstPathId ? AllocateTxId() : DestinationMissing();
        }
        switch (DesiredState) {
        case TReplication::EState::Done:
            if (!DstPathId) {
                return Success();
            } else {
                switch (Kind) {
                case TReplication::ETargetKind::Table:
                case TReplication::ETargetKind::IndexTable:
                    return AllocateTxId();
                case TReplication::ETargetKind::Topic:
                case TReplication::ETargetKind::Transfer:
                    return Success();
                }
            }
        case TReplication::EState::Paused:
        case TReplication::EState::Ready:
        case TReplication::EState::Error:
        case TReplication::EState::Removing:
            return Success();
        }
    }

    STATEFN(StateBase) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateBase"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TActorId Parent;
    const ui64 SchemeShardId;
    const ui64 ReplicationId;
    const ui64 TargetId;
    const TReplication::ETargetKind Kind;
    const TPathId DstPathId;
    const TPathId ReplicationPathId;
    const TReplication::EState DesiredState;
    const TTopicMirrorSettings TopicMirror;
    const bool Switchover;
    const ui32 PartitionCount; // 0: keep the destination's
    NKikimrSchemeOp::TModifyScheme TopicTx;
    NActors::NStructuredLog::TStructuredMessage LogPrefix;

    ui64 TxId = 0;
    bool WaitingForCompletion = false;
    ui64 DescribeCookie = 0;
    TActorId PipeCache;
    TString AlterError;
    ui32 ExhaustedRetries = 0;
    static constexpr auto RetryInterval = TDuration::Seconds(10);
    static constexpr ui32 MaxExhaustedRetries = 30;

}; // TDstAlterer

IActor* CreateDstAlterer(TReplication* replication, ui64 targetId, const TActorContext& ctx) {
    const auto* target = replication->FindTarget(targetId);
    Y_ABORT_UNLESS(target);

    const bool removing = replication->GetState() == TReplication::EState::Removing;
    if (target->GetKind() == TReplication::ETargetKind::Topic) {
        TTopicMirrorSettings topicMirror(replication->GetConfig().GetSrcConnectionParams(),
            target->GetSrcPath(), target->GetStreamConsumerName());
        const auto desiredState = removing ? TReplication::EState::Removing : replication->GetDesiredState();
        const auto* object = IsSchemaSync(replication->GetConfig()) && desiredState == TReplication::EState::Ready
            && !AppData()->FeatureFlags.GetEnableTopicSchemaReplication()
            ? replication->GetSchemaSync().FindByTargetId(targetId) : nullptr;
        return CreateDstTopicAlterer({
            .Parent = ctx.SelfID,
            .SchemeShardId = replication->GetSchemeShardId(),
            .ReplicationId = replication->GetId(),
            .TargetId = target->GetId(),
            .DstPathId = target->GetDstPathId(),
            .DesiredState = desiredState,
            .Switchover = IsSwitchover(replication->GetConfig()),
            .ReplicationPathId = replication->GetPathId(),
            .PartitionCount = object ? object->PartitionCount : 0,
        }, std::move(topicMirror));
    }

    const auto desiredState = removing ? TReplication::EState::Done : replication->GetDesiredState();
    return CreateDstAlterer({
        .Parent = ctx.SelfID,
        .SchemeShardId = replication->GetSchemeShardId(),
        .ReplicationId = replication->GetId(),
        .TargetId = target->GetId(),
        .Kind = target->GetKind(),
        .DstPathId = target->GetDstPathId(),
        .DesiredState = desiredState,
        .ReplicationPathId = replication->GetPathId(),
    });
}

IActor* CreateDstAlterer(TDstAltererSettings s) {
    return new TDstAlterer(s);
}

IActor* CreateDstTopicAlterer(TDstTopicAltererSettings s, TTopicMirrorSettings&& topicMirror) {
    return new TDstAlterer(s, std::move(topicMirror));
}

}
