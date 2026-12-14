#include "dst_alterer.h"
#include "logging.h"
#include "private_events.h"
#include "schema_sync.h"
#include "topic_mirror.h"
#include "util.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/ydb_convert/topic_description.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/control_plane.h>

#include <optional>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

using namespace NSchemeShard;

class TDstAlterer: public TActorBootstrapped<TDstAlterer> {
    enum class ESplitBootstrapAction {
        None,
        Fence,
        Release,
    };

    bool MatchesSplitBootstrapSource(const NKikimrPQ::TTopicSplitBootstrap& plan) const {
        const auto& mirror = *TopicMirror.Config;
        return plan.GetSourceEndpoint() == mirror.GetEndpoint()
            && plan.GetSourcePort() == mirror.GetEndpointPort()
            && plan.GetSourceDatabase() == mirror.GetDatabase()
            && plan.GetSourceTopic() == mirror.GetTopic();
    }

    void ClearSplitBootstrapFence(TString reason = {}) {
        auto& config = *TopicTx.MutableAlterPersQueueGroup()->MutablePQTabletConfig();
        config.ClearReplicationSourceConsumer();
        config.ClearReplicationSplitBootstrap();
        SplitBootstrapAction = ESplitBootstrapAction::Release;
        SplitBootstrapError = std::move(reason);
        AlterDst();
    }

    void CheckFencedRoot(ui64 tabletId) {
        SplitBootstrapRootTablet = tabletId;
        Send(PipeCache, new TEvPipeCache::TEvForward(new TEvPersQueue::TEvStatus(), tabletId, true),
            0, DescribeCookie);
        Become(&TThis::StateSplitBootstrap);
    }

    void DescribeSplitBootstrapSource() {
        Send(YdbProxy, new TEvYdbProxy::TEvDescribeTopicRequest(TopicMirror.Config->GetTopic(),
            NYdb::NTopic::TDescribeTopicSettings().IncludeStats(DescribeSplitParentOffsets)), 0, ++DescribeCookie);
        Become(&TThis::StateSplitBootstrap);
    }

    STATEFN(StateSplitBootstrap) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribeTopicResponse, Handle);
            hFunc(TEvPersQueue::TEvStatusResponse, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvYdbProxy::TEvDescribeTopicResponse::TPtr& ev) {
        if (ev->Cookie != DescribeCookie || ev->Sender != YdbProxy) {
            return;
        }

        const auto& result = ev->Get()->Result;
        if (!result.IsSuccess()) {
            if (IsRetryableError(result)) {
                return Retry();
            }
            return Error(NKikimrScheme::StatusPreconditionFailed, result.GetIssues().ToOneLineString());
        }
        const auto& source = result.GetTopicDescription();
        TString mismatch;
        if (CheckTopicSwitchoverGraph(source, *SwitchoverDestination, mismatch)) {
            return StartTopicMirror();
        }
        if (!CanFenceRestoredRoot || !IsTopicSplitBootstrapEnabled() || !HasTopicSplitHistory(source)) {
            return Error(NKikimrScheme::StatusPreconditionFailed, mismatch);
        }
        if (!DescribeSplitParentOffsets) {
            DescribeSplitParentOffsets = true;
            return DescribeSplitBootstrapSource();
        }

        NKikimrPQ::TTopicSplitBootstrap plan;
        if (auto error = BuildTopicSplitBootstrap(source, &plan)) {
            return Error(NKikimrScheme::StatusPreconditionFailed, error);
        }

        const auto& mirror = *TopicMirror.Config;
        plan.SetPendingFence(true);
        plan.SetSourceEndpoint(mirror.GetEndpoint());
        plan.SetSourcePort(mirror.GetEndpointPort());
        plan.SetSourceDatabase(mirror.GetDatabase());
        plan.SetSourceTopic(mirror.GetTopic());

        auto& config = *TopicTx.MutableAlterPersQueueGroup()->MutablePQTabletConfig();
        config.SetReplicationSourceConsumer(mirror.GetConsumer());
        config.MutableReplicationSplitBootstrap()->Swap(&plan);
        SplitBootstrapAction = ESplitBootstrapAction::Fence;
        AlterDst();
    }

    void Handle(TEvPersQueue::TEvStatusResponse::TPtr& ev) {
        const auto& result = ev->Get()->Record;
        if (ev->Cookie != DescribeCookie || result.GetTabletId() != SplitBootstrapRootTablet) {
            return;
        }
        if (result.PartResultSize() != 1) {
            return Retry();
        }

        const auto& root = result.GetPartResult(0);
        if (root.GetPartition() != 0 || !root.HasEndOffset()
            || root.GetStatus() != NKikimrPQ::TStatusResponse::STATUS_OK)
        {
            return Retry();
        }
        if (root.GetEndOffset() != 0) {
            return ClearSplitBootstrapFence("Topic switchover partition graph mismatch: restored root is not empty");
        }

        TopicTx.MutableAlterPersQueueGroup()->MutablePQTabletConfig()
            ->MutableReplicationSplitBootstrap()->ClearPendingFence();
        StartTopicMirror();
    }

    void StartTopicMirror() {
        auto& alter = *TopicTx.MutableAlterPersQueueGroup();
        auto& config = *alter.MutablePQTabletConfig();
        config.SetReplicationSourceConsumer(TopicMirror.Config->GetConsumer());
        config.MutablePartitionConfig()->MutableMirrorFrom()->CopyFrom(*TopicMirror.Config);
        auto* strategy = config.MutablePartitionStrategy();
        if (!strategy->HasPartitionStrategyType()) {
            strategy->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::DISABLED);
        }
        strategy->SetMinPartitionCount(TopicRootPartitions);
        strategy->SetMaxPartitionCount(NPQ::MAX_TOPIC_PARTITIONS);
        AlterDst();
    }

    void AfterAlter() {
        switch (SplitBootstrapAction) {
        case ESplitBootstrapAction::Fence:
            return AllocateTxId();
        case ESplitBootstrapAction::Release:
            if (SplitBootstrapError) {
                return Error(NKikimrScheme::StatusPreconditionFailed, SplitBootstrapError);
            }
            break;
        case ESplitBootstrapAction::None:
            break;
        }
        Success();
    }

    void AllocateTxId() {
        TxId = 0;
        SplitBootstrapAction = ESplitBootstrapAction::None;
        DescribeSplitParentOffsets = false;
        SplitBootstrapError.clear();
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
            DescribeTopic(false);
        } else {
            AlterDst();
        }
    }

    void DescribeTopic(bool checkOwnership) {
        CheckingTopicOwnership = checkOwnership;
        auto describe = MakeHolder<TEvSchemeShard::TEvDescribeScheme>(DstPathId);
        if (checkOwnership) {
            describe->Record.MutableOptions()->SetReturnSoleTopicReplication(true);
        }
        Send(PipeCache, new TEvPipeCache::TEvForward(describe.Release(), SchemeShardId), 0, ++DescribeCookie);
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
        const auto& plan = config.GetReplicationSplitBootstrap();
        if (startMirror && TopicMirror.Error && !(owned && plan.GetPendingFence())) {
            return Error(NKikimrScheme::StatusInvalidParameter, TopicMirror.Error);
        }

        if (!owned) {
            if (startMirror) {
                if (detached && !owner.empty() && !CheckingTopicOwnership) {
                    return DescribeTopic(true);
                }

                // Older non-cascade drops left a consumer behind. A paused owner has the
                // same config, but still has its own destination mapping in SchemeShard.
                const bool soleTarget = desc.HasSoleTopicReplication()
                    && TPathId::FromProto(desc.GetSoleTopicReplication()) == ReplicationPathId;
                if (!detached || plan.GetPendingFence() || (!owner.empty() && !soleTarget)) {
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
        if ((owned && (DesiredState == TReplication::EState::Done || DesiredState == TReplication::EState::Removing))
            || (!owned && startMirror))
        {
            updated.ClearReplicationSplitBootstrap();
        }
        // A stop also fences an in-flight claim of a detached topic while preserving any foreign marker.
        auto& condition = *TopicTx.AddApplyIf();
        condition.SetPathId(DstPathId.LocalPathId);
        condition.SetPathVersion(desc.GetSelf().GetPathVersion());

        if (owned && plan.GetPendingFence()) {
            if (!startMirror) {
                return ClearSplitBootstrapFence();
            }
            if (!IsTopicSplitBootstrapEnabled()) {
                return ClearSplitBootstrapFence("Split topic bootstrap is disabled");
            }
            if (TopicMirror.Error || !MatchesSplitBootstrapSource(plan) || !IsSplitBootstrapRoot(desc.GetPersQueueGroup())) {
                return ClearSplitBootstrapFence("Source or destination changed while fencing the restored topic");
            }
            TopicRootPartitions = 1;
            return CheckFencedRoot(desc.GetPersQueueGroup().GetPartitions(0).GetTabletId());
        }
        if (startMirror && owned && config.HasReplicationSplitBootstrap() && !MatchesSplitBootstrapSource(plan)) {
            return Error(NKikimrScheme::StatusPreconditionFailed,
                "Cannot change the source of a topic with a split bootstrap plan");
        }
        if (startMirror && PartitionCount > desc.GetPersQueueGroup().GetTotalGroupCount()) {
            alter.SetTotalGroupCount(PartitionCount);
        }
        if (startMirror) {
            TopicRootPartitions = 0;
            for (const auto& p : desc.GetPersQueueGroup().GetPartitions()) {
                TopicRootPartitions += p.ParentPartitionIdsSize() == 0;
            }
            if (detached && !owned) {
                if (!YdbProxy) {
                    return Error(NKikimrScheme::StatusPreconditionFailed, "Cannot verify the source topic for switchover");
                }
                Ydb::Topic::DescribeTopicResult described;
                auto status = Ydb::StatusIds::SUCCESS;
                TString error;
                if (!FillTopicDescription(described, desc.GetPersQueueGroup(), desc.GetSelf(), Nothing(), status, error)) {
                    return Error(NKikimrScheme::StatusPreconditionFailed, error);
                }
                SwitchoverDestination.emplace(std::move(described));
                CanFenceRestoredRoot = owner.empty() && IsSplitBootstrapRoot(desc.GetPersQueueGroup());
                return DescribeSplitBootstrapSource();
            }
            return StartTopicMirror();
        }

        auto& partition = *updated.MutablePartitionConfig();
        if (owned) {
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
        case NKikimrScheme::StatusPreconditionFailed:
        case NKikimrScheme::StatusMultipleModifications:
        case NKikimrScheme::StatusResourceExhausted:
            // Concurrent DDL and SchemeShard in-flight limits are temporary.
            return Retry();
        case NKikimrScheme::StatusSuccess:
            // SchemeShard completed the conditional cleanup without changes.
            return AfterAlter();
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

        AfterAlter();
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        if (SchemeShardId != ev->Get()->TabletId && SplitBootstrapRootTablet != ev->Get()->TabletId) {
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
            if (SplitBootstrapRootTablet) {
                Send(PipeCache, new TEvPipeCache::TEvUnlink(SplitBootstrapRootTablet));
            }
        }
        TActorBootstrapped<TDstAlterer>::PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_DST_ALTERER;
    }

    explicit TDstAlterer(
            const TActorId& parent,
            ui64 schemeShardId,
            ui64 rid,
            ui64 tid,
            TReplication::ETargetKind kind,
            const TPathId& dstPathId,
            const TReplication::EState desiredState,
            const TPathId& replicationPathId,
            TTopicMirrorSettings&& topicMirror, bool switchover = false,
            ui32 partitionCount = 0, const TActorId& ydbProxy = {})
        : Parent(parent)
        , SchemeShardId(schemeShardId)
        , ReplicationId(rid)
        , TargetId(tid)
        , Kind(kind)
        , DstPathId(dstPathId)
        , ReplicationPathId(replicationPathId)
        , DesiredState(desiredState)
        , TopicMirror(std::move(topicMirror))
        , Switchover(switchover)
        , PartitionCount(partitionCount)
        , YdbProxy(ydbProxy)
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
    const TActorId YdbProxy;
    ui32 TopicRootPartitions = 0;
    ui64 SplitBootstrapRootTablet = 0;
    bool DescribeSplitParentOffsets = false;
    bool CanFenceRestoredRoot = false;
    std::optional<NYdb::NTopic::TTopicDescription> SwitchoverDestination;
    ESplitBootstrapAction SplitBootstrapAction = ESplitBootstrapAction::None;
    TString SplitBootstrapError;
    NKikimrSchemeOp::TModifyScheme TopicTx;
    NActors::NStructuredLog::TStructuredMessage LogPrefix;

    ui64 TxId = 0;
    bool WaitingForCompletion = false;
    ui64 DescribeCookie = 0;
    bool CheckingTopicOwnership = false;
    TActorId PipeCache;
    TString AlterError;
    static constexpr auto RetryInterval = TDuration::Seconds(10);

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
        return CreateDstTopicAlterer(ctx.SelfID, replication->GetSchemeShardId(),
            replication->GetId(), target->GetId(), target->GetDstPathId(), desiredState, std::move(topicMirror),
            IsSwitchover(replication->GetConfig()), replication->GetPathId(), object ? object->PartitionCount : 0,
            replication->GetYdbProxy());
    }

    const auto desiredState = removing ? TReplication::EState::Done : replication->GetDesiredState();
    return CreateDstAlterer(ctx.SelfID, replication->GetSchemeShardId(),
        replication->GetId(), target->GetId(), target->GetKind(), target->GetDstPathId(),
        desiredState, replication->GetPathId());
}

IActor* CreateDstAlterer(const TActorId& parent, ui64 schemeShardId,
        ui64 rid, ui64 tid, TReplication::ETargetKind kind, const TPathId& dstPathId, TReplication::EState desiredState,
        const TPathId& replicationPathId)
{
    return new TDstAlterer(parent, schemeShardId, rid, tid, kind, dstPathId, desiredState, replicationPathId, {}, 0);
}

IActor* CreateDstTopicAlterer(const TActorId& parent, ui64 schemeShardId,
        ui64 rid, ui64 tid, const TPathId& dstPathId, TReplication::EState desiredState,
        TTopicMirrorSettings&& topicMirror, bool switchover, const TPathId& replicationPathId, ui32 partitionCount,
        const TActorId& ydbProxy)
{
    return new TDstAlterer(parent, schemeShardId, rid, tid, TReplication::ETargetKind::Topic,
        dstPathId, desiredState, replicationPathId, std::move(topicMirror), switchover, partitionCount, ydbProxy);
}

}
