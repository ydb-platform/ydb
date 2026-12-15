#include "dst_alterer.h"
#include "logging.h"
#include "private_events.h"
#include "schema_sync.h"
#include "topic_mirror.h"
#include "target_cdc.h"

#include <ydb/core/tx/replication/controller/protos/cdc_target.pb.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>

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

enum class ECdcOperation { None, CompleteSetup, Detach };

struct TCdcDetachStream {
    TPathId PathId;
    bool Activate;
};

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
        if (CdcOperation != ECdcOperation::None) {
            DescribeCdcTable();
        } else if (IsTopicTarget(Kind)) {
            DescribeTopic(false);
        } else {
            AlterTable();
        }
    }

    void DescribeDst(const TPathId& pathId) {
        auto request = MakeHolder<TEvSchemeShard::TEvDescribeScheme>(pathId);
        request->Record.MutableOptions()->SetShowPrivateTable(Kind == TReplication::ETargetKind::CdcTopic);
        Send(PipeCache, new TEvPipeCache::TEvForward(request.Release(), SchemeShardId));
    }

    void DescribeCdcTable() {
        DescribeDst(DstPathId);
        Become(&TThis::StateDescribeCdcTable);
    }

    STATEFN(StateDescribeCdcTable) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, HandleCdcTable);
        default:
            return StateBase(ev);
        }
    }

    void HandleCdcTable(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        const auto& record = ev->Get()->GetRecord();
        if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
            return Error(record.GetStatus(), record.GetReason());
        }

        const auto& desc = record.GetPathDescription();
        const auto& self = desc.GetSelf();
        if (!desc.HasTable() || TPathId(self.GetSchemeshardId(), self.GetPathId()) != DstPathId) {
            return Error(NKikimrScheme::StatusPreconditionFailed, "CDC parent identity changed");
        }

        if (!self.GetCreateFinished() || self.GetPathState() != NKikimrSchemeOp::EPathStateNoChanges) {
            return Retry();
        }

        const auto& table = desc.GetTable();
        const auto& replication = table.GetReplicationConfig();
        using TConfig = NKikimrSchemeOp::TTableReplicationConfig;
        const bool detached = replication.GetMode() == TConfig::REPLICATION_MODE_NONE && !replication.HasOwnerPathId();
        const bool ownedReplica = replication.GetMode() == TConfig::REPLICATION_MODE_READ_ONLY
            && TPathId::FromProto(replication.GetOwnerPathId()) == ReplicationPathId;
        if (!detached && !ownedReplica) {
            return Error(NKikimrScheme::StatusPreconditionFailed, "CDC parent ownership changed");
        }

        if (!CheckCdcStreams(table, detached)) {
            return Error(NKikimrScheme::StatusPreconditionFailed, "CDC handoff identities or states changed");
        }

        if (CdcOperation == ECdcOperation::CompleteSetup) {
            if (detached) {
                return Error(NKikimrScheme::StatusPreconditionFailed, "CDC setup parent is no longer a replica");
            }
            if (EqualToOneOf(replication.GetImportState(),
                    NKikimrSchemeOp::TTableReplicationConfig::IMPORT_STATE_NONE,
                    NKikimrSchemeOp::TTableReplicationConfig::IMPORTED)) {
                return Success();
            }
            if (replication.GetImportState() != NKikimrSchemeOp::TTableReplicationConfig::IMPORTING) {
                return Error(NKikimrScheme::StatusPreconditionFailed, "CDC setup parent state changed");
            }
        } else if (detached) {
            return Success();
        }

        AlterCdcTable(replication, self.GetPathVersion());
    }

    bool CheckCdcStreams(const NKikimrSchemeOp::TTableDescription& table, bool detached) const {
        THashMap<TPathId, NKikimrSchemeOp::ECdcStreamState> states;
        for (const auto& stream : table.GetCdcStreams()) {
            states.emplace(TPathId::FromProto(stream.GetPathId()), stream.GetState());
        }

        for (const auto& expected : CdcStreams) {
            const auto* state = states.FindPtr(expected.PathId);
            const auto required = detached && expected.Activate
                ? NKikimrSchemeOp::ECdcStreamStateReady : NKikimrSchemeOp::ECdcStreamStateDisabled;
            if (!state || *state != required) {
                return false;
            }
        }
        return true;
    }

    void AlterCdcTable(const NKikimrSchemeOp::TTableReplicationConfig& replication, ui64 pathVersion) {
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        auto& alter = *tx.MutableAlterTable();
        DstPathId.ToProto(alter.MutablePathId());

        ClearingCdcSetup = replication.GetImportState() == NKikimrSchemeOp::TTableReplicationConfig::IMPORTING;
        if (ClearingCdcSetup) {
            auto& config = *alter.MutableReplicationConfig();
            config = replication;
            config.SetImportState(NKikimrSchemeOp::TTableReplicationConfig::IMPORT_STATE_NONE);
        } else {
            for (const auto& stream : CdcStreams) {
                if (stream.Activate) {
                    stream.PathId.ToProto(alter.AddActivateCdcStreams());
                }
            }
            // Older SchemeShards must see an empty ALTER if activation is required.
            if (!alter.ActivateCdcStreamsSize()) {
                alter.MutableReplicationConfig()->SetMode(NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);
            }
        }

        if (pathVersion) {
            auto& condition = *tx.AddApplyIf();
            condition.SetPathId(DstPathId.LocalPathId);
            condition.SetPathVersion(pathVersion);
        }
        SendAlter(tx);
    }

    void DescribeTopic(bool checkOwnership) {
        CheckingTopicOwnership = checkOwnership;
        auto describe = MakeHolder<TEvSchemeShard::TEvDescribeScheme>(DstPathId);
        describe->Record.MutableOptions()->SetShowPrivateTable(Kind == TReplication::ETargetKind::CdcTopic);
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

    bool IsStoppingCdc() const {
        return Kind == TReplication::ETargetKind::CdcTopic && DesiredState == TReplication::EState::Done;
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

        if (IsStoppingCdc()) {
            const auto& self = desc.GetSelf();
            const auto& config = desc.GetPersQueueGroup().GetPQTabletConfig();
            if (TPathId(self.GetSchemeshardId(), self.GetPathId()) != DstPathId
                || config.GetReplicationSourceConsumer().empty())
            {
                return Error(NKikimrScheme::StatusPreconditionFailed, "Managed CDC topic identity changed");
            }
            if (!self.GetCreateFinished() || self.GetPathState() != NKikimrSchemeOp::EPathStateNoChanges) {
                return Retry();
            }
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

        if (Kind == TReplication::ETargetKind::Topic && !owned) {
            if (startMirror) {
                if (detached && !owner.empty() && !CheckingTopicOwnership) {
                    return DescribeTopic(true);
                }

                // Older non-cascade drops left a consumer behind. A paused owner has the
                // same config, but still has its own destination mapping in SchemeShard.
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

        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetWorkingDir(TString(ExtractParent(record.GetPath())));
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterPersQueueGroup);

        auto& alter = *tx.MutableAlterPersQueueGroup();
        alter.SetName(desc.GetSelf().GetName());
        alter.SetPathId(DstPathId.LocalPathId);
        auto& updated = *alter.MutablePQTabletConfig();
        updated.CopyFrom(config);
        if (Kind == TReplication::ETargetKind::CdcTopic) {
            updated.ClearPartitionKeySchema();
        } else if (startMirror && PartitionCount > desc.GetPersQueueGroup().GetTotalGroupCount()) {
            alter.SetTotalGroupCount(PartitionCount);
        }

        auto& partition = *updated.MutablePartitionConfig();
        if (startMirror) {
            if (Kind == TReplication::ETargetKind::Topic) {
                updated.SetReplicationSourceConsumer(consumer);
            }
            auto& mirror = *partition.MutableMirrorFrom();
            mirror.CopyFrom(*TopicMirror.Config);
            if (Kind == TReplication::ETargetKind::CdcTopic) {
                mirror.SetMirrorProducerId(false);
            } else {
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
            }
        } else if (owned || Kind == TReplication::ETargetKind::CdcTopic) {
            partition.ClearMirrorFrom();
            if (Kind == TReplication::ETargetKind::Topic && config.HasAfterReplicationConfig()
                && EqualToOneOf(DesiredState, TReplication::EState::Done, TReplication::EState::Removing))
            {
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

        // Advance the path version even on an already stopped topic to fence a delayed mirror start.
        auto& condition = *tx.AddApplyIf();
        condition.SetPathId(DstPathId.LocalPathId);
        condition.SetPathVersion(desc.GetSelf().GetPathVersion());

        IncreasingPartitionCount = alter.HasTotalGroupCount();
        SendAlter(tx);
    }

    void AlterTable() {
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        auto& alter = *tx.MutableAlterTable();
        DstPathId.ToProto(alter.MutablePathId());
        alter.MutableReplicationConfig()->SetMode(NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);
        SendAlter(tx);
    }

    void SendAlter(NKikimrSchemeOp::TModifyScheme& tx) {
        auto ev = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(TxId, SchemeShardId);
        tx.SetInternal(true);
        if (ReplicationPathId) {
            ReplicationPathId.ToProto(tx.MutableExpectedReplicationOwnerPathId());
        }

        ev->Record.AddTransaction()->Swap(&tx);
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
            if (IncreasingPartitionCount && record.GetReason().Contains("limit exceeded")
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
            return CompleteAlter();
        case NKikimrScheme::StatusPathDoesNotExist:
            return DestinationMissing();
        case NKikimrScheme::StatusNameConflict:
            // An already collected path id resolves to an empty path, which
            // ALTER reports as a name conflict. Confirm that it is absent.
            AlterError = record.GetReason();
            return CheckDst();
        default:
            return Error(record.GetStatus(), record.GetReason());
        }
    }

    void Handle(TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        if (!WaitingForCompletion || ev->Get()->Record.GetTxId() != TxId) {
            return;
        }

        CompleteAlter();
    }

    void SubscribeTx(ui64 txId) {
        YDB_LOG_DEBUG("Subscribe tx",
            {"txId", txId});
        Send(PipeCache, new TEvPipeCache::TEvForward(new TEvSchemeShard::TEvNotifyTxCompletion(txId), SchemeShardId));
    }

    void CompleteAlter() {
        if (ClearingCdcSetup) {
            ClearingCdcSetup = false;
            AllocateTxId();
        } else {
            Success();
        }
    }

    void CheckDst() {
        DescribeDst(DstPathId);
        Become(&TThis::StateCheckDst);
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

        const auto status = ev->Get()->GetRecord().GetStatus();
        if (IsStoppingCdc() && status == NKikimrScheme::StatusNotAvailable) {
            return Retry();
        }
        if (status == NKikimrScheme::StatusPathDoesNotExist) {
            return DestinationMissing();
        }

        return Error(NKikimrScheme::StatusNameConflict, AlterError);
    }

    void DestinationMissing() {
        if (IsStoppingCdc() && DstPathId) {
            return Error(NKikimrScheme::StatusPathDoesNotExist, "Managed CDC topic is missing");
        }
        if (IsTopicTarget(Kind) && DesiredState == TReplication::EState::Ready) {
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
        if (IsStoppingCdc() && status == NKikimrScheme::StatusNotAvailable) {
            return Retry();
        }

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

    TDstAlterer(const TDstAltererSettings& settings, TVector<TCdcDetachStream>&& streams, ECdcOperation operation)
        : TDstAlterer(settings)
    {
        CdcStreams = std::move(streams);
        CdcOperation = operation;
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        if (IsTopicTarget(Kind)) {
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
                case TReplication::ETargetKind::CdcTopic:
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

    const TActorId Parent;
    const ui64 SchemeShardId;
    const ui64 ReplicationId;
    const ui64 TargetId;
    const TReplication::ETargetKind Kind;
    const TPathId DstPathId;
    const TPathId ReplicationPathId;
    const TReplication::EState DesiredState;
    const TTopicMirrorSettings TopicMirror;
    TVector<TCdcDetachStream> CdcStreams;
    const bool Switchover;
    const ui32 PartitionCount; // 0: keep the destination's
    bool IncreasingPartitionCount = false;
    NActors::NStructuredLog::TStructuredMessage LogPrefix;

    ui64 TxId = 0;
    ECdcOperation CdcOperation = ECdcOperation::None;
    bool ClearingCdcSetup = false;
    bool WaitingForCompletion = false;
    ui64 DescribeCookie = 0;
    bool CheckingTopicOwnership = false;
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
    auto desiredState = replication->GetDesiredState();
    if (removing) {
        desiredState = target->GetKind() == TReplication::ETargetKind::Topic
            ? TReplication::EState::Removing : TReplication::EState::Done;
    }

    TDstAltererSettings settings{
        .Parent = ctx.SelfID,
        .SchemeShardId = replication->GetSchemeShardId(),
        .ReplicationId = replication->GetId(),
        .TargetId = targetId,
        .Kind = target->GetKind(),
        .DstPathId = target->GetDstPathId(),
        .DesiredState = desiredState,
        .ReplicationPathId = replication->GetPathId(),
    };

    if (IsTopicTarget(target->GetKind())) {
        TTopicMirrorSettings topicMirror(replication->GetConfig().GetSrcConnectionParams(),
            target->GetSrcPath(), target->GetStreamConsumerName());
        if (target->GetKind() == TReplication::ETargetKind::CdcTopic) {
            return new TDstAlterer(settings, std::move(topicMirror), false, 0);
        }

        const auto* object = IsSchemaSync(replication->GetConfig()) && desiredState == TReplication::EState::Ready
            && !AppData()->FeatureFlags.GetEnableTopicSchemaReplication()
            ? replication->GetSchemaSync().FindByTargetId(targetId) : nullptr;
        return new TDstAlterer(settings, std::move(topicMirror),
            IsSwitchover(replication->GetConfig()), object ? object->PartitionCount : 0);
    }

    TVector<TCdcDetachStream> streams;
    const auto children = replication->GetCdcChildren(targetId);
    const bool completingCdcSetup = target->GetDstState() == TReplication::EDstState::PreparingCdc
        || (desiredState == TReplication::EState::Ready && !children.empty());
    if (desiredState == TReplication::EState::Done || completingCdcSetup) {
        for (const auto* child : children) {
            const auto& state = child->GetCdc();
            if (state.GetPhase() == NKikimrReplicationController::TCdcTarget::FINISHED && !state.HasStreamPathId()) {
                continue;
            }
            streams.push_back({TPathId::FromProto(state.GetStreamPathId()), !completingCdcSetup && child->ActivateOnDetach()});
        }
    }
    if (completingCdcSetup || !streams.empty()) {
        settings.DesiredState = TReplication::EState::Done;
        return new TDstAlterer(settings, std::move(streams),
            completingCdcSetup ? ECdcOperation::CompleteSetup : ECdcOperation::Detach);
    }

    return CreateDstAlterer(settings);
}

IActor* CreateDstAlterer(TDstAltererSettings s) {
    return new TDstAlterer(s);
}

IActor* CreateDstTopicAlterer(TDstTopicAltererSettings s, TTopicMirrorSettings&& topicMirror) {
    return new TDstAlterer(s, std::move(topicMirror));
}

}
