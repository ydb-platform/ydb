#include "dst_alterer.h"
#include "dst_scheme_tx_actor.h"
#include "logging.h"
#include "private_events.h"
#include "schema_sync.h"
#include "topic_mirror.h"
#include "target_cdc.h"

#include <ydb/core/tx/replication/controller/protos/cdc_target.pb.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>

#include <ydb/core/base/path.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

using namespace NSchemeShard;

enum class ECdcOperation {
    None,
    WaitForDelivery,
    CompleteSetup,
    Detach,
};

struct TCdcDetachStream {
    TPathId PathId;
    bool Activate;
};

class TDstAlterer: public TDstSchemeTxActor<TDstAlterer> {
    friend class TDstSchemeTxActor<TDstAlterer>;

    void OnTxIdAllocated() {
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
        request->Record.MutableOptions()->SetReturnRangeKey(false);
        Send(PipeCache, new TEvPipeCache::TEvForward(request.Release(), SchemeShardId), 0, ++DescribeCookie);
    }

    void DescribeCdcTable() {
        Pending.clear();
        DescribeDst(CdcTableId);
        Become(&TThis::StateDescribeCdcTable);
    }

    STATEFN(StateDescribeCdcTable) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, HandleCdcTable);
            hFunc(TEvDataShard::TEvGetTableStatsResult, HandleDeliveryStatus);
        default:
            return StateBase(ev);
        }
    }

    void HandleCdcTable(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        if (ev->Cookie != DescribeCookie) {
            return;
        }

        const auto& record = ev->Get()->GetRecord();
        if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
            return Error(record.GetStatus(), record.GetReason());
        }

        const auto& desc = record.GetPathDescription();
        const auto& self = desc.GetSelf();
        if (!desc.HasTable() || TPathId(self.GetSchemeshardId(), self.GetPathId()) != CdcTableId) {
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

        if (EqualToOneOf(replication.GetImportState(), TConfig::WAITING_IMPORT, TConfig::IMPORTING)) {
            return Error(NKikimrScheme::StatusPreconditionFailed, "CDC parent import is not complete");
        }

        if (CdcOperation != ECdcOperation::Detach) {
            if (detached) {
                return Error(NKikimrScheme::StatusPreconditionFailed, "CDC setup parent is no longer a replica");
            }
            if (CdcOperation == ECdcOperation::WaitForDelivery) {
                return CheckDelivery(desc);
            }
            return Success();
        }
        if (detached) {
            return Success();
        }

        AlterTable(self.GetPathVersion());
    }

    void CheckDelivery(const NKikimrSchemeOp::TPathDescription& desc) {
        if (!desc.TablePartitionsSize() || std::cmp_not_equal(desc.TablePartitionsSize(), desc.GetTable().GetPartitionCount())) {
            return Retry();
        }

        DeliveryProgress = false;
        Shards.clear();
        Undrained.clear();
        for (const auto& partition : desc.GetTablePartitions()) {
            Shards.push_back(partition.GetDatashardId());
        }

        Become(&TThis::StateCheckDelivery);
        Schedule(RetryInterval, new TEvents::TEvWakeup(TxId));
        RequestDeliveryStatus();
    }

    void RequestDeliveryStatus() {
        constexpr size_t MaxInflight = 32;
        while (!Shards.empty() && Pending.size() < MaxInflight) {
            const auto shard = Shards.back();
            Shards.pop_back();
            if (Drained.contains(shard)) {
                continue;
            }

            Pending.insert(shard);

            auto request = MakeHolder<TEvDataShard::TEvGetTableStats>(CdcTableId.LocalPathId);
            CdcStreams.front().PathId.ToProto(request->Record.MutableCdcStreamPathId());
            Send(PipeCache, new TEvPipeCache::TEvForward(request.Release(), shard, false), 0, TxId);
        }

        if (Pending.empty() && Undrained.empty()) {
            DescribeTopic(false);
        }
    }

    STATEFN(StateCheckDelivery) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvDataShard::TEvGetTableStatsResult, HandleDeliveryStatus);
            hFunc(TEvents::TEvWakeup, HandleDeliveryTimeout);
        default:
            return StateBase(ev);
        }
    }

    void HandleDeliveryTimeout(TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Get()->Tag != TxId) {
            return;
        }

        // A missing shard may have split. Keep the cookie valid for late replies.
        if (!Pending.empty() && !DeliveryProgress) {
            return DescribeCdcTable();
        }

        DeliveryProgress = false;
        Schedule(RetryInterval, new TEvents::TEvWakeup(TxId));
        if (Pending.empty()) {
            Shards.swap(Undrained);
            RequestDeliveryStatus();
        }
    }

    void HandleDeliveryStatus(TEvDataShard::TEvGetTableStatsResult::TPtr& ev) {
        const auto& result = ev->Get()->Record;
        if (ev->Cookie != TxId || !result.HasCdcStreamDrained()) {
            return;
        }

        // A disabled stream stays drained, even if the reply arrives during a partition refresh.
        const auto shard = result.GetDatashardId();
        if (result.GetCdcStreamDrained()) {
            Drained.insert(shard);
        }
        if (!Pending.erase(shard)) {
            return;
        }

        if (!result.GetCdcStreamDrained()) {
            Undrained.push_back(shard);
        }
        DeliveryProgress = true;
        RequestDeliveryStatus();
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

    void AlterTable(ui64 pathVersion = 0) {
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        auto& alter = *tx.MutableAlterTable();
        DstPathId.ToProto(alter.MutablePathId());

        for (const auto& stream : CdcStreams) {
            if (stream.Activate) {
                stream.PathId.ToProto(alter.AddActivateCdcStreams());
            }
        }

        // Older SchemeShards must see an empty ALTER if activation is required.
        if (!alter.ActivateCdcStreamsSize()) {
            alter.MutableReplicationConfig()->SetMode(NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);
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
        return Kind == TReplication::ETargetKind::CdcTopic
            && EqualToOneOf(DesiredState, TReplication::EState::Done, TReplication::EState::Removing);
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

        const auto& self = desc.GetSelf();
        const auto& config = desc.GetPersQueueGroup().GetPQTabletConfig();
        const auto& owner = config.GetReplicationSourceConsumer();
        if (IsStoppingCdc()) {
            const TPathId topicId(self.GetSchemeshardId(), self.GetPathId());
            if (topicId != DstPathId || owner.empty()) {
                return Error(NKikimrScheme::StatusPreconditionFailed, "Managed CDC topic identity changed");
            }

            if (!self.GetCreateFinished() || self.GetPathState() != NKikimrSchemeOp::EPathStateNoChanges) {
                return Retry();
            }
        }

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
        alter.SetName(self.GetName());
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
            auto& mirror = *partition.MutableMirrorFrom();
            mirror.CopyFrom(*TopicMirror.Config);
            if (Kind == TReplication::ETargetKind::CdcTopic) {
                mirror.SetMirrorProducerId(false);
            } else {
                updated.SetReplicationSourceConsumer(consumer);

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
            if (Kind == TReplication::ETargetKind::Topic && DesiredState == TReplication::EState::Removing) {
                updated.ClearReplicationSourceConsumer();
            }
        }

        // Advance the path version even on an already stopped topic to fence a delayed mirror start.
        auto& condition = *tx.AddApplyIf();
        condition.SetPathId(DstPathId.LocalPathId);
        condition.SetPathVersion(self.GetPathVersion());

        IncreasingPartitionCount = alter.HasTotalGroupCount();
        SendAlter(tx);
    }

    void SendAlter(NKikimrSchemeOp::TModifyScheme& tx) {
        tx.SetInternal(true);
        if (ReplicationPathId) {
            ReplicationPathId.ToProto(tx.MutableExpectedReplicationOwnerPathId());
        }

        ExecuteSchemeTx(tx);
    }

    void OnSchemeTxResult(const NKikimrScheme::TEvModifySchemeTransactionResult& record) {
        switch (record.GetStatus()) {
        case NKikimrScheme::StatusAccepted:
            return SubscribeTx(TxId);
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
            return Success();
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

    void OnSchemeTxComplete() {
        Success();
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
        const bool finishingCdc = Kind == TReplication::ETargetKind::CdcTopic && DesiredState == TReplication::EState::Done;
        if (finishingCdc && DstPathId) {
            return Error(NKikimrScheme::StatusPathDoesNotExist, "Managed CDC topic is missing");
        }
        if (IsTopicTarget(Kind) && DesiredState == TReplication::EState::Ready) {
            return Error(NKikimrScheme::StatusPathDoesNotExist,
                "Cannot resume mirroring: destination topic does not exist");
        }
        // DROP needs no activation when the destination is already gone.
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
        Schedule(RetryInterval, NActors::NewEvent<TEvents::TEvWakeup>());
        Become(&TThis::StateRetry);
    }

    STATEFN(StateRetry) {
        // Retired proposals and duplicate delivery failures cannot complete the
        // operation or schedule additional retries while the backoff is pending.
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvents::TEvWakeup, HandleRetry);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    void HandleRetry(TEvents::TEvWakeup::TPtr& ev) {
        if (!ev->Get()->Tag) {
            AllocateTxId();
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

    TDstAlterer(const TDstAltererSettings& settings, TTopicMirrorSettings&& topicMirror,
            const NKikimrReplicationController::TCdcTarget& cdc)
        : TDstAlterer(settings, std::move(topicMirror), false, 0)
    {
        CdcOperation = ECdcOperation::WaitForDelivery;
        CdcTableId = TPathId::FromProto(cdc.GetTablePathId());
        CdcStreams.push_back({TPathId::FromProto(cdc.GetStreamPathId()), false});
    }

    TDstAlterer(const TDstAltererSettings& settings, TVector<TCdcDetachStream>&& streams, ECdcOperation operation)
        : TDstAlterer(settings)
    {
        CdcStreams = std::move(streams);
        CdcOperation = operation;
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);

        if (IsTopicTarget(Kind) || CdcOperation != ECdcOperation::None) {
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

    ECdcOperation CdcOperation = ECdcOperation::None;
    TPathId CdcTableId = DstPathId;
    TVector<ui64> Shards;
    TVector<ui64> Undrained;
    THashSet<ui64> Pending;
    THashSet<ui64> Drained;
    bool DeliveryProgress = false;
    ui64 DescribeCookie = 0;
    bool CheckingTopicOwnership = false;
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
        desiredState = IsTopicTarget(target->GetKind())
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
        if (const auto* cdc = TTargetCdcTopic::Cast(target)) {
            if (desiredState == TReplication::EState::Ready && IsSwitchover(replication->GetConfig())) {
                return new TDstAlterer(settings, std::move(topicMirror), cdc->GetCdc());
            }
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
