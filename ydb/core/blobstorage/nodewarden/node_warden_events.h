#pragma once

#include <ydb/core/base/blobstorage.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_defs.h>
#include <ydb/core/protos/blobstorage_config.pb.h>
#include <ydb/core/protos/blobstorage_distributed_config.pb.h>

#include <memory>

namespace NKikimr::NStorage {

    enum class ECheckpointRetry { Uncertain, RetryAccepted, TryNext, Superseded };

    struct TEvNodeConfigGetSelfHealState
        : TEventPB<TEvNodeConfigGetSelfHealState, NKikimrBlobStorage::TEvNodeConfigGetSelfHealState,
            TEvBlobStorage::EvNodeConfigGetSelfHealState>
    {};

    struct TEvNodeConfigPush
        : TEventPB<TEvNodeConfigPush, NKikimrBlobStorage::TEvNodeConfigPush, TEvBlobStorage::EvNodeConfigPush>
    {
        TEvNodeConfigPush() = default;

        bool IsUseful() const {
            return Record.BoundNodesSize() || Record.DeletedBoundNodeIdsSize() || Record.HasCacheUpdate()
                || Record.HasSubtreeHeight() || Record.HasRequestedCommittedConfigGeneration() || Record.HasVotingLayout();
        }
    };

    struct TEvNodeConfigReversePush
        : TEventPB<TEvNodeConfigReversePush, NKikimrBlobStorage::TEvNodeConfigReversePush, TEvBlobStorage::EvNodeConfigReversePush>
    {
        TEvNodeConfigReversePush() = default;

        TEvNodeConfigReversePush(ui32 rootNodeId) {
            Record.SetRootNodeId(rootNodeId);
            Record.SetSupportsDirectRootQueries(true);
        }

        static std::unique_ptr<TEvNodeConfigReversePush> MakeRejected() {
            auto res = std::make_unique<TEvNodeConfigReversePush>();
            res->Record.SetRejected(true);
            return res;
        }
    };

    struct TEvNodeConfigUnbind
        : TEventPB<TEvNodeConfigUnbind, NKikimrBlobStorage::TEvNodeConfigUnbind, TEvBlobStorage::EvNodeConfigUnbind>
    {};

    struct TEvNodeConfigScatter
        : TEventPB<TEvNodeConfigScatter, NKikimrBlobStorage::TEvNodeConfigScatter, TEvBlobStorage::EvNodeConfigScatter>
    {
        TEvNodeConfigScatter() = default;
    };

    struct TEvNodeConfigGather
        : TEventPB<TEvNodeConfigGather, NKikimrBlobStorage::TEvNodeConfigGather, TEvBlobStorage::EvNodeConfigGather>
    {};

    struct TEvNodeConfigBeat
        : TEventPB<TEvNodeConfigBeat, NKikimrBlobStorage::TEvNodeConfigBeat, TEvBlobStorage::EvNodeConfigBeat>
    {};

    struct TEvNodeConfigBeatAck
        : TEventPB<TEvNodeConfigBeatAck, NKikimrBlobStorage::TEvNodeConfigBeatAck, TEvBlobStorage::EvNodeConfigBeatAck>
    {};

    struct TEvNodeConfigInvokeOnRoot
        : TEventPB<TEvNodeConfigInvokeOnRoot, NKikimrBlobStorage::TEvNodeConfigInvokeOnRoot, TEvBlobStorage::EvNodeConfigInvokeOnRoot>
    {
        static constexpr TDuration NormalizeSelfHealStep(TDuration step) {
            return step > TDuration::Zero() && step < TDuration::Minutes(10) ? step : TDuration::Minutes(1);
        }

        static constexpr TDuration SelfHealResponseTimeout(TDuration step) {
            return step < TDuration::Minutes(2) ? TDuration::Minutes(2) : step;
        }

        // Steps belong to the originating local root and must never be forwarded to another root.
        bool LocalStateStorageSelfHealStep = false;
    };

    struct TEvNodeConfigInvokeOnRootResult
        : TEventPB<TEvNodeConfigInvokeOnRootResult, NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult, TEvBlobStorage::EvNodeConfigInvokeOnRootResult>
    {};

    struct TEvNodeWardenQueryBaseConfig
        : TEventLocal<TEvNodeWardenQueryBaseConfig, TEvBlobStorage::EvNodeWardenQueryBaseConfig>
    {};

    struct TEvNodeWardenNotifyConfigMismatch
        : TEventLocal<TEvNodeWardenNotifyConfigMismatch, TEvBlobStorage::EvNodeWardenNotifyConfigMismatch> {
        ui32 NodeId;
        ui64 ClusterStateGeneration;
        ui64 ClusterStateGuid;

        TEvNodeWardenNotifyConfigMismatch(ui32 nodeId, ui64 clusterStateGeneration, ui64 clusterStateGuid)
            : NodeId(nodeId)
            , ClusterStateGeneration(clusterStateGeneration)
            , ClusterStateGuid(clusterStateGuid)
        {}
    };

    struct TEvNodeWardenBaseConfig
        : TEventLocal<TEvNodeWardenBaseConfig, TEvBlobStorage::EvNodeWardenBaseConfig>
    {
        NKikimrBlobStorage::TBaseConfig BaseConfig;
        std::optional<TString> ErrorReason; // set when BSC hasn't provided base config, BaseConfig is empty then
    };

    struct TEvNodeWardenDynamicConfigSubscribe
        : TEventPB<TEvNodeWardenDynamicConfigSubscribe, NKikimrBlobStorage::TEvNodeWardenDynamicConfigSubscribe, TEvBlobStorage::EvNodeWardenDynamicConfigSubscribe>
    {};

    struct TEvNodeWardenDynamicConfigPush
        : TEventPB<TEvNodeWardenDynamicConfigPush, NKikimrBlobStorage::TEvNodeWardenDynamicConfigPush, TEvBlobStorage::EvNodeWardenDynamicConfigPush>
    {};

    struct TEvNodeWardenReadMetadata : TEventLocal<TEvNodeWardenReadMetadata, TEvBlobStorage::EvNodeWardenReadMetadata> {
        TString Path;

        TEvNodeWardenReadMetadata(TString path)
            : Path(std::move(path))
        {}
    };

    struct TEvNodeWardenReadMetadataResult : TEventLocal<TEvNodeWardenReadMetadataResult, TEvBlobStorage::EvNodeWardenReadMetadataResult> {
        std::optional<ui64> Guid;
        NPDisk::EPDiskMetadataOutcome Outcome;
        NKikimrBlobStorage::TPDiskMetadataRecord Record;

        TEvNodeWardenReadMetadataResult(std::optional<ui64> guid, NPDisk::EPDiskMetadataOutcome outcome,
                NKikimrBlobStorage::TPDiskMetadataRecord record)
            : Guid(guid)
            , Outcome(outcome)
            , Record(std::move(record))
        {}
    };

    struct TEvNodeWardenWriteMetadata : TEventLocal<TEvNodeWardenWriteMetadata, TEvBlobStorage::EvNodeWardenWriteMetadata> {
    private:
        using TRecord = NKikimrBlobStorage::TPDiskMetadataRecord;
        std::shared_ptr<const TRecord> Snapshot;

    public:
        struct TVote {
            NKikimrBlobStorage::TConfigBallot Ballot;
            std::shared_ptr<const NKikimrBlobStorage::TStorageConfig> Config;
            bool Commit;
            std::optional<TString> VotingCluster = {};
            std::optional<ui64> ExpectedGuid = {};
        };

        TString Path;
        const TRecord& Record = TRecord::default_instance();
        std::unique_ptr<TVote> Vote;
        bool IsCheckpoint = false;

        TEvNodeWardenWriteMetadata(TString path, TRecord record, bool isCheckpoint = false)
            : TEvNodeWardenWriteMetadata(std::move(path), std::make_shared<const TRecord>(std::move(record)), isCheckpoint)
        {}

        TEvNodeWardenWriteMetadata(TString path, std::shared_ptr<const TRecord> record, bool isCheckpoint)
            : Snapshot(std::move(record))
            , Path(std::move(path))
            , Record(*Snapshot)
            , IsCheckpoint(isCheckpoint)
        {}

        TEvNodeWardenWriteMetadata(TString path, NKikimrBlobStorage::TConfigBallot ballot,
                std::optional<NKikimrBlobStorage::TStorageConfig> config, bool commit = false)
            : TEvNodeWardenWriteMetadata(std::move(path), std::move(ballot),
                config ? std::make_shared<const NKikimrBlobStorage::TStorageConfig>(std::move(*config)) : nullptr, commit)
        {}

        TEvNodeWardenWriteMetadata(TString path, NKikimrBlobStorage::TConfigBallot ballot,
                std::shared_ptr<const NKikimrBlobStorage::TStorageConfig> config, bool commit = false)
            : Path(std::move(path))
            , Vote(std::make_unique<TVote>(std::move(ballot), std::move(config), commit))
        {}
    };

    struct TEvNodeWardenWriteMetadataResult : TEventLocal<TEvNodeWardenWriteMetadataResult, TEvBlobStorage::EvNodeWardenWriteMetadataResult> {
        std::optional<ui64> Guid;
        NPDisk::EPDiskMetadataOutcome Outcome;
        bool Rejected;
        std::optional<NKikimrBlobStorage::TPDiskMetadataRecord> Record;
        ECheckpointRetry CheckpointRetry = ECheckpointRetry::Uncertain;
        TString VotePath;
        bool EmptyVoter = false;
        ui64 HigherRound = 0;

        TEvNodeWardenWriteMetadataResult(std::optional<ui64> guid, NPDisk::EPDiskMetadataOutcome outcome,
                bool rejected = false, std::optional<NKikimrBlobStorage::TPDiskMetadataRecord> record = {})
            : Guid(guid)
            , Outcome(outcome)
            , Rejected(rejected)
            , Record(std::move(record))
        {}

        TEvNodeWardenWriteMetadataResult(const TEvNodeWardenWriteMetadata& request, std::optional<ui64> guid,
                NPDisk::EPDiskMetadataOutcome outcome, bool rejected = false,
                std::optional<NKikimrBlobStorage::TPDiskMetadataRecord> record = {})
            : TEvNodeWardenWriteMetadataResult(guid, outcome, rejected, std::move(record))
        {
            if (request.Vote) {
                VotePath = request.Path;
            }
        }
    };

    struct TEvNodeWardenUpdateCache : TEventLocal<TEvNodeWardenUpdateCache, TEvBlobStorage::EvNodeWardenUpdateCache> {
        NKikimrBlobStorage::TCacheUpdate CacheUpdate;

        TEvNodeWardenUpdateCache(NKikimrBlobStorage::TCacheUpdate&& cacheUpdate)
            : CacheUpdate(std::move(cacheUpdate))
        {}
    };

    struct TEvNodeWardenQueryCache : TEventLocal<TEvNodeWardenQueryCache, TEvBlobStorage::EvNodeWardenQueryCache> {
        TString Key;
        bool Subscribe;

        TEvNodeWardenQueryCache(TString key, bool subscribe)
            : Key(std::move(key))
            , Subscribe(subscribe)
        {}
    };

    struct TEvNodeWardenQueryCacheResult : TEventLocal<TEvNodeWardenQueryCacheResult, TEvBlobStorage::EvNodeWardenQueryCacheResult> {
        TString Key;
        std::optional<std::tuple<ui32, TString>> GenerationValue;

        TEvNodeWardenQueryCacheResult(TString key, std::optional<std::tuple<ui32, TString>> generationValue)
            : Key(std::move(key))
            , GenerationValue(std::move(generationValue))
        {}
    };

    struct TEvNodeWardenUnsubscribeFromCache : TEventLocal<TEvNodeWardenUnsubscribeFromCache, TEvBlobStorage::EvNodeWardenUnsubscribeFromCache> {
        TString Key;

        TEvNodeWardenUnsubscribeFromCache(TString key)
            : Key(std::move(key))
        {}
    };

    struct TEvNodeWardenUpdateConfigFromPeer
        : TEventLocal<TEvNodeWardenUpdateConfigFromPeer, TEvBlobStorage::EvNodeWardenUpdateConfigFromPeer>
    {
        NKikimrBlobStorage::TStorageConfig Config;
        std::optional<NKikimrBlobStorage::TStorageConfig> CommittedConfig;

        TEvNodeWardenUpdateConfigFromPeer(NKikimrBlobStorage::TStorageConfig config,
                std::optional<NKikimrBlobStorage::TStorageConfig> committedConfig)
            : Config(std::move(config))
            , CommittedConfig(std::move(committedConfig))
        {}
    };

    struct TEvNodeWardenNotifySyncerFinished
        : TEventLocal<TEvNodeWardenNotifySyncerFinished, TEvBlobStorage::EvNodeWardenNotifySyncerFinished>
    {
        const TGroupId BridgeProxyGroupId;
        const ui32 BridgeProxyGroupGeneration;
        const TGroupId SourceGroupId;
        const TGroupId TargetGroupId;
        std::optional<TString> ErrorReason;

        TEvNodeWardenNotifySyncerFinished(TGroupId bridgeProxyGroupId, ui32 bridgeProxyGroupGeneration,
                TGroupId sourceGroupId, TGroupId targetGroupId, std::optional<TString> errorReason)
            : BridgeProxyGroupId(bridgeProxyGroupId)
            , BridgeProxyGroupGeneration(bridgeProxyGroupGeneration)
            , SourceGroupId(sourceGroupId)
            , TargetGroupId(targetGroupId)
            , ErrorReason(errorReason)
        {}
    };

    // the bridge proxy tells that the part of HOT_STANDBY pile has missed a write, so it needs to be reconciled
    struct TEvNodeWardenStandbyDirty
        : TEventLocal<TEvNodeWardenStandbyDirty, TEvBlobStorage::EvNodeWardenStandbyDirty>
    {
        const TGroupId TargetGroupId;
        const bool Data; // a blob write may have been lost, not just garbage collection

        TEvNodeWardenStandbyDirty(TGroupId targetGroupId, bool data)
            : TargetGroupId(targetGroupId)
            , Data(data)
        {}
    };

    // the bridge proxy of the group tells it has started (or stopped), so that it gets the seals of the parts promoted
    // from HOT_STANDBY
    struct TEvNodeWardenRegisterBridgeProxy
        : TEventLocal<TEvNodeWardenRegisterBridgeProxy, TEvBlobStorage::EvNodeWardenRegisterBridgeProxy>
    {
        const TGroupId GroupId;
        const bool Registered;
        const bool SubscribeToReadLayouts;

        TEvNodeWardenRegisterBridgeProxy(TGroupId groupId, bool registered, bool subscribeToReadLayouts = false)
            : GroupId(groupId)
            , Registered(registered)
            , SubscribeToReadLayouts(subscribeToReadLayouts)
        {}
    };

    // the bridge proxy answers with TEvNodeWardenStandbySealed (with the same cookie) once it has the group generation
    // given and holds no background writes to the part, having reported every one it has lost with
    // TEvNodeWardenStandbyDirty
    struct TEvNodeWardenStandbySeal
        : TEventLocal<TEvNodeWardenStandbySeal, TEvBlobStorage::EvNodeWardenStandbySeal>
    {
        const TGroupId TargetGroupId;
        const ui32 BridgeProxyGroupGeneration;
        const bool Flush; // the copies of the client writes that are over are reported lost instead of being waited for

        TEvNodeWardenStandbySeal(TGroupId targetGroupId, ui32 bridgeProxyGroupGeneration, bool flush)
            : TargetGroupId(targetGroupId)
            , BridgeProxyGroupGeneration(bridgeProxyGroupGeneration)
            , Flush(flush)
        {}
    };

    struct TEvNodeWardenStandbySealed
        : TEventLocal<TEvNodeWardenStandbySealed, TEvBlobStorage::EvNodeWardenStandbySealed>
    {};

} // NKikimr::NStorage
