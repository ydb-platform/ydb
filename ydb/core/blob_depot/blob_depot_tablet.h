#pragma once

#include "defs.h"
#include "events.h"
#include "types.h"
#include "schema.h"
#include "mon_main.h"
#include "wakeup_timer.h"

#include <ydb/core/blobstorage/base/utility.h>
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/protos/blob_depot_config.pb.h>
#include <ydb/core/util/token_bucket.h>

namespace NKikimr::NTesting {

    class TGroupOverseer;

} // NKikimr::NTesting

namespace NKikimr::NBlobDepot {

    using NTabletFlatExecutor::TTabletExecutedFlat;

    struct TToken {};

    class TBlobDepot
        : public NKikimr::NTabletFlatExecutor::TTabletActor<TActor<TBlobDepot>>
        , public TTabletExecutedFlat
    {
        struct TEvPrivate {
            enum {
                EvCheckExpiredAgents = EventSpaceBegin(TEvents::ES_PRIVATE),
                EvCommitCertainKeys,
                EvDoGroupMetricsExchange,
                EvKickSpaceMonitor,
                EvRunHotWriteAdmission,
                EvWakeHotWriteAdmission,
                EvUpdateThroughputs,
                EvDeliver,
                EvJsonTimer,
                EvJsonUpdate,
                EvUploadResult,
                EvDeleteResult,
                EvScanFound,
                EvDeleteThrottleWakeup,
                EvPutThrottleWakeup,
                EvRecommissionLeasesExpired,
                EvMoveDataContinue,
                EvMoveDataBlobCopied,
                EvRunCooling,
                EvResumeS3Scan,
                EvCoolingTimer,
                EvS3ProbeWakeup,
                EvS3ProbeFinished,
            };
        };

    public:
        struct TEvMoveDataContinue
            : TEventLocal<TEvMoveDataContinue, TEvPrivate::EvMoveDataContinue>
        {};

        struct TEvMoveDataBlobCopied
            : TEventLocal<TEvMoveDataBlobCopied, TEvPrivate::EvMoveDataBlobCopied>
        {
            enum class EResult {
                OK,
                NODATA,
                YELLOW_STOP,
            };
            EResult Result;
            NKikimrBlobDepot::TBlobLocator NewLocator;
            TVector<ui32> YellowMoveChannels;
            TVector<ui32> YellowStopChannels;

            TEvMoveDataBlobCopied(EResult result,
                    NKikimrBlobDepot::TBlobLocator newLocator,
                    TVector<ui32>&& yellowMoveChannels,
                    TVector<ui32>&& yellowStopChannels)
                : Result(result)
                , NewLocator(std::move(newLocator))
                , YellowMoveChannels(std::move(yellowMoveChannels))
                , YellowStopChannels(std::move(yellowStopChannels))
            {}
        };

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::BLOB_DEPOT_ACTOR;
        }

        TBlobDepot(TActorId tablet, TTabletStorageInfo *info);
        ~TBlobDepot();

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        TAutoPtr<TTabletCountersBase> TabletCountersPtr;
        TTabletCountersBase* const TabletCounters;

        static constexpr TDuration ExpirationTimeout = TDuration::Minutes(1);

        // Upper bound on how many blob sequence numbers one TEvAllocateIds may claim; agents ask for 100 at a time
        static constexpr ui32 MaxBlobSeqIdsPerAllocation = 1000;

        std::shared_ptr<TToken> Token = std::make_shared<TToken>();
        TControlWrapper MaxLoadedTrashRecords = 1'000'000;

        TControlWrapper S3MaxWritesInFlight = 32;
        TControlWrapper S3MaxDeletesInFlight = 3;
        TControlWrapper S3MaxObjectsToDeleteAtOnce = 10;

        // EnableCollectByCompleteDeletionBlock, taken once at tablet start
        bool DropBarriersOnTabletDeletion = false;

        bool IsDataCoolingEnabled() const { return bool(CoolingIndex); }

        struct TAgent {
            struct TConnection {
                TActorId PipeServerId;
                TActorId AgentId;
                ui32 NodeId;
                TMonotonic BlockLeaseUntil = TMonotonic::Zero();
                bool GuardedReads = false;
            };

            std::optional<TConnection> Connection;
            // Retained after disconnect to reject delayed registrations from older pipe servers.
            ui64 LastConnectionSequence = 0;
            TInstant ExpirationTimestamp;
            TMonotonic ExpirationDeadline;
            std::optional<ui64> AgentInstanceId;
            bool SupportsIdRangeExpiry = false;
            ui64 HotWriteCreditBytes = 0;
            bool HotWriteCreditRecallSent = false;

            // Channel -> highest step whose blob sequence numbers were reclaimed while this agent was away. Handed
            // to the agent in every TEvRegisterAgentResult (not just the first one after the expiry: the result may
            // be lost with the pipe, and re-applying it is a no-op) and kept for the rest of this generation.
            THashMap<ui8, ui32> ExpiredSteps;

            THashMap<ui8, TGivenIdRange> GivenIdRanges;

            THashMap<ui8, ui32> InvalidatedStepInFlight;
            THashMap<ui64, THashMap<ui8, ui32>> InvalidateStepRequests;

            THashMap<ui64, std::tuple<ui32, ui64, TActorId>> BlockToDeliver; // TabletId -> (BlockedGeneration, IssuerGuid, ActorId)

            THashMap<ui64, std::function<void(TEvBlobDepot::TEvPushNotifyResult::TPtr)>> PushCallbacks;
            ui64 LastRequestId = 0;

            NKikimrBlobStorage::TPDiskSpaceColor::E LastPushedSpaceColor = {};
            float LastPushedApproximateFreeSpaceShare = 0.0f;

            THashSet<TS3Locator> S3WritesInFlight;

            bool HasGivenIdRanges() const {
                for (const auto& [channel, range] : GivenIdRanges) {
                    if (!range.IsEmpty()) {
                        return true;
                    }
                }
                return false;
            }
        };

        struct TPipeServerContext {
            ui64 ConnectionSequence = 0;
            std::optional<ui32> NodeId; // as reported by RegisterAgent
            ui64 NextExpectedMsgId = 1;
            std::deque<std::unique_ptr<IEventHandle>> PostponeQ;
            size_t InFlightDeliveries = 0;
        };

        THashMap<TActorId, TPipeServerContext> PipeServers;
        ui64 NextConnectionSequence = 0;
        THashMap<ui32, TAgent> Agents; // NodeId -> Agent

        struct TChannelKind : NBlobDepot::TChannelKind {
            std::vector<std::tuple<ui32, ui64>> GroupAccumWeights; // last one is the total weight
        };

        THashMap<NKikimrBlobDepot::TChannelKind::E, TChannelKind> ChannelKinds;

        struct TChannelInfo {
            ui8 Index;
            ui32 GroupId;
            NKikimrBlobDepot::TChannelKind::E ChannelKind;
            TChannelKind *KindPtr;
            TGivenIdRange GivenIdRanges; // accumulated through all agents
            ui64 NextBlobSeqId = 0;
            std::set<ui64> SequenceNumbersInFlight; // of blobs being committed
            std::set<ui64> AssimilatedBlobsInFlight;
            std::optional<TBlobSeqId> LastReportedLeastId;

            // Ensure future allocations are strictly above the invalidated step.
            void AdvanceNextBlobSeqId(ui32 generation, ui32 invalidatedStep) {
                auto next = TBlobSeqId::FromSequentalNumber(Index, generation, NextBlobSeqId);
                if (next.Step <= invalidatedStep) {
                    next.Step = invalidatedStep + 1;
                    next.Index = 0;
                    NextBlobSeqId = next.ToSequentialNumber();
                }
            }

            // Same as GetLeastExpectedBlobId, but without the monotonicity bookkeeping -- for monitoring only
            TBlobSeqId PeekLeastExpectedBlobId(ui32 generation) const {
                return TBlobSeqId::FromSequentalNumber(Index, generation, Min(NextBlobSeqId,
                    GivenIdRanges.IsEmpty() ? Max<ui64>() : GivenIdRanges.GetMinimumValue(),
                    SequenceNumbersInFlight.empty() ? Max<ui64>() : *SequenceNumbersInFlight.begin(),
                    AssimilatedBlobsInFlight.empty() ? Max<ui64>() : *AssimilatedBlobsInFlight.begin()));
            }

            // Obtain the least BlobSeqId that is not yet committed, but may be written by any agent
            TBlobSeqId GetLeastExpectedBlobId(ui32 generation) {
                const auto result = PeekLeastExpectedBlobId(generation);
                // this value can't decrease, because it may lead to data loss
                Y_VERIFY_S(!LastReportedLeastId || *LastReportedLeastId <= result,
                    "decreasing LeastExpectedBlobId"
                    << " LastReportedLeastId# " << LastReportedLeastId->ToString()
                    << " result# " << result.ToString()
                    << " NextBlobSeqId# " << NextBlobSeqId
                    << " GivenIdRanges# " << GivenIdRanges.ToString()
                    << " SequenceNumbersInFlight# " << FormatList(SequenceNumbersInFlight)
                    << " AssimilatedBlobsInFlight# " << FormatList(AssimilatedBlobsInFlight));
                LastReportedLeastId.emplace(result);
                return result;
            }
        };
        std::vector<TChannelInfo> Channels;

        struct TGroupInfo {
            THashMap<NKikimrBlobDepot::TChannelKind::E, std::vector<ui8>> Channels;
            ui64 AllocatedBytes = 0;
        };
        THashMap<ui32, TGroupInfo> Groups;

        void Handle(TEvTabletPipe::TEvServerConnected::TPtr ev);
        void Handle(TEvTabletPipe::TEvServerDisconnected::TPtr ev);
        void OnAgentDisconnect(TAgent& agent);
        void Handle(TEvBlobDepot::TEvRegisterAgent::TPtr ev);
        void OnAgentConnect(TAgent& agent);
        void Handle(TEvBlobDepot::TEvAllocateIds::TPtr ev);
        TAgent& GetAgent(const TActorId& pipeServerId);
        TAgent& GetAgent(ui32 nodeId);
        // Same as GetAgent(pipeServerId), but returns nullptr instead of aborting when the pipe server is already
        // gone or has been superseded by a newer connection of the same agent
        TAgent *FindAgent(const TActorId& pipeServerId);
        void ResetAgent(ui32 nodeId, TAgent& agent);
        void ScheduleCheckExpiredAgents();
        void HandleCheckExpiredAgents();
        void ExpireAgent(ui32 nodeId, TAgent& agent);
        bool CheckExpiredAgentsScheduled = false;
        void Handle(TEvBlobDepot::TEvPushNotifyResult::TPtr ev);
        void OnSpaceColorChange(NKikimrBlobStorage::TPDiskSpaceColor::E spaceColor, float approximateFreeSpaceShare);

        ui64 HotWriteCreditBytes = 0;
        std::deque<TEvBlobDepot::TEvHotWriteCredit::TPtr> HotWriteCreditQueue;
        std::map<TBlobSeqId, ui64> InternalHotWriteCredits;
        struct TInternalHotWriteWaiter {
            ui32 EventType;
            ui64 ForegroundBytesLeft;
        };
        // Smallest first so an unavailable large copy doesn't block another writer that fits.
        std::map<std::pair<ui64, TActorId>, TInternalHotWriteWaiter> InternalHotWriteWaiters;
        // Charged before the retry event is sent, then transferred to the allocated sequence.
        std::map<TActorId, ui64> InternalHotWriteGrants;
        bool PreferInternalHotWrite = true;
        TTokenBucketBase<TMonotonic> HotWriteBucket;
        bool HotWriteAdmissionScheduled = false;
        TWakeupTimer HotWriteAdmissionTimer;

        void Handle(TEvBlobDepot::TEvHotWriteCredit::TPtr ev);
        bool IsHotWriteAdmissionEnabled() const;
        ui64 GetHotWriteHeadroom() const;
        ui64 GetHotWriteCoolingBytesNeeded() const;
        void ScheduleHotWriteAdmission();
        void RunHotWriteAdmission();
        void WakeHotWriteAdmission(TAutoPtr<IEventHandle> ev);
        void UpdateHotWriteWaiterCount();
        void DropHotWriteCredits(TAgent& agent);
        void RecallHotWriteCredits();
        void RefreshHotWriteRate();
        ui64 GetAvailableHotWriteBytes() const;
        ui64 GrantHotWriteCredits(TAgent& agent, ui64 minBytes, ui64 desiredBytes);
        ui64 RefillHotWriteCredits(TAgent& agent, ui64 bytes);
        void ChargeHotWriteCredits(ui64 bytes);
        void ReleaseHotWriteCredits(ui64 bytes);
        void WaitForInternalHotWrite(ui64 bytes, TActorId actor, ui32 eventType);
        bool CancelInternalHotWriteWait(ui64 bytes, TActorId actor);
        void ReleaseInternalHotWriteGrant(TActorId actor);
        void ReleaseInternalBlobSeqId(const TBlobSeqId& blobSeqId);
        std::optional<TBlobSeqId> TryAllocateInternalBlobSeqId(TChannelInfo& channel, ui64 bytes, TActorId actor);
        void ReleaseInternalHotWrite(const TBlobSeqId& id);

        void ProcessRegisterAgentQ();

        bool ReadyForAgentQueries() const;
        bool CheckBridgeGeneration(ui32 generation) const {
            return !Config.HasBridgeGroupGeneration() || generation == Config.GetBridgeGroupGeneration();
        }
        void Handle(TEvBlobDepot::TEvBridgeScan::TPtr ev);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        void Enqueue(TAutoPtr<IEventHandle>& ev) override {
            Y_ABORT("unexpected event Type# %08" PRIx32, ev->GetTypeRewrite());
        }

        void DefaultSignalTabletActive(const TActorContext&) override {} // signalled explicitly after load is complete

        void OnActivateExecutor(const TActorContext&) override {
            YDB_LOG_DEBUG_COMP(BLOB_DEPOT, "OnActivateExecutor",
                {"marker", "BDT24"},
                {"id", GetLogId()});
            if (AppData()->Icb) {
                auto& controls = AppData()->Icb->BlobDepotControls;
                TControlBoard::RegisterSharedControl(MaxLoadedTrashRecords, controls.MaxLoadedTrashRecords);
                TControlBoard::RegisterSharedControl(S3MaxWritesInFlight, controls.S3MaxWritesInFlight);
                TControlBoard::RegisterSharedControl(S3MaxDeletesInFlight, controls.S3MaxDeletesInFlight);
                TControlBoard::RegisterSharedControl(S3MaxObjectsToDeleteAtOnce, controls.S3MaxObjectsToDeleteAtOnce);
            }
            DropBarriersOnTabletDeletion = AppData()->FeatureFlags.GetEnableCollectByCompleteDeletionBlock();
            Executor()->RegisterExternalTabletCounters(TabletCountersPtr);
            TabletCounters->Simple()[NKikimrBlobDepot::COUNTER_MODE_STARTING] = 1;
            ExecuteTxInitSchema();
        }

        void OnLoadFinished() {
            YDB_LOG_DEBUG_COMP(BLOB_DEPOT, "OnLoadFinished",
                {"marker", "BDT25"},
                {"id", GetLogId()});
            Become(&TThis::StateWork);
            SignalTabletActive(TActivationContext::AsActorContext());
        }

        void StartOperation() {
            JsonHandler.Setup(SelfId(), Executor()->Generation());
            InitChannelKinds();
            InitDataCooling();
            InitS3Manager();
            DoGroupMetricsExchange();
            ProcessRegisterAgentQ();
            KickSpaceMonitor();
            StartDataLoad();
            UpdateThroughputs();
            TabletCounters->Simple()[NKikimrBlobDepot::COUNTER_MODE_STARTING] = 0;
            TabletCounters->Simple()[NKikimrBlobDepot::COUNTER_MODE_LOADING_KEYS] = 1;
        }

        void StartDataLoad();
        void OnDataLoadComplete();
        void InitDataCooling();

        void OnDetach(const TActorContext&) override {
            YDB_LOG_DEBUG_COMP(BLOB_DEPOT, "OnDetach",
                {"marker", "BDT26"},
                {"id", GetLogId()});

            // TODO: what does this callback mean
            PassAway();
        }

        void OnTabletDead(TEvTablet::TEvTabletDead::TPtr& /*ev*/, const TActorContext&) override {
            YDB_LOG_DEBUG_COMP(BLOB_DEPOT, "OnTabletDead",
                {"marker", "BDT27"},
                {"id", GetLogId()});
            PassAway();
        }

        void PassAway() override;

        void InitChannelKinds();
        void InvalidateGroupForAllocation(ui32 groupId);
        bool PickChannels(NKikimrBlobDepot::TChannelKind::E kind, std::vector<ui8>& channels);

        TString GetLogId() const {
            const auto *executor = Executor();
            const ui32 generation = executor ? executor->Generation() : 0;
            TStringBuilder sb;
            sb << '{' << TabletID();
            if (Config.HasVirtualGroupId()) {
                sb << '@' << Config.GetVirtualGroupId();
            }
            sb << '}';
            if (generation) {
                sb << ':' << generation;
            }
            return sb;
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        STFUNC(StateInit) {
            StateInitImpl(ev, SelfId());
        }

        void HandleFromAgent(STATEFN_SIG);
        void StateWork(STFUNC_SIG);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        bool ReassignChannelsEnabled() const override {
            return true;
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        void MoveDataCompleted(const TActorContext& ctx) override;

        struct TMoveDataState {
            enum class EPhase {
                Idle,
                ScanningIndex,
                CopyingBlob,
                UpdatingIndex,
                PreparingTrashCheck,
                CheckingTrash,
                Vacuum,
            };

            EPhase Phase = EPhase::Idle;
            THashSet<ui32> Groups;
            TActorId RequestSender;

            static constexpr ui32 MaxMoveDataKeysPerTx = 10'000;

            std::optional<TString> Key;
            ui32 ValueChainIndex = 0;
            ui32 ValueVersion = 0;

            bool RecordTouched = false;
            bool NeedsAnotherPass = false;

            TLogoBlobID BlobId;
            NKikimrBlobDepot::TBlobLocator BlobLocator;
            NKikimrBlobDepot::TBlobLocator NewBlobLocator;
            TBlobSeqId NewBlobSeqId;
            THashMap<TLogoBlobID, NKikimrBlobDepot::TBlobLocator> BlobIdToNewLocator;
            TSet<TBlobSeqId> ProtectedBlobSeqIds;
            bool ApplyingIndexUpdate = false;

            ui64 RecordsScanned = 0;

            enum class ETrashStatus {
                WaitingForGC,
                Finished,
            };
            std::unordered_set<std::tuple<ui8, ui32>> ChannelGroups;

            bool IsInProgress() const {
                return Phase != EPhase::Idle;
            }

            ui64 GetCopyBytes() const {
                return ui64(BlobLocator.GetTotalDataLen()) + BlobLocator.GetFooterLen();
            }

            void ScanFromCurrentKey(ui32 valueChainIndex = 0);

            bool IsBlobMovingInProgress() const {
                return Phase == EPhase::ScanningIndex ||
                    Phase == EPhase::CopyingBlob ||
                    Phase == EPhase::UpdatingIndex;
            }
        };

        ui64 MoveDataOperationId = 0;
        TMoveDataState MoveData;
        TDeque<TEvTablet::TEvMoveData::TPtr> MoveDataRequestsQueue;
        TActorId CopyBlobActorId;

        void Handle(TEvTablet::TEvMoveData::TPtr ev);
        void Handle(TEvMoveDataBlobCopied::TPtr ev);

        bool ValidateMoveDataGroups(const THashSet<ui32>& moveDataGroups, const TActorId& sender) const;
        bool NeedMoveBlob(const NKikimrBlobDepot::TBlobLocator& locator) const;
        void StartMoveData(THashSet<ui32>&& moveDataGroups, const TActorId& sender);
        void ContinueMoveData();
        TMoveDataState::ETrashStatus GetTrashStatus();
        void CheckTrash();
        bool StartMoveDataBlobCopy();
        void RestartMoveDataScan();
        void ProcessMoveDataQueue();
        void FinishMoveData(const TActorContext& ctx);
        void CancelMoveData();

        class TTxMoveDataScan;
        class TTxMoveDataUpdateIndex;
        class TMoveDataCopyActor;

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        void Execute(std::unique_ptr<NTabletFlatExecutor::TTransactionBase<TBlobDepot>> tx) {
            Executor()->Execute(tx.release(), TActivationContext::AsActorContext());
        }

        void ExecuteTxInitSchema();
        void ExecuteTxLoad();

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Configuration

        bool Configured = false;
        bool RestartingForConfigChange = false;
        NKikimrBlobDepot::TBlobDepotConfig Config;
        std::vector<std::unique_ptr<IEventHandle>> PendingS3EmptyChecks;

        void Handle(TEvBlobDepot::TEvApplyConfig::TPtr ev);
        void ReplyToS3EmptyChecks();
        ui32 RecommissionConfigGeneration = 0;
        bool DecommitCompleted = false;
        struct TRecommissionCheck {
            std::unique_ptr<IEventHandle> Response;
            std::optional<ui64> SealToken;
        };
        std::vector<TRecommissionCheck> PendingRecommissionChecks;
        std::optional<ui64> RecommissionSealToken;
        bool RecommissionSealApproved = false;
        void ReplyToRecommissionChecks();

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Blocks

        class TBlocksManager;
        std::unique_ptr<TBlocksManager> BlocksManager;

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Garbage collection

        class TBarrierServer;
        std::unique_ptr<TBarrierServer> BarrierServer;

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Data operations

        class TData;
        std::unique_ptr<TData> Data;
        class TCoolingIndex;
        std::unique_ptr<TCoolingIndex> CoolingIndex;

        void Handle(TEvBlobDepot::TEvCommitBlobSeq::TPtr ev);
        void Handle(TEvBlobDepot::TEvDiscardSpoiledBlobSeq::TPtr ev);
        void Handle(TEvBlobDepot::TEvPrepareWriteS3::TPtr ev);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // S3 operations

        class TS3Manager;
        std::unique_ptr<TS3Manager> S3Manager;

        void InitS3Manager();

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Space monitoring

        class TSpaceMonitor;
        std::unique_ptr<TSpaceMonitor> SpaceMonitor;

        void Handle(TEvBlobStorage::TEvStatusResult::TPtr ev);
        void KickSpaceMonitor();

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Monitoring

        class TTxMonData;
        class TTxMonS3Config;

        TJsonHandler JsonHandler;

        bool OnRenderAppHtmlPage(NMon::TEvRemoteHttpInfo::TPtr ev, const TActorContext&) override;

        void RenderMainPage(IOutputStream& s, const TString& nonce);
        NJson::TJsonValue RenderJson(bool pretty);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Group assimilation

        TActorId GroupAssimilatorId;
        EDecommitState DecommitState = EDecommitState::Default;
        std::optional<TString> AssimilatorState;
        struct TAsStats {
            std::optional<ui64> SkipBlocksUpTo;
            std::optional<std::tuple<ui64, ui8>> SkipBarriersUpTo;
            std::optional<TLogoBlobID> SkipBlobsUpTo;
            TInstant LatestErrorGet;
            TInstant LatestOkGet;
            TInstant LatestErrorPut;
            TInstant LatestOkPut;
            TLogoBlobID LastReadBlobId;
            ui64 BytesToCopy = 0;
            ui64 BytesCopied = 0;
            ui64 CopySpeed = 0;
            TDuration CopyTimeRemaining = TDuration::Max();
            ui64 BlobsReadOk = 0;
            ui64 BlobsReadNoData = 0;
            ui64 BlobsReadError = 0;
            ui64 BlobsPutOk = 0;
            ui64 BlobsPutError = 0;
            ui32 CopyIteration = 0;
            ui32 CollectGarbageInFlight = 0;
            ui32 CollectGarbageQueue = 0;
            ui32 CollectGarbageOK = 0;
            ui32 CollectGarbageError = 0;

            void ToJson(NJson::TJsonValue& json, bool pretty) const;
        } AsStats;

        class TGroupAssimilator;

        class TRecommissioner;
        TActorId RecommissionerId;
        ui64 RecommissionBytesCopied = 0;
        ui64 RecommissionBytesInFlight = 0;
        ui32 RecommissionCatchUpPasses = 0;
        TString RecommissionError;
        TString RecommissionPhase;
        void StartRecommissioner();
        THashSet<ui64> RecommissionDirtyBlocks;
        THashSet<std::tuple<ui64, ui8>> RecommissionDirtyBarriers;
        std::map<TLogoBlobID, ui64> RecommissionDirtyBlobs;
        ui64 RecommissionRevision = 0;
        ui64 RecommissionGcInFlight = 0;
        void OnRecommissionGcDrained();
        void TrackRecommissionBlock(ui64 tabletId);
        void TrackRecommissionBarrier(ui64 tabletId, ui8 channel);
        NKikimrBlobDepot::ERecommissionAdmission RecommissionAdmission = NKikimrBlobDepot::RECOMMISSION_OPEN;
        bool RecommissionClosing = false;
        bool RecommissionSealed = false;
        TMonotonic UntrackedBlockLeaseUntil = TMonotonic::Zero();
        std::set<std::pair<TMonotonic, ui32>> RecommissionLeases;
        TWakeupTimer RecommissionLeaseTimer;
        void RevokeBlockLeases();
        void OnRecommissionLeasesExpired(TAutoPtr<IEventHandle> ev);
        void OnRecommissionCopyComplete();
        TString GetRecommissionPhase() const {
            if (Config.GetPrepareRecommission()) {
                return "preparing";
            } else if (RecommissionSealed) {
                return "sealed";
            } else if (RecommissionClosing) {
                return "draining";
            }
            return RecommissionPhase.empty() ? "loading" : RecommissionPhase;
        }
        size_t GetRecommissionChanges() const {
            return RecommissionDirtyBlobs.size() + RecommissionDirtyBlocks.size() + RecommissionDirtyBarriers.size();
        }

        void StartGroupAssimilator();
        void OnUpdateDecommitState();

        ui32 PerGenerationCounter = 1;

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Group metrics exchange

        ui64 BytesRead = 0;
        ui64 BytesWritten = 0;
        std::deque<std::tuple<TMonotonic, ui64, ui64>> MetricsQ;
        ui64 ReadThroughput = 0;
        ui64 WriteThroughput = 0;

        void DoGroupMetricsExchange();
        void Handle(TEvBlobStorage::TEvControllerGroupMetricsExchange::TPtr ev);
        void Handle(TEvBlobDepot::TEvPushMetrics::TPtr ev);
        void UpdateThroughputs(bool reschedule = true);
        void UpdateAgentsBlockingGC();

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Validation

        void Validate(NTesting::TGroupOverseer& overseer) const;
        void OnSuccessfulGetResult(TLogoBlobID id) const;
    };

} // NKikimr::NBlobDepot
