#include "blobstorage_repl.h"
#include "blobstorage_replproxy.h"
#include "blobstorage_replbroker.h"
#include "blobstorage_hullrepljob.h"
#include "query_donor.h"
#include <ydb/library/actors/interconnect/watchdog_timer.h>
#include <ydb/core/base/feature_flags_service.h>
#include <ydb/core/blobstorage/base/utility.h>
#include <ydb/core/blobstorage/backpressure/queue_backpressure_client.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_sets.h>
#include <ydb/core/blobstorage/vdisk/common/circlebuf.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_queues.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_logoblob.h>

#include <library/cpp/monlib/service/pages/templates.h>
#include <util/generic/queue.h>
#include <util/generic/deque.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_REPL

using namespace NKikimrServices;

namespace NKikimr {

    namespace NRepl {
        TDuration EstimateReplicationTimeOfArrival(ui64 workAtBegin, ui64 workAtEnd,
                TInstant timeAtBegin, TInstant timeAtEnd) {
            if (workAtBegin <= workAtEnd || timeAtEnd <= timeAtBegin) {
                return {};
            }

            const double workPerSecond = (workAtBegin - workAtEnd) / (timeAtEnd - timeAtBegin).SecondsFloat();
            const TDuration estimate = TDuration::Seconds(workAtEnd / workPerSecond);

            // Whiteboard publishes the estimate in a uint32 seconds field.
            return estimate.Seconds() <= Max<ui32>() ? estimate : TDuration::Zero();
        }
    }

    ////////////////////////////////////////////////////////////////////////////
    // Internal Repl messages
    ////////////////////////////////////////////////////////////////////////////
    TEvReplFinished::TInfo::TInfo()
        : Start(TAppData::TimeProvider->Now())
        , End()
        , KeyPos()
        , Eof(false)
    {}

    TEvReplFinished::TInfo::~TInfo()
    {}

    ////////////////////////////////////////////////////////////////////////////
    // TEvReplFinished::TInfo
    ////////////////////////////////////////////////////////////////////////////
    TString TEvReplFinished::TInfo::ToString() const {
        return TStringBuilder()
            << "{KeyPos# " << KeyPos
            << " Eof# " << (Eof ? "true" : "false")
            << " Items# " << Items()
            << "}";
    }

    void TEvReplFinished::TInfo::OutputHtml(IOutputStream &str) const {
#define PARAM(NAME, VALUE) TABLER() { \
            TABLED() { str << #NAME; } \
            TABLED() { str << VALUE; } \
        }

#define PARAM_V(NAME) PARAM(NAME, NAME)

#define GROUP(NAME) TABLER() TABLED_ATTRS({{"colspan", "2"}}) COLLAPSED_BUTTON_CONTENT(CreateGuidAsString(), NAME) TABLE()

        HTML(str) {
            SMALL() {
                TABLE() {
                    TABLER() {
                        TABLEH() { str << "Parameter"; }
                        TABLEH() { str << "Value"; }
                    }
                    STRONG() {
                        PARAM(Summary, ItemsRecovered << "/" << ItemsPlanned << "/" << ItemsTotal);
                    }
                    PARAM(Start, ToStringLocalTimeUpToSeconds(Start));
                    PARAM(End, ToStringLocalTimeUpToSeconds(End));
                    PARAM(Duration, End - Start);
                    PARAM_V(KeyPos);
                    PARAM_V(Eof);
                    PARAM_V(UnrecoveredNonphantomBlobs);
                    PARAM_V(DonorVDiskId);
                    PARAM_V(DropDonor);
                    PARAM_V(DonorNotReady);
                    GROUP("Plan Generation Stats") {
                        PARAM_V(ItemsTotal);
                        PARAM_V(ItemsPlanned);
                        PARAM_V(WorkUnitsTotal);
                        PARAM_V(WorkUnitsPlanned);
                    }
                    GROUP("Plan Execution Stats") {
                        PARAM_V(ItemsRecovered);
                        PARAM_V(ItemsNotRecovered);
                        PARAM_V(ItemsException);
                        PARAM_V(ItemsPartiallyRecovered);
                        PARAM_V(ItemsPhantom);
                        PARAM_V(ItemsNonPhantom);
                        PARAM_V(WorkUnitsPerformed);
                    }
                    GROUP("Detailed Stats") {
                        PARAM_V(BytesRecovered);
                        PARAM_V(LogoBlobsRecovered);
                        PARAM_V(HugeLogoBlobsRecovered);
                        PARAM_V(ChunksWritten);
                        PARAM_V(SstBytesWritten);
                        PARAM_V(MetadataBlobs);
                    }
                    GROUP("Durations") {
                        PARAM_V(PreparePlanDuration);
                        PARAM_V(TokenWaitDuration);
                        PARAM_V(ProxyWaitDuration);
                        PARAM_V(MergeDuration);
                        PARAM_V(PDiskDuration);
                        PARAM_V(CommitDuration);
                        PARAM_V(OtherDuration);
                        PARAM_V(PhantomDuration);
                        PARAM_V(OutOfSpaceDelayDuration);
                    }
                    GROUP("VDisk Stats") {
                        PARAM_V(ProxyStat->VDiskReqs);
                        PARAM_V(ProxyStat->VDiskRespOK);
                        PARAM_V(ProxyStat->VDiskRespRACE);
                        PARAM_V(ProxyStat->VDiskRespERROR);
                        PARAM_V(ProxyStat->VDiskRespNOTREADY);
                        PARAM_V(ProxyStat->VDiskRespDEADLINE);
                        PARAM_V(ProxyStat->VDiskRespOther);
                        PARAM_V(ProxyStat->LogoBlobGotIt);
                        PARAM_V(ProxyStat->LogoBlobNoData);
                        PARAM_V(ProxyStat->LogoBlobNotOK);
                        PARAM_V(ProxyStat->LogoBlobDataSize);
                        PARAM_V(ProxyStat->OverflowedMsgs);
                    }
                }
            }
        }
#undef GROUP
#undef PARAM_V
#undef PARAM
    }



    enum {
        EvResumeForce = EventSpaceBegin(TEvents::ES_PRIVATE),
        EvReplTokenPriority,
        EvUpdateGroupInfo,
        EvRefreshGroupStatus,
        EvGroupStatusTimeout,
    };

    struct TEvResumeForce : TEventLocal<TEvResumeForce, EvResumeForce> {};

    struct TEvReplTokenPriority : TEventLocal<TEvReplTokenPriority, EvReplTokenPriority> {
        ui32 GroupGeneration;
        TReplTokenPriority TokenPriority;

        TEvReplTokenPriority(ui32 groupGeneration, TReplTokenPriority tokenPriority)
            : GroupGeneration(groupGeneration)
            , TokenPriority(tokenPriority)
        {}
    };

    struct TEvUpdateGroupInfo : TEventLocal<TEvUpdateGroupInfo, EvUpdateGroupInfo> {
        TIntrusivePtr<TBlobStorageGroupInfo> GInfo;

        explicit TEvUpdateGroupInfo(TIntrusivePtr<TBlobStorageGroupInfo> gInfo)
            : GInfo(std::move(gInfo))
        {}
    };

    class TGroupStatusTracker : public TActorBootstrapped<TGroupStatusTracker> {
        struct TEvRefresh : TEventLocal<TEvRefresh, EvRefreshGroupStatus> {
            ui64 Generation;

            explicit TEvRefresh(ui64 generation)
                : Generation(generation)
            {}
        };

        struct TEvTimeout : TEventLocal<TEvTimeout, EvGroupStatusTimeout> {
            ui64 Generation;

            explicit TEvTimeout(ui64 generation)
                : Generation(generation)
            {}
        };

        const TActorId ParentId;
        const TVDiskIdShort SelfVDiskId;
        TIntrusivePtr<TBlobStorageGroupInfo> GInfo;
        ui64 PollGeneration = 0;
        std::set<TVDiskIdShort> PendingPeerStatuses;
        std::set<TVDiskIdShort> HealthyPeerDisks;
        std::optional<ui32> LastGroupGeneration;
        std::optional<TReplTokenPriority> LastTokenPriority;

        void StartPoll() {
            ++PollGeneration;
            PendingPeerStatuses.clear();
            HealthyPeerDisks.clear();

            for (ui32 i = 0; i < GInfo->GetTotalVDisksNum(); ++i) {
                const TVDiskID vdiskId = GInfo->GetVDiskId(i);
                const TVDiskIdShort shortId(vdiskId);
                if (shortId != SelfVDiskId) {
                    PendingPeerStatuses.insert(shortId);
                    Send(GInfo->GetActorId(i), new TEvBlobStorage::TEvVStatus(vdiskId), 0, PollGeneration);
                }
            }

            Become(&TThis::StatePolling);
            if (PendingPeerStatuses.empty()) {
                CompletePoll();
            } else {
                Schedule(TDuration::Seconds(3), NActors::NewEvent<TEvTimeout>(PollGeneration));
            }
        }

        void CompletePoll() {
            const auto& topology = GInfo->GetTopology();
            TBlobStorageGroupInfo::TGroupVDisks failedDisks(&topology, SelfVDiskId);
            for (const auto& vdisk : GInfo->GetVDisks()) {
                const TVDiskIdShort shortId = vdisk.VDiskIdShort;
                if (shortId != SelfVDiskId && !HealthyPeerDisks.contains(shortId)) {
                    failedDisks += TBlobStorageGroupInfo::TGroupVDisks(&topology, shortId);
                }
            }

            const ui32 groupGeneration = GInfo->GroupGeneration;
            const TReplTokenPriority tokenPriority = GInfo->GetReplTokenPriority(failedDisks);
            if (!LastGroupGeneration || *LastGroupGeneration != groupGeneration
                    || !LastTokenPriority || *LastTokenPriority != tokenPriority) {
                LastGroupGeneration = groupGeneration;
                LastTokenPriority = tokenPriority;
                Send(ParentId, NActors::NewEvent<TEvReplTokenPriority>(groupGeneration, tokenPriority));
            }

            Become(&TThis::StateWaitingRefresh);
            Schedule(TDuration::Seconds(5), NActors::NewEvent<TEvRefresh>(PollGeneration));
        }

        void Handle(TEvBlobStorage::TEvVStatusResult::TPtr ev) {
            if (ev->Cookie != PollGeneration) {
                return;
            }

            const auto& record = ev->Get()->Record;
            if (!record.HasVDiskID()) {
                return;
            }
            const TVDiskIdShort shortId(VDiskIDFromVDiskID(record.GetVDiskID()));
            if (!PendingPeerStatuses.erase(shortId)) {
                return;
            }
            // Older VDisks do not send DurabilityReplicated, so a missing field retains the legacy healthy status.
            const bool durabilityReplicated = !record.HasDurabilityReplicated() || record.GetDurabilityReplicated();
            if (record.GetStatus() == NKikimrProto::OK && record.GetJoinedGroup() && record.GetReplicated()
                    && durabilityReplicated) {
                HealthyPeerDisks.insert(shortId);
            }
            if (PendingPeerStatuses.empty()) {
                CompletePoll();
            }
        }

        void Handle(TEvTimeout::TPtr ev) {
            if (ev->Get()->Generation == PollGeneration) {
                CompletePoll();
            }
        }

        void Handle(TEvRefresh::TPtr ev) {
            if (ev->Get()->Generation == PollGeneration) {
                StartPoll();
            }
        }

        void Handle(TEvUpdateGroupInfo::TPtr ev) {
            GInfo = std::move(ev->Get()->GInfo);
            // The first score of every group generation must be delivered even when its numeric value is unchanged.
            LastGroupGeneration.reset();
            LastTokenPriority.reset();
            StartPoll();
        }

        void Ignore() {
        }

        STRICT_STFUNC(StatePolling,
            hFunc(TEvBlobStorage::TEvVStatusResult, Handle)
            hFunc(TEvTimeout, Handle)
            hFunc(TEvRefresh, Handle)
            hFunc(TEvUpdateGroupInfo, Handle)
            cFunc(TEvents::TSystem::Poison, PassAway)
        )

        STRICT_STFUNC(StateWaitingRefresh,
            hFunc(TEvRefresh, Handle)
            hFunc(TEvUpdateGroupInfo, Handle)
            cFunc(TEvBlobStorage::EvVStatusResult, Ignore)
            cFunc(TEvTimeout::EventType, Ignore)
            cFunc(TEvents::TSystem::Poison, PassAway)
        )

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::BS_REPL_SCHEDULER;
        }

        TGroupStatusTracker(TActorId parentId, TVDiskIdShort selfVDiskId,
                TIntrusivePtr<TBlobStorageGroupInfo> gInfo)
            : ParentId(parentId)
            , SelfVDiskId(selfVDiskId)
            , GInfo(std::move(gInfo))
        {}

        void Bootstrap() {
            StartPoll();
        }
    };

    ////////////////////////////////////////////////////////////////////////////
    // TReplScheduler
    ////////////////////////////////////////////////////////////////////////////
    class TReplScheduler : public TActorBootstrapped<TReplScheduler> {
        typedef TCircleBuf<TEvReplFinished::TInfoPtr> THistory;
        enum EState {
            Plan,
            AwaitGroupStatus,
            AwaitToken,
            WaitQueues,
            Replication,
            Relaxation,
            Finished
        };
        static const unsigned HistorySize = 12;

        struct TDonorQueueItem {
            TVDiskID VDiskId;
            TDonorQueueActors QueueActors;
            ui32 NodeId;
            ui32 PDiskId;
            ui32 VSlotId;
            bool NotReady;
            TInstant FirstNotReady;
            TInstant LastNotReady;
            ui32 NotReadyCount;
        };

        std::shared_ptr<TReplCtx> ReplCtx;
        ui32 NextMinHugeBlobInBytes;
        THistory History;
        EState State;
        TInstant LastReplStart;
        TInstant LastReplEnd;
        TInstant LastReplQuantumStart;
        TInstant LastReplQuantumEnd;
        TQueueActorMapPtr QueueActorMapPtr;
        TBlobIdQueuePtr BlobsToReplicatePtr;
        TBlobIdQueuePtr UnreplicatedBlobsPtr;
        TUnreplicatedBlobRecords UnreplicatedBlobRecords;
        TMilestoneQueue MilestoneQueue;
        TActorId ReplJobActorId;
        std::list<std::optional<TDonorQueueItem>> DonorQueue;
        std::deque<std::pair<TVDiskID, TDonorQueueActors>> Donors;
        // peers are tracked by their position in the group, as their generation changes with the group's one
        std::set<TVDiskIdShort> ConnectedPeerDisks;
        std::set<TVDiskID> ConnectedDonorDisks;
        TEvResumeForce *ResumeForceToken = nullptr;
        TInstant ReplicationEndTime;
        bool UnrecoveredNonphantomBlobs = false;
        bool RequestedReplicationToken = false;
        bool HoldingReplicationToken = false;
        bool YieldRequested = false;
        bool EnableReplTokenPriority = false;
        bool SubscribedToFeatureFlags = false;
        bool CanDropDonor = false;

        TActorId GroupStatusTrackerId;
        std::optional<TReplTokenPriority> TokenPriority;

        TWatchdogTimer<TEvReplCheckProgress> ReplProgressWatchdog;

        friend class TActorBootstrapped<TReplScheduler>;

        const char *StateToStr(EState state) {
            switch (state) {
                case Plan:        return "Plan";
                case AwaitGroupStatus: return "AwaitGroupStatus";
                case AwaitToken:  return "AwaitToken";
                case WaitQueues:  return "WaitQueues";
                case Replication: return "Replication";
                case Relaxation:  return "Relaxation";
                case Finished:    return "Finished";
                default:          return "Unknown";
            }
        }

        void Transition(EState current, EState next) {
            Y_VERIFY_S(State == current, ReplCtx->VCtx->VDiskLogPrefix
                << "State# " << StateToStr(State) << " Expected# " << StateToStr(current));
            State = next;
        }

        void Bootstrap() {
            UnreplicatedBlobsPtr = std::make_shared<TBlobIdQueue>(TMemoryConsumer(ReplCtx->VCtx->Replication));
            QueueActorMapPtr = std::make_shared<TQueueActorMap>();
            auto replInterconnectChannel = static_cast<TInterconnectChannels::EInterconnectChannels>(
                    ReplCtx->VDiskCfg->ReplInterconnectChannel);

            const TBlobStorageGroupInfo::TTopology& topology = ReplCtx->GInfo->GetTopology();
            NBackpressure::TQueueClientId replQueueClientId(NBackpressure::EQueueClientType::ReplJob,
                        topology.GetOrderNumber(ReplCtx->VCtx->ShortSelfVDisk));
            CreateQueuesForVDisks(*QueueActorMapPtr, SelfId(), ReplCtx->GInfo, ReplCtx->VCtx,
                    ReplCtx->GInfo->GetVDisks(), ReplCtx->MonGroup.GetGroup(),
                    replQueueClientId, NKikimrBlobStorage::EVDiskQueueId::GetAsyncRead,
                    "PeerRepl", replInterconnectChannel, false, TBasicQueueActorIdWrapper(),
                    [quoter = ReplCtx->VCtx->ReplNodeRequestQuoter, received = ReplCtx->MonGroup.ReplVGetBytesReceivedPtr()](ui64 bytes) {
                        if (received) {
                            received->Add(bytes);
                        }
                        if (quoter) {
                            quoter->Take(TActivationContext::Monotonic(), bytes);
                        }
                    });

            for (const auto& [vdiskId, vdiskActorId] : ReplCtx->VDiskCfg->BaseInfo.DonorDiskIds) {
                TIntrusivePtr<NBackpressure::TFlowRecord> flowRecord(new NBackpressure::TFlowRecord);
                auto info = MakeIntrusive<TBlobStorageGroupInfo>(ReplCtx->GInfo, vdiskId, vdiskActorId);
                const TActorId asyncReadQueueActorId = Register(CreateVDiskBackpressureClient(info, vdiskId,
                    NKikimrBlobStorage::EVDiskQueueId::GetAsyncRead, ReplCtx->MonGroup.GetGroup(), ReplCtx->VCtx,
                    NBackpressure::TQueueClientId(NBackpressure::EQueueClientType::ReplJob, 0), "ReplicationDonor",
                    ReplCtx->VDiskCfg->ReplInterconnectChannel, vdiskActorId.NodeId() == SelfId().NodeId(),
                    TDuration::Minutes(1), flowRecord, NMonitoring::TCountableBase::EVisibility::Private));

                const TActorId fastReadQueueActorId = Register(CreateVDiskBackpressureClient(info, vdiskId,
                    NKikimrBlobStorage::EVDiskQueueId::GetFastRead, ReplCtx->MonGroup.GetGroup(), ReplCtx->VCtx,
                    NBackpressure::TQueueClientId(NBackpressure::EQueueClientType::ReplJob, 0), "OnlineReadDonor",
                    ReplCtx->VDiskCfg->ReplInterconnectChannel, vdiskActorId.NodeId() == SelfId().NodeId(),
                    TDuration::Minutes(1), flowRecord, NMonitoring::TCountableBase::EVisibility::Private));
                ui32 nodeId, pdiskId, vslotId;
                std::tie(nodeId, pdiskId, vslotId) = DecomposeVDiskServiceId(vdiskActorId);
                DonorQueue.emplace_back(TDonorQueueItem{
                    .VDiskId = vdiskId,
                    .QueueActors = TDonorQueueActors{
                        .AsyncReadQueueActorId = asyncReadQueueActorId,
                        .FastReadQueueActorId = fastReadQueueActorId
                    },
                    .NodeId = nodeId,
                    .PDiskId = pdiskId,
                    .VSlotId = vslotId,
                    .NotReady = false,
                    .NotReadyCount = 0
                });
                Donors.emplace_back(vdiskId, TDonorQueueActors(asyncReadQueueActorId, fastReadQueueActorId));
            }
            DonorQueue.emplace_back(std::nullopt); // disks from group

            if (ReplCtx->PausedAtStart) {
                Become(&TThis::StateRelax);
                State = Relaxation;
            } else {
                StartReplication();
            }
        }

        void Handle(TEvProxyQueueState::TPtr ev) {
            const TVDiskID& vdiskId = ev->Get()->VDiskId;
            // A peer queue keeps reporting after a generation change, possibly with the VDiskId of the previous
            // generation, so tell peers from donors by the queue actor rather than by the generation.
            const TVDiskIdShort shortId(vdiskId);
            const auto it = QueueActorMapPtr->find(shortId);
            if (it != QueueActorMapPtr->end() && it->second == ev->Sender) {
                if (ev->Get()->IsConnected) {
                    ConnectedPeerDisks.insert(shortId);
                } else {
                    ConnectedPeerDisks.erase(shortId);
                }
            } else if (ev->Get()->IsConnected) {
                ConnectedDonorDisks.insert(vdiskId);
            } else {
                ConnectedDonorDisks.erase(vdiskId);
            }
            if (ResumeForceToken) { // if the process is blocked by number of available queues, try to kick it
                ResumeIfReady();
            }
        }

        void Handle(TEvMinHugeBlobSizeUpdate::TPtr ev) {
            NextMinHugeBlobInBytes = ev->Get()->MinHugeBlobInBytes;
        }

        void RequestReplicationToken() {
            Y_VERIFY_S(State == Plan || State == AwaitGroupStatus,
                ReplCtx->VCtx->VDiskLogPrefix << " State# " << StateToStr(State));
            Y_VERIFY_S(!RequestedReplicationToken, ReplCtx->VCtx->VDiskLogPrefix);
            if (EnableReplTokenPriority && !TokenPriority) {
                // An outstanding holder can also yield while a fresh group status poll is still running.
                State = AwaitGroupStatus;
                return;
            }

            State = AwaitToken;
            RequestedReplicationToken = true;
            ReplCtx->MonGroup.ReplIsWaitingForToken() = true;
            if (!Send(MakeBlobStorageReplBrokerID(), NActors::NewEvent<TEvQueryReplToken>(
                    ReplCtx->VDiskCfg->BaseInfo.PDiskId,
                    EnableReplTokenPriority ? *TokenPriority : DefaultReplTokenPriority,
                    EnableReplTokenPriority))) {
                HandleReplToken();
            }
        }

        void StartGroupStatusTracking() {
            Y_VERIFY_S(!GroupStatusTrackerId, ReplCtx->VCtx->VDiskLogPrefix);
            TokenPriority.reset();
            ReplCtx->MonGroup.ReplTokenPriority() = DefaultReplTokenPriority;
            GroupStatusTrackerId = RegisterWithSameMailbox(new TGroupStatusTracker(SelfId(),
                ReplCtx->VCtx->ShortSelfVDisk, ReplCtx->GInfo));
        }

        void StopGroupStatusTracking() {
            if (GroupStatusTrackerId) {
                Send(GroupStatusTrackerId, new TEvents::TEvPoison);
                GroupStatusTrackerId = {};
            }
            TokenPriority.reset();
            ReplCtx->MonGroup.ReplTokenPriority() = DefaultReplTokenPriority;
        }

        void SubscribeToFeatureFlags() {
            if (!std::exchange(SubscribedToFeatureFlags, true)) {
                Send(MakeFeatureFlagsServiceID(), NActors::NewEvent<TEvFeatureFlags::TEvSubscribe>("BS_REPL_SCHEDULER"));
            }
        }

        void UnsubscribeFromFeatureFlags() {
            if (std::exchange(SubscribedToFeatureFlags, false)) {
                Send(MakeFeatureFlagsServiceID(), NActors::NewEvent<TEvFeatureFlags::TEvUnsubscribe>());
            }
        }

        void Handle(TEvFeatureFlags::TEvChanged::TPtr&) {
            const bool enabled = AppData()->FeatureFlags.GetEnableReplTokenPriority();
            if (std::exchange(EnableReplTokenPriority, enabled) == enabled) {
                return;
            }

            if (State == Relaxation || State == Finished) {
                return;
            }

            if (enabled) {
                StartGroupStatusTracking();
            } else {
                // The broker update below cancels an advisory yield that has not reached a safe boundary. Clear the
                // matching local state too, including when TEvYieldReplToken arrived before this flag notification.
                YieldRequested = false;
                StopGroupStatusTracking();
            }

            if (RequestedReplicationToken || HoldingReplicationToken) {
                Send(MakeBlobStorageReplBrokerID(), NActors::NewEvent<TEvUpdateReplTokenPriority>(
                    DefaultReplTokenPriority, enabled));
            }

            if (!enabled && State == AwaitGroupStatus) {
                RequestReplicationToken();
            }
        }

        void Handle(TEvReplTokenPriority::TPtr ev) {
            if (ev->Sender != GroupStatusTrackerId
                    || ev->Get()->GroupGeneration != ReplCtx->GInfo->GroupGeneration) {
                return;
            }

            const TReplTokenPriority tokenPriority = ev->Get()->TokenPriority;
            const bool priorityChanged = !TokenPriority || *TokenPriority != tokenPriority;
            TokenPriority = tokenPriority;
            ReplCtx->MonGroup.ReplTokenPriority() = tokenPriority;
            if (priorityChanged && (RequestedReplicationToken || HoldingReplicationToken)) {
                Send(MakeBlobStorageReplBrokerID(), NActors::NewEvent<TEvUpdateReplTokenPriority>(tokenPriority));
            }
            if (State == AwaitGroupStatus) {
                RequestReplicationToken();
            }
        }

        void StartReplication() {
            YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "REPL START"),
                {"marker", "BSVR14"});
            YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "QUANTUM START"),
                {"marker", "BSVR15"});

            LastReplStart = TAppData::TimeProvider->Now();
            ReplCtx->MonGroup.ReplUnreplicatedVDisks() = 1;
            ReplCtx->MonGroup.ReplWorkUnitsRemaining() = 0;
            ReplCtx->MonGroup.ReplWorkUnitsDone() = 0;
            ReplCtx->MonGroup.ReplItemsRemaining() = 0;
            ReplCtx->MonGroup.ReplItemsDone() = 0;
            ReplCtx->MonGroup.ReplIsHoldingToken() = false;
            Y_VERIFY_S(NextMinHugeBlobInBytes, ReplCtx->VCtx->VDiskLogPrefix);
            ReplCtx->MinHugeBlobInBytes = NextMinHugeBlobInBytes;
            UnrecoveredNonphantomBlobs = false;

            Become(&TThis::StateRepl);
            ResetReplProgressTimer(false);

            // switch to planning state
            Transition(Relaxation, Plan);

            SubscribeToFeatureFlags();
            EnableReplTokenPriority = AppData()->FeatureFlags.GetEnableReplTokenPriority();
            if (EnableReplTokenPriority) {
                StartGroupStatusTracking();
            }

            CanDropDonor = true;
            RunRepl(TLogoBlobID());
        }

        void Handle(TEvReplStarted::TPtr& ev) {
            Y_VERIFY_S(ReplJobActorId == ev->Sender, ReplCtx->VCtx->VDiskLogPrefix);

            switch (State) {
                case Plan:
                    // this is a first quantum of replication, so we have to register it in the broker
                    RequestReplicationToken();
                    break;

                case Replication:
                    // this is successive quantum, so we just continue as we have the token
                    Send(ev->Sender, NActors::NewEvent<TEvReplResume>());
                    break;

                default:
                    Y_ABORT("unexpected State# %s", StateToStr(State));
            }
        }

        void HandleReplToken() {
            Y_VERIFY_S(RequestedReplicationToken, ReplCtx->VCtx->VDiskLogPrefix);
            RequestedReplicationToken = false;
            HoldingReplicationToken = true;
            YieldRequested = false;
            ReplCtx->MonGroup.ReplIsWaitingForToken() = false;
            ReplCtx->MonGroup.ReplIsHoldingToken() = true;
            ++ReplCtx->MonGroup.ReplTokenGrants();

            // switch to replication state
            Transition(AwaitToken, Replication);
            if (!ResumeIfReady()) {
                Transition(Replication, WaitQueues);
                Schedule(TDuration::Seconds(5), ResumeForceToken = NActors::NewEvent<TEvResumeForce>());
            }
        }

        bool ResumeIfReady() {
            const auto& donor = DonorQueue.front();
            const bool ready = donor
                ? ConnectedDonorDisks.count(donor->VDiskId)
                : ConnectedPeerDisks.size() >= ReplCtx->GInfo->Type.DataParts();
            if (ready) {
                if (State != Replication) {
                    Transition(WaitQueues, Replication);
                }
                Send(ReplJobActorId, NActors::NewEvent<TEvReplResume>());
                ResumeForceToken = nullptr;
            }
            return ready;
        }

        void Handle(TEvResumeForce::TPtr ev) {
            if (ev->Get() == ResumeForceToken) {
                Transition(WaitQueues, Replication);
                Send(ReplJobActorId, NActors::NewEvent<TEvReplResume>());
                ResumeForceToken = nullptr;
            }
        }

        void Handle(TEvYieldReplToken::TPtr&) {
            if (!EnableReplTokenPriority || !HoldingReplicationToken) {
                return;
            }
            if (State == WaitQueues) {
                ++ReplCtx->MonGroup.ReplTokenPreemptions();
                ResumeForceToken = nullptr;
                Send(MakeBlobStorageReplBrokerID(), NActors::NewEvent<TEvReleaseReplToken>());
                HoldingReplicationToken = false;
                ReplCtx->MonGroup.ReplIsHoldingToken() = false;
                State = Plan;
                RequestReplicationToken();
            } else if (State == Replication) {
                // Count one logical preemption even if the broker repeats the yield request before this quantum ends.
                if (!std::exchange(YieldRequested, true)) {
                    ++ReplCtx->MonGroup.ReplTokenPreemptions();
                }
            }
        }

        void DropDonor(const TDonorQueueItem& donor) {
            Donors.erase(std::find(Donors.begin(), Donors.end(), std::make_pair(donor.VDiskId,
                TDonorQueueActors(donor.QueueActors.AsyncReadQueueActorId, donor.QueueActors.FastReadQueueActorId))));
            Send(donor.QueueActors.AsyncReadQueueActorId, new TEvents::TEvPoison); // kill the queue actor
            Send(donor.QueueActors.FastReadQueueActorId, new TEvents::TEvPoison); // kill the queue actor
            Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), NActors::NewEvent<TEvBlobStorage::TEvDropDonor>(donor.NodeId,
                donor.PDiskId, donor.VSlotId, donor.VDiskId));
        }

        void HandleNonPhantomsRemain(STFUNC_SIG) {
            Y_VERIFY_S(ev->Sender == ReplJobActorId &&
                ev->Cookie == static_cast<ui64>(EReplDone::NonPhantomsRemain), ReplCtx->VCtx->VDiskLogPrefix);
            if (!std::exchange(UnrecoveredNonphantomBlobs, true)) {
                TActivationContext::Send(IEventHandle::Create(TEvBlobStorage::EvReplDone, 0, ReplCtx->SkeletonId,
                    SelfId(), nullptr, static_cast<ui64>(EReplDone::NonPhantomsRemain)));
            }
        }

        void Handle(TEvReplFinished::TPtr &ev) {
            Y_VERIFY_S(ev->Sender == ReplJobActorId, ReplCtx->VCtx->VDiskLogPrefix);
            ReplJobActorId = {};

            // replication can be finished only from the following states
            Y_VERIFY_S(State == Plan || State == Replication, ReplCtx->VCtx->VDiskLogPrefix
                << "State# " << StateToStr(State));

            TEvReplFinished *msg = ev->Get();
            TEvReplFinished::TInfoPtr info = msg->Info;
            TInstant now = TAppData::TimeProvider->Now();
            YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "QUANTUM COMPLETED"),
                {"marker", "BSVR16"},
                {"info", *info});
            LastReplQuantumEnd = now;

            UnrecoveredNonphantomBlobs |= info->UnrecoveredNonphantomBlobs;
            UnreplicatedBlobRecords = std::move(info->UnreplicatedBlobRecords);
            MilestoneQueue = std::move(info->MilestoneQueue);

            if (info->ItemsRecovered > 0) {
                ResetReplProgressTimer(false);
            }

            CanDropDonor = CanDropDonor && info->DropDonor;

            if (info->DonorNotReady) {
                Y_VERIFY_S(!DonorQueue.empty() && DonorQueue.front(), ReplCtx->VCtx->VDiskLogPrefix);
                auto& donor = DonorQueue.front();

                if (donor->FirstNotReady == TInstant::Zero()) {
                    donor->FirstNotReady = now;
                }
                donor->LastNotReady = now;
                donor->NotReadyCount++;
            } else if (!DonorQueue.empty() && DonorQueue.front()) {
                DonorQueue.front()->NotReady = false;
            }

            for (auto& donor : DonorQueue) {
                if (donor) {
                    TDuration timeNotReady = donor->LastNotReady - donor->FirstNotReady;
                    if (!donor->NotReady && (timeNotReady > ReplCtx->VDiskCfg->ReplMaxDonorNotReadyDuration || (donor->NotReadyCount > ReplCtx->VDiskCfg->ReplMaxDonorNotReadyCount))) {
                        donor->NotReady = true;
                    }
                    if (donor->NotReady && ((now - donor->LastNotReady) > TDuration::Hours(1))) {
                        donor->NotReady = false;
                        donor->FirstNotReady = TInstant::Zero();
                        donor->LastNotReady = TInstant::Zero();
                        donor->NotReadyCount = 0;
                    }
                }
            }

            bool finished = false;

            if (info->Eof) { // when it is the last quantum for some donor, rotate the blob sets
                BlobsToReplicatePtr = std::exchange(UnreplicatedBlobsPtr,
                    std::make_shared<TBlobIdQueue>(TMemoryConsumer(ReplCtx->VCtx->Replication)));

#ifndef NDEBUG
                Y_VERIFY_DEBUG_S(BlobsToReplicatePtr->GetNumItems() == UnreplicatedBlobRecords.size(),
                    "BlobsToReplicatePtr->size# " << BlobsToReplicatePtr->GetNumItems()
                    << " UnreplicatedBlobRecords.size# " << UnreplicatedBlobRecords.size());
                for (const TLogoBlobID& id : BlobsToReplicatePtr->Queue) {
                    Y_DEBUG_ABORT_UNLESS(UnreplicatedBlobRecords.contains(id));
                }
#endif

                if (BlobsToReplicatePtr->IsEmpty()) {
                    // no more blobs to replicate -- consider replication finished
                    finished = true;
                    for (const auto& donor : std::exchange(DonorQueue, {})) {
                        if (donor) {
                            DropDonor(*donor);
                        }
                    }
                }
                if (!finished) {
                    if (CanDropDonor) {
                        Y_VERIFY_S(!DonorQueue.empty() && DonorQueue.front(), ReplCtx->VCtx->VDiskLogPrefix);
                        DropDonor(*DonorQueue.front());
                        DonorQueue.pop_front();
                    } else {
                        finished = !DonorQueue.front();
                        DonorQueue.splice(DonorQueue.end(), DonorQueue, DonorQueue.begin()); // move first item to the end
                    }
                }
            }

            History.Push(info);

            TDuration timeRemaining;

            if (finished) {
                YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "REPL COMPLETED"),
                    {"marker", "BSVR17"},
                    {"blobsToReplicate", BlobsToReplicatePtr->GetNumItems()});
                LastReplEnd = now;
                YieldRequested = false;

                if (State == WaitQueues || State == Replication) {
                    // release token as we have finished replicating
                    Send(MakeBlobStorageReplBrokerID(), NActors::NewEvent<TEvReleaseReplToken>());
                    Y_DEBUG_ABORT_UNLESS(!RequestedReplicationToken);
                    Y_DEBUG_ABORT_UNLESS(HoldingReplicationToken);
                    HoldingReplicationToken = false;
                    ReplCtx->MonGroup.ReplIsHoldingToken() = false;
                }
                ResetReplProgressTimer(true);
                UnsubscribeFromFeatureFlags();
                StopGroupStatusTracking();

                Become(&TThis::StateRelax);
                if (!BlobsToReplicatePtr->IsEmpty()) {
                    // try again for unreplicated blobs in some future
                    State = Relaxation;
                    Schedule(ReplCtx->VDiskCfg->ReplTimeInterval, NActors::NewEvent<TEvents::TEvWakeup>());
                    // report outcome of every pass as the remaining blobs may become phantom-like or not depending on
                    // the state of other disks of the group
                    const EReplDone outcome = UnrecoveredNonphantomBlobs
                        ? EReplDone::NonPhantomsRemain
                        : EReplDone::OnlyPhantomsRemain; // semi-finished replication
                    TActivationContext::Send(IEventHandle::Create(TEvBlobStorage::EvReplDone, 0, ReplCtx->SkeletonId,
                        SelfId(), nullptr, static_cast<ui64>(outcome)));
                } else {
                    // no more blobs to replicate; replication will not resume
                    State = Finished;
                    ReplCtx->MonGroup.ReplUnreplicatedVDisks() = 0;
                    ReplCtx->MonGroup.ReplUnreplicatedPhantoms() = 0;
                    ReplCtx->MonGroup.ReplUnreplicatedNonPhantoms() = 0;
                    ReplCtx->MonGroup.ReplWorkUnitsRemaining() = 0;
                    ReplCtx->MonGroup.ReplWorkUnitsDone() = 0;
                    ReplCtx->MonGroup.ReplItemsRemaining() = 0;
                    ReplCtx->MonGroup.ReplItemsDone() = 0;
                    ReplCtx->MonGroup.ReplIsHoldingToken() = false;
                    TActivationContext::Send(IEventHandle::Create(TEvBlobStorage::EvReplDone, 0, ReplCtx->SkeletonId,
                        SelfId(), nullptr, static_cast<ui64>(EReplDone::Finished)));
                }
            } else {
                YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "QUANTUM START"),
                    {"marker", "BSVR18"});
                if (std::exchange(YieldRequested, false)) {
                    // Yield is deliberately a release followed by a fresh request at the next TEvReplStarted. A
                    // priority change while the yield is pending may therefore cause one stale handoff, but this keeps
                    // the token protocol simple: every request still has exactly one terminal release.
                    Send(MakeBlobStorageReplBrokerID(), NActors::NewEvent<TEvReleaseReplToken>());
                    Y_VERIFY_S(HoldingReplicationToken, ReplCtx->VCtx->VDiskLogPrefix);
                    HoldingReplicationToken = false;
                    ReplCtx->MonGroup.ReplIsHoldingToken() = false;
                    State = Plan;
                }
                RunRepl(info->KeyPos);
                timeRemaining = EstimateTimeOfArrival();
            }

            ReplCtx->MonGroup.ReplSecondsRemaining() = timeRemaining.Seconds();
            ReplicationEndTime = finished ? TInstant::Zero() : TInstant::Now() + timeRemaining;
        }

        void RunRepl(const TLogoBlobID& from) {
            LastReplQuantumStart = TAppData::TimeProvider->Now();
            Y_VERIFY_S(!ReplJobActorId, ReplCtx->VCtx->VDiskLogPrefix);

            // Iterate through the donor queue, moving "NotReady" donors to the end
            // until a ready donor or an empty optional (indicating the use of the group's other disks instead of a donor) is found.
            auto donorIt = DonorQueue.begin();
            while (donorIt != DonorQueue.end() && (*donorIt && (*donorIt)->NotReady)) {
                auto cur = donorIt;
                donorIt++;
                DonorQueue.splice(DonorQueue.end(), DonorQueue, cur);
            }

            const auto& donor = DonorQueue.front();
            YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "TReplScheduler::RunRepl"),
                {"marker", "BSVR32"},
                {"from", from},
                {"donor", donor ? TString(TStringBuilder() << "{VDiskId# " << donor->VDiskId << " VSlotId# " <<                 donor->NodeId << ":" << donor->PDiskId << ":" << donor->VSlotId << "}") : "generic"});
            ReplJobActorId = Register(CreateReplJobActor(ReplCtx, SelfId(), from, QueueActorMapPtr,
                BlobsToReplicatePtr, UnreplicatedBlobsPtr, donor ? std::make_optional(std::make_pair(
                donor->VDiskId, donor->QueueActors.AsyncReadQueueActorId)) : std::nullopt, std::move(UnreplicatedBlobRecords),
                std::move(MilestoneQueue)));
        }

        template<typename Iter>
        void OutputRow(IOutputStream &str, Iter &it, Iter &e) {
            HTML(str) {
                TABLER() {
                    for (unsigned i = 0; i < 3 && it != e; i++, ++it) {
                        TABLED() { (*it)->OutputHtml(str); }
                    }
                }
            }
        }

        template<typename Iter>
        void OutputQuantums(IOutputStream& str, Iter it, Iter e) {
            if (it != e) {
                OutputRow(str, it, e);
                if (it != e) {
                    HTML(str) {
                        TABLER() {
                            str << "<td colspan=3>";
                            TString id = CreateGuidAsString();
                            COLLAPSED_BUTTON_CONTENT(id, "More") {
                                TABLE() {
                                    OutputQuantums(str, it, e);
                                }
                            }
                            str << "</td>";
                        }
                    }
                }
            }
        }

        TDuration EstimateTimeOfArrival() {
            if (!History) {
                return {};
            }

            TEvReplFinished::TInfoPtr first = History.First();
            TEvReplFinished::TInfoPtr last = History.Last();

            const ui64 workAtBegin = first->WorkUnitsTotal;
            const ui64 workAtEnd = last->WorkUnitsTotal - last->WorkUnitsPerformed;
            const TInstant timeAtBegin = first->Start;
            const TInstant timeAtEnd = last->End;

            return NRepl::EstimateReplicationTimeOfArrival(workAtBegin, workAtEnd, timeAtBegin, timeAtEnd);
        }

        void ResetReplProgressTimer(bool finish) {
            if (finish) {
                ReplProgressWatchdog.Disarm();
            } else {
                ReplProgressWatchdog.Rearm(SelfId());
            }
            ReplCtx->MonGroup.ReplMadeNoProgress() = 0;
        }

        void ReplStuck() {
            ReplCtx->MonGroup.ReplMadeNoProgress() = 1;
        }

        void Handle(NMon::TEvHttpInfo::TPtr &ev) {
            Y_DEBUG_ABORT_UNLESS(ev->Get()->SubRequestId == TDbMon::ReplId);

            TStringStream str;
            unsigned historySize = HistorySize;
            str << "\n";
            HTML(str) {
                DIV_CLASS("panel panel-success") {
                    DIV_CLASS("panel-heading") {str << "Repl";}
                    DIV_CLASS("panel-body") {
                        auto makeConnectedDonorDisks = [&]() -> TString {
                            TStringBuilder s;
                            s << "[";
                            for (auto it = ConnectedDonorDisks.begin(); it != ConnectedDonorDisks.end(); ++it) {
                                if (it != ConnectedDonorDisks.begin()) {
                                    s << " ";
                                }
                                s << *it;
                            }
                            return s << "]";
                        };
                        str << "State: " << StateToStr(State) << "<br>"
                            << "LastReplStart: " << ToStringLocalTimeUpToSeconds(LastReplStart) << "<br>"
                            << "LastReplEnd: " << ToStringLocalTimeUpToSeconds(LastReplEnd) << "<br>"
                            << "LastReplQuantumStart: " << ToStringLocalTimeUpToSeconds(LastReplQuantumStart) << "<br>"
                            << "LastReplQuantumEnd: " << ToStringLocalTimeUpToSeconds(LastReplQuantumEnd) << "<br>"
                            << "NumConnectedPeerDisks: " << ConnectedPeerDisks.size() << "<br>"
                            << "ConnectedDonorDisks: " << makeConnectedDonorDisks() << "<br>"
                            << "ReplicationEndTime: " << ReplicationEndTime << "<br>";

                        TABLE_CLASS ("table table-condensed") {
                            CAPTION() STRONG() {str << "Last " << historySize << " replication quantums"; }
                            TABLEBODY() {
                                TVector<TEvReplFinished::TInfoPtr> quantums;
                                for (auto it = History.Begin(); it != History.End(); ++it) {
                                    quantums.push_back(*it);
                                }
                                OutputQuantums(str, quantums.rbegin(), quantums.rend());
                            }
                        }
                    }
                }
            }
            str << "\n";

            Send(ev->Sender, NActors::NewEvent<NMon::TEvHttpInfoRes>(str.Str(), TDbMon::ReplId));
        }

        void HandleGenerationChange(TEvVGenerationChange::TPtr& ev) {
            // forward message to queue actors
            TEvVGenerationChange *msg = ev->Get();
            for (const auto& kv : *QueueActorMapPtr) {
                Send(kv.second, msg->Clone());
            }
            ReplCtx->GInfo = msg->NewInfo;
            if (GroupStatusTrackerId) {
                TokenPriority.reset();
                ReplCtx->MonGroup.ReplTokenPriority() = DefaultReplTokenPriority;
                if (RequestedReplicationToken || HoldingReplicationToken) {
                    // A score belongs to one group generation. Until the new poll completes, keep an existing broker
                    // request at the default priority instead of retaining urgency calculated for the old layout.
                    Send(MakeBlobStorageReplBrokerID(),
                        NActors::NewEvent<TEvUpdateReplTokenPriority>(DefaultReplTokenPriority));
                }
                Send(GroupStatusTrackerId, NActors::NewEvent<TEvUpdateGroupInfo>(ReplCtx->GInfo));
            }
        }

        std::set<TActorId> DonorQueryActors;

        void Handle(TEvBlobStorage::TEvEnrichNotYet::TPtr ev) {
            DonorQueryActors.insert(Register(new TDonorQueryActor(*ev->Get(), Donors, ReplCtx->VCtx)));
        }

        void Handle(TEvents::TEvGone::TPtr ev) {
            const size_t num = DonorQueryActors.erase(ev->Sender);
            Y_VERIFY_S(num, ReplCtx->VCtx->VDiskLogPrefix);
        }

        void Ignore()
        {}

        void Handle(TEvReplInvoke::TPtr ev) {
            if (ReplJobActorId) {
                const TActorId selfId = SelfId();
                TActivationContext::Send(IEventHandle::Create(ReplJobActorId, ev->Sender, ev->Release().Release(), 0, ev->Cookie,
                    &selfId));
            } else {
                ev->Get()->Callback(UnreplicatedBlobRecords, TString());
            }
        }

        STRICT_STFUNC(StateRelax,
            cFunc(TEvents::TSystem::Wakeup, StartReplication)
            hFunc(NMon::TEvHttpInfo, Handle)
            cFunc(TEvents::TSystem::Poison, PassAway)
            hFunc(TEvProxyQueueState, Handle)
            hFunc(TEvVGenerationChange, HandleGenerationChange)
            hFunc(TEvResumeForce, Handle)
            hFunc(TEvBlobStorage::TEvEnrichNotYet, Handle)
            hFunc(TEvents::TEvGone, Handle)
            cFunc(TEvBlobStorage::EvCommenceRepl, StartReplication)
            hFunc(TEvReplInvoke, Handle)
            hFunc(TEvReplCheckProgress, ReplProgressWatchdog)
            hFunc(TEvMinHugeBlobSizeUpdate, Handle)
            hFunc(TEvReplTokenPriority, Handle)
            hFunc(TEvYieldReplToken, Handle)
            hFunc(TEvFeatureFlags::TEvChanged, Handle)
        )

        void PassAway() override {
            UnsubscribeFromFeatureFlags();
            StopGroupStatusTracking();
            // forward poison pills to queue actors
            for (const auto& kv : *QueueActorMapPtr) {
                Send(kv.second, new TEvents::TEvPoison);
            }
            for (const auto& donor : DonorQueue) {
                if (donor) {
                    Send(donor->QueueActors.AsyncReadQueueActorId, new TEvents::TEvPoison);
                    Send(donor->QueueActors.FastReadQueueActorId, new TEvents::TEvPoison);
                }
            }
            for (const TActorId& actorId : DonorQueryActors) {
                Send(actorId, new TEvents::TEvPoison);
            }

            // return replication token if we have one
            if (State == AwaitToken || State == WaitQueues || State == Replication) {
                Y_DEBUG_ABORT_UNLESS(RequestedReplicationToken || HoldingReplicationToken);
                if (RequestedReplicationToken || HoldingReplicationToken) {
                    Send(MakeBlobStorageReplBrokerID(), NActors::NewEvent<TEvReleaseReplToken>());
                }
                ReplCtx->MonGroup.ReplIsWaitingForToken() = false;
            } else {
                Y_DEBUG_ABORT_UNLESS(!RequestedReplicationToken && !HoldingReplicationToken);
                if (RequestedReplicationToken || HoldingReplicationToken) {
                    YDB_LOG_CRIT("Stuck replication token",
                        {"marker", "BSVR37"},
                        {"VDiskLogPrefix", ReplCtx->VCtx->VDiskLogPrefix});
                }
            }

            if (ReplJobActorId) {
                Send(ReplJobActorId, new TEvents::TEvPoison);
            }

            ResetReplProgressTimer(true);
            TActorBootstrapped::PassAway();
        }

        STRICT_STFUNC(StateRepl,
            cFunc(TEvReplToken::EventType, HandleReplToken)
            hFunc(TEvReplStarted, Handle)
            fFunc(TEvBlobStorage::EvReplDone, HandleNonPhantomsRemain)
            hFunc(TEvReplFinished, Handle)
            hFunc(NMon::TEvHttpInfo, Handle)
            cFunc(TEvents::TSystem::Poison, PassAway)
            hFunc(TEvProxyQueueState, Handle)
            hFunc(TEvVGenerationChange, HandleGenerationChange)
            hFunc(TEvResumeForce, Handle)
            hFunc(TEvBlobStorage::TEvEnrichNotYet, Handle)
            hFunc(TEvents::TEvGone, Handle)
            cFunc(TEvBlobStorage::EvCommenceRepl, Ignore)
            hFunc(TEvReplInvoke, Handle)
            hFunc(TEvReplCheckProgress, ReplProgressWatchdog)
            hFunc(TEvMinHugeBlobSizeUpdate, Handle)
            hFunc(TEvReplTokenPriority, Handle)
            hFunc(TEvYieldReplToken, Handle)
            hFunc(TEvFeatureFlags::TEvChanged, Handle)
        )

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::BS_REPL_SCHEDULER;
        }

        TReplScheduler(std::shared_ptr<TReplCtx> &replCtx)
            : TActorBootstrapped<TReplScheduler>()
            , ReplCtx(replCtx)
            , NextMinHugeBlobInBytes(ReplCtx->MinHugeBlobInBytes)
            , History(HistorySize)
            , State(Relaxation)
            , ReplProgressWatchdog(
                ReplCtx->VDiskCfg->ReplMaxTimeToMakeProgress,
                std::bind(&TThis::ReplStuck, this)
            )
        {
            ReplCtx->MonGroup.ReplTokenPriority() = DefaultReplTokenPriority;
        }
    };


    ////////////////////////////////////////////////////////////////////////////
    // REPL ACTOR CREATOR
    ////////////////////////////////////////////////////////////////////////////
    IActor* CreateReplActor(std::shared_ptr<TReplCtx> &replCtx) {
        return new TReplScheduler(replCtx);
    }

} // NKikimr
