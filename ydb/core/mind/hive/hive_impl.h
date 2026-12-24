#pragma once
#include <bitset>
#include <deque>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/core/base/hive.h>
#include <ydb/core/base/reassign_tablets.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/blobstorage.h>
#include <ydb/core/base/bridge.h>
#include <ydb/core/base/subdomain.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/mind/local.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/core/tablet/tablet_exception.h>
#include <ydb/core/tablet/tablet_responsiveness_pinger.h>
#include <ydb/core/scheme/scheme_types_defs.h>
#include <ydb/core/engine/minikql/flat_local_tx_factory.h>
#include <ydb/core/tablet/tablet_counters_aggregator.h>
#include <ydb/core/tablet/tablet_counters_protobuf.h>
#include <ydb/core/tablet/tablet_pipe_client_cache.h>
#include <ydb/core/tablet/pipe_tracker.h>
#include <ydb/core/tablet/tablet_impl.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/tx.h>
#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/core/tablet_flat/flat_executor_counters.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/core/sys_view/common/events.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/cms/console/configs_dispatcher.h>
#include <ydb/core/util/event_priority_queue.h>

#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/core/hfunc.h>
#include <library/cpp/containers/ring_buffer/ring_buffer.h>

#include <util/generic/queue.h>
#include <util/random/random.h>

#include <ydb/core/tablet/tablet_metrics.h>

#include "hive.h"
#include "hive_transactions.h"
#include "hive_events.h"
#include "hive_domains.h"
#include "hive_schema.h"
#include "domain_info.h"
#include "tablet_info.h"
#include "leader_tablet_info.h"
#include "follower_tablet_info.h"
#include "follower_group.h"
#include "node_info.h"
#include "event_history.h"
#include "storage_group_info.h"
#include "storage_pool_info.h"
#include "sequencer.h"
#include "boot_queue.h"
#include "object_distribution.h"
#include "data_center_info.h"
#include "bridge_pile_info.h"

#define DEPRECATED_CTX (ActorContext())
#define DEPRECATED_NOW (TActivationContext::Now())

template <typename T>
inline IOutputStream& operator <<(IOutputStream& out, const TVector<T>& vec) {
    out << '[';
    for (auto it = vec.begin(); it != vec.end(); ++it) {
        if (it != vec.begin())
            out << ',';
        out << *it;
    }
    out << ']';
    return out;
}

template <typename T>
inline IOutputStream& operator <<(IOutputStream& out, const std::vector<T>& vec) {
    out << '[';
    for (auto it = vec.begin(); it != vec.end(); ++it) {
        if (it != vec.begin())
            out << ',';
        out << *it;
    }
    out << ']';
    return out;
}

template <size_t I>
inline IOutputStream& operator <<(IOutputStream& out, const std::bitset<I>& vec) {
    out << '[';
    size_t bits = 0;
    for (size_t i = 0; i < I; ++i) {
        if (vec.test(i)) {
            if (bits > 0) {
                out << ',';
            }
            out << i;
            ++bits;
        }
    }
    out << ']';
    return out;
}

inline IOutputStream& operator <<(IOutputStream& out, std::pair<ui64, ui64> pr) {
    return out << std::tuple<ui64, ui64>(pr);
}

inline IOutputStream& operator <<(IOutputStream& out, NKikimr::NHive::TSequencer::TSequence sq) {
    return out << sq.Next << "@[" << sq.Begin << ".." << sq.End << ')';
}

namespace NKikimr {
namespace NHive {

struct TFindBestNodeOptions {
    TNodeId SuggestedNodeId = 0;
    const TNodeFilter* TargetNodeFilter = nullptr;
    ENodeOverloadPolicy OverloadPolicy = ENodeOverloadPolicy::RespectMoveThreshold;
};

TResourceRawValues ResourceRawValuesFromMetrics(const NKikimrTabletBase::TMetrics& metrics);
NKikimrTabletBase::TMetrics MetricsFromResourceRawValues(const TResourceRawValues& values);
TResourceRawValues ResourceRawValuesFromMetrics(const NKikimrHive::TTabletMetrics& tabletMetrics);
TResourceRawValues ResourceRawValuesFromMetrics(const TMetrics& tabletMetrics);
TString GetResourceValuesText(const NKikimrTabletBase::TMetrics& values);
TString GetResourceValuesText(const TTabletInfo& tablet);
TString GetResourceValuesText(const TResourceRawValues& values);
NJson::TJsonValue GetResourceValuesJson(const TResourceRawValues& values);
TString GetResourceValuesText(const TResourceNormalizedValues& values);
NJson::TJsonValue GetResourceValuesJson(const TResourceNormalizedValues& values);
TString GetResourceValuesHtml(const TResourceRawValues& values);
NJson::TJsonValue GetResourceValuesJson(const TResourceRawValues& values);
NJson::TJsonValue GetResourceValuesJson(const TResourceRawValues& values, const TResourceRawValues& maximum);
TString GetResourceValuesHtml(const NKikimrTabletBase::TMetrics& values);

// value of a THiveConfig field in single-line text form; a repeated field is rendered as [a, b, c], an absent singular field as <unset>
TString GetHiveConfigFieldText(const NKikimrConfig::THiveConfig& config, const google::protobuf::FieldDescriptor* field);

// "Field: from -> to" for every field that differs between the two configs, "; "-separated; empty when they are equal
TString GetHiveConfigDiffText(const NKikimrConfig::THiveConfig& from, const NKikimrConfig::THiveConfig& to);
TString GetResourceValuesHtml(const TMetrics& values);
NJson::TJsonValue GetResourceValuesJson(const NKikimrTabletBase::TMetrics& values);
ui64 GetReadThroughput(const NKikimrTabletBase::TMetrics& values);
ui64 GetWriteThroughput(const NKikimrTabletBase::TMetrics& values);
TString GetCounter(i64 counter, const TString& zero = "0");
TString GetBytes(i64 bytes, const TString& zero = "0B");
TString GetBytesPerSecond(i64 bytes, const TString& zero = "0B/s");
TString GetTimes(i64 times, const TString& zero = "0.00%");
TString GetConditionalGreyString(const TString& str, bool condition);
TString GetConditionalBoldString(const TString& str, bool condition);
TString GetConditionalRedString(const TString& str, bool condition);
TString GetValueWithColoredGlyph(double val, double maxVal);
TString GetDataCenterName(ui64 dataCenterId);
TString GetLocationString(const NActors::TNodeLocation& location);
void MakeTabletTypeSet(std::vector<TTabletTypes::EType>& list);
bool IsValidTabletType(TTabletTypes::EType type);
bool IsValidObjectId(const TFullObjectId& objectId);
TString GetRunningTabletsText(ui64 runningTablets, ui64 totalTablets, bool warmUp);
bool IsResourceDrainingState(TTabletInfo::EVolatileState state);
bool IsAliveState(TTabletInfo::EVolatileState state);
TString GetTabletTypeShortName(TTabletTypes::EType type);
TTabletTypes::EType GetTabletTypeByShortName(const TString& name);
TString GetTypesHtml(const std::set<TTabletTypes::EType>& typesToShow, const std::unordered_map<TTabletTypes::EType, NKikimrConfig::THiveTabletLimit>& tabletLimits);

class THive : public NKikimr::NTabletFlatExecutor::TTabletActor<TActor<THive>>, public TTabletExecutedFlat, public THiveSharedSettings {
public:
    using IActorOps::Register;

    struct TNodePing {
        TActorId Local;
        bool SendSettings = false;
        bool SendCapabilities = false;
    };

protected:
    friend class THiveBalancer;
    friend class THiveDrain;
    friend struct TGetNodes;
    friend class THiveFill;
    friend class TReassignTabletWaitActor;
    friend class TMoveTabletWaitActor;
    friend class TStopTabletWaitActor;
    friend class TResumeTabletWaitActor;
    friend class TInitMigrationWaitActor;
    friend class TQueryMigrationWaitActor;
    friend class TReleaseTabletsWaitActor;
    friend class TDrainNodeWaitActor;
    friend class THiveStorageBalancer;;
    friend struct TNodeInfo;
    friend struct TTabletInfo;
    friend struct TLeaderTabletInfo;
    friend struct TTabletInfo;
    friend class TReassignTabletsActor;
    friend class TMoveDataActor;

    friend class TTxInitScheme;
    friend class TTxDeleteBase;
    friend class TTxDeleteTablet;
    friend class TTxDeleteOwnerTablets;
    friend class TTxReassignGroups;
    friend class TTxReassignGroupsOnDecommit;
    friend class TTxStartTablet;
    friend class TTxCreateTablet;
    friend class TTxCutTabletHistory;
    friend class TTxBlockStorageResult;
    friend class TTxAdoptTablet;
    friend class TTxDeleteTabletResult;
    friend class TTxMonEvent_MemStateTablets;
    friend class TTxMonEvent_MemStateNodes;
    friend class TTxMonEvent_MemStateDomains;
    friend class TTxMonEvent_Resources;
    friend class TTxMonEvent_Settings;
    friend class TTxMonEvent_Landing;
    friend class TTxMonEvent_LandingData;
    friend class TTxMonEvent_SetDown;
    friend class TTxMonEvent_SetFreeze;
    friend class TTxMonEvent_KickNode;
    friend class TTxMonEvent_DrainNode;
    friend class TTxMonEvent_Rebalance;
    friend class TTxMonEvent_Storage;
    friend class TTxMonEvent_FindTablet;
    friend class TTxMonEvent_MoveTablet;
    friend class TTxMonEvent_StopTablet;
    friend class TTxMonEvent_ResumeTablet;
    friend class TTxMonEvent_InitMigration;
    friend class TTxMonEvent_QueryMigration;
    friend class TTxMonEvent_RebalanceFromScratch;
    friend class TTxMonEvent_ObjectStats;
    friend class TTxMonEvent_StorageRebalance;
    friend class TTxMonEvent_Subactors;
    friend class TTxMonEvent_Events;
    friend class TTxMonEvent_NodeInfo;
    friend class TTxMonEvent_ShrinkPool;
    friend class TTxMonEvent_UpdateResources;
    friend class TTxKillNode;
    friend class TTxLoadEverything;
    friend class TTxRestartTablet;
    friend class TTxLockTabletExecution;
    friend class TTxReassignTablets;
    friend class TTxRegisterNode;
    friend class TTxSyncTablets;
    friend class TTxRequestTabletSequence;
    friend class TTxResponseTabletSequence;
    friend class TTxDisconnectNode;
    friend class TTxProcessPendingOperations;
    friend class TTxStopTablet;
    friend class TTxResumeTablet;
    friend class TTxUpdateTabletStatus;
    friend class TTxUpdateTabletMetrics;
    friend class TTxSeizeTablets;
    friend class TTxSeizeTabletsReply;
    friend class TTxReleaseTablets;
    friend class TTxReleaseTabletsReply;
    friend class TTxConfigureSubdomain;
    friend class TTxStatus;
    friend class TTxSwitchDrainOn;
    friend class TTxSwitchDrainOff;
    friend class TTxTabletOwnersReply;
    friend class TTxRequestTabletOwners;
    friend class TTxUpdateTabletsObject;
    friend class TTxUpdateTabletGroups;
    friend class TTxMonEvent_TabletAvailability;
    friend class TLoggedTransaction;
    friend class TTxProcessUpdateFollowers;
    friend class TTxMonEvent_StopDomain;
    friend class TTxUpdatePiles;
    friend class TTxSetDown;
    friend class TTxProcessTabletMetrics;
    friend class TTxUpdateLastReassign;
    friend class TTxShrinkPoolReply;
    friend class TTxShrinkPool;
    friend class TTxUpdateDomain;
    friend class TTxConfigureScaleRecommender;
    friend class TTxProcessBootQueue;
    friend class TTxUnlockTabletExecution;
    friend class TTxMonEvent_MoveData;

    friend class TDeleteTabletActor;

    friend struct TStoragePoolInfo;

    bool IsItPossibleToStartBalancer(EBalancerType balancerType);
    // balancerType is empty when the suppression is not about a specific type
    void LogBalancerNotStarted(const TString& balancerType, EBalancerSuppressReason reason);
    bool StartHiveBalancer(TBalancerSettings&& settings);
    THiveDrain* StartHiveDrain(TDrainTarget target, TDrainSettings settings);
    void StartPileDrain(TBridgePileInfo& pile);
    bool HasTabletsToDrain(TBridgePileId pileId) const;
    // marks for drain the piles that have tablets their placement does not allow there (anymore)
    void MarkPilesWithMisplacedTablets(NIceDb::TNiceDb& db);
    void OnBridgeTabletPlacementChanged(NKikimrConfig::THiveConfig::EBridgeTabletPlacement previous);
    void ProcessPileDrains();
    void StartHiveFill(TNodeId nodeId, const TActorId& initiator);
    bool StartHiveStorageBalancer(TStorageBalancerSettings settings);
    // starts a new reassign for every tablet in the list
    TSubActorId StartReassignActor(std::vector<TReassignOperation> operations, const TActorId& source, ui32 maxInFlight, TString description, std::unique_ptr<IReassignCallback> callback);
    // continues reassigns of tablets that were left in the middle of it (e.g. by a Hive restart)
    void ContinueInterruptedReassigns(std::vector<TReassignOperation> operations);
    NKikimrReassignTablets::TEvGetResponse GetReassignTabletsResult(TSubActorId id);
    void PruneReassignResults();
    void StartMoveDataActor(std::vector<TTabletId> tablets, const std::vector<TStorageGroupId>& groups, const TActorId& source, ui32 maxInFlight, TString description, std::unique_ptr<IMoveDataCallback> callback, bool fastFail);
    void CreateEvMonitoring(NMon::TEvRemoteHttpInfo::TPtr& ev, const TActorContext& ctx);
    NJson::TJsonValue GetBalancerProgressJson();
    ITransaction* CreateDeleteTablet(TEvHive::TEvDeleteTablet::TPtr& ev);
    ITransaction* CreateDeleteOwnerTablets(TEvHive::TEvDeleteOwnerTablets::TPtr& ev);
    ITransaction* CreateDeleteTabletResult(TEvTabletBase::TEvDeleteTabletResult::TPtr& ev);
    ITransaction* CreateCutTabletHistory(TEvHive::TEvCutTabletHistory::TPtr& ev);
    ITransaction* CreateBlockStorageResult(TEvTabletBase::TEvBlockBlobStorageResult::TPtr& ev);
    ITransaction* CreateRestartTablet(TFullTabletId tabletId);
    ITransaction* CreateRestartTablet(TFullTabletId tabletId, TNodeId preferredNodeId);
    ITransaction* CreateForceRestartTablet(TFullTabletId tabletId);
    ITransaction* CreateRestartTabletAfterBootUndelivered(TFullTabletId tabletId, ui64 bootAttemptId);
    ui64 TrackBootAttempt(TTabletInfo& tablet, const TActorId& local);
    void ClearBootAttempt(TTabletInfo& tablet);
    TTabletInfo* FindStartingBootAttempt(ui64 bootAttemptId);
    ITransaction* CreateInitScheme();
    ITransaction* CreateAdoptTablet(NKikimrHive::TEvAdoptTablet &rec, const TActorId &sender, const ui64 cookie);
    ITransaction* CreateCreateTablet(NKikimrHive::TEvCreateTablet rec, const TActorId& sender, const ui64 cookie);
    ITransaction* CreateLoadEverything();
    ITransaction* CreateRegisterNode(const TActorId& local, NKikimrLocal::TEvRegisterNode rec);
    ITransaction* CreateStatus(const TActorId& local, NKikimrLocal::TEvStatus rec);
    ITransaction* CreateUpdateTabletStatus(TTabletId tabletId,
                                           const TActorId &local,
                                           ui32 generation,
                                           TFollowerId followerId,
                                           TEvLocal::TEvTabletStatus::EStatus status,
                                           TEvTablet::TEvTabletDead::EReason reason);
    ITransaction* CreateBootTablet(TTabletId tabletId);
    ITransaction* CreateKillNode(TNodeId nodeId, const TActorId& local, EHiveEventReason reason, TString reasonDetails);
    struct TForcedReassignSnapshot {
        THashMap<ui32, NKikimrBlobStorage::TGroupMetrics::TGroupParameters> Groups;
        ui64 StoragePoolRefreshRevision = 0;
        bool Cancelled = false;
    };

    struct TForcedReassign {
        std::shared_ptr<const TForcedReassignSnapshot> Snapshot;
        NKikimrHive::TEvReassignTablet Request;
        TActorId Requester;
        bool NotifyOnRestart = false;
    };

    struct TEvApplyForcedReassign : TEventLocal<TEvApplyForcedReassign, TEvPrivate::EvApplyForcedReassign> {
        TForcedReassign Reassign;

        explicit TEvApplyForcedReassign(TForcedReassign reassign)
            : Reassign(std::move(reassign))
        {}
    };

    void EnqueueForcedReassign(TForcedReassign reassign);
    void Handle(TEvApplyForcedReassign::TPtr& ev);
    ITransaction* CreateUpdateTabletGroups(TTabletId tabletId, TVector<NKikimrBlobStorage::TGroupMetrics::TGroupParameters> groups = {});
    ITransaction* CreateUpdateTabletGroups(TForcedReassign reassign);
    ITransaction* CreateCheckTablets();
    ITransaction* CreateSyncTablets(const TActorId &local, NKikimrLocal::TEvSyncTablets& rec);
    ITransaction* CreateStopTablet(TTabletId tabletId, const TActorId& actorToNotify);
    ITransaction* CreateStopTabletByTenant(TTabletId tabletId);
    ITransaction* CreateResumeTablet(TTabletId tabletId, const TActorId& actorToNotify);
    ITransaction* CreateResumeTabletByTenant(TTabletId tabletId);
    ITransaction* CreateStartTablet(TFullTabletId tabletId, const TActorId& local, ui64 cookie, bool external = false);
    ITransaction* CreateUpdateTabletMetrics(TEvHive::TEvTabletMetrics::TPtr& ev);
    ITransaction* CreateReassignGroups(TTabletId tabletId, const TActorId& actorToNotify, const std::bitset<MAX_TABLET_CHANNELS>& channelProfileNewGroup, bool async);
    ITransaction* CreateReassignGroupsOnDecommit(ui32 groupId, std::unique_ptr<IEventHandle> reply);
    ITransaction* CreateLockTabletExecution(const NKikimrHive::TEvLockTabletExecution& rec, const TActorId& sender, const ui64 cookie);
    ITransaction* CreateUnlockTabletExecution(const NKikimrHive::TEvUnlockTabletExecution& rec, const TActorId& sender, const ui64 cookie);
    ITransaction* CreateUnlockTabletExecution(ui64 tabletId, ui64 seqNo, NKikimrHive::ELockLostReason reason);
    ITransaction* CreateRequestTabletSequence(TEvHive::TEvRequestTabletIdSequence::TPtr event);
    ITransaction* CreateResponseTabletSequence(TEvHive::TEvResponseTabletIdSequence::TPtr event);
    ITransaction* CreateDisconnectNode(THolder<TEvInterconnect::TEvNodeDisconnected> event);
    ITransaction* CreateProcessPendingOperations();
    ITransaction* CreateProcessBootQueue();
    ITransaction* CreateSeizeTablets(TEvHive::TEvSeizeTablets::TPtr event);
    ITransaction* CreateSeizeTabletsReply(TEvHive::TEvSeizeTabletsReply::TPtr event);
    ITransaction* CreateReleaseTablets(TEvHive::TEvReleaseTablets::TPtr event);
    ITransaction* CreateReleaseTabletsReply(TEvHive::TEvReleaseTabletsReply::TPtr event);
    ITransaction* CreateConfigureSubdomain(TEvHive::TEvConfigureHive::TPtr event);
    ITransaction* CreateSwitchDrainOn(TNodeId nodeId, TDrainSettings settings, const TActorId& initiator, ui64 seqNo = 0, ui64 cookie = 0);
    ITransaction* CreateSwitchDrainOff(TDrainTarget target, NKikimrProto::EReplyStatus status, ui32 movements);
    ITransaction* CreateTabletOwnersReply(TEvHive::TEvTabletOwnersReply::TPtr event);
    ITransaction* CreateRequestTabletOwners(TEvHive::TEvRequestTabletOwners::TPtr event);
    ITransaction* CreateUpdateTabletsObject(TEvHive::TEvUpdateTabletsObject::TPtr event);
    ITransaction* CreateUpdateDomain(TSubDomainKey subdomainKey, TEvHive::TEvUpdateDomain::TPtr event = {});
    ITransaction* CreateProcessUpdateFollowers();
    ITransaction* CreateGenerateTestData(uint64_t seed);
    ITransaction* CreateDeleteNode(TNodeId nodeId);
    ITransaction* CreateConfigureScaleRecommender(TEvHive::TEvConfigureScaleRecommender::TPtr event);
    ITransaction* CreateUpdatePiles();
    ITransaction* CreateSetDown(TEvHive::TEvSetDown::TPtr& event);
    ITransaction* CreateProcessTabletMetrics();
    ITransaction* CreateShrinkPool(TEvHive::TEvShrinkStoragePool::TPtr event, bool forward = false);
    ITransaction* CreateShrinkPoolReply(TEvHive::TEvShrinkStoragePoolReply::TPtr event, TActorId source, ui64 cookie);

public:
    TDomainsView DomainsView;

protected:
    TActorId BSControllerPipeClient;
    THashSet<ISubActor*> DirectForcedReassigns;
    TActorId RootHivePipeClient;
    TActorId ConsolePipeClient;
    struct TForwardedShrink {
        TEvHive::TEvShrinkStoragePool::TPtr Request;
        TActorId Pipe;
        ui32 Cookie;
    };
    THashMap<TString, TForwardedShrink> ForwardedShrinks;
    void ForwardShrinkToTenant(TEvHive::TEvShrinkStoragePool::TPtr ev);
    void RetryTenantShrinks(TDomainInfo& domain);
    TTabletId RootHiveId;
    TTabletId HiveId;
    ui64 HiveGeneration;
    TSubDomainKey RootDomainKey;
    TSubDomainKey PrimaryDomainKey;
    TString RootDomainName;
    TIntrusivePtr<NTabletPipe::TBoundedClientCacheConfig> PipeClientCacheConfig;
    THolder<NTabletPipe::IClientCache> PipeClientCache;
    TPipeTracker PipeTracker;
    NTabletPipe::TClientRetryPolicy PipeRetryPolicy;
    std::unordered_map<TNodeId, TNodeInfo> Nodes;
    std::unordered_map<TSegmentId, TIntrusiveList<TNodeInfo, TSegmentNodesTag>> NodeSegments;
    std::unordered_map<TTabletId, TLeaderTabletInfo> Tablets;
    struct TBootAttempt {
        TFullTabletId TabletId;
        TActorId Local;
    };
    std::unordered_map<ui64, TBootAttempt> BootAttempts;
    ui64 LastBootAttemptId = 0;
    std::unordered_map<TOwnerIdxType::TValueType, TTabletId> OwnerToTablet;
    std::unordered_map<TTabletCategoryId, TTabletCategoryInfo> TabletCategories;
    std::unordered_map<TTabletTypes::EType, TVector<i64>> TabletTypeAllowedMetrics;
    std::unordered_map<TTabletTypes::EType, TVector<i64>> TabletTypeAllowedMetricsDefaults; // built from CurrentConfig
    TNamedResourceRegistry NamedResourceRegistry; // configured from CurrentConfig
    size_t NextNamedResourceToCheck = 0; // round robin over named resources in balancer triggers
    std::unordered_map<TString, TStoragePoolInfo> StoragePools;
    THashMap<TStorageGroupId, TString> InactiveGroupPools;
    // A group can become inactive after a history removal executes and before it commits.
    THashMap<TStorageGroupId, size_t> PendingHistoryRemovals;
    ui64 NextShrinkConfirmationCookie = 0;
    THashMap<ui64, TString> ShrinkConfirmations;
    struct TStoragePoolRequest {
        TVector<TString> Pools;
        ui64 BackupPileRevision = 0;
        ui64 ReplyRevision = 0;
    };
    std::unordered_map<ui64, TStoragePoolRequest> StoragePoolRequests;
    ui64 StoragePoolRefreshRevision = 0;
    ui64 BackupPileRevision = 0;
    std::unordered_map<TSubDomainKey, TDomainInfo> Domains;
    std::unordered_set<TOwnerId> BlockedOwners;
    ui32 ConfigurationGeneration = 0;
    ui64 TabletsTotal = 0;
    ui64 TabletsAlive = 0;
    TObjectDistributions ObjectDistributions;
    double StorageScatter = 0;
    std::set<TTabletTypes::EType> SeenTabletTypes;
    std::unordered_map<TBridgePileId, TBridgePileInfo> BridgePiles;

    bool AreWeRootHive() const { return RootHiveId == HiveId; }
    bool AreWeSubDomainHive() const { return RootHiveId != HiveId; }
    std::optional<TActorId> GetPipeToTenantHive(TDomainInfo* domain);
    std::optional<TActorId> GetPipeToTenantHive(const TNodeInfo* node);

    struct TAggregateMetrics {
        TMetrics Metrics;
        ui64 Counter = 0;

        void IncreaseCount(ui64 value = 1) {
            Counter += value;
        }

        void DecreaseCount() {
            Y_ABORT_UNLESS(Counter > 0);
            --Counter;
        }

        void AggregateDiff(const TMetrics& before, const TMetrics& after, const TTabletInfo* tablet) {
            AggregateMetricsDiff(Metrics, before, after, tablet);
        }

        TMetrics GetAverage() const {
            TMetrics metrics;
            if (Counter > 0) {
                metrics = Metrics;
                DivideMetrics(metrics, Counter);
            }
            return metrics;
        }
    };

    std::unordered_map<TFullObjectId, TAggregateMetrics> ObjectToTabletMetrics;
    std::unordered_map<TTabletTypes::EType, TAggregateMetrics> TabletTypeToTabletMetrics;

    TBootQueue BootQueue;
    bool ProcessWaitQueueScheduled = false;
    bool ProcessBootQueueScheduled = false;
    bool ProcessPileDrainsScheduled = false;
    bool ProcessBootQueuePostponed = false;
    TInstant LastConnect;
    TInstant ProcessBootQueuePostponedUntil;
    TDuration MaxTimeBetweenConnects;
    bool WarmUp;
    ui64 ExpectedNodes;
    ui64 AliveNodes = 0;

    THashMap<ui32, TEvInterconnect::TNodeInfo> NodesInfo;
    TTabletCountersBase* TabletCounters;
    TAutoPtr<TTabletCountersBase> TabletCountersPtr;
    std::unordered_set<TNodeId> BalancerNodes; // all nodes, affected by running balancers
    EBalancerType LastBalancerTrigger = EBalancerType::Manual;
    ui32 NextBalancerRunId = 0; // stamps the tablets a balancer run counted, see TTabletInfo::BalancerRunId
    // last "balancer not started" line written at INFO, repeats of it go to DEBUG
    std::optional<std::pair<TString, EBalancerSuppressReason>> LastBalancerSuppression;
    std::array<TBalancerStats, EBalancerTypeSize> BalancerStats;
    // group of the per-node counters (service tablets, type=HIVE, subgroup peer_node_id per node), see TNodeInfo::TCounters; present while CountersExportMode is at least HIVE_PER_NODE_COUNTERS.
    TIntrusivePtr<::NMonitoring::TDynamicCounters> PerNodeCountersGroup;
    // Balancing counters (service tablets, type=HIVE), present while CountersExportMode is at least PER_RESOURCE_COUNTERS.
    // Dynamic rather than tablet counters, which are exported in every mode; expiring, so releasing this struct removes them.
    struct TBalanceCounters {
        using TCounterPtr = ::NMonitoring::TDynamicCounters::TCounterPtr;

        // Per NMetrics::EResource, from the stats the scatter balancer is triggered on, in percent.
        // Usages count only what tablets report (no TotalResourceUsage from Local); Cpu/Mem/Net usages below
        // MinNodeUsageToBalance are raised to it. UsageMin/UsageMax of Counter are the number of tablets: every node's
        // Counter maximum is MaxResourceCounter (1e8 by default), so the percent would round to 0.
        // Scatter = (UsageMax - UsageMin) / UsageMax; a Counter scatter of one tablet is set to 0.
        struct TResourceCounters {
            TCounterPtr Scatter;
            TCounterPtr UsageMin;
            TCounterPtr UsageMax;
        };
        std::array<TResourceCounters, NMetrics::EResource::Counter + 1> ByResource;
        // Alive nodes at least MaxNodeUsageToKick (TNodeInfo::IsOverloaded), what gates the emergency balancer.
        TCounterPtr NodesOverloaded;

        // Derivative, per EBalancerType; null for Storage, which TStorageBalancer runs with its own counters.
        // TabletsMoved also counts drain and fill moves, counted by DrainExecuted and FillExecuted:
        // TabletsMoved = sum of TabletsMoved<Type> + DrainExecuted + FillExecuted.
        std::array<TCounterPtr, EBalancerTypeSize> BalancerExecuted;
        std::array<TCounterPtr, EBalancerTypeSize> BalancerFailed;
        std::array<TCounterPtr, EBalancerTypeSize> TabletsMoved;

        explicit TBalanceCounters(const TIntrusivePtr<::NMonitoring::TDynamicCounters>& group);
    };
    std::unique_ptr<TBalanceCounters> BalanceCounters;
    NKikimrHive::EMigrationState MigrationState = NKikimrHive::EMigrationState::MIGRATION_UNKNOWN;
    i32 MigrationProgress = 0;
    std::unordered_set<TTabletId> DeletedTabletsAwaitingParentRelease;
    NKikimrHive::TEvSeizeTablets MigrationFilter;
    TBridgeInfo::TPtr BridgeInfo;

    TActorId ResponsivenessActorID;
    TTabletResponsivenessPinger *ResponsivenessPinger;
    // remove after upgrade to sub hives
    ui64 NextTabletId = 0x10000;
    /////////////////////////////////////
    bool RequestingSequenceNow = false;
    size_t RequestingSequenceIndex = 0;
    bool ProcessTabletBalancerScheduled = false;
    bool ProcessTabletBalancerPostponed = false;
    bool ProcessPendingOperationsScheduled = false;
    bool LogTabletMovesScheduled = false;
    bool ProcessStorageBalancerScheduled = false;
    bool ProcessFollowerUpdatesScheduled = false;
    bool ProcessTabletMetricsScheduled = false;
    TResourceRawValues TotalRawResourceValues = {};
    TResourceNormalizedValues TotalNormalizedResourceValues = {};
    TInstant LastResourceChangeReaction;
    void ReactToResourceChange();

    struct TLoadSideEffects : TSideEffects {
        bool WaitQueueRequested = false;
        bool ResourceReactionRequested = false;
        bool LocalSettingsChanged = false;
    };
    // Set only while executing a load attempt so shared helpers can defer notifications.
    TLoadSideEffects* LoadSideEffects = nullptr;
    //TDuration ResourceChangeReactionPeriod = TDuration::Seconds(10);
    TVector<ISubActor*> SubActors;
    TResourceProfilesPtr ResourceProfiles;
    NKikimrLocal::TLocalConfig LocalConfig;
    bool ReadyForConnections = false; // is Hive ready for incoming connections?
    ui64 NextTabletUnlockSeqNo = 1; // sequence number for unlock events
    bool SpreadNeighbours = true; // spread tablets of the same object across cluster
    TSequenceGenerator Sequencer;
    TOwnershipKeeper Keeper;
    TEventPriorityQueue<THive> EventQueue{*this};
    ui64 OperationsLogIndex = 0;
    std::vector<TActorId> ActorsWaitingToMoveTablets;
    std::queue<TNodePing> NodePingQueue;
    std::unordered_set<TNodeId> NodePingsInProgress;
    TFollowerUpdates PendingFollowerUpdates;
    std::queue<TTabletId> StopTenantTabletsQueue;
    std::queue<TTabletId> ResumeTenantTabletsQueue;
    bool NotEnoughResources = false;
    std::queue<TFullTabletId> ProcessTabletMetricsQueue;
    ui64 LastMetricsRevision = 0;

    struct TPendingCreateTablet {
        NKikimrHive::TEvCreateTablet CreateTablet;
        TActorId Sender;
        ui64 Cookie;
    };

    std::unordered_map<TOwnerIdxType::TValueType, TVector<TPendingCreateTablet>> PendingCreateTablets;
    void RetryPendingCreates(const TOwnerIdxType::TValueType& owner, TCompleteNotifications& notifications);
    void RejectPendingCreates(const TOwnerIdxType::TValueType& owner, NKikimrProto::EReplyStatus status, TCompleteNotifications& notifications);
    std::deque<THolder<IEventHandle>> PendingOperations;

    ui64 UpdateTabletMetricsInProgress = 0;
    static constexpr ui64 MAX_UPDATE_TABLET_METRICS_IN_PROGRESS = 10000; // 10K
    i64 DeleteTabletInProgress = 0;
    std::queue<TTabletId> DeleteTabletQueue;

    TString BootStateBooting = "Booting";
    TString BootStateStarting = "Starting";
    TString BootStateRunning = "Running";
    TString BootStateTooManyStarting = "Too many tablets starting";
    TString BootStateLeaderNotRunning = "Leader not running";
    TString BootStateAllNodesAreDead = "All nodes are dead";
    TString BootStateAllNodesAreDeadOrDown = "All nodes are dead or down";
    TString BootStateNoNodesAllowedToRun = "No nodes allowed to run";
    TString BootStateNotEnoughDatacenters = "Not enough datacenters";
    TString BootStateNotEnoughResources = "Not enough resources";
    TString BootStateNodesLocationUnknown = "Nodes location unknown";
    TString BootStateWeFilledAllAvailableNodes = "All available nodes are already filled with someone from our family";

    NKikimrConfig::THiveConfig ClusterConfig;
    NKikimrConfig::THiveConfig DatabaseConfig;
    TDuration NodeBrokerEpoch;
    std::unordered_map<TTabletTypes::EType, NKikimrConfig::THiveTabletLimit> TabletLimit; // built from CurrentConfig
    std::unordered_map<TTabletTypes::EType, NKikimrHive::TDataCentersPreference> DefaultDataCentersPreference;
    std::unordered_map<TDataCenterId, TDataCenterInfo> DataCenters;
    std::unordered_set<TNodeId> ConnectedNodes;
    TString LastReassignStatus;
    ui32 ReassignsRunning = 0;
    struct TReassignResult {
        TSubActorId Id;
        TInstant ExpiresAt;
        NKikimrReassignTablets::TEvGetResponse Record;
    };
    std::deque<TReassignResult> ReassignResults;
    TRequests Requests;

    // normalized to be sorted list of unique values
    std::vector<TTabletTypes::EType> BalancerIgnoreTabletTypes; // built from CurrentConfig
    std::vector<TTabletTypes::EType> CutHistoryDenyList; // built from CurrentConfig
    std::vector<TTabletTypes::EType> CutHistoryAllowList; // built from CurrentConfig

    struct TTabletMoveInfo {
        TInstant Timestamp;
        TFullTabletId Tablet;
        TNodeId From;
        TNodeId To;
        double Priority;
        TTabletTypes::EType TabletType;


        TTabletMoveInfo(TInstant timestamp, const TTabletInfo& tablet, TNodeId from, TNodeId to);

        TString ToHTML() const;

        std::weak_ordering operator<=>(const TTabletMoveInfo& other) const;
    };

    TStaticRingBuffer<TTabletMoveInfo, 5> TabletMoveHistory;

    // last events across all nodes, per-node history lives in TNodeInfo::EventHistory
    static constexpr size_t RECENT_NODE_EVENTS_SIZE = 256;
    TStaticRingBuffer<TRecentNodeEvent, RECENT_NODE_EVENTS_SIZE> RecentNodeEvents;
    // tablet events are far more frequent than node events, so they live in a separate, larger ring
    static constexpr size_t RECENT_TABLET_EVENTS_SIZE = 1024;
    TStaticRingBuffer<TRecentTabletEvent, RECENT_TABLET_EVENTS_SIZE> RecentTabletEvents;
    std::vector<TTabletMoveInfo> TabletMoveSamplesForLog; // stores (at most) MOVE_SAMPLES_PER_LOG_ENTRY highest priority moves in a heap
    static constexpr size_t MOVE_SAMPLES_PER_LOG_ENTRY = 10;
    std::unordered_map<TTabletTypes::EType, ui64> TabletMovesByTypeForLog;
    TInstant LogTabletMovesSchedulingTime;


    // to be removed later
    bool TabletOwnersSynced = false;
    // to be removed later

    void OnActivateExecutor(const TActorContext& ctx) override;
    void DefaultSignalTabletActive(const TActorContext& ctx) override;
    void OnDetach(const TActorContext&) override;
    void OnTabletDead(TEvTablet::TEvTabletDead::TPtr &ev, const TActorContext&) override;
    bool OnRenderAppHtmlPage(NMon::TEvRemoteHttpInfo::TPtr ev, const TActorContext&) override;

    bool ReassignChannelsEnabled() const override {
        return true;
    }

    void BuildLocalConfig();
    void BuildCurrentConfig();
    void Cleanup();
    void MaybeLoadEverything();

    void Handle(TEvHive::TEvCreateTablet::TPtr&);
    void Handle(TEvHive::TEvAdoptTablet::TPtr&);
    void Handle(TEvHive::TEvStopTablet::TPtr&);
    void Handle(TEvHive::TEvBootTablet::TPtr&);
    void Handle(TEvLocal::TEvStatus::TPtr&);
    void Handle(TEvLocal::TEvTabletStatus::TPtr&);
    void Handle(TEvLocal::TEvRegisterNode::TPtr&);
    void Handle(TEvBlobStorage::TEvControllerSelectGroupsResult::TPtr&);
    void Handle(TEvTabletPipe::TEvClientConnected::TPtr&);
    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr&);
    void Handle(TEvTabletPipe::TEvServerConnected::TPtr&);
    void Handle(TEvTabletPipe::TEvServerDisconnected::TPtr&);
    void Handle(TEvInterconnect::TEvNodeConnected::TPtr&);
    void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr&);
    void Handle(TEvInterconnect::TEvNodeInfo::TPtr&);
    void Handle(TEvInterconnect::TEvNodesInfo::TPtr&);
    void Handle(TEvents::TEvUndelivered::TPtr&);
    void Handle(TEvHive::TEvTabletMetrics::TPtr&);
    void Handle(TEvHive::TEvReassignTablet::TPtr&);
    bool HasBackupPile() const;
    bool RequiresForcedReassignValidation(const TLeaderTabletInfo& tablet) const;
    void StartForcedReassign(TLeaderTabletInfo& tablet, TEvHive::TEvReassignTablet::TPtr& ev);
    void CancelForcedReassigns(TLeaderTabletInfo& tablet, TSideEffects& sideEffects);
    void Handle(TEvReassignTablets::TEvCreateRequest::TPtr&);
    void Handle(TEvReassignTablets::TEvCancelRequest::TPtr&);
    void Handle(TEvReassignTablets::TEvGetRequest::TPtr&);
    void Handle(TEvHive::TEvInitiateBlockStorage::TPtr&);
    void Handle(TEvLocal::TEvSyncTablets::TPtr&);
    void Handle(TEvTabletBase::TEvBlockBlobStorageResult::TPtr&);
    void Handle(TEvTabletBase::TEvDeleteTabletResult::TPtr&);
    void Handle(TEvHive::TEvDeleteTablet::TPtr&);
    void Handle(TEvHive::TEvDeleteOwnerTablets::TPtr&);
    void Handle(TEvHive::TEvRequestHiveInfo::TPtr&);
    void Handle(TEvHive::TEvLookupTablet::TPtr&);
    void Handle(TEvHive::TEvLookupChannelInfo::TPtr&);
    void Handle(TEvHive::TEvCutTabletHistory::TPtr&);
    void Handle(TEvHive::TEvDrainNode::TPtr&);
    void Handle(TEvHive::TEvFillNode::TPtr&);
    void Handle(TEvHive::TEvInitiateDeleteStorage::TPtr&);
    void Handle(TEvHive::TEvGetTabletStorageInfo::TPtr&);
    void Handle(TEvHive::TEvLockTabletExecution::TPtr&);
    void Handle(TEvHive::TEvUnlockTabletExecution::TPtr&);
    void Handle(TEvHive::TEvInitiateTabletExternalBoot::TPtr&);
    void Handle(TEvHive::TEvRequestHiveDomainStats::TPtr&);
    void Handle(TEvHive::TEvRequestHiveNodeStats::TPtr&);
    void Handle(TEvHive::TEvRequestHiveStorageStats::TPtr&);
    void Handle(TEvHive::TEvResponseHiveStorageStats::TPtr& ev);
    void Handle(TEvPrivate::TEvRetryShrinkConfirmation::TPtr& ev);
    void RequestShrinkConfirmation(TStoragePoolInfo& pool);
    void ResumeShrinkAfterRejection(TStoragePoolInfo& pool);
    void Handle(TEvHive::TEvInvalidateStoragePools::TPtr&);
    void Handle(TEvHive::TEvReassignOnDecommitGroup::TPtr&);
    void Handle(TEvHive::TEvRequestTabletIdSequence::TPtr&);
    void Handle(TEvHive::TEvResponseTabletIdSequence::TPtr&);
    void Handle(TEvHive::TEvSeizeTablets::TPtr&);
    void Handle(TEvHive::TEvSeizeTabletsReply::TPtr&);
    void Handle(TEvHive::TEvReleaseTablets::TPtr&);
    void Handle(TEvHive::TEvReleaseTabletsReply::TPtr&);
    void Handle(TEvSubDomain::TEvConfigure::TPtr&);
    void Handle(TEvHive::TEvConfigureHive::TPtr& ev);
    void Handle(TEvHive::TEvInitMigration::TPtr&);
    void Handle(TEvHive::TEvQueryMigration::TPtr&);
    void Handle(TEvPrivate::TEvKickTablet::TPtr&);
    void Handle(TEvPrivate::TEvBootTablets::TPtr&);
    void Handle(TEvPrivate::TEvCheckTabletNodeAlive::TPtr&);
    void HandleInit(TEvPrivate::TEvProcessBootQueue::TPtr&);
    void Handle(TEvPrivate::TEvProcessBootQueue::TPtr&);
    void Handle(TEvPrivate::TEvProcessPileDrains::TPtr&);
    void HandleInit(TEvPrivate::TEvProcessPileDrains::TPtr&);
    void Handle(TEvPrivate::TEvPostponeProcessBootQueue::TPtr&);
    void Handle(TEvPrivate::TEvProcessDisconnectNode::TPtr&);
    void HandleInit(TEvPrivate::TEvProcessTabletBalancer::TPtr&);
    void Handle(TEvPrivate::TEvProcessTabletBalancer::TPtr&);
    void Handle(TEvPrivate::TEvUnlockTabletReconnectTimeout::TPtr&);
    void Handle(TEvPrivate::TEvProcessPendingOperations::TPtr&);
    void Handle(TEvPrivate::TEvBalancerOut::TPtr&);
    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev);
    void Handle(NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr& ev);
    void Handle(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse::TPtr& ev);
    void Handle(NSysView::TEvSysView::TEvGetTabletIdsRequest::TPtr& ev);
    void Handle(NSysView::TEvSysView::TEvGetTabletsRequest::TPtr& ev);
    void Handle(TEvHive::TEvRequestTabletOwners::TPtr& ev);
    void Handle(TEvHive::TEvTabletOwnersReply::TPtr& ev);
    void Handle(TEvHive::TEvUpdateTabletsObject::TPtr& ev);
    void Handle(TEvPrivate::TEvRefreshStorageInfo::TPtr& ev);
    void Handle(TEvPrivate::TEvLogTabletMoves::TPtr& ev);
    void Handle(TEvPrivate::TEvStartStorageBalancer::TPtr& ev);
    void Handle(TEvPrivate::TEvProcessStorageBalancer::TPtr& ev);
    void Handle(TEvPrivate::TEvProcessIncomingEvent::TPtr& ev);
    void Handle(TEvHive::TEvUpdateDomain::TPtr& ev);
    void Handle(TEvPrivate::TEvDeleteNode::TPtr& ev);
    void Handle(TEvHive::TEvRequestTabletDistribution::TPtr& ev);
    void HandleInit(TEvPrivate::TEvUpdateDataCenterFollowers::TPtr& ev);
    void Handle(TEvPrivate::TEvUpdateDataCenterFollowers::TPtr& ev);
    void Handle(TEvHive::TEvRequestScaleRecommendation::TPtr& ev);
    void Handle(TEvPrivate::TEvGenerateTestData::TPtr& ev);
    void Handle(TEvPrivate::TEvRefreshScaleRecommendation::TPtr& ev);
    void Handle(TEvHive::TEvConfigureScaleRecommender::TPtr& ev);
    void Handle(TEvPrivate::TEvUpdateFollowers::TPtr& ev);
    void Handle(TEvNodeWardenStorageConfig::TPtr& ev);
    void HandleInit(TEvNodeWardenStorageConfig::TPtr& ev);
    void Handle(TEvPrivate::TEvUpdateBalanceCounters::TPtr& ev);
    void Handle(TEvHive::TEvRequestDrainInfo::TPtr& ev);
    void Handle(TEvHive::TEvSetDown::TPtr& ev);
    void Handle(TEvPrivate::TEvProcessTabletMetrics::TPtr& ev);
    void Handle(TEvHive::TEvShrinkStoragePool::TPtr& ev);
    void Handle(TEvHive::TEvShrinkStoragePoolReply::TPtr& ev);
    void Handle(TEvPrivate::TEvReassignInactiveGroupsComplete::TPtr& ev);
    void Handle(TEvPrivate::TEvMoveDataComplete::TPtr& ev);
    void Handle(TEvHive::TEvShrinkStoragePoolDone::TPtr& ev);
    void Handle(TEvPrivate::TEvLogHangingRequests::TPtr& ev);

protected:
    void RestartPipeTx(ui64 tabletId);
    bool TryToDeleteNode(TNodeInfo* node);

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::HIVE_ACTOR;
    }

    THive(TTabletStorageInfo *info, const TActorId &tablet);

protected:
    STATEFN(StateInit);
    STATEFN(StateWork);

    void SendToBSControllerPipe(TEvBlobStorage::TEvControllerSelectGroups* request);
    void SendToRootHivePipe(IEventBase* payload, bool track);
    TActorId GetOrCreatePipe(TActorId& client, ui64 tabletId);
    void RestartBSControllerPipe();
    void RestartRootHivePipe();

    struct TNoNodeFound {};
    struct TTooManyTabletsStarting {};
    struct TNotEnoughResources {};
    using TBestNodeResult = std::variant<TNodeInfo*, TNoNodeFound, TTooManyTabletsStarting, TNotEnoughResources>;

    // TargetNodeFilter restricts the scan after preferred and suggested nodes are checked.
    TBestNodeResult FindBestNode(const TTabletInfo& tablet, const TFindBestNodeOptions& options = {});

    struct TSelectedNode {
        double Usage;
        TNodeInfo* Node;

        TSelectedNode(double usage, TNodeInfo* node)
            : Usage(usage)
            , Node(node)
        {}

        bool operator <(const TSelectedNode& b) const {
            return Usage < b.Usage;
        }
    };

    template <NKikimrConfig::THiveConfig::EHiveNodeSelectStrategy Strategy>
    TNodeInfo* SelectNode(const std::vector<TSelectedNode>& selectedNodes);
    TVector<TSelectedNode> SelectMaxPriorityNodes(TVector<TSelectedNode> selectedNodes, const TTabletInfo& tablet, TDataCenterPriority& dcPriority) const;

public:
    void AssignTabletGroups(TLeaderTabletInfo& tablet);
    TNodeInfo& GetNode(TNodeId nodeId);
    TNodeInfo* FindNode(TNodeId nodeId);
    TLeaderTabletInfo& GetTablet(TTabletId tabletId);
    TLeaderTabletInfo* FindTablet(TTabletId tabletId);
    TLeaderTabletInfo* FindTabletEvenInDeleting(TTabletId tabletId); // find tablets, even deleting ones
    TTabletInfo& GetTablet(TTabletId tabletId, TFollowerId followerId);
    TTabletInfo* FindTablet(TTabletId tabletId, TFollowerId followerId);
    TTabletInfo* FindTablet(const TFullTabletId& tabletId) { return FindTablet(tabletId.first, tabletId.second); }
    TTabletInfo* FindTabletEvenInDeleting(TTabletId tabletId, TFollowerId followerId);
    TStoragePoolInfo& GetStoragePool(const TString& name);
    TStoragePoolInfo* FindStoragePool(const TString& name);
    TDomainInfo* FindDomain(TSubDomainKey key);
    const TDomainInfo* FindDomain(TSubDomainKey key) const;
    const TNodeLocation& GetNodeLocation(TNodeId nodeId) const;
    void DeleteTablet(TTabletId tabletId);
    void DeleteNode(TNodeId nodeId);
    TVector<TNodeId> GetNodesForWhiteboardBroadcast(size_t maxNodesToReturn = 3);
    void ReportTabletStateToWhiteboard(const TLeaderTabletInfo& tablet, NKikimrWhiteboard::TTabletStateInfo::ETabletState state);
    void ReportStoppedToWhiteboard(const TLeaderTabletInfo& tablet);
    void ReportDeletedToWhiteboard(const TLeaderTabletInfo& tablet);
    TTabletCategoryInfo& GetTabletCategory(TTabletCategoryId tabletCategoryId);
    void KillNode(TNodeId nodeId, const TActorId& local, EHiveEventReason reason, TString reasonDetails = {});
    void AddToBootQueue(TTabletInfo* tablet, TNodeId node = 0);
    void UpdateDomainTabletsTotal(const TSubDomainKey& objectDomain, i64 tabletsTotalDiff);
    void UpdateDomainTabletsAlive(const TSubDomainKey& objectDomain, i64 tabletsAliveDiff, const TSubDomainKey& tabletNodeDomain);
    void SetCounterTabletsTotal(ui64 tabletsTotal);
    void UpdateCounterTabletsTotal(i64 tabletsTotalDiff);
    void UpdateCounterTabletsAlive(i64 tabletsAliveDiff);
    void UpdateCounterBootQueueSize(ui64 bootQueueSize);
    void UpdateCounterEventQueueSize(i64 eventQueueSizeDiff);
    void UpdateCounterNodesConnected(i64 nodesConnectedDiff);
    void UpdateCounterTabletsStarting(i64 tabletsStartingDiff);
    void UpdateCounterPingQueueSize();
    void UpdateCounterTabletChannelHistorySize();
    void UpdateCounterNodesDown(i64 nodesDownDiff);
    void UpdateCounterNodesFrozen(i64 nodesFrozenDiff);
    void UpdateCounterDeleteTabletQueueSize();
    void UpdateCounterTabletsDeleting();
    void UpdateCounterTabletsReassigning(i64 tabletsReassigningDiff);
    void UpdateCounterShrinkRemainingHistory();
    void UpdateShrinkMoveDataCounters(i64 inFlightDiff, i64 queuedDiff);
    void OnShrinkMoveDataSent();
    void OnShrinkMoveDataAnswered();
    void OnShrinkMoveDataRetried();
    // details are appended to the "from=X to=Y" of the Moved event
    void RecordTabletMove(TInstant timestamp, const TTabletInfo& tablet, const TNodeInfo& from, const TNodeInfo& to, EHiveEventReason reason, TString details = {});
    // details is the variable part of the description, reason covers the constant part
    void RecordNodeEvent(TNodeInfo& node, EHiveEventType type, EHiveEventReason reason, TString details = {});
    // skipIfRepeated drops the event when the tablet's last event has the same type, reason and details
    void RecordTabletEvent(const TTabletInfo& tablet, EHiveEventType type, EHiveEventReason reason, TString details = {}, bool skipIfRepeated = false);
    void RecordTabletBootFailure(const TTabletInfo& tablet, EHiveEventReason reason, TString details = {});
    bool DomainHasNodes(const TSubDomainKey &domainKey) const;
    void ProcessBootQueue();
    void ProcessWaitQueue();
    void PostponeProcessBootQueue(TDuration after);
    void ProcessPendingOperations();
    void ProcessTabletBalancer();
    void ProcessStorageBalancer();
    const TVector<i64>& GetTabletTypeAllowedMetricIds(TTabletTypes::EType type) const;
    static const TVector<i64>& GetDefaultAllowedMetricIdsForType(TTabletTypes::EType type);
    static bool IsValidMetrics(const TMetrics& metrics);
    static bool IsValidMetricsCPU(const TMetrics& metrics);
    static bool IsValidMetricsMemory(const TMetrics& metrics);
    static bool IsValidMetricsNetwork(const TMetrics& metrics);
    void UpdateTotalResourceValues(
            const TNodeInfo* node,
            const TTabletInfo* tablet,
            const TMetrics& before,
            const TMetrics& after,
            NKikimr::NHive::TResourceRawValues deltaRaw,
            NKikimr::NHive::TResourceNormalizedValues deltaNormalized);
    void ResetTotalResourceValues();
    void FillTabletInfo(NKikimrHive::TEvResponseHiveInfo& response, ui64 tabletId, const TLeaderTabletInfo* info, const NKikimrHive::TEvRequestHiveInfo& req);
    void ExecuteStartTablet(TFullTabletId tabletId, const TActorId& local);
    ui32 GetDataCenters();
    void AddRegisteredDataCentersNode(TDataCenterId dataCenterId, TNodeId nodeId);
    void RemoveRegisteredDataCentersNode(TDataCenterId dataCenterId, TNodeId nodeId);
    void QueuePing(TNodePing ping);
    void SendPing(const TNodePing& nodePing);
    void FillLocalSettings(NKikimrLocal::THiveSettings* settings) const;
    bool ExportPerResourceCounters() const {
        return CurrentConfig.GetCountersExportMode() >= NKikimrConfig::THiveConfig::COUNTERS_EXPORT_MODE_PER_RESOURCE_COUNTERS;
    }
    bool ExportHivePerNodeCounters() const {
        return CurrentConfig.GetCountersExportMode() >= NKikimrConfig::THiveConfig::COUNTERS_EXPORT_MODE_HIVE_PER_NODE_COUNTERS;
    }
    // Call when the HiveConfig settings relevant to Local change.
    void UpdateLocalSettings();
    void RemoveFromPingInProgress(TNodeId node);
    void ProcessNodePingQueue();
    void SendReconnect(const TActorId& local);
    static THolder<TGroupFilter> BuildGroupParametersForChannel(const TLeaderTabletInfo& tablet, ui32 channelId);
    void KickTablet(const TTabletInfo& tablet);
    void StopTablet(const TActorId& local, const TTabletInfo& tablet);
    void StopTablet(const TActorId& local, TFullTabletId tabletId);
    void ExecuteProcessBootQueue(NIceDb::TNiceDb& db, TSideEffects& sideEffects);
    void CreateTabletFollowers(TLeaderTabletInfo& tablet, NIceDb::TNiceDb& db, TSideEffects& sideEffects);
    TDuration GetBalancerCooldown(EBalancerType balancerType) const;
    void UpdateObjectCount(const TLeaderTabletInfo& tablet, const TNodeInfo& node, i64 diff);
    ui64 GetObjectImbalance(TFullObjectId object);
    void BlockStorageForDelete(TTabletId tabletId, TSideEffects& sideEffects);
    void ProcessPendingStopTablet();
    void ProcessPendingResumeTablet();
    bool IsPrimaryPile(TBridgePileId pile) const; // NOTE: this counts promoted pile as primary
    TBridgePileInfo& GetPile(TBridgePileId pileId);
    const TBridgeInfo::TPile* FindBackupPile(TBridgePileId pileId, ui64 addedGeneration) const;
    const TBridgePileInfo* FindPile(TBridgePileId pileId) const;
    void UpdatePiles();

    ui32 GetEventPriority(IEventHandle* ev);
    void PushProcessIncomingEvent();
    void ProcessEvent(std::unique_ptr<NActors::IEventHandle> event);

    TTabletMetricsAggregates DefaultResourceMetricsAggregates;
    ui64 MetricsWindowSize = TDuration::Minutes(1).MilliSeconds();
    const TTabletMetricsAggregates& GetDefaultResourceMetricsAggregates() const;
    ui64 AllocateMetricsRevision() {
        const ui64 revision = ++LastMetricsRevision;
        Y_ABORT_UNLESS(revision != 0);
        return revision;
    }
    bool CheckForForwardTabletRequest(TTabletId tabletId, NKikimrHive::TForwardRequest& forwardRequest);
    TSubDomainKey GetRootDomainKey() const;
    TString GetLogPrefix() const;

    double GetResourceOvercommitment() const {
        return CurrentConfig.GetResourceOvercommitment();
    }

    TDuration GetTabletKickCooldownPeriod() const {
        return TDuration::Seconds(CurrentConfig.GetTabletKickCooldownPeriod());
    }

    TDuration GetResourceChangeReactionPeriod() const {
        return TDuration::Seconds(CurrentConfig.GetResourceChangeReactionPeriod());
    }

    TDuration GetMinPeriodBetweenBalance() const {
        return TDuration::Seconds(CurrentConfig.GetMinPeriodBetweenBalance());
    }

    TDuration GetMinPeriodBetweenEmergencyBalance() const {
        return TDuration::Seconds(CurrentConfig.GetMinPeriodBetweenEmergencyBalance());
    }

    TDuration GetMinPeriodBetweenReassign() const {
        return TDuration::Seconds(CurrentConfig.GetMinPeriodBetweenReassign());
    }

    TDuration GetTabletRestartWatchPeriod() const {
        return TDuration::Seconds(CurrentConfig.GetTabletRestartWatchPeriod());
    }

    TDuration GetNodeRestartWatchPeriod() const {
        return TDuration::Seconds(CurrentConfig.GetNodeRestartWatchPeriod());
    }

    TDuration GetNodeDeletePeriod() const {
        if (CurrentConfig.HasNodeDeletePeriod()) {
            return TDuration::Seconds(CurrentConfig.GetNodeDeletePeriod());
        } else {
            return NodeBrokerEpoch;
        }
    }

    ui64 GetDrainInflight() const {
        return CurrentConfig.GetDrainInflight();
    }

    ui64 GetBalancerInflight() const {
        return CurrentConfig.GetBalancerInflight();
    }

    ui64 GetEmergencyBalancerInflight() const {
        return CurrentConfig.GetEmergencyBalancerInflight();
    }

    ui64 GetMaxBootBatchSize() const {
        return CurrentConfig.GetMaxBootBatchSize();
    }

    TResourceNormalizedValues GetMinScatterToBalance() const {
        TResourceNormalizedValues minScatter;
        std::get<NMetrics::EResource::CPU>(minScatter) = CurrentConfig.GetMinCPUScatterToBalance();
        std::get<NMetrics::EResource::Memory>(minScatter) = CurrentConfig.GetMinMemoryScatterToBalance();
        std::get<NMetrics::EResource::Network>(minScatter) = CurrentConfig.GetMinNetworkScatterToBalance();
        std::get<NMetrics::EResource::Counter>(minScatter) = CurrentConfig.GetMinCounterScatterToBalance();

        if (CurrentConfig.HasMinScatterToBalance()) {
            if (!CurrentConfig.HasMinCPUScatterToBalance()) {
                std::get<NMetrics::EResource::CPU>(minScatter) = CurrentConfig.GetMinScatterToBalance();
            }
            if (!CurrentConfig.HasMinNetworkScatterToBalance()) {
                std::get<NMetrics::EResource::Network>(minScatter) = CurrentConfig.GetMinScatterToBalance();
            }
            if (!CurrentConfig.HasMinMemoryScatterToBalance()) {
                std::get<NMetrics::EResource::Memory>(minScatter) = CurrentConfig.GetMinScatterToBalance();
            }
        }

        return minScatter;
    }

    double GetMaxNodeUsageToKick() const {
        return CurrentConfig.GetMaxNodeUsageToKick();
    }

    TResourceNormalizedValues GetMinNodeUsageToBalance() const {
        // MinNodeUsageToBalance is needed so that small fluctuations in metrics do not cause scatter
        // when cluster load is low. Counter does not fluctuate, so it does not need it.
        double minUsageToBalance = CurrentConfig.GetMinNodeUsageToBalance();
        TResourceNormalizedValues minValuesToBalance;
        std::get<NMetrics::EResource::CPU>(minValuesToBalance) = minUsageToBalance;
        std::get<NMetrics::EResource::Memory>(minValuesToBalance) = minUsageToBalance;
        std::get<NMetrics::EResource::Network>(minValuesToBalance) = minUsageToBalance;
        std::get<NMetrics::EResource::Counter>(minValuesToBalance) = 0;
        return minValuesToBalance;
    }

    ui64 GetMaxTabletsScheduled() const {
        return CurrentConfig.GetMaxTabletsScheduled();
    }

    bool GetSpreadNeighbours() const {
        return SpreadNeighbours;
    }

    ui64 GetDefaultUnitIOPS() const {
        return CurrentConfig.GetDefaultUnitIOPS();
    }

    ui64 GetDefaultUnitSize() const {
        return CurrentConfig.GetDefaultUnitSize();
    }

    ui64 GetDefaultUnitThroughput() const {
        return CurrentConfig.GetDefaultUnitThroughput();
    }

    ui64 GetRequestSequenceSize() const {
        return CurrentConfig.GetRequestSequenceSize();
    }

    ui64 GetMetricsWindowSize() const {
        return CurrentConfig.GetMetricsWindowSize();
    }

    ui64 GetMinRequestSequenceSize() const {
        return CurrentConfig.GetMinRequestSequenceSize();
    }

    ui64 GetMaxRequestSequenceSize() const {
        return CurrentConfig.GetMaxRequestSequenceSize();
    }

    bool GetEnableFastTabletMove() const {
        return CurrentConfig.GetEnableFastTabletMove();
    }

    TDuration GetTabletRestartsPeriodForPenalties() const {
        return TDuration::MilliSeconds(CurrentConfig.GetTabletRestartsPeriod());
    }

    // upper bound for TabletEventHistorySize / NodeEventHistorySize, applied in BuildCurrentConfig:
    // a history is allocated per tablet and per node
    static constexpr ui64 MAX_EVENT_HISTORY_SIZE = 5000;

    ui64 GetTabletEventHistorySize() const {
        return CurrentConfig.GetTabletEventHistorySize();
    }

    ui64 GetNodeEventHistorySize() const {
        return CurrentConfig.GetNodeEventHistorySize();
    }

    ui64 GetTabletRestartsMaxCount() const {
        if (CurrentConfig.HasTabletRestarsMaxCount() && !CurrentConfig.HasTabletRestartsMaxCount()) {
            return CurrentConfig.GetTabletRestarsMaxCount();
        }
        return CurrentConfig.GetTabletRestartsMaxCount();
    }

    TDuration GetPostponeStartPeriod() const {
        return TDuration::MilliSeconds(CurrentConfig.GetPostponeStartPeriod());
    }

    bool GetCheckMoveExpediency() const {
        return CurrentConfig.GetCheckMoveExpediency();
    }

    ui64 GetObjectImbalanceToBalance() {
        if (GetSpreadNeighbours()) {
            return CurrentConfig.GetObjectImbalanceToBalance();
        } else {
            return std::numeric_limits<ui64>::max();
        }
    }

    bool GetEnableDestroyOperations() {
        return CurrentConfig.GetEnableDestroyOperations();
    }

    const std::unordered_map<TTabletTypes::EType, NKikimrConfig::THiveTabletLimit>& GetTabletLimit() const {
        return TabletLimit;
    }

    TArrayRef<const NKikimrHive::TDataCentersGroup*> GetDefaultDataCentersPreference(TTabletTypes::EType type) {
        auto itDCsPreference = DefaultDataCentersPreference.find(type);
        if (itDCsPreference != DefaultDataCentersPreference.end()) {
            return TArrayRef<const NKikimrHive::TDataCentersGroup*>(
                        const_cast<const NKikimrHive::TDataCentersGroup**>(itDCsPreference->second.GetDataCentersGroups().data()),
                        itDCsPreference->second.GetDataCentersGroups().size());
        }
        return {};
    }

    TResourceRawValues GetResourceInitialMaximumValues() const {
        TResourceRawValues initialMaximum;
        std::get<NMetrics::EResource::CPU>(initialMaximum) = CurrentConfig.GetMaxResourceCPU();
        std::get<NMetrics::EResource::Memory>(initialMaximum) = CurrentConfig.GetMaxResourceMemory();
        std::get<NMetrics::EResource::Network>(initialMaximum) = CurrentConfig.GetMaxResourceNetwork();
        std::get<NMetrics::EResource::Counter>(initialMaximum) = CurrentConfig.GetMaxResourceCounter();
        return initialMaximum;
    }

    bool IsInBalancerIgnoreList(TTabletTypes::EType type) const {
        const auto& ignoreList = BalancerIgnoreTabletTypes;
        auto found = std::find(ignoreList.begin(), ignoreList.end(), type);
        return (found != ignoreList.end());
    }

    bool IsCutHistoryAllowed(TTabletTypes::EType type) const {
        bool allowed = true;
        const auto& denyList = CutHistoryDenyList;
        if (!denyList.empty()) {
            bool found = std::find(denyList.begin(), denyList.end(), type) != denyList.end();
            allowed &= !found;
        }
        const auto& allowList = CutHistoryAllowList;
        if (!allowList.empty()) {
            bool found = std::find(allowList.begin(), allowList.end(), type) != allowList.end();
            allowed &= found;
        }
        return allowed;
    }

    double GetSpaceUsagePenaltyThreshold() {
        return CurrentConfig.GetSpaceUsagePenaltyThreshold();
    }

    double GetSpaceUsagePenalty() {
        return CurrentConfig.GetSpaceUsagePenalty();
    }

    TDuration GetWarmUpBootWaitingPeriod() const {
        return TDuration::MilliSeconds(CurrentConfig.GetWarmUpBootWaitingPeriod());
    }

    TDuration GetMaxWarmUpPeriod() const {
        return TDuration::Seconds(CurrentConfig.GetMaxWarmUpPeriod());
    }

    ui64 GetNodeRestartsToIgnoreInWarmup() const {
        return CurrentConfig.GetNodeRestartsToIgnoreInWarmup();
    }

    NKikimrConfig::THiveConfig::EHiveBootStrategy GetBootStrategy() const {
        return CurrentConfig.GetBootStrategy();
    }

    NKikimrConfig::THiveConfig::EBridgeTabletPlacement GetBridgeTabletPlacement() const {
        return CurrentConfig.GetBridgeTabletPlacement();
    }

    NKikimrConfig::THiveConfig::EHiveChannelBalanceStrategy GetChannelBalanceStrategy() const {
        return CurrentConfig.GetChannelBalanceStrategy();
    }

    ui64 GetMaxChannelHistorySize() const {
        return CurrentConfig.GetMaxChannelHistorySize();
    }

    TDuration GetStorageInfoRefreshFrequency() const {
        return TDuration::MilliSeconds(CurrentConfig.GetStorageInfoRefreshFrequency());
    }

    TDuration GetScaleRecommendationRefreshFrequency() const {
        return TDuration::MilliSeconds(CurrentConfig.GetScaleRecommendationRefreshFrequency());
    }

    double GetMinStorageScatterToBalance() const {
        return CurrentConfig.GetMinStorageScatterToBalance();
    }

    ui64 GetStorageBalancerInflight() const {
        return CurrentConfig.GetStorageBalancerInflight();
    }

    double GetNodeUsageRangeToKick() const {
        return CurrentConfig.GetNodeUsageRangeToKick();
    }

    bool GetLessSystemTabletsMoves() const {
        return CurrentConfig.GetLessSystemTabletsMoves();
    }

    double GetDataCenterImbalanceToBalance() const {
        return std::max(0.0, CurrentConfig.GetDataCenterImbalanceToBalance());
    }

    int GetMaxMovementsOnDataCenterBalancer() const {
        return static_cast<int>(std::min<ui64>(CurrentConfig.GetMaxMovementsOnDataCenterBalancer(), std::numeric_limits<int>::max()));
    }

    ui64 GetMaxPingsInFlight() const {
        return CurrentConfig.GetMaxPingsInFlight();
    }

    TDuration GetNodeRestartPenaltyCooldown() const {
        return TDuration::Seconds(CurrentConfig.GetNodeRestartPenaltyCooldownSeconds());
    }

    ui64 GetNodeRestartsForPenalty() const {
        return CurrentConfig.GetNodeRestartsForPenalty() ?: Max<ui64>();
    }

    bool GetUseTabletUsageEstimate() const {
        return CurrentConfig.GetUseTabletUsageEstimate();
    }

    double GetTabletImpactToPin() const {
        return CurrentConfig.GetTabletImpactToPin();
    }

    double GetTabletImpactShareToPin() const {
        return CurrentConfig.GetTabletImpactShareToPin();
    }

    TDuration GetBalanceCountersRefreshFrequency() const {
        return TDuration::MilliSeconds(CurrentConfig.GetBalanceCountersRefreshFrequency());
    }

    i64 GetMaxDeleteTabletInProgress() const {
        return static_cast<i64>(CurrentConfig.GetMaxDeleteTabletInProgress());
    }

    TDuration GetDataCenterChangeReactionPeriod() const {
        return TDuration::Seconds(CurrentConfig.GetDataCenterChangeReactionPeriod());
    }

    static void ActualizeRestartStatistics(google::protobuf::RepeatedField<google::protobuf::uint64>& restartTimestamps, ui64 barrier);
    static ui64 GetRestartsPerPeriod(const google::protobuf::RepeatedField<google::protobuf::uint64>& restartTimestamps, ui64 barrier);
    static bool IsSystemTablet(TTabletTypes::EType type);

protected:
    void ScheduleDisconnectNode(THolder<TEvPrivate::TEvProcessDisconnectNode> event);
    void DeleteTabletWithoutStorage(TLeaderTabletInfo* tablet);
    void DeleteTabletWithoutStorage(TLeaderTabletInfo* tablet, TSideEffects& sideEffects);
    TInstant GetAllowedBootingTime();
    void ScheduleUnlockTabletExecution(TNodeInfo& node, NKikimrHive::ELockLostReason reason);
    TString DebugDomainsActiveNodes() const;
    TResourceNormalizedValues GetStDevResourceValues() const;
    struct TMoveExpediency {
        bool Expedient = false;
        EHiveEventReason Reason = EHiveEventReason::ResourceStDevImproved; // meaningful only when Expedient
        // max stdev of the built-in resources, set whenever the move was evaluated by resources
        // (i.e. not decided by one of the early checks)
        double StDevBefore = 0;
        double StDevAfter = 0;
        // the named resource which the move worsens (the first one), or if none, the first one it improves,
        // with its imbalance before and after the move, see CheckNamedResourcesMoveEffect
        TString NamedResource;
        double NamedBefore = 0;
        double NamedAfter = 0;
    };
    // The move has to improve at least one of the built-in resources (as a whole) and the balanced
    // named resources of the tablet, and must not worsen any of them. The built-in resources may worsen
    // by up to BUILTIN_STDEV_WORSENING_TOLERANCE, any worsening of a named resource vetoes the move.
    TMoveExpediency CheckTabletMoveExpediency(const TTabletInfo& tablet, const TNodeInfo& node) const;
    struct TNamedResourcesMoveEffect {
        bool Improved = false;
        bool Worsened = false;
        TString Resource;
        double Before = 0;
        double After = 0;
    };
    // How moving the tablet to the node changes the imbalance of each balanced named resource of the tablet:
    // the total amount over capacity for SATURATION, the usage stdev for SCATTER
    TNamedResourcesMoveEffect CheckNamedResourcesMoveEffect(const TTabletInfo& tablet, const TNodeInfo& node) const;
    // growth of the built-in resources stdev that a move is allowed to cause when it improves something else
    static constexpr double BUILTIN_STDEV_WORSENING_TOLERANCE = 0.01;
    void ScheduleNamedResourceEstimatesCheck(TFullTabletId tabletId, TInstant deadline);
    void Handle(TEvPrivate::TEvCheckNamedResourceEstimates::TPtr& ev);
    void HandleInit(TEvPrivate::TEvCheckNamedResourceEstimates::TPtr& ev);
    void RegisterNamedResource(const TString& name) {
        NamedResourceRegistry.Register(name);
    }
    const TNamedResourceSettings& GetNamedResourceSettings(const TString& name) const {
        return NamedResourceRegistry.GetSettings(name);
    }
    // Returns settings of the balancer for a named resource which needs balancing among the nodes, if any
    template<std::forward_iterator TIter>
    std::optional<TBalancerSettings> CheckNamedResources(TIter begin, TIter end);
    bool IsTabletMoveExpedient(const TTabletInfo& tablet, const TNodeInfo& node) const {
        return CheckTabletMoveExpediency(tablet, node).Expedient;
    }
    TResourceRawValues GetDefaultResourceInitialMaximumValues();
    double GetScatter() const;
    double GetUsage() const;
    // If the scatter is considered okay, returns nullopt. Otherwise, returns the resource that should be better balanced.
    std::optional<EResourceToBalance> CheckScatter(const TResourceNormalizedValues& scatterByResource) const;
    void EnqueueUpdateMetrics(TTabletInfo* tablet);

    struct THiveStats {
        struct TNodeStat {
            TNodeId NodeId;
            double Usage;
            TResourceNormalizedValues ResourceNormValues;

            TNodeStat(TNodeId node, double usage, TResourceNormalizedValues values)
                : NodeId(node)
                , Usage(usage)
                , ResourceNormValues(values)
            {
            }
        };

        double MinUsage;
        TNodeId MinUsageNodeId;
        double MaxUsage;
        TNodeId MaxUsageNodeId;
        double Scatter;
        TResourceNormalizedValues ScatterByResource;
        // per-resource min and max over the nodes, both raised to MinNodeUsageToBalance, as used for ScatterByResource
        TResourceNormalizedValues MinResourceNormValues;
        TResourceNormalizedValues MaxResourceNormValues;
        std::vector<TNodeStat> Values;
    };

    // per-node counters export, see TNodeInfo::TCounters: UpdateNodeCounters is called when a node's values change,
    // UpdateCountersExportMode applies the setting (drops all node counters when it is switched off)
    void UpdateNodeCounters(TNodeInfo& node);
    void UpdateCountersExportMode();

    THiveStats GetStats() const;
    template<std::forward_iterator TIter>
    THiveStats GetStats(TIter begin, TIter end) const;

    // Tablet counts per data center among the nodes of one segment. Only nodes which are alive, not down
    // and have a known data center are considered.
    template<std::forward_iterator TIter>
    TDataCenterBalanceStats GetDataCenterBalanceStats(TIter begin, TIter end) const;
    // Leaders not tied to particular data centers: without data center preferences and not sticking together in one
    bool IsTabletCountedForDataCenterBalance(const TTabletInfo& tablet) const;
    // Recounts a running tablet in its node's DataCenterBalanceTablets after its settings changed
    void UpdateTabletCountedForDataCenterBalance(TTabletInfo& tablet);
    // If tablet counts in data centers of the segment need balancing, returns settings of the balancer
    template<std::forward_iterator TIter>
    std::optional<TBalancerSettings> CheckDataCenterBalance(const TSegmentId& segmentId, TIter begin, TIter end) const;
    // Max data center imbalance over the segments, for counters
    double GetMaxDataCenterImbalance() const;
    void RemoveNodeFromSegments(TNodeInfo* node);
    void RemoveNodeFromSegments(TNodeId nodeId);
    void UpdateNodeSegments(TNodeInfo* node);
    void RemoveSubActor(ISubActor* subActor);
    bool StopSubActor(TSubActorId subActorId);
    void WaitToMoveTablets(TActorId actor);
    const NKikimrLocal::TLocalConfig &GetLocalConfig() const { return LocalConfig; }
    TMetrics GetDefaultResourceValuesForObject(TFullObjectId objectId);
    TMetrics GetDefaultResourceValuesForTabletType(TTabletTypes::EType type);
    TMetrics GetDefaultResourceValuesForProfile(TTabletTypes::EType type, const TString& resourceProfile);
    static void AggregateMetricsMax(NKikimrTabletBase::TMetrics& aggregate, const NKikimrTabletBase::TMetrics& value);
    static void AggregateMetricsDiff(TMetrics& aggregate,
            const TMetrics& before,
            const TMetrics& after,
            const TTabletInfo* tablet);
    static void DivideMetrics(TMetrics& metrics, ui64 divider);
    std::unordered_set<TTabletId> UpdateStoragePool(TStoragePoolInfo& pool,
        const google::protobuf::RepeatedPtrField<NKikimrBlobStorage::TGroupMetrics::TGroupParameters>& groups,
        ui64 replyRevision);
    void InitDefaultChannelBind(TChannelBind& bind);
    void RequestPoolsInformation(bool onlyWaiting = false);
    void RequestFreeSequence();
    void EnqueueIncomingEvent(STATEFN_SIG);
    void EnqueueStoragePoolResult(STATEFN_SIG);

    bool SeenDomain(TSubDomainKey domain);
    void ResolveDomain(TSubDomainKey domain);
    TString GetDomainName(TSubDomainKey domain);
    TSubDomainKey GetMySubDomainKey() const;

    template <typename TIt>
    static ui32 CalculateRecommendedNodes(TIt windowBegin, TIt windowEnd, size_t readyNodes, double target);
    void MakeScaleRecommendation();

    void StartShrinkPool(TStoragePoolInfo& pool);
    void StartShrinkPool(const TString& poolName, ui64 revision);
    bool ReassignInactiveGroups(TStoragePoolInfo& pool, TArrayRef<const TTabletId> tabletIds = {});
    bool MoveDataInactiveGroups(TStoragePoolInfo& pool, TArrayRef<const TTabletId> tabletIds = {});
    bool SetStorageGroupState(TStoragePoolInfo& pool, TStorageGroupId group, EGroupState state);
    TStoragePoolInfo* FindInactiveGroupPool(TStorageGroupId group);
    using TRemovedHistoryGroups = THashSet<TStorageGroupId>;
    void BeginHistoryRemoval(const TStoragePoolInfo::THistoryEntry& entry, TStorageGroupId group, TRemovedHistoryGroups* batch = nullptr);
    TStoragePoolInfo* FinishHistoryRemoval(TStorageGroupId group);
    void RemoveTabletChannelHistory(TLeaderTabletInfo& tablet, NIceDb::TNiceDb& db, TRemovedHistoryGroups& removed);
    void CompleteHistoryRemovals(const TRemovedHistoryGroups& removed, TSideEffects& sideEffects);
    void CheckRemainingHistory(TStoragePoolInfo& pool);
    void CheckRemainingHistory(TStoragePoolInfo& pool, TSideEffects& sideEffects);
};

} // NHive
} // NKikimr

inline IOutputStream& operator <<(IOutputStream& o, NKikimr::NHive::ETabletState s) {
    return o << "ETabletState(" << static_cast<ui64>(s) << ")";
}
