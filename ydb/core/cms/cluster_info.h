#pragma once

#include "defs.h"

#include <optional>

#include "config.h"
#include "downtime.h"
#include "node_checkers.h"
#include "priority_lock.h"
#include "services.h"

#include <ydb/core/base/blobstorage.h>
#include <ydb/core/base/bridge.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/blobstorage/base/blobstorage_vdiskid.h>
#include <ydb/core/mind/tenant_pool.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/core/protos/blobstorage_config.pb.h>
#include <ydb/core/protos/bootstrap.pb.h>
#include <ydb/core/protos/cms.pb.h>
#include <ydb/core/protos/console.pb.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/interconnect/interconnect.h>

#include <util/datetime/base.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/map.h>
#include <util/generic/maybe.h>
#include <util/generic/ptr.h>
#include <util/generic/set.h>
#include <util/generic/vector.h>

#include <utility>

namespace Ydb::Maintenance {
    class Node;
}

namespace NKikimr::NCms {

// Forward declarations.
class TClusterInfo;
using TClusterInfoPtr = TIntrusivePtr<TClusterInfo>;

struct TCmsState;
using TCmsStatePtr = TIntrusivePtr<TCmsState>;

/**
 * Structure to hold info about issued permission. A set of
 * all issued permissions is a part of CMS persistent state.
 * Info is used for permissions management and to identify
 * locked items (nodes and devices) in cluster.
 */
struct TPermissionInfo {
    TPermissionInfo() = default;
    TPermissionInfo(const TPermissionInfo &other) = default;
    TPermissionInfo(TPermissionInfo &&other) = default;

    TPermissionInfo(const NKikimrCms::TPermission &permission, const TString &requestId,
                    const TString &owner, i32 priority)
        : PermissionId(permission.GetId())
        , RequestId(requestId)
        , Owner(owner)
        , Action(permission.GetAction())
        , Deadline(TInstant::MicroSeconds(permission.GetDeadline()))
        , Priority(priority)
    {
    }

    TPermissionInfo &operator=(const TPermissionInfo &other) = default;
    TPermissionInfo &operator=(TPermissionInfo &&other) = default;

    void CopyTo(NKikimrCms::TPermission &permission) const {
        permission.SetId(PermissionId);
        permission.MutableAction()->CopyFrom(Action);
        permission.SetDeadline(Deadline.GetValue());
    }

    TString PermissionId;
    TString RequestId;
    TString Owner;
    NKikimrCms::TAction Action;
    TInstant Deadline;
    i32 Priority = 0;
};

/**
 * Structure to hold information about scheduled request.
 */
struct TRequestInfo {
    TRequestInfo() = default;
    TRequestInfo(const TRequestInfo &other) = default;
    TRequestInfo(TRequestInfo &&other) = default;

    TRequestInfo &operator=(const TRequestInfo &other) = default;
    TRequestInfo &operator=(TRequestInfo &&other) = default;

    void CopyTo(NKikimrCms::TManageRequestResponse::TScheduledRequest &request) const {
        request.SetRequestId(RequestId);
        request.SetOwner(Owner);
        request.MutableActions()->CopyFrom(Request.GetActions());
        request.SetPartialPermissionAllowed(Request.GetPartialPermissionAllowed());
        request.SetReason(Request.GetReason());
        request.SetAvailabilityMode(Request.GetAvailabilityMode());
        request.SetPriority(Priority);
    }

    TString RequestId;
    TString Owner;
    ui64 Order = 0;
    i32 Priority = 0;
    NKikimrCms::TPermissionRequest Request;
};

/**
 * Structure to hold information about notification.
 */
struct TNotificationInfo {
    TNotificationInfo() = default;
    TNotificationInfo(const TNotificationInfo &other) = default;
    TNotificationInfo(TNotificationInfo &&other) = default;

    TNotificationInfo &operator=(const TNotificationInfo &other) = default;
    TNotificationInfo &operator=(TNotificationInfo &&other) = default;

    void CopyTo(NKikimrCms::TManageNotificationResponse::TStoredNotification &notification) const {
        notification.SetNotificationId(NotificationId);
        notification.SetOwner(Owner);
        notification.MutableActions()->CopyFrom(Notification.GetActions());
        notification.SetTime(Notification.GetTime());
        notification.SetReason(Notification.GetReason());
    }

    TString NotificationId;
    TString Owner;
    NKikimrCms::TNotification Notification;
};

/**
 * Base class for entity which can be locked by CMS user. There are three
 * types of locks used.
 *
 * TLock - lock by issued permission. Multiple locks are possible per item.
 * Locks are ordered by priority and request cannot get permission for an item if
 * it has a lock with higher or the same priority.
 *
 * TExternalLock - lock caused by some external activity (not permitted by CMS)
 * reported via CMS notifications. This lock may have delayed effect which allows
 * to notify about some actions in the future.
 *
 * TScheduledLock - lock by scheduled request. Multiple scheduled locks are allowed.
 * Scheduled locks are ordered by priority and request cannot get permission for an item if
 * it has a scheduled lock with higher priority.
 *
 * TTemporaryLock - temporary lock used for action processing. Used to identify
 * conflicts within a single action and between actions in a single request.
 */
class TLockableItem : public TThrRefBase {
public:
    struct TBaseLock {
        TBaseLock(const TString &owner, const NKikimrCms::TAction &action)
            : Owner(owner)
            , Action(action)
        {
        }

        TBaseLock(const TBaseLock &other) = default;
        TBaseLock(TBaseLock &&other) = default;

        TBaseLock &operator=(const TBaseLock &other) = default;
        TBaseLock &operator=(TBaseLock &&other) = default;

        TString Owner;
        NKikimrCms::TAction Action;
    };

    struct TLock : public TBaseLock {
        TLock(const TPermissionInfo &permission)
            : TBaseLock(permission.Owner, permission.Action)
        {
            PermissionId = permission.PermissionId;
            LockDeadline = permission.Deadline;
            ActionDeadline = LockDeadline + TDuration::MicroSeconds(Action.GetDuration());
            Priority = permission.Priority;
        }

        TLock(const TLock &other) = default;
        TLock(TLock &&other) = default;

        TLock &operator=(const TLock &other) = default;
        TLock &operator=(TLock &&other) = default;

        TString PermissionId;
        TInstant LockDeadline;
        TInstant ActionDeadline;
        i32 Priority = 0;
    };

    struct TExternalLock : TBaseLock {
        TExternalLock(const TNotificationInfo &notification, const NKikimrCms::TAction &action)
            : TBaseLock(notification.Owner, action)
        {
            NotificationId = notification.NotificationId;
            if (notification.Notification.HasTime())
                LockStart = TInstant::MicroSeconds(notification.Notification.GetTime());
            else
                LockStart = TActivationContext::Now();
            LockDeadline = LockStart + TDuration::MicroSeconds(action.GetDuration());
        }

        TString NotificationId;
        TInstant LockStart;
        TInstant LockDeadline;
    };

    struct TScheduledLock : TBaseLock {
        TScheduledLock(const NKikimrCms::TAction &action, const TString &owner, const TString &requestId, i32 priority)
            : TBaseLock(owner, action)
            , RequestId(requestId)
            , Priority(priority)
        {
        }

        TScheduledLock(const TScheduledLock &other) = default;
        TScheduledLock(TScheduledLock &&other) = default;

        TScheduledLock &operator=(const TScheduledLock &other) = default;
        TScheduledLock &operator=(TScheduledLock &&other) = default;

        TString RequestId;
        i32 Priority = 0;
    };

    struct TTemporaryLock : TBaseLock {
        TTemporaryLock(ui64 point, const NKikimrCms::TAction &action, const TString &requestId)
            : TBaseLock("", action)
            , RollbackPoint(point)
            , RequestId(requestId)
        {
        }

        TTemporaryLock(const TTemporaryLock &other) = default;
        TTemporaryLock(TTemporaryLock &&other) = default;

        TTemporaryLock &operator=(const TTemporaryLock &other) = default;
        TTemporaryLock &operator=(TTemporaryLock &&other) = default;

        ui64 RollbackPoint;
        TString RequestId;
    };

    TLockableItem() = default;
    TLockableItem(NKikimrCms::EState state)
        : State(state)
    {
    }

    virtual ~TLockableItem()
    {
    }

    virtual TString ItemName() const = 0;
    virtual TString PrettyItemName() const {
        return ItemName();
    }

    void AddLock(const TPermissionInfo &permission) {
        AddLockByRequest(permission.RequestId);
        AddPriorityLock(Locks, TLock(permission));
    }

    void AddExternalLock(const TNotificationInfo &notification,
            const NKikimrCms::TAction &action)
    {
        AddLockByRequest(notification.NotificationId);

        TExternalLock lock(notification, action);
        auto pos = LowerBound(ExternalLocks.begin(), ExternalLocks.end(), lock, [](auto &l, auto &r) {
                return l.LockStart < r.LockStart;
            });
        ExternalLocks.insert(pos, std::move(lock));
    }

    void ScheduleLock(TScheduledLock &&lock) {
        AddLockByRequest(lock.RequestId);

        auto pos = LowerBound(ScheduledLocks.begin(), ScheduledLocks.end(), lock, [](auto &l, auto &r) {
            return l.Priority < r.Priority;
        });
        ScheduledLocks.insert(pos, std::move(lock));
    }

    void AddTempLock(TTemporaryLock &&lock) {
        AddLockByRequest(lock.RequestId);
        TempLocks.push_back(std::move(lock));
    }

    bool IsLocked(TErrorInfo &error, TDuration defaultRetryTime, TInstant no, TDuration durationw) const;
    bool IsDown(TErrorInfo &error, TInstant defaultDeadline) const;

    void RollbackLocks(ui64 point);

    void SetPriorityToCheck(i32 priority);
    void ResetPriorityToCheck();

    void RemoveScheduledLocks(const TString &requestId);

    void AddLockByRequest(const TString &requestId);
    void RemoveLockByRequest(const TString &requestId);
    bool IsLockedByRequest(const TString &requestId) const;

    // Fill some item info (e.g. Downtime) basing on previous item state.
    virtual void MigrateOldInfo(const TLockableItem &old);

    void DebugLocksDump(IOutputStream &ss, const TString &prefix = "") const;

    TInstant Timestamp;
    NKikimrCms::EState State = NKikimrCms::UNKNOWN;
    // Recent item downtimes.
    TDowntime Downtime = TDowntime(TDuration::Zero());

    // Requests that have lock on this item
    THashSet<TString> LockedByRequests;

    std::list<TLock> Locks;
    std::list<TExternalLock> ExternalLocks;
    std::list<TScheduledLock> ScheduledLocks;
    TVector<TTemporaryLock> TempLocks;
    // Used to check locks against priority of currently processed request
    i32 PriorityToCheck = Max<i32>();
    THashSet<NKikimrCms::EMarker> Markers;
};

using TLockableItemPtr = TIntrusivePtr<TLockableItem>;

/**
 * Structure to hold info and state for a single node. It holds basic
 * info received from NodeWhiteboard and references to tablet and
 * disk structures.
 */
class TNodeInfo : public TLockableItem {
public:
    TNodeInfo() = default;
    TNodeInfo(const TNodeInfo &other) = default;
    TNodeInfo(TNodeInfo &&other) = default;

    TNodeInfo &operator=(const TNodeInfo &other) = default;
    TNodeInfo &operator=(TNodeInfo &&other) = default;

    TString ItemName() const override {
        return Sprintf("Host %s:%" PRIu16 " (%" PRIu32 ")", Host.data(), IcPort, NodeId);
    }

    void AddNodeGroup(TSimpleSharedPtr<INodesChecker> group) {
        NodeGroups.push_back(group);
        group->UpdateNode(NodeId, State);
    }

    void UpdateNodeState() {
        for (auto &group : NodeGroups) {
            group->UpdateNode(NodeId, State);
        }
    }

    bool HasCompleteVDiskState() const;

    void MigrateOldInfo(const TLockableItem &old) override;

    ui32 NodeId = 0;
    TString Host;
    TString Address;
    ui16 IcPort = 0;
    TNodeLocation Location;
    TString Version;
    TSet<ui64> Tablets;
    TSet<TPDiskID> PDisks;
    TSet<TVDiskID> VDisks;
    TSet<TVDiskID> DonorVDisks;
    std::optional<TSet<TVDiskID>> WhiteboardVDisks;
    bool HasTenantInfo = false;
    TString Tenant;
    TString PreviousTenant;
    TServices Services;
    TInstant StartTime;
    TMaybeFail<ui32> PileId;

    TVector<TSimpleSharedPtr<INodesChecker>> NodeGroups;
};

using TNodeInfoPtr = TIntrusivePtr<TNodeInfo>;

/**
 * Structure to hold tablet info received from NodeWhiteboard.
 */
struct TTabletInfo {
    using EState = NKikimrWhiteboard::TTabletStateInfo::ETabletState;
    using EType = TTabletTypes::EType;

    TTabletInfo() = default;
    TTabletInfo(const TTabletInfo &other) = default;
    TTabletInfo(TTabletInfo &&other) = default;

    TTabletInfo &operator=(const TTabletInfo &other) = default;
    TTabletInfo &operator=(TTabletInfo &&other) = default;

    ui64 TabletId = 0;
    TString NbsDiskId;
    EType Type = TTabletTypes::Unknown;
    EState State = NKikimrWhiteboard::TTabletStateInfo::Created;
    bool Leader = false;
    ui32 NodeId = 0;
};

/**
 * Structure to describe PDisk state. Holds state received from
 * NodeWhiteboard and references to VDisk structures.
 */
class TPDiskInfo : public TLockableItem {
public:
    TPDiskInfo(TPDiskID id = TPDiskID())
        : TLockableItem(NKikimrCms::DOWN)
        , PDiskId(id)
        , NodeId(id.NodeId)
        , Path("")
    {
    }

    TPDiskInfo(const TPDiskInfo &other) = default;
    TPDiskInfo(TPDiskInfo &&other) = default;

    TPDiskInfo &operator=(const TPDiskInfo &other) = default;
    TPDiskInfo &operator=(TPDiskInfo &&other) = default;

    TString ItemName() const override;
    TString PrettyItemName() const override;
    TString GetDeviceName() const;
    static bool IsDeviceName(const TString &name);
    static TPDiskID NameToId(const TString &name);

    void MigrateOldInfo(const TLockableItem &old) override;

    TPDiskID PDiskId;
    ui32 NodeId;
    TString Host;
    TString Path;
    TSet<TVDiskID> VDisks;
    // SlotIdx -> VDiskID
    THashMap<ui32, TVDiskID> VSlots;
    // The raw Whiteboard-reported PDisk state (e.g. Normal, Missing, Timeout,
    // NodeDisconnected, one of the Initial*/*Error states, etc.), as opposed
    // to the coarse UP/DOWN State above. Empty until
    // TClusterInfo::UpdatePDiskState() has actually applied a real
    // Whiteboard-reported state for this PDisk. Newly registered PDisks (via
    // AddPDisk, from BSC base config) default their State to DOWN for
    // maintenance-safety reasons even before any real state is known;
    // consumers that need to tell "confirmed down" apart from "state was
    // never reported" (e.g. because this PDisk id isn't covered by
    // Whiteboard PDisk state collection at all) should check this field
    // rather than relying on State alone. Kept so that UI/diagnostics can
    // surface the actual underlying reason a disk is considered unavailable
    // instead of just "down".
    std::optional<EPDiskState> RawState;

private:
    static bool NameToId(const TString &name, TPDiskID &id);
};

using TPDiskInfoPtr = TIntrusivePtr<TPDiskInfo>;

/**
 * Structure to describe VDisk state. Holds state received from
 * NodeWhiteboard and references to BSGroups VDisk is a part of.
 */
class TVDiskInfo : public TLockableItem {
public:
    TVDiskInfo(TVDiskID id = TVDiskID(), TPDiskID pdiskId = TPDiskID(), NKikimrCms::EState state = NKikimrCms::DOWN, ui32 nodeId = 0)
        : TLockableItem(state)
        , VDiskId(id)
        , PDiskId(pdiskId)
        , NodeId(nodeId)
        , SlotId(0)
    {
    }

    TVDiskInfo(const TVDiskInfo &other) = default;
    TVDiskInfo(TVDiskInfo &&other) = default;

    TVDiskInfo &operator=(const TVDiskInfo &other) = default;
    TVDiskInfo &operator=(TVDiskInfo &&other) = default;

    TString ItemName() const override;
    TString PrettyItemName() const override;
    TString GetDeviceName() const;
    static bool IsDeviceName(const TString &name);
    static TVDiskID NameToId(const TString &name);

    void MigrateOldInfo(const TLockableItem &old) override;

    TVDiskID VDiskId;
    TPDiskID PDiskId;
    TString Path;
    ui32 NodeId;
    TString Host;
    ui32 SlotId;
    TSet<ui32> BSGroups;

private:
    static bool NameToId(const TString &name, TVDiskID &id);
};

using TVDiskInfoPtr = TIntrusivePtr<TVDiskInfo>;

/**
 * Describes type and structure of BS group.
 */
struct TBSGroupInfo {
    TBSGroupInfo() = default;
    TBSGroupInfo(const TBSGroupInfo &other) = default;
    TBSGroupInfo(TBSGroupInfo &&other) = default;

    TBSGroupInfo &operator=(const TBSGroupInfo &other) = default;
    TBSGroupInfo &operator=(TBSGroupInfo &&other) = default;

    ui32 GroupId = 0;
    TErasureType Erasure;
    TSet<TVDiskID> VDisks;
    // True when BaseConfig published this group as a DDisk group.
    // Absent or false: ordinary BlobStorage group. CMS permission
    // skips the group availability check when this is true.
    bool DDisk = false;
};

/**
 * Structure to hold info and state for a state storage. It helps to
 * avoid the situation when we quickly unlock one state stotage node and
 * immediately lock another node from different ring
 */
class TStateStorageRingInfo : public TThrRefBase {
public:
    /**
     * Ok:                   we can allow to restart nodes;
     *
     * Locked:               all nodes are up. We restarted some nodes before and waiting
     *                       some timeout to allow restart nodes from other ring.
     *                       But, we still can restart nodes from this ring;
     *
     * Disabled:             Disabled ring (see state storage config). The ring
     *                       affects permissions of other rings, but this ring
     *                       can be disabled without considering the others;
     *
     * Restart:              has some restarting or down nodes. We can still restart
     *                       nodes from this ring;
     *
     * RestartByThisRequest: same as Restart, but provide additional info
                             that nodes are restarted by this request;
    */

    enum RingState : ui8 {
        Unknown = 0,
        Ok,
        Locked,
        Disabled,
        Restart,
        RestartByThisRequest,
    };

    TStateStorageRingInfo() = default;
    TStateStorageRingInfo(const TStateStorageRingInfo &other) = default;
    TStateStorageRingInfo(TStateStorageRingInfo &&other) = default;

    TStateStorageRingInfo &operator=(const TStateStorageRingInfo &other) = default;
    TStateStorageRingInfo &operator=(TStateStorageRingInfo &&other) = default;

    static TString RingStateToString(RingState state) {
        switch (state) {
            case Unknown:
                return "Unknown";
                break;
            case Ok:
                return "Ok";
                break;
            case Locked:
                return "Locked";
                break;
            case Disabled:
                return "Disabled";
                break;
            case Restart:
                return "Restart";
                break;
            case RestartByThisRequest:
                return "Restart by this request";
                break;
            default:
                return "Unknown ring state";
                break;
        }
    }

    void AddNode(TNodeInfoPtr &node) {
        Replicas.push_back(node);
    }

    void SetDisabled() {
        IsDisabled = true;
    }

    RingState CountState(TInstant now, TDuration retryTime, TDuration duration, const TString &requestId,
                         TDuration restartCooldown) const;

    ui32 RingId = 0;
    bool IsDisabled = false;

    TVector<TNodeInfoPtr> Replicas;
};

using TStateStorageRingInfoPtr = TIntrusivePtr<TStateStorageRingInfo>;

enum EOperationType {
    OPERATION_TYPE_UNKNOWN = 0,
    OPERATION_TYPE_LOCK_DISK = 1,
    OPERATION_TYPE_LOCK_NODE = 2,
    OPERATION_TYPE_ROLLBACK_POINT = 3,
};

class TOperationBase {
public:
    const EOperationType Type;

    explicit TOperationBase(EOperationType type)
        : Type(type)
    {
    }

    virtual ~TOperationBase() = default;

    virtual void Do() = 0;
    virtual void Undo() = 0;
};

class TLockNodeOperation : public TOperationBase {
public:
    const ui32 NodeId;
    const TNodeLockContext LockContext;

private:
    TSimpleSharedPtr<INodesChecker> NodesState;

public:
    TLockNodeOperation(ui32 nodeId, const TNodeLockContext& ctx, TSimpleSharedPtr<INodesChecker> nodesState)
        : TOperationBase(OPERATION_TYPE_LOCK_NODE)
        , NodeId(nodeId)
        , LockContext(ctx)
        , NodesState(nodesState)
    {
    }

    ~TLockNodeOperation() = default;

    void Do() override final {
        NodesState->LockNode(NodeId, LockContext);
    }

    void Undo() override final {
        NodesState->UnlockNode(NodeId, LockContext);
    }
};

class TLogRollbackPoint : public TOperationBase {
public:
    TLogRollbackPoint() : TOperationBase(OPERATION_TYPE_ROLLBACK_POINT)
    {
    }

    void Do() override final {
        return;
    }

    void Undo() override final {
        return;
    }
};

class TOperationLogManager {
private:
    TVector<TSimpleSharedPtr<TOperationBase>> Log;

public:
    void PushRollbackPoint() {
        Log.emplace_back(new TLogRollbackPoint());
    }

    void AddNodeLockOperation(ui32 nodeId, const TNodeLockContext& ctx, TSimpleSharedPtr<INodesChecker> nodesState) {
        Log.emplace_back(new TLockNodeOperation(nodeId, ctx, nodesState))->Do();
    }

    void RollbackOperations() {
        while (!Log.empty() && Log.back()->Type != OPERATION_TYPE_ROLLBACK_POINT) {
            Log.back()->Undo();
            Log.pop_back();
        }

        if (!Log.empty() && Log.back()->Type == OPERATION_TYPE_ROLLBACK_POINT) {
            Log.pop_back();
        }
    }

    void ApplyAction(const NKikimrCms::TAction &action, i32 priority, const TString &requestId, TClusterInfoPtr clusterState);
};

/**
 * Main class to hold current cluster state.
 *
 * State is built by merging pieces of information from NodeWhiteboard through
 * AddNode/AddTablet/AddPDisk/AddVDisk/AddBSGroup methods.
 *
 * CMS state affects cluster state via locks added by
 * AddLocks/AddExternalLocks/AddTempLocks/ScheduleActions methods.
 */
class TClusterInfo : public TThrRefBase {
public:
    using TNodes = THashMap<ui32, TNodeInfoPtr>;
    using TTablets = THashMap<ui64, TTabletInfo>;
    using TRunningSystemTabletsByNode = THashMap<ui32, THashSet<ui64>>;
    using TPDisks = THashMap<TPDiskID, TPDiskInfoPtr, TPDiskIDHash>;
    using TVDisks = THashMap<TVDiskID, TVDiskInfoPtr>;
    using TBSGroups = THashMap<ui32, TBSGroupInfo>;
    using TPileId = ui32;

    using TTenantNodesCheckers = THashMap<TString, TSimpleSharedPtr<TNodesLimitsCounterBase>>;
    using TClusterPilesNodesCheckers = THashMap<TPileId, TSimpleSharedPtr<TClusterLimitsCounter>>;

    friend TOperationLogManager;

    THashMap<TPileId, TTenantNodesCheckers> TenantNodesChecker;
    TClusterPilesNodesCheckers ClusterNodes;

    TOperationLogManager LogManager;
    TOperationLogManager ScheduledLogManager;

    void ApplyActionWithoutLog(const NKikimrCms::TAction &action, const TNodeLockContext &ctx);
    void ApplyNodeLimits(ui32 clusterLimit, ui32 clusterRatioLimit, ui32 tenantLimit, ui32 tenantRatioLimit);

    TClusterInfo() = default;
    TClusterInfo(const TClusterInfo &other) = default;
    TClusterInfo(TClusterInfo &&other) = default;

    TClusterInfo &operator=(const TClusterInfo &other) = default;
    TClusterInfo &operator=(TClusterInfo &&other) = default;

    void ApplyStateStorageInfo(TIntrusiveConstPtr<TStateStorageInfo> info);

    void GenerateTenantNodesCheckers();
    void GenerateSysTabletsNodesCheckers();
    void GenerateClusterNodesCheckers();

    using TStateStorageReplicaRings = TMap<ui32, ui32>;

    bool IsStateStorageReplicaNode(ui32 nodeId) const {
        return StateStorageNodeToRings.contains(nodeId);
    }

    bool IsStateStorageinfoReceived() {
        return StateStorageInfoReceived;
    }

    const TStateStorageReplicaRings* FindStateStorageReplicaRings(ui32 nodeId) const {
        return StateStorageNodeToRings.FindPtr(nodeId);
    }

    void CheckNodeExistenceWithVerify(ui32 nodeId) const {
      Y_ABORT_UNLESS(HasNode(nodeId), "%s",
               (TStringBuilder()
                << "Node " << nodeId
                << " does not exist in cluster, but exists in configuration.")
                   .c_str());
    }

    bool HasNode(ui32 nodeId) const {
        return Nodes.contains(nodeId);
    }

    bool HasNode(const TString &hostName) const {
        ui32 nodeId;
        if (TryFromString(hostName, nodeId)) {
            return HasNode(nodeId);
        }
        return HostNameToNodeId.contains(hostName);
    }

    const TNodeInfo &Node(ui32 nodeId) const {
        CheckNodeExistenceWithVerify(nodeId);
        return *Nodes.find(nodeId)->second;
    }

    TVector<const TNodeInfo *> HostNodes(const TString &hostName) const {
        TVector<const TNodeInfo *> nodes;

        ui32 nodeId;
        if (TryFromString(hostName, nodeId)) {
            if (HasNode(nodeId)) {
                nodes.push_back(&NodeRef(nodeId));
            }
            return nodes;
        }

        auto pr = HostNameToNodeId.equal_range(hostName);
        for (auto it = pr.first; it != pr.second; ++it) {
            nodeId = it->second;
            CheckNodeExistenceWithVerify(nodeId);
            nodes.push_back(Nodes.find(nodeId)->second.Get());
        }

        return nodes;
    }

    TVector<const TNodeInfo *> TenantNodes(const TString &tenant) const {
        TVector<const TNodeInfo *> nodes;

        auto pr = TenantToNodeId.equal_range(tenant);
        for (auto it = pr.first; it != pr.second; ++it) {
            const ui32 nodeId = it->second;
            CheckNodeExistenceWithVerify(nodeId);
            nodes.push_back(Nodes.find(nodeId)->second.Get());
        }

        return nodes;
    }

    size_t NodesCount() const {
        return Nodes.size();
    }

    bool HostHasSysTablet(const TString &hostName) const {
        ui32 nodeId;
        if (TryFromString(hostName, nodeId)) {
            return HasNode(nodeId) && NodeToTabletTypes.contains(nodeId);
        }

        auto pr = HostNameToNodeId.equal_range(hostName);
        for (auto it = pr.first; it != pr.second; ++it) {
            if (NodeToTabletTypes.contains(it->second)) {
                return true;
            }
        }
        return false;
    }

    size_t NodesCount(const TString &hostName) const {
        ui32 nodeId;
        if (TryFromString(hostName, nodeId)) {
            return HasNode(nodeId) ? 1 : 0;
        }

        return HostNameToNodeId.count(hostName);
    }

    const TNodes &AllNodes() const {
        return Nodes;
    }

    bool HasTablet(ui64 id) const {
        return Tablets.contains(id);
    }

    const TTabletInfo &Tablet(ui64 id) const {
        Y_ABORT_UNLESS(HasTablet(id));
        return Tablets.find(id)->second;
    }

    const TTablets &AllTablets() const {
        return Tablets;
    }

    bool NodeHasRunningSystemTablet(ui32 nodeId) const;

    bool HostHasRunningSystemTablet(const TString &hostName) const;

    bool HasPDisk(TPDiskID pdId) const {
        return PDisks.contains(pdId);
    }

    bool HasPDisk(const TString &name) const {
        if (!TPDiskInfo::IsDeviceName(name)) {
            return false;
        }

        auto id = TPDiskInfo::NameToId(name);
        return PDisks.contains(id);
    }

    bool HasPDisk(const TString &hostName, const TString &path) const {
        return !!HostNamePathToPDiskId(hostName, path);
    }

    const TPDiskInfo &PDisk(TPDiskID pdId) const {
        Y_ABORT_UNLESS(HasPDisk(pdId));
        return *PDisks.find(pdId)->second;
    }

    const TPDiskInfo &PDisk(const TString &name) const {
        auto id = TPDiskInfo::NameToId(name);
        return PDisk(id);
    }

    const TPDiskInfo &PDisk(const TString &hostName, const TString &path) const {
        return PDisk(HostNamePathToPDiskId(hostName, path));
    }

    size_t PDisksCount() const {
        return PDisks.size();
    }

    const TPDisks &AllPDisks() const {
        return PDisks;
    }

    bool HasVDisk(const TVDiskID &vdId) const {
        return VDisks.contains(vdId);
    }

    bool HasVDisk(const TString &name) const {
        if (!TVDiskInfo::IsDeviceName(name)) {
            return false;
        }

        auto id = TVDiskInfo::NameToId(name);
        return VDisks.contains(id);
    }

    const TVDiskInfo &VDisk(const TVDiskID &vdId) const {
        Y_ABORT_UNLESS(HasVDisk(vdId));
        return *VDisks.find(vdId)->second;
    }

    const TVDiskInfo &VDisk(const TString &name) const {
        auto id = TVDiskInfo::NameToId(name);
        return VDisk(id);
    }

    size_t VDisksCount() const {
        return VDisks.size();
    }

    const TVDisks &AllVDisks() const {
        return VDisks;
    }

    bool HasBSGroup(ui32 groupId) const {
        return BSGroups.contains(groupId);
    }

    const TBSGroupInfo &BSGroup(ui32 groupId) const {
        Y_ABORT_UNLESS(HasBSGroup(groupId));
        return BSGroups.find(groupId)->second;
    }

    size_t BSGroupsCount() const {
        return BSGroups.size();
    }

    const TBSGroups &AllBSGroups() const {
        return BSGroups;
    }

    void SetHasDDiskPools(bool value) {
        HasDDiskPools = value;
    }

    std::optional<bool> GetHasDDiskPools() const {
        return HasDDiskPools;
    }

    void SetSupportsStaticGroupDonorReporting(bool value) {
        SupportsStaticGroupDonorReporting = value;
    }

    bool GetSupportsStaticGroupDonorReporting() const {
        return SupportsStaticGroupDonorReporting;
    }

    void AddDDiskSlot(const NKikimrBlobStorage::TVSlotId& slot) {
        DDiskSlots.push_back(slot);
    }

    const auto& GetDDiskSlots() const {
        return DDiskSlots;
    }

    void SetDDiskPoolName(ui32 nodeId, ui32 pdiskId, ui32 slotId, const TString& name) {
        DDiskPoolNames[nodeId][(ui64(pdiskId) << 32) | slotId] = name;
    }

    TString GetDDiskPoolName(ui32 nodeId, ui32 pdiskId, ui32 slotId) const {
        const auto node = DDiskPoolNames.find(nodeId);
        if (node == DDiskPoolNames.end()) {
            return {};
        }
        const auto disk = node->second.find((ui64(pdiskId) << 32) | slotId);
        return disk == node->second.end() ? TString{} : disk->second;
    }

    void UpdateDDiskState(ui32 nodeId, const NKikimrWhiteboard::TDDiskStateInfo& info) {
        DDiskStateInfo[nodeId][(ui64(info.GetPDiskId()) << 32) | info.GetDDiskSlotId()] = info;
    }

    const NKikimrWhiteboard::TDDiskStateInfo* FindDDiskState(ui32 nodeId, ui32 pdiskId, ui32 slotId) const {
        const auto node = DDiskStateInfo.find(nodeId);
        if (node == DDiskStateInfo.end()) {
            return nullptr;
        }
        const auto disk = node->second.find((ui64(pdiskId) << 32) | slotId);
        return disk == node->second.end() ? nullptr : &disk->second;
    }

    TInstant GetTimestamp() const {
        return Timestamp;
    }

    void SetTimestamp(TInstant timestamp);

    void AddNode(const TEvInterconnect::TNodeInfo &info, const TActorContext *ctx);
    void SetNodeState(ui32 nodeId, NKikimrCms::EState state, const NKikimrWhiteboard::TSystemStateInfo &info);
    void ClearNode(ui32 nodeId);
    void AddTablet(ui32 nodeId, const NKikimrWhiteboard::TTabletStateInfo &info);
    void AddPDisk(const NKikimrBlobStorage::TBaseConfig::TPDisk &info);
    void UpdatePDiskState(const TPDiskID &id, const NKikimrWhiteboard::TPDiskStateInfo &info);
    void AddVDisk(const NKikimrBlobStorage::TBaseConfig::TVSlot &info);
    void UpdateVDiskState(const TVDiskID &id, const NKikimrWhiteboard::TVDiskStateInfo &info);
    void AddNodeVDiskState(ui32 nodeId, const NKikimrWhiteboard::TEvVDiskStateResponse &info);
    // Fill TBSGroupInfo from BaseConfig and attach the group to its VDisks.
    // Copies GroupId, ErasureSpecies, VSlotIds, and DDisk. Default DDisk is
    // false when the field is absent.
    void AddBSGroup(const NKikimrBlobStorage::TBaseConfig::TGroup &info);
    void AddNodeTenants(ui32 nodeId, const NKikimrTenantPool::TTenantPoolStatus &info);

    void AddNodeTempLock(ui32 nodeId, const NKikimrCms::TAction &action, const TString &requestId);
    void AddPDiskTempLock(TPDiskID pdiskId, const NKikimrCms::TAction &action, const TString &requestId);
    void AddVDiskTempLock(TVDiskID vdiskId, const NKikimrCms::TAction &action, const TString &requestId);

    ui64 AddLocks(const TPermissionInfo &permission, const TActorContext *ctx);

    ui64 AddLocks(const NKikimrCms::TPermission &permission, const TString &requestId,
            const TString &owner, i32 priority, const TActorContext *ctx)
    {
        return AddLocks({permission, requestId, owner, priority}, ctx);
    }

    ui64 AddExternalLocks(const TNotificationInfo &notification, const TActorContext *ctx);

    TSet<TLockableItem *> FindLockedItems(const NKikimrCms::TAction &action, const TActorContext *ctx);

    void SetHostMarkers(const TString &hostName, const THashSet<NKikimrCms::EMarker> &markers);
    void ResetHostMarkers(const TString &hostName);

    void ApplyDowntimes(const TDowntimes &downtimes);
    void UpdateDowntimes(TDowntimes &downtimes, const TActorContext &ctx);

    ui64 AddTempLocks(const NKikimrCms::TAction &action, i32 priority, const TString &requestId, const TActorContext *ctx);
    ui64 ScheduleActions(const TRequestInfo &request, const TActorContext *ctx);
    void UnscheduleActions(const TString &requestId);

    void SetPriorityToCheck(i32 priority);
    void ResetPriorityToCheck();

    void RollbackLocks(ui64 point);
    ui64 PushRollbackPoint() {
        LogManager.PushRollbackPoint();
        return ++RollbackPoint;
    }

    void MigrateOldInfo(TClusterInfoPtr old);
    void ApplyInitialNodeTenants(const TActorContext& ctx, const THashMap<ui32, TString>& nodeTenants);

    void DebugDump(const TActorContext &ctx) const;

    void SetTenantsInfo(bool value) { HasTenantsInfo = value; }

    bool IsOutdated() const { return Outdated; }
    void SetOutdated(bool val) { Outdated = val; }

    static EGroupConfigurationType VDiskConfigurationType(const TVDiskID &vdId) {
        return TGroupID(vdId.GroupID).ConfigurationType();
    }

    static bool IsStaticGroupVDisk(const TVDiskID &vdId) { return EGroupConfigurationType::Static == VDiskConfigurationType(vdId); }
    static bool IsDynamicGroupVDisk(const TVDiskID &vdId) { return EGroupConfigurationType::Dynamic == VDiskConfigurationType(vdId); }

    // Computes cluster roles for the given node and appends them to the
    // repeated `roles` field of the maintenance Node message.
    void FillNodeRoles(const TNodeInfo &node, Ydb::Maintenance::Node &out) const;

private:
    TNodeInfo &NodeRef(ui32 nodeId) const {
        CheckNodeExistenceWithVerify(nodeId);
        return *Nodes.find(nodeId)->second;
    }

    TVector<TNodeInfo *> NodePtrs(const TString &hostName, const TServices &filterByServices = {}) {
        TVector<TNodeInfo *> nodes;

        ui32 nodeId;
        if (TryFromString(hostName, nodeId)) {
            if (HasNode(nodeId)) {
                nodes.push_back(&NodeRef(nodeId));
            }
            return nodes;
        }

        auto range = HostNameToNodeId.equal_range(hostName);
        for (auto it = range.first; it != range.second; ++it) {
            nodeId = it->second;

            CheckNodeExistenceWithVerify(nodeId);
            auto &node = NodeRef(nodeId);

            if (filterByServices && !(node.Services & filterByServices)) {
                continue;
            }

            nodes.push_back(&node);
        }

        return nodes;
    }

    TPDiskInfo &PDiskRef(TPDiskID pdId) {
        Y_ABORT_UNLESS(HasPDisk(pdId));
        return *PDisks.find(pdId)->second;
    }

    TPDiskInfo &PDiskRef(const TString &name) {
        TPDiskID id = TPDiskInfo::NameToId(name);
        return PDiskRef(id);
    }

    TPDiskInfo &PDiskRef(const TString &hostName, const TString &path) {
        return PDiskRef(HostNamePathToPDiskId(hostName, path));
    }

    TVDiskInfo &VDiskRef(const TVDiskID &vdId) {
        Y_ABORT_UNLESS(HasVDisk(vdId));
        return *VDisks.find(vdId)->second;
    }

    TVDiskInfo &VDiskRef(const TString &name) {
        TVDiskID id = TVDiskInfo::NameToId(name);
        return VDiskRef(id);
    }

    TBSGroupInfo &BSGroupRef(ui32 groupId) {
        Y_ABORT_UNLESS(HasBSGroup(groupId));
        return BSGroups.find(groupId)->second;
    }

    TPDiskID HostNamePathToPDiskId(const TString &hostName, const TString &path) const {
        auto pr = HostNameToNodeId.equal_range(hostName);
        for (auto it = pr.first; it != pr.second; ++it) {
            const ui32 nodeId = it->second;
            CheckNodeExistenceWithVerify(nodeId);
            const auto &node = Node(nodeId);
            for (const auto &id : node.PDisks) {
                Y_ABORT_UNLESS(HasPDisk(id));
                if (PDisk(id).Path == path) {
                    return id;
                }
            }
        }
        return TPDiskID();
    }

    TNodes Nodes;
    TTablets Tablets;
    TRunningSystemTabletsByNode RunningSystemTabletsByNode;
    TPDisks PDisks;
    TVDisks VDisks;
    TBSGroups BSGroups;
    THashMap<ui32, THashMap<ui64, NKikimrWhiteboard::TDDiskStateInfo>> DDiskStateInfo;
    THashMap<ui32, THashMap<ui64, TString>> DDiskPoolNames;
    TVector<NKikimrBlobStorage::TVSlotId> DDiskSlots;
    std::optional<bool> HasDDiskPools;
    bool SupportsStaticGroupDonorReporting = false;
    TInstant Timestamp;
    ui64 RollbackPoint = 0;
    bool HasTenantsInfo = false;
    bool Outdated = false;
    bool StateStorageInfoReceived;

    // Fast access structures.
    TMultiMap<TString, ui32> HostNameToNodeId;
    TMultiMap<TString, ui32> TenantToNodeId;
    THashMap<TString, TLockableItemPtr> LockableItems;
    THashMap<ui32, TStateStorageReplicaRings> StateStorageNodeToRings;

public:
    using TSysNodesCheckers = THashMap<NKikimrConfig::TBootstrap::ETabletType, TSimpleSharedPtr<TSysTabletsNodesCounter>>;
    bool IsLocalBootConfDiffersFromConsole = false;
    NKikimrConfig::TBootstrap BootstrapConfig;
    THashMap<ui32, TVector<NKikimrConfig::TBootstrap::ETabletType>> NodeToTabletTypes;

    THashMap<TPileId, TSysNodesCheckers> SysNodesCheckers;

    TIntrusiveConstPtr<TStateStorageInfo> StateStorageInfo;
    TVector<TVector<TStateStorageRingInfoPtr>> StateStorageRings;

    THashMap<ui32, ui32> NodeIdToPileId;
    bool IsBridgeMode = false;
};

inline bool ActionRequiresHost(NKikimrCms::TAction::EType type) {
    return type != NKikimrCms::TAction::ADD_HOST
        && type != NKikimrCms::TAction::ADD_DEVICES
        && type != NKikimrCms::TAction::REPLACE_DEVICES
        && type != NKikimrCms::TAction::REMOVE_DEVICES;
}

inline bool ActionRequiresHost(const NKikimrCms::TAction &action) {
    return ActionRequiresHost(action.GetType());
}

} // namespace NKikimr::NCms
