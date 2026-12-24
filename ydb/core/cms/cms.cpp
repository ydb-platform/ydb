#include "cms_impl.h"
#include "erasure_checkers.h"
#include "ddisk_usage.h"
#include "info_collector.h"
#include "node_checkers.h"
#include "scheme.h"
#include "sentinel.h"

#include <ydb/core/actorlib_impl/long_timer.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/auth.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/statestorage_impl.h>
#include <ydb/core/base/ticket_parser.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/base/services/blobstorage_service_id.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_events.h>
#include <ydb/core/cms/console/config_helpers.h>
#include <ydb/core/erasure/erasure.h>
#include <ydb/core/protos/blobstorage_ddisk.pb.h>
#include <ydb/core/protos/cms.pb.h>
#include <ydb/core/protos/config_units.pb.h>
#include <ydb/core/protos/counters_cms.pb.h>
#include <ydb/core/protos/feature_flags.pb.h>
#include <ydb/core/tablet_flat/tablet_flat_executed.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/interconnect/interconnect.h>
#include <library/cpp/monlib/service/pages/templates.h>
#include <library/cpp/time_provider/time_provider.h>

#include <util/datetime/base.h>
#include <util/generic/map.h>
#include <util/generic/serialized_enum.h>
#include <util/string/builder.h>
#include <util/string/join.h>
#include <util/string/printf.h>
#include <util/str_stl.h>
#include <util/system/hostname.h>

#include <algorithm>
#include <cmath>
#include <numeric>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CMS

namespace NKikimr::NCms {

using namespace NNodeWhiteboard;
using namespace NKikimrCms;

namespace {

constexpr size_t MAX_ISSUES_TO_STORE = 100;

using TUnavailableStateStorageRings =
    TVector<std::pair<const TStateStorageRingInfo*, TStateStorageRingInfo::RingState>>;

void AppendStateStorageRing(TStringBuilder& out, const TStateStorageRingInfo& ring, TStringBuf state = {}) {
    TVector<ui32> nodes;
    nodes.reserve(ring.Replicas.size());
    for (const auto& node : ring.Replicas) {
        nodes.push_back(node->NodeId);
    }
    std::sort(nodes.begin(), nodes.end());
    out << ring.RingId << " (nodes: [" << JoinSeq(", ", nodes) << "]";
    if (!state.empty()) {
        out << ", state: " << state;
    }
    out << ")";
}

TString DescribeStateStorageRings(ui32 ringGroupId, const TStateStorageRingInfo& currentRing,
    const TUnavailableStateStorageRings& unavailableRings)
{
    TStringBuilder details;
    details << ". Ring group: " << ringGroupId << ". Requested ring: ";
    AppendStateStorageRing(details, currentRing);
    details << ". Unavailable rings: [";
    for (size_t i = 0; i < unavailableRings.size(); ++i) {
        if (i) {
            details << ", ";
        }
        const auto& [ring, state] = unavailableRings[i];
        AppendStateStorageRing(details, *ring, TStateStorageRingInfo::RingStateToString(state));
    }
    return details << "]";
}

TAction::TIssue ConvertIssue(const TReason& reason) {
    TAction::TIssue issue;
    switch (reason.GetType()) {
        case TReason::EType::Generic:
            issue.SetType(TAction::TIssue::GENERIC);
            break;
        case TReason::EType::TooManyUnavailableVDisks:
            issue.SetType(TAction::TIssue::TOO_MANY_UNAVAILABLE_VDISKS);
            break;
        case TReason::EType::TooManyUnavailableStateStorageRings:
            issue.SetType(TAction::TIssue::TOO_MANY_UNAVAILABLE_STATE_STORAGE_RINGS);
            break;
        case TReason::EType::DisabledNodesLimitReached:
            issue.SetType(TAction::TIssue::DISABLED_NODES_LIMIT_REACHED);
            break;
        case TReason::EType::TenantDisabledNodesLimitReached:
            issue.SetType(TAction::TIssue::TENANT_DISABLED_NODES_LIMIT_REACHED);
            break;
        case TReason::EType::SysTabletsNodeLimitReached:
            issue.SetType(TAction::TIssue::SYS_TABLETS_NODE_LIMIT_REACHED);
            break;
    }
    issue.SetMessage(reason.GetMessage());
    return issue;
}

} // anonymous namespace

void TCms::DefaultSignalTabletActive(const TActorContext &)
{
    // must be empty
}

void TCms::OnActivateExecutor(const TActorContext &ctx)
{
    State->EnableCMSRequestPriorities = AppData(ctx)->FeatureFlags.GetEnableCMSRequestPriorities();
    State->EnableSingleCompositeActionGroup = AppData(ctx)->FeatureFlags.GetEnableSingleCompositeActionGroup();

    Executor()->RegisterExternalTabletCounters(TabletCountersPtr.Release());

    State->CmsTabletId = TabletID();
    State->CmsActorId = SelfId();

    ctx.Send(MakeBlobStorageNodeWardenID(ctx.SelfID.NodeId()), NActors::NewEvent<TEvNodeWardenQueryStorageConfig>(true));

    SubscribeForConfig(ctx);

    Execute(CreateTxInitScheme(), ctx);
}

void TCms::OnDetach(const TActorContext &ctx)
{
    YDB_LOG_DEBUG_CTX(ctx, "TCms::OnDetach");

    Die(ctx);
}

void TCms::OnTabletDead(TEvTablet::TEvTabletDead::TPtr &ev, const TActorContext &ctx)
{
    Y_UNUSED(ev);

    YDB_LOG_INFO_CTX(ctx, "OnTabletDead",
        {"tabletId", TabletID()});

    Die(ctx);
}

namespace {
    struct TNodeVDisksStatus {
        ui32 Up;
        ui32 Down;
        ui32 Restart;
    };

    void CalculateNodeVDisksStatus(const TClusterInfoPtr clusterInfo, const TNodeInfoPtr node,
                                   THashMap<ui32, TNodeVDisksStatus>& nodeVDisksStatus) {
        ui32 up = 0;
        ui32 down = 0;
        ui32 restart = 0;
        for (const auto& vdiskID : node->VDisks) {
            const auto& vdisk = clusterInfo->VDisk(vdiskID);
            switch (vdisk.State) {
                case NKikimrCms::EState::UNKNOWN:
                    break;
                case NKikimrCms::EState::DOWN:
                    ++down;
                    break;
                case NKikimrCms::EState::RESTART:
                    ++restart;
                    break;
                case NKikimrCms::EState::UP:
                    ++up;
                    break;
            }
        }
        nodeVDisksStatus[node->NodeId].Up = up;
        nodeVDisksStatus[node->NodeId].Down = down;
        nodeVDisksStatus[node->NodeId].Restart = restart;
    }
} // namespace

void TCms::GenerateNodeState(IOutputStream& out)
{
    THashMap<ui32, TNodeVDisksStatus> nodeVDisksStatusMap;

    ui32 totalVDisksUp = 0;
    ui32 totalVDisksRestart = 0;
    ui32 totalVDisksDown = 0;

    for (const auto& node: ClusterInfo->AllNodes()) {
        CalculateNodeVDisksStatus(ClusterInfo, node.second, nodeVDisksStatusMap);
        totalVDisksUp += nodeVDisksStatusMap[node.first].Up;
        totalVDisksDown += nodeVDisksStatusMap[node.first].Down;
        totalVDisksRestart += nodeVDisksStatusMap[node.first].Restart;
    }

    HTML(out) {
        TAG(TH3) {
            out << "Nodes with state";
        }
        TAG(TH4) {
            out << "ClusterInfo last update timestamp: " << ClusterInfo->GetTimestamp();
        }
        TAG(TH4) {
            out << "Total VDisks State. UP: " << totalVDisksUp << ", Restart = " << totalVDisksRestart << ", Down = " << totalVDisksDown;
        }
        TABLE_SORTABLE() {
            TABLEHEAD() {
                TABLER() {
                    TABLED() {
                        out << "NodeID";
                    }
                    TABLED() {
                        out << "Host";
                    }
                    TABLED() {
                        out << "State";
                    }
                    TABLED() {
                        out << "InMemoryState";
                    }
                    TABLED() {
                        out << "Tenant";
                    }
                    TABLED() {
                        out << "VDisksUp";
                    }
                    TABLED() {
                        out << "VDisksDown";
                    }
                    TABLED() {
                        out << "VDisksRestart";
                    }
                    if (ClusterInfo->IsBridgeMode) {
                        TABLED() {
                            out << "PileId";
                        }
                    }
                }
            }
            TABLEBODY() {
                for (const auto& node : ClusterInfo->AllNodes()) {
                    auto currentInMemoryState = INodesChecker::NODE_STATE_UNSPECIFIED;
                    const auto& nodes = ClusterInfo->ClusterNodes[node.second->PileId.GetOrElse(0)]->GetNodes();
                    if (nodes.contains(node.first)) {
                        currentInMemoryState = nodes.at(node.first).State;
                    }
                    TABLER() {
                        TABLED() {
                            out << node.first;
                        }
                        TABLED() {
                            out << node.second->Host;
                        }
                        TABLED() {
                            out << node.second->State;
                        }
                        TABLED() {
                            out << currentInMemoryState;
                        }
                        TABLED() {
                            out << node.second->Tenant;
                        }
                        if (node.second->VDisks) {
                            TABLED() {
                                out << nodeVDisksStatusMap[node.first].Up;
                            }
                            TABLED() {
                                out << nodeVDisksStatusMap[node.first].Down;
                            }
                            TABLED() {
                                out << nodeVDisksStatusMap[node.first].Restart;
                            }
                        }
                        if (ClusterInfo->IsBridgeMode) {
                            TABLED() {
                                if (node.second->PileId) {
                                    out << *node.second->PileId;
                                } else {
                                    out << "-";
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

TString TCms::GenerateStat()
{
    TStringStream str;
    HTML(str) {
        TAG(TH2) { str << "Cluster management system tablet";}
        GenerateNodeState(str);
    }
    return str.Str();
}

bool TCms::OnRenderAppHtmlPage(NMon::TEvRemoteHttpInfo::TPtr ev, const TActorContext& ctx)
{
    if (!ev) {
        return true;
    }

    ScheduleUpdateClusterInfo(ctx, true);

    TString str = GenerateStat();
    ctx.Send(ev->Sender, new NMon::TEvRemoteHttpInfoRes(std::move(str)));
    return true;
}

void TCms::Enqueue(TAutoPtr<IEventHandle> &ev)
{
    InitQueue.push(ev);
}

void TCms::ProcessInitQueue(const TActorContext &ctx)
{
    while (!InitQueue.empty()) {
        TAutoPtr<IEventHandle> &ev = InitQueue.front();
        ctx.Send(ev.Release());
        InitQueue.pop();
    }
}

void TCms::SubscribeForConfig(const TActorContext &ctx)
{
    NConsole::SubscribeViaConfigDispatcher(ctx, {(ui32)NKikimrConsole::TConfigItem::CmsConfigItem,
        (ui32)NKikimrConsole::TConfigItem::FeatureFlagsItem}, ctx.SelfID);
}

void TCms::AdjustInfo(TClusterInfoPtr &info, const TActorContext &ctx) const
{
    for (const auto &entry : State->Permissions)
        info->AddLocks(entry.second, &ctx);
    for (const auto &entry : State->ScheduledRequests)
        info->ScheduleActions(entry.second, &ctx);
    for (const auto &entry : State->Notifications)
        info->AddExternalLocks(entry.second, &ctx);
    for (const auto &entry : State->HostMarkers)
        info->SetHostMarkers(entry.first, entry.second);
}

namespace {
    THashMap<NKikimrCms::TStatus::ECode, ui32> BuildCodesRateMap(std::initializer_list<NKikimrCms::TStatus::ECode> l) {
        ui32 nextCodeRate = 0;
        THashMap<NKikimrCms::TStatus::ECode, ui32> m;
        for (auto it = l.begin(); it != l.end(); ++it, ++nextCodeRate) {
            m[*it] = nextCodeRate;
        }
        return m;
    }
}

bool TCms::CheckPermissionRequest(const TPermissionRequest &request,
                                  TPermissionResponse &response,
                                  TPermissionRequest &scheduled,
                                  const TString &requestId,
                                  const TActorContext &ctx)
{
    static THashMap<EStatusCode, ui32> CodesRate = BuildCodesRateMap({
        TStatus::DISALLOW_TEMP,
        TStatus::DISALLOW_TEMP_SYS_TABLET,
        TStatus::ERROR_TEMP,
        TStatus::DISALLOW,
        TStatus::WRONG_REQUEST,
        TStatus::ERROR,
        TStatus::NO_SUCH_HOST,
        TStatus::NO_SUCH_DEVICE,
        TStatus::ALLOW_PARTIAL,
        TStatus::ALLOW,
        TStatus::UNKNOWN,
    });
    bool allowPartial = request.GetPartialPermissionAllowed();
    const bool maintenanceEviction = request.GetEvictVDisks()
        && (request.HasMaintenanceTaskId() || State->MaintenanceRequests.contains(requestId));
    const bool schedule = (request.GetSchedule() || request.GetEvictVDisks()) && (!request.GetDryRun() || maintenanceEviction);

    if (request.GetEvictVDisks() && request.ActionsSize() > 1) {
        response.MutableStatus()->SetCode(TStatus::WRONG_REQUEST);
        response.MutableStatus()->SetReason("Cannot perform several actions and evict vdisks");
        return false;
    }

    response.MutableStatus()->SetCode(TStatus::ALLOW);
    if (schedule) {
        scheduled.SetUser(request.GetUser());
        scheduled.SetPartialPermissionAllowed(allowPartial);
        scheduled.SetSchedule(request.GetSchedule());
        scheduled.SetEvictVDisks(request.GetEvictVDisks());
        scheduled.SetReason(request.GetReason());
        if (request.HasDuration())
            scheduled.SetDuration(request.GetDuration());
        scheduled.SetTenantPolicy(request.GetTenantPolicy());
        scheduled.SetAvailabilityMode(request.GetAvailabilityMode());
        if (request.HasPriority()) {
            scheduled.SetPriority(request.GetPriority());
        }
        if (request.HasMaxPermissionCount()) {
            scheduled.SetMaxPermissionCount(request.GetMaxPermissionCount());
        }
    }

    YDB_LOG_INFO_CTX(ctx, "Check request",
        {"request", request.ShortDebugString()});

    switch (request.GetAvailabilityMode()) {
    case MODE_MAX_AVAILABILITY:
    case MODE_KEEP_AVAILABLE:
    case MODE_FORCE_RESTART:
        break;
    case MODE_SMART_AVAILABILITY:
        if (!AppData(ctx)->FeatureFlags.GetEnableCmsSmartAvailabilityMode()) {
            response.MutableStatus()->SetCode(TStatus::WRONG_REQUEST);
            response.MutableStatus()->SetReason("Smart availability mode is not enabled. "
                                                "Enable feature flag EnableCmsSmartAvailabilityMode");
            return false;
        }
        break;
    default:
        response.MutableStatus()->SetCode(TStatus::WRONG_REQUEST);
        response.MutableStatus()
            ->SetReason(Sprintf("Unsupported availability mode: %s",
                                EAvailabilityMode_Name(request.GetAvailabilityMode()).data()));
        return false;
    };

    auto point = ClusterInfo->PushRollbackPoint();
    size_t storedIssues = 0;
    size_t processedActions = 0;
    // A granted eviction lock retains a request without actions. Refresh it
    // even when the lock already consumes the entire quota.
    const bool capEnabled = allowPartial && request.HasMaxPermissionCount() && request.ActionsSize();
    const ui32 maxPermissions = capEnabled ? request.GetMaxPermissionCount() : 0;
    bool capHit = capEnabled && maxPermissions == 0;

    if (capHit) {
        response.MutableStatus()->SetCode(TStatus::DISALLOW_TEMP);
        response.MutableStatus()->SetReason(
            "MaxPermissionCount cap exhausted: complete in-flight actions before requesting new ones");
        response.SetDeadline((TActivationContext::Now() + State->Config.DefaultRetryTime).GetValue());
    }
    TVector<const TAction*> sysTabletDeferredActions;

    enum class EActionResult {
        Ok,
        Stop,
        CapHit,
    };

    auto processAction = [&](const TAction &action, bool allowDefer) -> EActionResult {
        TDuration permissionDuration = State->Config.DefaultPermissionDuration;
        if (request.HasDuration())
            permissionDuration = TDuration::MicroSeconds(request.GetDuration());
        if (action.HasDuration())
            permissionDuration = TDuration::MicroSeconds(action.GetDuration());

        TActionOptions opts(permissionDuration);
        opts.TenantPolicy = request.GetTenantPolicy();
        opts.AvailabilityMode = request.GetAvailabilityMode();
        opts.PartialPermissionAllowed = allowPartial;
        opts.Priority = request.GetPriority();
        opts.RequestId = requestId;
        opts.CapEnabled = allowDefer && capEnabled;

        TErrorInfo error;

        YDB_LOG_DEBUG_CTX(ctx, "Checking action",
            {"action", action.ShortDebugString()});

        bool prepared = !request.GetEvictVDisks();
        if (!prepared) {
            prepared = CheckEvictVDisks(action, error);
        }

        if (prepared && CheckAction(action, opts, error, ctx)) {
            YDB_LOG_DEBUG_CTX(ctx, "Result: ALLOW");

            auto *permission = response.AddPermissions();
            permission->MutableAction()->CopyFrom(action);
            permission->MutableAction()->ClearIssue();
            permission->SetDeadline(error.Deadline.GetValue());
            AddPermissionExtensions(action, *permission);

            ClusterInfo->AddTempLocks(action, request.GetPriority(), requestId, &ctx);

            if (capEnabled && static_cast<ui32>(response.PermissionsSize()) >= maxPermissions) {
                YDB_LOG_DEBUG_CTX(ctx, "MaxPermissionCount cap reached, deferring remaining actions",
                    {"maxPermissions", maxPermissions});
                return EActionResult::CapHit;
            }
            return EActionResult::Ok;
        }

        if (allowDefer && error.Code == TStatus::DISALLOW_TEMP_SYS_TABLET) {
            YDB_LOG_DEBUG_CTX(ctx, "Result: DISALLOW_TEMP_SYS_TABLET",
                {"deferringAction", action.ShortDebugString().data()});
            sysTabletDeferredActions.push_back(&action);
            return EActionResult::Ok;
        }

        YDB_LOG_DEBUG_CTX(ctx, "Result",
            {"error", ToString(error.Code)},
            {"reason", error.Reason.GetMessage()});

        if (CodesRate[response.GetStatus().GetCode()] > CodesRate[error.Code]) {
            response.MutableStatus()->SetCode(error.Code);
            response.MutableStatus()->SetReason(error.Reason.GetMessage());
            if (error.Code == TStatus::DISALLOW_TEMP
                || error.Code == TStatus::ERROR_TEMP)
                response.SetDeadline(error.Deadline.GetValue());
        }

        if (schedule) {
            auto *scheduledAction = scheduled.AddActions();
            scheduledAction->CopyFrom(action);

            // Limit stored issues to avoid overloading the local database
            if (storedIssues < MAX_ISSUES_TO_STORE) {
                *scheduledAction->MutableIssue() = ConvertIssue(error.Reason);
                ++storedIssues;
            } else {
                scheduledAction->ClearIssue();
            }
        }

        return allowPartial ? EActionResult::Ok : EActionResult::Stop;
    };

    for (const auto &action : request.GetActions()) {
        if (capHit) {
            break;
        }

        const EActionResult result = processAction(action, /* allowDefer = */ true);
        if (result == EActionResult::Stop) {
            break;
        }
        if (result == EActionResult::CapHit) {
            capHit = true;
        }

        ++processedActions;
    }

    while (capEnabled && !capHit && !sysTabletDeferredActions.empty()) {
        const TAction *deferredAction = sysTabletDeferredActions.back();
        sysTabletDeferredActions.pop_back();
        const EActionResult result = processAction(*deferredAction, /* allowDefer = */ false);
        if (result == EActionResult::Stop) {
            break;
        }
        if (result == EActionResult::CapHit) {
            capHit = true;
        }
    }

    ClusterInfo->RollbackLocks(point);

    auto scheduleTail = [&](const TAction &action) {
        auto* scheduledAction = scheduled.MutableActions()->Add();
        scheduledAction->CopyFrom(action);
        scheduledAction->ClearIssue();
    };

    if (capHit && schedule && processedActions < static_cast<size_t>(request.ActionsSize())) {
        const auto& allActions = request.GetActions();
        auto* mutableActions = scheduled.MutableActions();
        mutableActions->Reserve(mutableActions->size() + (allActions.size() - processedActions));
        std::for_each(allActions.begin() + processedActions, allActions.end(), scheduleTail);
        processedActions = allActions.size();
    }

    if (schedule && !sysTabletDeferredActions.empty()) {
        auto* mutableActions = scheduled.MutableActions();
        mutableActions->Reserve(mutableActions->size() + sysTabletDeferredActions.size());
        std::for_each(sysTabletDeferredActions.begin(), sysTabletDeferredActions.end(),
            [&scheduleTail](const TAction *deferredAction) {
                scheduleTail(*deferredAction);
            });
    }

    // Handle partial permission and reject cases. Partial permission requires
    // removal of rejected action status. Reject means we have to clear all
    // permissions.
    if (response.PermissionsSize() < request.ActionsSize()) {
        if (response.PermissionsSize() && allowPartial) {
            response.MutableStatus()->SetCode(TStatus::ALLOW_PARTIAL);
            response.MutableStatus()->ClearReason();
            response.ClearDeadline();
        } else {
            response.ClearPermissions();
        }
    }

    // Scheduled actions were collected in the actions check loop for partial
    // permissions only. Process other cases here: schedule all actions on
    // temporary errors and nothing on other errors.
    if (schedule && response.GetStatus().GetCode() != TStatus::ALLOW_PARTIAL) {
        if (response.GetStatus().GetCode() == TStatus::DISALLOW_TEMP
            || response.GetStatus().GetCode() == TStatus::ERROR_TEMP)
        {
            if (!allowPartial) {
                // Only the first problem action was scheduled during
                // the actions check loop. Merge it with rest actions.
                Y_ABORT_UNLESS(scheduled.ActionsSize() == 1);
                TAction::TIssue issue = std::move(*scheduled.MutableActions()->begin()->MutableIssue());
                scheduled.MutableActions()->CopyFrom(request.GetActions());
                for (auto &action : *scheduled.MutableActions()) {
                    action.ClearIssue();
                }
                *scheduled.MutableActions(processedActions)->MutableIssue() = std::move(issue);
            }
        } else {
            scheduled.ClearActions();
        }
    }

    if (maintenanceEviction && scheduled.ActionsSize()) {
        response.MutablePendingEviction()->CopyFrom(scheduled.GetActions(0));
    }

    return response.GetStatus().GetCode() == TStatus::ALLOW
        || response.GetStatus().GetCode() == TStatus::ALLOW_PARTIAL;
}

bool TCms::IsActionHostValid(const TAction &action, TErrorInfo &error) const
{
    if (!ClusterInfo->HasNode(action.GetHost())
        && ActionRequiresHost(action)) {
        error.Code = TStatus::NO_SUCH_HOST;
        error.Reason = Sprintf("Unknown host '%s'", action.GetHost().data());
        return false;
    }

    if (ClusterInfo->HasNode(action.GetHost())
        && action.GetType() == TAction::ADD_HOST) {
        error.Code = TStatus::WRONG_REQUEST;
        error.Reason = Sprintf("Host '%s' already exists", action.GetHost().data());
        return false;
    }
#if 0
    if (ActionRequiresHost(action)
        && ClusterInfo->NodesCount(action.GetHost()) > 1) {
        error.Code = TStatus::WRONG_REQUEST;
        error.Reason = Sprintf("Multiple nodes on host '%s'", ~action.GetHost());
        return false;
    }
#endif
    return true;
}

bool TCms::ParseServices(const TAction &action, TServices &services, TErrorInfo &error) const {
    for (const auto &service : action.GetServices()) {
        EService value;
        if (!TryFromString(service, value)) {
            error.Code = TStatus::WRONG_REQUEST;
            error.Reason = Sprintf("Invalid service '%s' (supported services: %s)",
                                   service.data(), GetEnumAllNames<EService>().data());
            return false;
        }

        services |= value;
    }

    return true;
}

void TCms::AddPermissionExtensions(const TAction& action, TPermission& perm) const
{
    switch (action.GetType()) {
        case TAction::RESTART_SERVICES:
        case TAction::SHUTDOWN_HOST:
        case TAction::REBOOT_HOST:
        case TAction::DRAIN_NODE:
            AddHostExtensions(action.GetHost(), perm);
            break;
        default:
            break;
    }
}

void TCms::AddHostExtensions(const TString& host, TPermission& perm) const
{
    auto * ext = perm.AddExtentions();
    ext->SetType(HostInfo);

    for (const TNodeInfo * node : ClusterInfo->HostNodes(host)) {
        auto * host = ext->AddHosts();
        host->SetName(node->Host);
        host->SetState(node->State);
        host->SetNodeId(node->NodeId);
        host->SetInterconnectPort(node->IcPort);
    }
}

bool TCms::CheckAccess(const TString &token,
                       TStatus::ECode &code,
                       TString &error,
                       const TActorContext &ctx)
{
    if (IsAdministrator(AppData(ctx), token)) {
        return true;
    }

    code = TStatus::UNAUTHORIZED;
    error = "You don't have permission for this operation."
        " Contact service admin for cluster management operations.";

    return false;
}

bool TCms::CheckEvictVDisks(const TAction &action, TErrorInfo &error) const {
    if (!State->Sentinel) {
        error.Code = TStatus::ERROR;
        error.Reason = "Unable to evict vdisks while Sentinel (self heal) is disabled";
        return false;
    }

    if (State->Config.SentinelConfig.EvictVDisksStatus == EEvictVDisksStatus::Disabled) {
        error.Code = TStatus::ERROR;
        error.Reason = "Evict vdisks is disabled in Sentinel (self heal)";
        return false;
    }

    switch (action.GetType()) {
        case TAction::RESTART_SERVICES:
        case TAction::SHUTDOWN_HOST:
        case TAction::REBOOT_HOST:
            break;
        default:
            error.Code = TStatus::WRONG_REQUEST;
            error.Reason = TStringBuilder() << "Unable to evict vdisks to perform action: " << action.GetType();
            return false;
    }

    const auto retryAt = TActivationContext::Now() + State->Config.DefaultRetryTime;
    for (const auto node : ClusterInfo->HostNodes(action.GetHost())) {
        if (!node->HasCompleteVDiskState()) {
            error.Deadline = retryAt;
            error.Code = TStatus::DISALLOW_TEMP;
            error.Reason = TStringBuilder() << "Waiting for VDisk status from host " << action.GetHost() << " to confirm donor release";
            return false;
        }
        if (!node->DonorVDisks.empty()) {
            error.Deadline = retryAt;
            error.Code = TStatus::DISALLOW_TEMP;
            error.Reason = TStringBuilder() << "Donor VDisks release from host " << action.GetHost() << " has not yet been completed";
            return false;
        }
        for (const auto &vdiskId : node->VDisks) {
            if (State->Config.HostDrainAllowStaticToRemain
                    && ClusterInfo->GetSupportsStaticGroupDonorReporting()
                    && TClusterInfo::IsStaticGroupVDisk(vdiskId))
            {
                continue;
            }

            error.Code = TStatus::DISALLOW_TEMP;
            error.Deadline = retryAt;
            error.Reason = TStringBuilder() << "VDisks eviction from host " << action.GetHost() << " has not yet been completed";
            return false;
        }
    }

    return true;
}

bool TCms::CheckAction(const TAction &action, const TActionOptions &opts, TErrorInfo &error, const TActorContext &ctx) const {
    if (!IsActionHostValid(action, error))
        return false;

    switch (action.GetType()) {
        case TAction::RESTART_SERVICES:
            return CheckActionRestartServices(action, opts, error, ctx);
        case TAction::SHUTDOWN_HOST:
        case TAction::REBOOT_HOST:
            return CheckActionShutdownHost(action, opts, error, ctx);
        case TAction::REPLACE_DEVICES:
            return CheckActionReplaceDevices(action, opts, error);
        case TAction::DRAIN_NODE:
        case TAction::CORDON_NODE:
            error.Deadline = TActivationContext::Now() + opts.PermissionDuration;
            return true;
        case TAction::START_SERVICES:
        case TAction::STOP_SERVICES:
        case TAction::ADD_HOST:
        case TAction::DECOMMISSION_HOST:
        case TAction::ADD_DEVICES:
        case TAction::REMOVE_DEVICES:
            error.Code = TStatus::ERROR;
            error.Reason = TStringBuilder() << "Unsupported action: " << action.GetType();
            return false;
        default:
            error.Code = TStatus::WRONG_REQUEST;
            error.Reason = TStringBuilder() << "Unknown action: " << static_cast<int>(action.GetType());
            return false;
    }
}

bool TCms::CheckActionShutdownNode(const NKikimrCms::TAction &action,
                                   const TActionOptions &opts,
                                   const TNodeInfo &node,
                                   TErrorInfo &error,
                                   const TActorContext &ctx) const
{
    if (!TryToLockNode(action, opts, node, error)) {
        return false;
    }

    if (!TryToLockVDisks(action, opts, node.VDisks, error)) {
        return false;
    }

    // node is not locked
    if (!TryToLockStateStorageReplica(action, opts, node, error, ctx)) {
        return false;
    }

    if (!AppData(ctx)->DisableCheckingSysNodesCms &&
        !CheckSysTabletsNode(opts, node, error)) {
        return false;
    }

    return true;
}

bool TCms::CheckActionRestartServices(const TAction &action,
                                      const TActionOptions &opts,
                                      TErrorInfo &error,
                                      const TActorContext &ctx) const
{
    TServices services;
    if (!ParseServices(action, services, error))
        return false;

    if (!services) {
        error.Code =  TStatus::WRONG_REQUEST;
        error.Reason = "Empty services list";
        return false;
    }

    bool found = false;
    for (const auto node : ClusterInfo->HostNodes(action.GetHost())) {
        if (node->Services & services) {
            found = true;
            if (!CheckActionShutdownNode(action, opts, *node, error, ctx)) {
                return false;
            }
        }
    }

    if (!found) {
        error.Code =  TStatus::NO_SUCH_SERVICE;
        error.Reason = Sprintf("No such services: %s on host %s",
            JoinSeq(", ", action.GetServices()).c_str(), action.GetHost().c_str());
        return false;
    }

    error.Deadline = TActivationContext::Now() + opts.PermissionDuration;
    return true;
}

bool TCms::CheckActionShutdownHost(const TAction &action,
                                   const TActionOptions &opts,
                                   TErrorInfo &error,
                                   const TActorContext &ctx) const
{
    const bool forciblyAllow = action.GetType() == TAction::REBOOT_HOST;
    for (const auto node : ClusterInfo->HostNodes(action.GetHost())) {
        if (!CheckActionShutdownNode(action, opts, *node, error, ctx)) {
            if (forciblyAllow && node->State == DOWN) {
                continue;
            }
            return false;
        }
    }

    error.Deadline = TActivationContext::Now() + opts.PermissionDuration;
    return true;
}

bool TCms::TryToLockStateStorageReplica(const TAction& action,
                                        const TActionOptions& opts,
                                        const TNodeInfo& node,
                                        TErrorInfo& error,
                                        const TActorContext &ctx) const
{
    TInstant defaultDeadline = TActivationContext::Now() + State->Config.DefaultRetryTime;

    if (!ClusterInfo->IsStateStorageinfoReceived()) {
        error.Code = TStatus::DISALLOW_TEMP;
        error.Reason = "Did not received state storage configuration";
        error.Deadline = defaultDeadline;
        return false;
    }

    const auto* replicaRings = ClusterInfo->FindStateStorageReplicaRings(node.NodeId);
    if (!replicaRings) {
        return true;
    }

    if (ClusterInfo->IsBridgeMode && node.PileId.Empty()) {
        error.Code = TStatus::ERROR;
        error.Reason = "Node doesn't belong to any pile in bridge mode";
        error.Deadline = defaultDeadline;
        return false;
    }

    const auto now = AppData(ctx)->TimeProvider->Now();
    const TDuration duration = TDuration::MicroSeconds(action.GetDuration()) + opts.PermissionDuration;
    for (const auto& [ringGroupId, ringId] : *replicaRings) {
        if (ClusterInfo->StateStorageInfo->RingGroups[ringGroupId].WriteOnly) {
            continue;
        }
        if (!CheckStateStorageRingGroup(ringGroupId, ringId, opts, now, duration, defaultDeadline, error)) {
            return false;
        }
    }
    return true;
}

bool TCms::CheckStateStorageRingGroup(ui32 ringGroupId,
    ui32 currentRing,
    const TActionOptions& opts,
    TInstant now,
    TDuration duration,
    TInstant defaultDeadline,
    TErrorInfo& error) const
{
    const ui32 nToSelect = ClusterInfo->StateStorageInfo->RingGroups[ringGroupId].NToSelect;
    ui8 currentRingState = TStateStorageRingInfo::Unknown;
    bool hasRestartRingsByThisRequest = false;
    ui32 restartRings = 0;
    ui32 lockedRings = 0;
    ui32 disabledRings = 0;
    const TStateStorageRingInfo* currentRingInfo = nullptr;
    TUnavailableStateStorageRings unavailableRings;
    for (auto ringInfo : ClusterInfo->StateStorageRings[ringGroupId]) {
        auto state = ringInfo->CountState(now, State->Config.DefaultRetryTime, duration, opts.RequestId,
                                          State->Config.StateStorageRestartCooldown);
        YDB_LOG_DEBUG("Dump ring",
            {"ring", ringInfo->RingId},
            {"state", TStateStorageRingInfo::RingStateToString(state)});

        // Preserve request ownership in diagnostics before normalizing the state for counting.
        if (state != TStateStorageRingInfo::Ok) {
            unavailableRings.emplace_back(ringInfo.Get(), state);
        }

        if (state == TStateStorageRingInfo::RestartByThisRequest) {
            hasRestartRingsByThisRequest = true;
            state = TStateStorageRingInfo::Restart;
        }

        if (ringInfo->RingId == currentRing) {
            if (state == TStateStorageRingInfo::Disabled) {
                return true;
            }
            currentRingState = state;
            currentRingInfo = ringInfo.Get();
            continue;
        }
        switch (state) {
            case TStateStorageRingInfo::Ok:
                break;
            case TStateStorageRingInfo::Locked:
                ++lockedRings;
                break;
            case TStateStorageRingInfo::Restart:
                ++restartRings;
                break;
            case TStateStorageRingInfo::Disabled:
                ++disabledRings;
                break;
            default:
                break;
        }
    }
    Y_ABORT_UNLESS(currentRingState != TStateStorageRingInfo::Unknown);

    // Add current ring to restart rings
    ++restartRings;

    const ui32 maxAvailabilityLimit = 1;
    const ui32 keepAvailableLimit = (nToSelect - 1) / 2;

    const bool maxAvailabilityOk = restartRings + lockedRings <= maxAvailabilityLimit;
    const bool keepAvailableOk = restartRings + lockedRings + disabledRings <= keepAvailableLimit;

    switch (opts.AvailabilityMode) {
        case MODE_MAX_AVAILABILITY:
            if (!maxAvailabilityOk) {
                error.Code = TStatus::DISALLOW_TEMP;
                error.Reason = TReason(
                    TStringBuilder() << "Too many unavailable state storage rings"
                    << ". Restarting rings: "
                    << (currentRingState == TStateStorageRingInfo::Restart ? restartRings : restartRings - 1)
                    << ". Temporarily locked rings (restart cooldown: " << State->Config.StateStorageRestartCooldown << "): "
                    << (currentRingState == TStateStorageRingInfo::Locked ? lockedRings + 1 : lockedRings)
                    << ". Maximum allowed number of unavailable rings for this mode: " << maxAvailabilityLimit
                    << DescribeStateStorageRings(ringGroupId, *currentRingInfo, unavailableRings),
                    TReason::EType::TooManyUnavailableStateStorageRings
                );
                error.Deadline = defaultDeadline;
                return false;
            }
            break;
        case MODE_KEEP_AVAILABLE:
            if (!keepAvailableOk) {
                error.Code = TStatus::DISALLOW_TEMP;
                error.Reason = TReason(
                    TStringBuilder() << "Too many unavailable state storage rings"
                    << ". Restarting rings: "
                    << (currentRingState == TStateStorageRingInfo::Restart ? restartRings : restartRings - 1)
                    << ". Temporarily locked rings (restart cooldown: " << State->Config.StateStorageRestartCooldown << "): "
                    << (currentRingState == TStateStorageRingInfo::Locked ? lockedRings + 1 : lockedRings)
                    << ". Disabled rings: " << disabledRings
                    << ". Maximum allowed number of unavailable rings for this mode: " << keepAvailableLimit
                    << DescribeStateStorageRings(ringGroupId, *currentRingInfo, unavailableRings),
                    TReason::EType::TooManyUnavailableStateStorageRings
                );
                error.Deadline = defaultDeadline;
                return false;
            }
            break;
        case MODE_FORCE_RESTART:
            break;
        case MODE_SMART_AVAILABILITY: {
            ui32 limit = maxAvailabilityLimit;
            if (maxAvailabilityOk) {
                break;
            }

            if (!hasRestartRingsByThisRequest) {
                limit = keepAvailableLimit;
                if (keepAvailableOk) {
                    break;
                }
            }

            error.Code = TStatus::DISALLOW_TEMP;
            error.Reason = TReason(
                TStringBuilder() << "Too many unavailable state storage rings"
                << ". Restarting rings: "
                << (currentRingState == TStateStorageRingInfo::Restart ? restartRings : restartRings - 1)
                << ". Temporarily locked rings (restart cooldown: " << State->Config.StateStorageRestartCooldown << "): "
                << (currentRingState == TStateStorageRingInfo::Locked ? lockedRings + 1 : lockedRings)
                << ". Maximum allowed number of unavailable rings for this mode: " << limit
                << DescribeStateStorageRings(ringGroupId, *currentRingInfo, unavailableRings),
                TReason::EType::TooManyUnavailableStateStorageRings
            );
            error.Deadline = defaultDeadline;
            return false;
        }
        default:
            error.Code = TStatus::WRONG_REQUEST;
            error.Reason = Sprintf("Unknown availability mode: %s (%" PRIu32 ")",
                                   EAvailabilityMode_Name(opts.AvailabilityMode).data(),
                                   static_cast<ui32>(opts.AvailabilityMode));
            error.Deadline = defaultDeadline;
            return false;
    }

    return true;
}

bool TCms::CheckSysTabletsNode(const TActionOptions &opts,
                               const TNodeInfo &node,
                               TErrorInfo &error) const
{
    if (node.Services & EService::DynamicNode) {
        return true;
    }

    auto it = ClusterInfo->NodeToTabletTypes.find(node.NodeId);
    if (it == ClusterInfo->NodeToTabletTypes.end()) {
        return true;
    }

    for (const auto &tabletType : it->second) {
        TNodeLockContext lockCtx(opts.Priority, opts.RequestId, opts.AvailabilityMode);
        if (!ClusterInfo->SysNodesCheckers[node.PileId.GetOrElse(0)][tabletType]->TryToLockNode(node.NodeId, lockCtx, error.Reason)) {
            error.Code = TStatus::DISALLOW_TEMP;
            error.Deadline = TActivationContext::Now() + State->Config.DefaultRetryTime;
            return false;
        }
    }

    return true;
}

void TCms::SortActionsBySysTabletPriority(
    TPermissionRequest &request) const
{
    auto *actions = request.MutableActions();
    auto pivot = std::partition(actions->begin(), actions->end(),
        [this](const TAction &action) {
            return !ClusterInfo->HostHasSysTablet(action.GetHost());
        });
    std::partition(pivot, actions->end(),
        [this](const TAction &action) {
            return !ClusterInfo->HostHasRunningSystemTablet(action.GetHost());
        });
}

bool TCms::TryToLockNode(const TAction& action,
                         const TActionOptions& opts,
                         const TNodeInfo& node,
                         TErrorInfo& error) const
{
    TDuration duration = TDuration::MicroSeconds(action.GetDuration());
    duration += opts.PermissionDuration;

    TNodeLockContext lockCtx(opts.Priority, opts.RequestId, opts.AvailabilityMode);
    if (!ClusterInfo->ClusterNodes[node.PileId.GetOrElse(0)]->TryToLockNode(node.NodeId, lockCtx, error.Reason)) {
        error.Code = TStatus::DISALLOW_TEMP;
        error.Deadline = TActivationContext::Now() + State->Config.DefaultRetryTime;
        return false;
    }

    if (node.Tenant
        && opts.TenantPolicy != NONE
        && !ClusterInfo->TenantNodesChecker[node.PileId.GetOrElse(0)][node.Tenant]->TryToLockNode(node.NodeId, lockCtx, error.Reason))
    {
        error.Code = TStatus::DISALLOW_TEMP;
        error.Deadline = TActivationContext::Now() + State->Config.DefaultRetryTime;
        return false;
    }

    if (opts.CapEnabled
        && ClusterInfo->NodeHasRunningSystemTablet(node.NodeId))
    {
        error.Code = TStatus::DISALLOW_TEMP_SYS_TABLET;
        error.Reason = TReason(
            TStringBuilder() << "Node " << node.NodeId
                << " has a running system tablet");
        return false;
    }

    return true;
}

bool TCms::TryToLockPDisk(const TAction &action,
                          const TActionOptions& opts,
                          const TPDiskInfo &pdisk,
                          TErrorInfo &error) const
{
    TDuration duration = TDuration::MicroSeconds(action.GetDuration());
    duration += opts.PermissionDuration;

    if (pdisk.IsLocked(error, State->Config.DefaultRetryTime, TActivationContext::Now(), duration))
        return false;

    if (!TryToLockVDisks(action, opts, pdisk.VDisks, error))
        return false;

    error.Deadline = TActivationContext::Now() + opts.PermissionDuration;
    return true;
}

bool TCms::TryToLockVDisks(const TAction &action,
                           const TActionOptions& opts,
                           const TSet<TVDiskID> &vdisks,
                           TErrorInfo &error) const
{
    TDuration duration = TDuration::MicroSeconds(action.GetDuration());
    duration += opts.PermissionDuration;

    auto res = true;
    auto point = ClusterInfo->PushRollbackPoint();
    for (const auto &vdId : vdisks) {
        const auto &vdisk = ClusterInfo->VDisk(vdId);
        if (TryToLockVDisk(opts, vdisk, duration, error)) {
            ClusterInfo->AddVDiskTempLock(vdId, action, opts.RequestId);
        } else {
            res = false;
            break;
        }
    }
    ClusterInfo->RollbackLocks(point);

    return res;
}

bool TCms::TryToLockVDisk(const TActionOptions& opts,
                          const TVDiskInfo &vdisk,
                          TDuration duration,
                          TErrorInfo &error) const
{
    if (vdisk.IsLocked(error, State->Config.DefaultRetryTime, TActivationContext::Now(), duration))
       return false;

    if (vdisk.NodeId
        && ClusterInfo->Node(vdisk.NodeId)
        .IsLocked(error, State->Config.DefaultRetryTime, TActivationContext::Now(), duration))
        return false;

    if (vdisk.PDiskId
        && ClusterInfo->PDisk(vdisk.PDiskId)
        .IsLocked(error, State->Config.DefaultRetryTime, TActivationContext::Now(), duration))
        return false;

    for (auto groupId : vdisk.BSGroups) {
        const auto &group = ClusterInfo->BSGroup(groupId);
        TInstant defaultDeadline = TActivationContext::Now() + State->Config.DefaultRetryTime;

        if (!TBlobStorageGroupType::ErasureNames.contains(group.Erasure.GetErasure())) {
            error.Code = TStatus::ERROR;
            error.Reason = Sprintf("Affected group %u has unknown erasure type", groupId);
            error.Deadline = defaultDeadline;
            return false;
        }

        if (opts.AvailabilityMode != MODE_FORCE_RESTART
            && !group.Erasure.ParityParts()) {
            error.Code = TStatus::DISALLOW;
            error.Reason = Sprintf("Affected group %u has no parity parts", groupId);
            error.Deadline = defaultDeadline;
            return false;
        }

        auto counters = CreateErasureCounter(ClusterInfo->BSGroup(groupId).Erasure.GetErasure(), vdisk, groupId, TabletCounters);
        counters->CountGroupState(ClusterInfo, State->Config.DefaultRetryTime, duration, error, opts.RequestId);

        switch (opts.AvailabilityMode) {
        case MODE_MAX_AVAILABILITY:
            if (!counters->CheckForMaxAvailability(ClusterInfo, error, defaultDeadline, opts.PartialPermissionAllowed)) {
                return false;
            }
            break;
        case MODE_KEEP_AVAILABLE:
            if (!counters->CheckForKeepAvailability(ClusterInfo, error, defaultDeadline, opts.PartialPermissionAllowed)) {
                return false;
            }
            break;
        case MODE_FORCE_RESTART:
            // Any number of down disks is OK for this mode.
            break;
        case MODE_SMART_AVAILABILITY:
            if (!counters->CheckForSmartAvailability(ClusterInfo, error, defaultDeadline, opts.PartialPermissionAllowed)) {
                return false;
            }
            break;
        default:
            error.Code = TStatus::WRONG_REQUEST;
            error.Reason = Sprintf("Unknown availability mode: %s (%" PRIu32 ")",
                                   EAvailabilityMode_Name(opts.AvailabilityMode).data(),
                                   static_cast<ui32>(opts.AvailabilityMode));
            error.Deadline = defaultDeadline;
            return false;
        }
    }

    return true;
}

bool TCms::CheckActionReplaceDevices(const TAction &action,
                                     const TActionOptions &opts,
                                     TErrorInfo &error) const
{
    auto point = ClusterInfo->PushRollbackPoint();
    bool res = true;
    TDuration duration = TDuration::MicroSeconds(action.GetDuration());
    duration += opts.PermissionDuration;

    for (const auto &device : action.GetDevices()) {
        if (ClusterInfo->HasPDisk(device)) {
            const auto &pdisk = ClusterInfo->PDisk(device);
            if (TryToLockPDisk(action, opts, pdisk, error))
                ClusterInfo->AddPDiskTempLock(pdisk.PDiskId, action, opts.RequestId);
            else {
                res = false;
                break;
            }
        } else if (ClusterInfo->HasPDisk(action.GetHost(), device)) {
            const auto &pdisk = ClusterInfo->PDisk(action.GetHost(), device);
            if (TryToLockPDisk(action, opts, pdisk, error))
                ClusterInfo->AddPDiskTempLock(pdisk.PDiskId, action, opts.RequestId);
            else {
                res = false;
                break;
            }
        } else if (ClusterInfo->HasVDisk(device)) {
            const auto &vdisk = ClusterInfo->VDisk(device);
            if (TryToLockVDisk(opts, vdisk, duration, error))
                ClusterInfo->AddVDiskTempLock(vdisk.VDiskId, action, opts.RequestId);
            else {
                res = false;
                break;
            }
        } else {
            error.Code = TStatus::NO_SUCH_DEVICE;
            error.Reason = Sprintf("Unknown device %s (use cluster state command"
                                   " to get list of known devices)", device.data());
            res = false;
        }
    }
    ClusterInfo->RollbackLocks(point);

    if (res)
        error.Deadline = TActivationContext::Now() + opts.PermissionDuration;

    return res;
}

void TCms::AcceptPermissions(TPermissionResponse &resp, const TString &requestId,
                             const TString &owner, i32 priority, const TActorContext &ctx, bool check)
{
    auto acceptTaskPermission = [](auto &tasks, auto &requests, const TString &requestId, const TString &permissionId) {
        auto reqIt = requests.find(requestId);
        if (reqIt == requests.end()) {
            return;
        }

        auto taskIt = tasks.find(reqIt->second);
        if (taskIt == tasks.end()) {
            return;
        }

        taskIt->second.Permissions.insert(permissionId);
    };

    for (size_t i = 0; i < resp.PermissionsSize(); ++i) {
        auto &permission = *resp.MutablePermissions(i);
        permission.SetId(owner + "-p-" + ToString(State->NextPermissionId++));
        State->Permissions.emplace(permission.GetId(), TPermissionInfo(permission, requestId, owner, priority));
        YDB_LOG_DEBUG("Accepting permission",
            {"permissionId", permission.GetId()},
            {"requestId", requestId},
            {"owner", owner},
            {"priority", priority});
        ClusterInfo->AddLocks(permission, requestId, owner, priority, &ctx);

        if (!check) {
            continue;
        }

        acceptTaskPermission(State->WalleTasks, State->WalleRequests, requestId, permission.GetId());
        acceptTaskPermission(State->MaintenanceTasks, State->MaintenanceRequests, requestId, permission.GetId());
    }
}

void TCms::ScheduleUpdateClusterInfo(const TActorContext &ctx, bool now)
{
    ctx.Schedule(now ? TDuration::Zero() : TDuration::Minutes(1),
                 NActors::NewEvent<TEvPrivate::TEvUpdateClusterInfo>());
}

void TCms::ScheduleCleanup(TInstant time, const TActorContext &ctx)
{
    // Don't schedule event in the past or earlier then already
    // scheduled one. Also limit events rate.
    auto now = ctx.Now();
    time = Max(time, now + TDuration::Seconds(1));
    if (!ScheduledCleanups.empty()
        && ScheduledCleanups.top() <= (time + TDuration::Seconds(1)))
        return;

    YDB_LOG_DEBUG_CTX(ctx, "Schedule cleanup",
        {"time", time});

    ScheduledCleanups.push(time);
    ctx.Schedule(time - now, NActors::NewEvent<TEvPrivate::TEvCleanupExpired>());

}

void TCms::SchedulePermissionsCleanup(const TActorContext &ctx)
{
    if (State->Permissions.empty())
        return;

    TInstant earliest = TInstant::Max();
    for (const auto &entry : State->Permissions) {
        const TDuration duration = TDuration::MicroSeconds(entry.second.Action.GetDuration());
        const TDuration doubleDuration = ((TDuration::Max() / 2) >= duration ? (2 * duration) : TDuration::Max());
        const TInstant deadline = entry.second.Deadline;
        earliest = Min(earliest, deadline + doubleDuration);
    }

    ScheduleCleanup(earliest, ctx);
}

void TCms::ScheduleNotificationsCleanup(const TActorContext &ctx)
{
    if (State->Notifications.empty())
        return;

    TInstant earliest = TInstant::Max();
    for (const auto &entry : State->Notifications) {
        TInstant start = TInstant::MicroSeconds(entry.second.Notification.GetTime());
        for (const auto &action : entry.second.Notification.GetActions()) {
            TDuration duration = TDuration::MicroSeconds(action.GetDuration());
            Y_ABORT_UNLESS(duration);
            earliest = Min(earliest, start + duration);
        }
    }

    ScheduleCleanup(earliest, ctx);
}

void TCms::CleanupLog(const TActorContext &ctx)
{
    Execute(CreateTxLogCleanup(), ctx);
}

void TCms::ScheduleLogCleanup(const TActorContext &ctx)
{
    LogCleanupTimerCookieHolder.Reset(ISchedulerCookie::Make2Way());
    CreateLongTimer(ctx, TDuration::Minutes(10),
                    IEventHandle::Create(ctx.SelfID, ctx.SelfID, NActors::NewEvent<TEvPrivate::TEvCleanupLog>()),
                    AppData(ctx)->SystemPoolId,
                    LogCleanupTimerCookieHolder.Get());
}

void TCms::CleanupExpired(const TActorContext &ctx)
{
    DoPermissionsCleanup(ctx);
    Execute(CreateTxRemoveExpiredNotifications(), ctx);

    SchedulePermissionsCleanup(ctx);
    ScheduleNotificationsCleanup(ctx);
}

void TCms::DoPermissionsCleanup(const TActorContext &ctx)
{
    ScheduledCleanups.pop();

    TVector<TString> ids;
    auto now = ctx.Now();
    for (const auto &entry : State->Permissions) {
        const TDuration duration = TDuration::MicroSeconds(entry.second.Action.GetDuration());
        const TDuration doubleDuration = ((TDuration::Max() / 2) >= duration ? (2 * duration) : TDuration::Max());
        const TInstant deadline(entry.second.Deadline);
        if ((deadline + doubleDuration) <= now) {
            ids.push_back(entry.first);
        }
    }

    Execute(CreateTxRemovePermissions(std::move(ids), nullptr, nullptr, true), ctx);
}

void TCms::CleanupWalleTasks(const TActorContext &ctx)
{
    YDB_LOG_DEBUG_CTX(ctx, "Running CleanupWalleTasks");

    // Wall-E tasks are updated separately from its request and
    // permissions which means we might have some Wall-E requests
    // not attached to Wall-E tasks and Wall-E tasks with no
    // request and permissions. Cleanup the mess here.

    TVector<TString> permissionsToRemove;
    THashSet<TString> requestsWithPermissions;
    for (const auto &entry : State->Permissions) {
        const auto &permission = entry.second;
        if (permission.Owner == WALLE_CMS_USER
            && !State->WalleRequests.contains(permission.RequestId))
        {
            permissionsToRemove.push_back(permission.PermissionId);
            requestsWithPermissions.insert(permission.RequestId);
        }
    }

    TVector<TString> requestsToRemove;
    for (const auto &entry : State->ScheduledRequests) {
        const auto &request = entry.second;
        if (request.Owner == WALLE_CMS_USER
            && !State->WalleRequests.contains(request.RequestId))
        {
            if (request.Request.GetEvictVDisks() && requestsWithPermissions.contains(request.RequestId)) {
                // TTxRemovePermissions also removes this eviction request and its host markers.
                continue;
            }

            requestsToRemove.push_back(request.RequestId);
        }
    }

    if (!permissionsToRemove.empty()) {
        Execute(CreateTxRemovePermissions(permissionsToRemove, nullptr, nullptr), ctx);
    }

    for (const auto &requestId : requestsToRemove) {
        Execute(CreateTxRemoveRequest(requestId, nullptr, nullptr), ctx);
    }

    RemoveEmptyTasks(ctx);

    WalleCleanupTimerCookieHolder.Reset(ISchedulerCookie::Make2Way());
    CreateLongTimer(ctx, State->Config.DefaultWalleCleanupPeriod,
                    IEventHandle::Create(ctx.SelfID, ctx.SelfID, NActors::NewEvent<TEvPrivate::TEvCleanupWalle>()),
                    AppData(ctx)->SystemPoolId,
                    WalleCleanupTimerCookieHolder.Get());
}

TVector<TString> TCms::FindEmptyTasks(const THashMap<TString, TTaskInfo> &tasks, const TActorContext &ctx)
{
    TVector<TString> tasksToRemove;
    for (const auto &entry : tasks) {
        const auto &task = entry.second;
        if (!State->ScheduledRequests.contains(task.RequestId) && task.Permissions.empty()) {
            YDB_LOG_DEBUG_CTX(ctx, "Found empty task",
                {"taskId", task.TaskId});
            tasksToRemove.push_back(task.TaskId);
        }
    }

    return tasksToRemove;
}

void TCms::RemoveEmptyTasks(const TActorContext &ctx)
{
    for (auto &id : FindEmptyTasks(State->WalleTasks, ctx))
        Execute(CreateTxRemoveWalleTask(id), ctx);
    for (auto &id : FindEmptyTasks(State->MaintenanceTasks, ctx))
        Execute(CreateTxRemoveMaintenanceTask(id), ctx);
}

void TCms::Cleanup(const TActorContext &ctx)
{
    YDB_LOG_DEBUG_CTX(ctx, "TCms::Cleanup");

    NConsole::UnsubscribeViaConfigDispatcher(ctx, ctx.SelfID);

    if (State->Sentinel)
        ctx.Send(State->Sentinel, new TEvents::TEvPoisonPill);
}

void TCms::Die(const TActorContext& ctx)
{
    Cleanup(ctx);
    TActorBase::Die(ctx);
}

void TCms::AddHostState(const TClusterInfoPtr &clusterInfo, const TNodeInfo &node, TClusterStateResponse &resp, TInstant timestamp)
{
    auto *host = resp.MutableState()->AddHosts();
    host->SetName(node.Host);
    host->SetState(node.State);
    host->SetNodeId(node.NodeId);
    host->SetInterconnectPort(node.IcPort);
    host->SetTimestamp(timestamp.GetValue());
    host->SetStartTimeSeconds(node.StartTime.Seconds());
    if (node.PileId.Defined()) {
        host->SetPileId(*node.PileId);
    }
    node.Location.Serialize(host->MutableLocation(), false);
    if (const auto bridgePileName = node.Location.GetBridgePileName(); bridgePileName) {
        host->MutableLocation()->SetBridgePileName(*bridgePileName);
    }
    for (auto marker : node.Markers) {
        host->AddMarkers(marker);
    }
    if (node.State == UP || node.VDisks || node.PDisks) {
        for (const auto flag : GetEnumAllValues<EService>()) {
            if (!(node.Services & flag)) {
                continue;
            }

            auto* service = host->AddServices();
            service->SetName(ToString(flag));
            service->SetState(node.State);
            if (node.State == UP) {
                service->SetVersion(node.Version);
            }
            service->SetTimestamp(timestamp.GetValue());
        }

        for (const auto &vdId : node.VDisks) {
            const auto &vdisk = clusterInfo->VDisk(vdId);
            auto *device = host->AddDevices();
            device->SetName(vdisk.GetDeviceName());
            device->SetState(vdisk.State);
            device->SetTimestamp(timestamp.GetValue());
            for (auto marker : vdisk.Markers) {
                device->AddMarkers(marker);
            }
        }

        for (const auto &pdId : node.PDisks) {
            const auto &pdisk = clusterInfo->PDisk(pdId);
            auto *device = host->AddDevices();
            device->SetName(pdisk.GetDeviceName());
            device->SetState(pdisk.State);
            device->SetTimestamp(timestamp.GetValue());
            for (auto marker : pdisk.Markers) {
                device->AddMarkers(marker);
            }
        }
    }
}

void TCms::GetPermission(TEvCms::TEvManagePermissionRequest::TPtr &ev, bool all, const TActorContext &ctx)
{
    TAutoPtr<TEvCms::TEvManagePermissionResponse> resp = new TEvCms::TEvManagePermissionResponse;
    const auto &rec = ev->Get()->Record;
    const TString &user = rec.GetUser();

    YDB_LOG_INFO_CTX(ctx, TStringBuilder() << "Get " << (all ? "all" : "selected") << " permissions",
        {"user", user});

    resp->Record.MutableStatus()->SetCode(TStatus::OK);
    if (all) {
        for (const auto &entry : State->Permissions) {
            const auto &permission = entry.second;
            if (permission.Owner == user)
                permission.CopyTo(*resp->Record.AddPermissions());
        }
    } else {
        for (const auto &id : rec.GetPermissions()) {
            auto it = State->Permissions.find(id);
            if (it == State->Permissions.end()) {
                resp->Record.MutableStatus()->SetCode(TStatus::WRONG_REQUEST);
                resp->Record.MutableStatus()->SetReason("Unknown permission " + id);
                resp->Record.ClearPermissions();
                break;
            }

            const auto &permission = it->second;
            if (permission.Owner != user) {
                resp->Record.MutableStatus()->SetCode(TStatus::WRONG_REQUEST);
                resp->Record.MutableStatus()->SetReason(Sprintf("Permission %s doesn't belong to %s", id.data(), user.data()));
                resp->Record.ClearPermissions();
                break;
            }

            permission.CopyTo(*resp->Record.AddPermissions());
        }
    }

    YDB_LOG_DEBUG_CTX(ctx, "Resulting status",
        {"status", TStatus::ECode_Name(resp->Record.GetStatus().GetCode())},
        {"reason", resp->Record.GetStatus().GetReason()});

    Reply(ev, std::move(resp), ctx);
}

void TCms::RemovePermission(TEvCms::TEvManagePermissionRequest::TPtr &ev, bool done, const TActorContext &ctx)
{
    TAutoPtr<TEvCms::TEvManagePermissionResponse> resp = new TEvCms::TEvManagePermissionResponse;
    const auto &rec = ev->Get()->Record;
    const TString &user = rec.GetUser();

    YDB_LOG_INFO_CTX(ctx, "User permissions are removed",
        {"user", user},
        {"outcome", done ? "done" : "rejected"},
        {"permissions", ToString(rec.GetPermissions())});

    TVector<TString> ids;
    resp->Record.MutableStatus()->SetCode(TStatus::OK);
    for (const auto &id : rec.GetPermissions()) {
        auto it = State->Permissions.find(id);
        if (it == State->Permissions.end()) {
            resp->Record.MutableStatus()->SetCode(TStatus::WRONG_REQUEST);
            resp->Record.MutableStatus()->SetReason("Unknown permission " + id);
            break;
        }

        const auto &permission = it->second;
        if (permission.Owner != user) {
            resp->Record.MutableStatus()->SetCode(TStatus::WRONG_REQUEST);
            resp->Record.MutableStatus()->SetReason(Sprintf("Permission %s doesn't belong to %s", id.data(), user.data()));
            break;
        }

        ids.push_back(id);
    }

    YDB_LOG_DEBUG_CTX(ctx, "Resulting status",
        {"status", TStatus::ECode_Name(resp->Record.GetStatus().GetCode())},
        {"reason", resp->Record.GetStatus().GetReason()});

    if (!rec.GetDryRun() && resp->Record.GetStatus().GetCode() == TStatus::OK) {
        auto handle = new IEventHandle(ev->Sender, SelfId(), resp.Release(), 0, ev->Cookie);
        Execute(CreateTxRemovePermissions(std::move(ids), std::move(ev->Release()), handle), ctx);
    } else {
        Reply(ev, std::move(resp), ctx);
    }
}

void TCms::GetRequest(TEvCms::TEvManageRequestRequest::TPtr &ev, bool all, const TActorContext &ctx)
{
    TAutoPtr<TEvCms::TEvManageRequestResponse> resp = new TEvCms::TEvManageRequestResponse;
    const auto &rec = ev->Get()->Record;
    const TString &user = rec.GetUser();

    YDB_LOG_INFO_CTX(ctx, TStringBuilder() << "Get " << (all ? "all" : "selected") << " requests",
        {"user", user});

    resp->Record.MutableStatus()->SetCode(TStatus::OK);
    if (all) {
        for (const auto &entry : State->ScheduledRequests) {
            const auto &request = entry.second;
            if (request.Owner == user)
                request.CopyTo(*resp->Record.AddRequests());
        }
    } else {
        auto &id = rec.GetRequestId();
        auto it = State->ScheduledRequests.find(id);
        if (it == State->ScheduledRequests.end()) {
            resp->Record.MutableStatus()->SetCode(TStatus::WRONG_REQUEST);
            resp->Record.MutableStatus()->SetReason("Unknown request " + id);
        } else {
            const auto &request = it->second;
            if (request.Owner != user) {
                resp->Record.MutableStatus()->SetCode(TStatus::WRONG_REQUEST);
                resp->Record.MutableStatus()->SetReason(Sprintf("Request %s doesn't belong to %s", id.data(), user.data()));
            } else
                request.CopyTo(*resp->Record.AddRequests());
        }
    }

    YDB_LOG_DEBUG_CTX(ctx, "Resulting status",
        {"status", TStatus::ECode_Name(resp->Record.GetStatus().GetCode())},
        {"reason", resp->Record.GetStatus().GetReason()});

    Reply(ev, std::move(resp), ctx);
}

void TCms::RemoveRequest(TEvCms::TEvManageRequestRequest::TPtr &ev, const TActorContext &ctx)
{
    TAutoPtr<TEvCms::TEvManageRequestResponse> resp = new TEvCms::TEvManageRequestResponse;
    const auto &rec = ev->Get()->Record;
    const TString &user = rec.GetUser();
    const TString &id = rec.GetRequestId();

    YDB_LOG_INFO_CTX(ctx, "User removes request",
        {"user", user},
        {"requestId", id});

    resp->Record.MutableStatus()->SetCode(TStatus::OK);
    auto it = State->ScheduledRequests.find(id);
    if (it == State->ScheduledRequests.end() || it->second.State == TRequestInfo::EState::Creating) {
        resp->Record.MutableStatus()->SetCode(TStatus::WRONG_REQUEST);
        resp->Record.MutableStatus()->SetReason("Unknown request " + id);
    } else {
        const auto &request = it->second;

        if (request.Owner != user) {
            resp->Record.MutableStatus()->SetCode(TStatus::WRONG_REQUEST);
            resp->Record.MutableStatus()->SetReason(Sprintf("Request %s doesn't belong to %s", id.data(), user.data()));
        }

        if (request.Request.GetEvictVDisks() && request.Request.ActionsSize() < 1) {
            resp->Record.MutableStatus()->SetCode(TStatus::WRONG_REQUEST);
            resp->Record.MutableStatus()->SetReason(
                Sprintf("Request %s used to evict vdisks and cannot be deleted while permission is valid", id.data()));
        }
    }

    YDB_LOG_DEBUG_CTX(ctx, "Resulting status",
        {"status", TStatus::ECode_Name(resp->Record.GetStatus().GetCode())},
        {"reason", resp->Record.GetStatus().GetReason()});

    if (!rec.GetDryRun() && resp->Record.GetStatus().GetCode() == TStatus::OK) {
        auto handle = new IEventHandle(ev->Sender, SelfId(), resp.Release(), 0, ev->Cookie);
        Execute(CreateTxRemoveRequest(id, std::move(ev->Release()), handle), ctx);
    } else {
        Reply(ev, std::move(resp), ctx);
    }
}

void TCms::ManuallyApproveRequest(TEvCms::TEvManageRequestRequest::TPtr &ev, const TActorContext &ctx)
{
    // This actor waits for permission response and then sends manage request response
    // with approved permissions to the sender of the request while also removing scheduled request.
    class TRequestApproveActor : public TActor<TRequestApproveActor> {
    public:
        using TBase = TActor<TRequestApproveActor>;
        const TString RequestId;
        const TCmsStatePtr State;
        const TActorId SendTo;

        TRequestApproveActor(TString requestId, TCmsStatePtr state, TActorId sendTo)
            : TBase(&TRequestApproveActor::StateWork)
            , RequestId(std::move(requestId))
            , State(std::move(state))
            , SendTo(sendTo)
        {}

        void Handle(TEvCms::TEvPermissionResponse::TPtr &ev) {
            auto resp = ev->Get();

            const NKikimrCms::TStatus status = resp->Record.GetStatus();

            THolder<TEvCms::TEvManageRequestResponse> manageResponse = MakeHolder<TEvCms::TEvManageRequestResponse>();

            if (status.GetCode() != TStatus::ALLOW) {
                manageResponse->Record.MutableStatus()->SetCode(status.GetCode());
                manageResponse->Record.MutableStatus()->SetReason(status.GetReason());
                Send(SendTo, std::move(manageResponse), 0, ev->Cookie);
                PassAway();
                return;
            }

            manageResponse->Record.MutableStatus()->SetCode(TStatus::OK);
            for (auto& permission : resp->Record.permissions()) {
                manageResponse->Record.AddManuallyApprovedPermissions()->CopyFrom(permission);
            }

            Send(SendTo, std::move(manageResponse), 0, ev->Cookie);

            PassAway();
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvCms::TEvPermissionResponse, Handle);
                default:
                    YDB_LOG_ERROR("Unexpected event",
                        {"type", ev->GetTypeName()});
                    break;
            }
        }
    };

    auto &rec = ev->Get()->Record;

    TString requestId = rec.GetRequestId();

    // Find the scheduled request by RequestId
    auto it = State->ScheduledRequests.find(requestId);
    if (it == State->ScheduledRequests.end() || it->second.State != TRequestInfo::EState::Active) {
        return ReplyWithError<TEvCms::TEvManageRequestResponse>(
            ev, TStatus::WRONG_REQUEST, "Unknown request for manual approval", ctx);
    }

    if (it->second.Request.GetEvictVDisks() && State->MaintenanceRequests.contains(requestId)) {
        return ReplyWithError<TEvCms::TEvManageRequestResponse>(
            ev, TStatus::WRONG_REQUEST, "Use RefreshMaintenanceTask to check VDisk eviction before granting the lock", ctx);
    }

    THolder<TRequestInfo> copy = MakeHolder<TRequestInfo>(it->second);

    // Create a permission for each action in the scheduled request
    THolder<TEvCms::TEvPermissionResponse> resp = MakeHolder<TEvCms::TEvPermissionResponse>();
    resp->Record.MutableStatus()->SetCode(TStatus::ALLOW);
    for (const auto& action : copy->Request.GetActions()) {
        auto items = ClusterInfo->FindLockedItems(action, &ctx);
        for (const auto& item : items) {
            TErrorInfo error;
            TDuration duration = TDuration::MicroSeconds(action.GetDuration());
            duration += TDuration::MicroSeconds(copy->Request.GetDuration());
            item->SetPriorityToCheck(Min<i32>());
            bool isLocked = item->IsLocked(error, State->Config.DefaultRetryTime, TActivationContext::Now(), duration);
            item->ResetPriorityToCheck();
            if (isLocked) {
                return ReplyWithError<TEvCms::TEvManageRequestResponse>(
                    ev, TStatus::WRONG_REQUEST, "Request has already locked items: " + error.Reason.GetMessage(), ctx);
            }
        }

        auto* perm = resp->Record.AddPermissions();
        perm->MutableAction()->CopyFrom(action);
        TInstant deadline = TActivationContext::Now() + TDuration::MicroSeconds(copy->Request.GetDuration());
        perm->SetDeadline(deadline.GetValue());
    }

    copy->Request.ClearActions();

    it->second = *copy;

    AcceptPermissions(resp->Record, rec.GetRequestId(), rec.GetUser(), Min<i32>(), ctx, true);

    auto actor = new TRequestApproveActor(requestId, State, ev->Sender);
    TActorId approveActorId = ctx.RegisterWithSameMailbox(actor);

    auto handle = new IEventHandle(approveActorId, SelfId(), resp.Release(), 0, ev->Cookie);
    Execute(CreateTxStorePermissions(std::move(ev->Release()), handle, rec.GetUser(), rec.GetRequestId(), Min<i32>(), std::move(copy)), ctx);
}

void TCms::GetNotifications(TEvCms::TEvManageNotificationRequest::TPtr &ev, bool all,
                            const TActorContext &ctx)
{
    TAutoPtr<TEvCms::TEvManageNotificationResponse> resp
        = new TEvCms::TEvManageNotificationResponse;
    const auto &rec = ev->Get()->Record;
    const TString &user = rec.GetUser();

    YDB_LOG_INFO_CTX(ctx, TStringBuilder() << "Get " << (all ? "all" : "selected") << " notifications",
        {"user", user});

    resp->Record.MutableStatus()->SetCode(TStatus::OK);
    if (all) {
        for (const auto &entry : State->Notifications) {
            const auto &notification = entry.second;
            if (notification.Owner == user)
                notification.CopyTo(*resp->Record.AddNotifications());
        }
    } else {
        auto &id = rec.GetNotificationId();
        auto it = State->Notifications.find(id);
        if (it == State->Notifications.end()) {
            resp->Record.MutableStatus()->SetCode(TStatus::WRONG_REQUEST);
            resp->Record.MutableStatus()->SetReason("Unknown notification " + id);
        } else {
            const auto &notification = it->second;
            if (notification.Owner != user) {
                resp->Record.MutableStatus()->SetCode(TStatus::WRONG_REQUEST);
                resp->Record.MutableStatus()->SetReason(Sprintf("Notification %s doesn't belong to %s", id.data(), user.data()));
            } else
                notification.CopyTo(*resp->Record.AddNotifications());
        }
    }

    YDB_LOG_DEBUG_CTX(ctx, "Resulting status",
        {"status", ToString(resp->Record.GetStatus().GetCode())},
        {"reason", resp->Record.GetStatus().GetReason()});

    Reply(ev, std::move(resp), ctx);
}

bool TCms::RemoveNotification(const TString &id, const TString &user, bool remove, TErrorInfo &error)
{
    auto it = State->Notifications.find(id);
    if (it == State->Notifications.end()) {
        error.Code = TStatus::WRONG_REQUEST;
        error.Reason = "Unknown notification " + id;
        return false;
    }

    const auto &notification = it->second;
    if (notification.Owner != user) {
        error.Code = TStatus::WRONG_REQUEST;
        error.Reason = Sprintf("Notification %s doesn't belong to %s", id.data(), user.data());
        return false;
    }

    if (remove)
        State->Notifications.erase(it);

    return true;
}

void TCms::EnqueueRequest(TAutoPtr<IEventHandle> ev, const TActorContext &ctx)
{
    if (Queue.empty() && NextQueue.empty()) {
        ctx.Schedule(TDuration::MilliSeconds(100), NActors::NewEvent<TEvPrivate::TEvStartCollecting>());
    }

    NextQueue.emplace(ev, ctx.Now());
    TabletCounters->Simple()[COUNTER_REQUESTS_QUEUE_SIZE].Add(1);
}

void TCms::StartCollecting()
{
    if (!Queue.empty()) {
        return;
    }

    std::swap(NextQueue, Queue);

    InfoCollectorStartTime = TActivationContext::Now();

    auto collector = CreateInfoCollector(SelfId(), State->Config.InfoCollectionTimeout);
    Register(collector);
}

void TCms::CheckAndEnqueueRequest(TEvCms::TEvPermissionRequest::TPtr &ev, const TActorContext &ctx)
{
    auto &rec = ev->Get()->Record;

    if (!rec.GetUser()) {
        return ReplyWithError<TEvCms::TEvPermissionResponse>(
            ev, TStatus::WRONG_REQUEST, "Missing user in request", ctx);
    }

    if (rec.HasMaintenanceTaskId()) {
        if (State->MaintenanceTasks.contains(rec.GetMaintenanceTaskId())) {
            return ReplyWithError<TEvCms::TEvPermissionResponse>(
                ev, TStatus::WRONG_REQUEST, "Maintenance task already exists", ctx);
        }
    }

    if (rec.HasPriority() && !State->EnableCMSRequestPriorities) {
        if (rec.GetUser() == WALLE_CMS_USER) {
            rec.ClearPriority();
        } else {
            return ReplyWithError<TEvCms::TEvPermissionResponse>(
                ev, TStatus::WRONG_REQUEST, "Unsupported: feature flag EnableCMSRequestPriorities is off", ctx);
        }
    }

    if (-100 > rec.GetPriority() || rec.GetPriority() > 100) {
        return ReplyWithError<TEvCms::TEvPermissionResponse>(
            ev, TStatus::WRONG_REQUEST, "Priority value is out of range", ctx);
    }

    for (const auto &action : rec.GetActions()) {
        if (action.HasIssue()) {
            return ReplyWithError<TEvCms::TEvPermissionResponse>(
                ev, TStatus::WRONG_REQUEST, TStringBuilder() << "Action issue is read-only", ctx);
        }
    }

    EnqueueRequest(ev.Release(), ctx);
}

void TCms::CheckAndEnqueueRequest(TEvCms::TEvCheckRequest::TPtr &ev, const TActorContext &ctx)
{
    auto &rec = ev->Get()->Record;

    if (!rec.GetUser()) {
        return ReplyWithError<TEvCms::TEvPermissionResponse>(
            ev, TStatus::WRONG_REQUEST, "Missing user in request", ctx);
    }

    auto it = State->ScheduledRequests.find(rec.GetRequestId());
    if (it == State->ScheduledRequests.end()) {
        auto reason = Sprintf("Unknown request %s", rec.GetRequestId().data());
        return ReplyWithError<TEvCms::TEvPermissionResponse>(ev, TStatus::WRONG_REQUEST, reason, ctx);
    }

    if (it->second.Owner != rec.GetUser()) {
        auto reason = Sprintf("Request %s doesn't belong to %s", rec.GetRequestId().data(), rec.GetUser().data());
        return ReplyWithError<TEvCms::TEvPermissionResponse>(ev, TStatus::WRONG_REQUEST, reason, ctx);
    }

    EnqueueRequest(ev.Release(), ctx);
}

void TCms::CheckAndEnqueueRequest(TEvCms::TEvConditionalPermissionRequest::TPtr &ev, const TActorContext &ctx)
{
    ReplyWithError<TEvCms::TEvPermissionResponse>(ev, TStatus::ERROR, "Not supported", ctx);
}

void TCms::CheckAndEnqueueRequest(TEvCms::TEvNotification::TPtr &ev, const TActorContext &ctx)
{
    auto &rec = ev->Get()->Record;

    if (!rec.GetUser()) {
        return ReplyWithError<TEvCms::TEvNotificationResponse>(
            ev, TStatus::WRONG_REQUEST, "Missing user in request", ctx);
    }

    EnqueueRequest(ev.Release(), ctx);
}

void TCms::PersistNodeTenants(TTransactionContext& txc, const TActorContext& ctx)
{
    NIceDb::TNiceDb db(txc.DB);

    for (const auto& pr : ClusterInfo->AllNodes()) {
        ui32 nodeId = pr.second->NodeId;
        TString tenant = pr.second->Tenant;

        auto row = db.Table<Schema::NodeTenant>().Key(nodeId);
        row.Update(NIceDb::TUpdate<Schema::NodeTenant::Tenant>(tenant));

        YDB_LOG_TRACE_CTX(ctx, "Persist tenant node",
            {"nodeId", nodeId},
            {"tenant", tenant});
    }
}

TVector<TCms::THostMarkers> TCms::SetHostMarker(const TString &host, NKikimrCms::EMarker marker, TTransactionContext &txc, const TActorContext &ctx) {
    PendingEvictions.erase(host);
    if (State->HostMarkers.contains(host)) {
        return {};
    }

    AuditLog(ctx, TStringBuilder() << "Add host marker"
        << ": host# " << host
        << ", marker# " << marker);

    State->HostMarkers[host] = {marker};
    NIceDb::TNiceDb db(txc.DB);
    db.Table<Schema::HostMarkers>().Key(host).Update(
        NIceDb::TUpdate<Schema::HostMarkers::Markers>(TVector<NKikimrCms::EMarker>{marker})
    );

    TVector<TCms::THostMarkers> updateMarkers;
    if (ClusterInfo) {
        for (const auto node : ClusterInfo->HostNodes(host)) {
            updateMarkers.push_back({
                .NodeId = node->NodeId,
                .Markers = {marker},
            });
        }
    }

    return updateMarkers;
}

TVector<TCms::THostMarkers> TCms::ResetHostMarkers(const TString &host, TTransactionContext &txc, const TActorContext &ctx) {
    if (!State->HostMarkers.contains(host)) {
        return {};
    }

    AuditLog(ctx, TStringBuilder() << "Reset host markers"
        << ": host# " << host);

    State->HostMarkers.erase(host);
    NIceDb::TNiceDb db(txc.DB);
    db.Table<Schema::HostMarkers>().Key(host).Delete();

    TVector<TCms::THostMarkers> updateMarkers;
    if (ClusterInfo) {
        for (const auto node : ClusterInfo->HostNodes(host)) {
            updateMarkers.push_back({
                .NodeId = node->NodeId,
                .Markers = {},
            });
        }
    }

    return updateMarkers;
}

void TCms::SentinelUpdateHostMarkers(TVector<TCms::THostMarkers> &&updateMarkers, const TActorContext &ctx) {
    if (updateMarkers) {
        ctx.Send(State->Sentinel, NActors::NewEvent<TEvSentinel::TEvUpdateHostMarkers>(std::move(updateMarkers)));
    }
}

void TCms::ProcessQueue()
{
    // To avoid getting stuck in the processing queue for too long,
    // we'll process queue by one.
    if (!Queue.empty()) {
        TabletCounters->Percentile()[COUNTER_LATENCY_REQUEST_QUEUING].IncrementFor((TActivationContext::Now() - Queue.front().ArrivedTime).MilliSeconds());
        TabletCounters->Simple()[COUNTER_REQUESTS_QUEUE_SIZE].Sub(1);

        ProcessRequest(Queue.front().Request);
        Queue.pop();
    }

    if (!Queue.empty()) {
        Send(SelfId(), NActors::NewEvent<TEvPrivate::TEvProcessQueue>());
    } else if (!NextQueue.empty()) {
        // Process events received while collecting and processing queue
        StartCollecting();
    }
}

void TCms::ProcessRequest(TAutoPtr<IEventHandle> &ev)
{
    TRACE_EVENT(NKikimrServices::CMS);
    switch (ev->GetTypeRewrite()) {
        HFuncTraced(TEvPrivate::TEvUpdateClusterInfo, Handle);
        HFuncTraced(TEvCms::TEvClusterStateRequest, Handle);
        HFuncTraced(TEvCms::TEvPermissionRequest, Handle);
        HFuncTraced(TEvCms::TEvCheckRequest, Handle);
        HFuncTraced(TEvCms::TEvNotification, Handle);
        HFuncTraced(TEvCms::TEvResetMarkerRequest, Handle);
        HFuncTraced(TEvCms::TEvSetMarkerRequest, Handle);
        HFuncTraced(TEvCms::TEvGetClusterInfoRequest, Handle);
        HFuncTraced(TEvCms::TEvDDiskInfoGetRequest, Handle);
        HFuncTraced(TEvCms::TEvDDiskTabletListRequest, Handle);
        HFuncTraced(TEvCms::TEvDDiskDiskListRequest, Handle);

    default:
        Y_ABORT("Unexpected request type");
    }
}

void TCms::OnBSCPipeDestroyed(const TActorContext &ctx)
{
    YDB_LOG_WARN_CTX(ctx, "BS Controller connection error");

    DDiskInfoRequestsInFlight = 0;
    DDiskInfoRequestQueue = {};

    if (State->BSControllerPipe) {
        NTabletPipe::CloseClient(ctx, State->BSControllerPipe);
        State->BSControllerPipe = TActorId();
    }

    if (State->Sentinel)
        ctx.Send(State->Sentinel, NActors::NewEvent<TEvSentinel::TEvBSCPipeDisconnected>());

    // Recreate the pipe here as well as on CMS activation. Otherwise a transient
    // BSC restart leaves DDisk synchronization without a pipe forever. The
    // ListTablets request sent from here is buffered by the pipe client until
    // the connection is (re-)established, so we must not send it again from
    // Handle(TEvClientConnected) once the pipe actually connects.
    StartDDiskSync(ctx);
}

void TCms::StartDDiskSync(const TActorContext& ctx) {
    if (!State->BSControllerPipe) {
        NTabletPipe::TClientConfig config;
        config.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        State->BSControllerPipe = Register(NTabletPipe::CreateClient(SelfId(), MakeBSControllerID(), config));
    }

    auto request = MakeHolder<TEvBlobStorage::TEvControllerDDiskInfoListTablets>();
    NTabletPipe::SendData(ctx, State->BSControllerPipe, request.Release());
}

void TCms::Handle(TEvPrivate::TEvPersistDDiskInfo::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxPersistDDiskInfo(ev), ctx);
}

void TCms::QueueDDiskInfoRequest(ui64 tabletId, ui64 knownRevision, const TActorContext& ctx) {
    auto request = MakeHolder<TEvBlobStorage::TEvControllerDDiskInfoGetTablet>();
    request->Record.SetTabletId(tabletId);
    request->Record.SetKnownRevision(knownRevision);
    DDiskInfoRequestQueue.push(std::move(request));
    SendQueuedDDiskInfoRequests(ctx);
}

void TCms::SendQueuedDDiskInfoRequests(const TActorContext& ctx) {
    if (!State->BSControllerPipe) {
        return;
    }

    while (DDiskInfoRequestsInFlight < MaxDDiskInfoRequestsInFlight && !DDiskInfoRequestQueue.empty()) {
        auto request = std::move(DDiskInfoRequestQueue.front());
        DDiskInfoRequestQueue.pop();
        NTabletPipe::SendData(ctx, State->BSControllerPipe, request.Release());
        ++DDiskInfoRequestsInFlight;
    }
}

void TCms::Handle(TEvCms::TEvDDiskInfoListRequest::TPtr& ev, const TActorContext& ctx) {
    auto response = MakeHolder<TEvCms::TEvDDiskInfoListResponse>();
    response->Record.SetStatus(NKikimrProto::OK);
    for (const auto& [tabletId, info] : State->DDiskInfo) {
        auto* tablet = response->Record.AddTablets();
        tablet->SetTabletId(tabletId);
        tablet->SetRevision(info.Revision);
        tablet->SetLastChangedAt(info.LastChangedAt.MicroSeconds());
    }
    ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
}

namespace {

using TDDiskSample = NKikimrWhiteboard::TDDiskStateInfo;
using TDDiskComponentStatus = TDDiskSample::EComponentStatus;
using TDDiskTabletLayout = NKikimrBlobStorage::TEvControllerDDiskInfoGetTabletResult;

auto DDiskKey(const NKikimrBlobStorage::NDDisk::TDDiskId& id) {
    return std::tuple(id.GetNodeId(), id.GetPDiskId(), id.GetDDiskSlotId());
}

void FillDDiskMetadata(auto& disk, const TClusterInfo& cluster, const NKikimrBlobStorage::NDDisk::TDDiskId& id) {
    const auto [nodeId, pdiskId, slotId] = DDiskKey(id);
    const auto poolName = cluster.GetDDiskPoolName(nodeId, pdiskId, slotId);
    if (!poolName.empty()) {
        disk.SetStoragePoolName(poolName);
    }
    disk.SetPersistentBufferId(MakeBlobStoragePersistentBufferId(nodeId, pdiskId, slotId).ToString());
}

struct TResolvedPDiskState {
    std::optional<EPDiskState> RawState = std::nullopt;
    const char* NodeFailure = nullptr;

    bool IsAvailable() const {
        return !NodeFailure && (!RawState || IsPDiskStateUp(*RawState));
    }

    TString GetName() const {
        if (RawState) {
            return NKikimrBlobStorage::TPDiskState::E_Name(*RawState);
        }
        return NodeFailure ? NodeFailure : "Unknown";
    }
};

TResolvedPDiskState ResolvePDiskState(const TClusterInfo& cluster, const NKikimrBlobStorage::NDDisk::TDDiskId& id) {
    const auto pdisk = cluster.AllPDisks().FindPtr(TPDiskID(id.GetNodeId(), id.GetPDiskId()));
    if (!pdisk) {
        return {};
    }
    // A disconnected node can retain a stale PDisk report until it reconnects.
    if (const auto node = cluster.AllNodes().FindPtr(id.GetNodeId())) {
        switch ((*node)->State) {
            case NKikimrCms::DOWN:
                return {.NodeFailure = "NodeDown"};
            case NKikimrCms::RESTART:
                return {.NodeFailure = "NodeRestarting"};
            default:
                break;
        }
    }
    return {.RawState = (*pdisk)->RawState};
}

std::optional<TDDiskComponentStatus> GetComponentStatus(const TDDiskSample* sample, bool pdiskAvailable, bool buffer) {
    if (!pdiskAvailable) {
        return TDDiskSample::Broken;
    }
    if (sample && buffer && sample->HasPersistentBufferStatus()) {
        return sample->GetPersistentBufferStatus();
    }
    if (sample && !buffer && sample->HasDDiskStatus()) {
        return sample->GetDDiskStatus();
    }
    return std::nullopt;
}

} // anonymous namespace

void TCms::HandleDDiskInfoGet(TEvCms::TEvDDiskInfoGetRequest::TPtr& ev, const TActorContext& ctx) {
    if (ev->Get()->Record.GetIncludeHealth()) {
        EnqueueRequest(ev.Release(), ctx);
    } else {
        Handle(ev, ctx);
    }
}

void TCms::Handle(TEvCms::TEvDDiskInfoGetRequest::TPtr& ev, const TActorContext& ctx) {
    auto response = MakeHolder<TEvCms::TEvDDiskInfoGetResponse>();
    const auto it = State->DDiskInfo.find(ev->Get()->Record.GetTabletId());
    if (it == State->DDiskInfo.end()) {
        response->Record.SetStatus(NKikimrProto::NOT_FOUND);
        response->Record.SetTabletId(ev->Get()->Record.GetTabletId());
        response->Record.SetErrorReason("DDisk snapshot is not available");
    } else if (!response->Record.ParseFromString(it->second.State)) {
        response->Record.Clear();
        response->Record.SetStatus(NKikimrProto::ERROR);
        response->Record.SetTabletId(ev->Get()->Record.GetTabletId());
        response->Record.SetErrorReason("failed to parse persisted DDisk snapshot");
    } else if (ev->Get()->Record.GetIncludeHealth()) {
        if (!ClusterInfo || ClusterInfo->IsOutdated()) {
            response->Record.Clear();
            response->Record.SetStatus(NKikimrProto::NOTREADY);
            response->Record.SetTabletId(ev->Get()->Record.GetTabletId());
            response->Record.SetErrorReason("Cannot collect cluster state");
        } else {
            THashSet<std::tuple<ui32, ui32, ui32>> slots;
            auto addSlots = [&](const auto& ids) {
                for (const auto& id : ids) {
                    const auto [nodeId, pdiskId, slotId] = DDiskKey(id);
                    if ((!nodeId && !pdiskId) || !slots.emplace(nodeId, pdiskId, slotId).second) {
                        continue;
                    }
                    auto& disk = *response->Record.AddSlots();
                    if (const auto* sample = ClusterInfo->FindDDiskState(nodeId, pdiskId, slotId)) {
                        disk.CopyFrom(*sample);
                        disk.ClearDDiskPath();
                    } else {
                        disk.SetHasWhiteboardData(false);
                    }
                    disk.SetNodeId(nodeId);
                    disk.SetPDiskId(pdiskId);
                    disk.SetDDiskSlotId(slotId);
                    FillDDiskMetadata(disk, *ClusterInfo, id);
                    const auto pdisk = ResolvePDiskState(*ClusterInfo, id);
                    disk.SetPDiskState(pdisk.GetName());
                    if (!pdisk.IsAvailable()) {
                        disk.SetDDiskStatus(TDDiskSample::Broken);
                        disk.SetPersistentBufferStatus(TDDiskSample::Broken);
                        disk.SetDDiskStatusReason(disk.GetPDiskState());
                        disk.SetPersistentBufferStatusReason(disk.GetPDiskState());
                    }
                }
            };
            for (const auto& group : response->Record.GetGroups()) {
                addSlots(group.GetDDiskId());
                addSlots(group.GetPersistentBufferDDiskId());
            }
        }
    }
    ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
}

void TCms::Handle(TEvCms::TEvDDiskTabletListRequest::TPtr& ev, const TActorContext& ctx) {
    // This request is routed through EnqueueRequest (see StateWork's
    // FFunc(EvDDiskTabletListRequest, EnqueueRequest)), which triggers a
    // fresh ClusterInfo collection before ProcessRequest() calls this
    // handler -- consistent with how TEvClusterStateRequest/TEvPermissionRequest
    // ensure up-to-date PDisk/node state. If collection failed, bail out
    // instead of reporting availability computed from stale/missing ClusterInfo.
    if (ClusterInfo->IsOutdated()) {
        return ReplyWithError<TEvCms::TEvDDiskTabletListResponse>(
            ev, TStatus::ERROR_TEMP, "Cannot collect cluster state", ctx);
    }

    const auto& request = ev->Get()->Record;
    const TString filter = request.GetFilterTabletId();
    const auto sortBy = request.GetSortBy();
    const bool sortDescending = request.GetSortDescending();
    const bool onlyProblems = request.GetOnlyProblems();
    const bool groupsOnly = request.GetGroupsOnly();

    struct TItem {
        ui64 TabletId;
        const TCmsDDiskInfo* Info;
        ui32 GroupsCount = 0;
        ui32 UnavailableDDisk = 0;
        ui32 UnavailablePersistentBuffer = 0;
        ui32 Degrade = 0;
        std::optional<double> DiskUsage = std::nullopt;
    };
    // ID/time sorting needs snapshot counts only for the returned page.
    const bool needsCountsBeforePaging = onlyProblems || request.GetGroupByDegrade()
        || sortBy == NKikimrCms::DDISK_TABLET_SORT_BY_DEGRADE
        || sortBy == NKikimrCms::DDISK_TABLET_SORT_BY_GROUPS_COUNT
        || sortBy == NKikimrCms::DDISK_TABLET_SORT_BY_DISK_USAGE
        || request.GetGroupBy() != NKikimrCms::DDISK_TABLET_GROUP_BY_NONE;
    auto fillCounts = [&](TItem& item) {
        TDDiskTabletLayout state;
        if (state.ParseFromString(item.Info->State)) {
            item.GroupsCount = state.GroupsSize();
            bool completeUsage = true;
            auto countUnavailable = [&](const auto& ids, bool buffer) {
                ui32 unavailable = 0;
                for (const auto& id : ids) {
                    // Empty ids represent unallocated slots.
                    if (!id.GetNodeId() && !id.GetPDiskId()) {
                        continue;
                    }
                    const auto* sample = ClusterInfo->FindDDiskState(
                        id.GetNodeId(), id.GetPDiskId(), id.GetDDiskSlotId());
                    const bool pdiskAvailable = ResolvePDiskState(*ClusterInfo, id).IsAvailable();
                    const auto status = GetComponentStatus(sample, pdiskAvailable, buffer);
                    if (status && *status != TDDiskSample::Ready) {
                        ++unavailable;
                    }
                    if (!buffer) {
                        if (!pdiskAvailable || !sample || !sample->HasDDiskOccupancy()
                                || !std::isfinite(sample->GetDDiskOccupancy()) || sample->GetDDiskOccupancy() < 0) {
                            completeUsage = false;
                        } else {
                            item.DiskUsage = Max(item.DiskUsage.value_or(0), sample->GetDDiskOccupancy());
                        }
                    }
                }
                return unavailable;
            };
            for (const auto& group : state.GetGroups()) {
                const auto disks = countUnavailable(group.GetDDiskId(), false);
                const auto buffers = countUnavailable(group.GetPersistentBufferDDiskId(), true);
                item.UnavailableDDisk += disks;
                item.UnavailablePersistentBuffer += buffers;
                item.Degrade = Max(item.Degrade, Max(disks, buffers));
            }
            if (!completeUsage) {
                item.DiskUsage.reset();
            }
        }
    };
    // Zero is the unknown bucket; known bucket keys are shifted by one.
    TMap<ui32, ui32, std::greater<ui32>> groupCounts;
    auto groupName = [](ui32 key) -> TString {
        return key ? ToString(key - 1) : TString("unknown");
    };
    TVector<TItem> items;
    if (!groupsOnly) {
        items.reserve(State->DDiskInfo.size());
    }
    ui32 foundCount = 0;
    for (const auto& [tabletId, info] : State->DDiskInfo) {
        if (!filter.empty() && !ToString(tabletId).Contains(filter)) {
            continue;
        }
        TItem item{tabletId, &info};
        if (needsCountsBeforePaging) {
            fillCounts(item);
        }
        if (onlyProblems && !item.Degrade) {
            continue;
        }
        if (request.GetGroupBy() != NKikimrCms::DDISK_TABLET_GROUP_BY_NONE) {
            ui32 groupKey = 0;
            if (request.GetGroupBy() == NKikimrCms::DDISK_TABLET_GROUP_BY_DEGRADE) {
                groupKey = item.Degrade + 1;
            } else if (item.DiskUsage) {
                groupKey = static_cast<ui32>(Min(*item.DiskUsage, 1.0) * 10) * 10 + 1;
            }
            ++groupCounts[groupKey];
            if (request.HasFilterGroup() && request.GetFilterGroup() != groupName(groupKey)) {
                continue;
            }
        }
        ++foundCount;
        if (!groupsOnly) {
            items.push_back(item);
        }
    }

    auto response = MakeHolder<TEvCms::TEvDDiskTabletListResponse>();
    response->Record.MutableStatus()->SetCode(NKikimrCms::TStatus::OK);
    response->Record.SetTotalCount(foundCount);
    response->Record.SetUnfilteredCount(State->DDiskInfo.size());
    for (const auto& [key, count] : groupCounts) {
        auto* group = response->Record.AddGroups();
        group->SetName(groupName(key));
        group->SetCount(count);
    }
    if (groupsOnly) {
        ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
        return;
    }

    // Keep unsigned keys so tablet ids with the high bit set retain their natural ordering.
    TVector<std::pair<ui64, ui64>> keys;
    keys.reserve(items.size());
    for (const auto& item : items) {
        switch (sortBy) {
            case NKikimrCms::DDISK_TABLET_SORT_BY_LAST_CHANGED_AT:
                keys.emplace_back(item.Info->LastChangedAt.MicroSeconds(), item.TabletId);
                break;
            case NKikimrCms::DDISK_TABLET_SORT_BY_DEGRADE:
                keys.emplace_back(item.Degrade, item.TabletId);
                break;
            case NKikimrCms::DDISK_TABLET_SORT_BY_GROUPS_COUNT:
                keys.emplace_back(item.GroupsCount, item.TabletId);
                break;
            case NKikimrCms::DDISK_TABLET_SORT_BY_TABLET_ID:
            default:
                keys.emplace_back(item.TabletId, item.TabletId);
                break;
        }
    }
    TVector<ui32> order(items.size());
    std::iota(order.begin(), order.end(), 0);
    // Sort by the requested key with tablet id as a deterministic tiebreaker.
    std::stable_sort(order.begin(), order.end(), [&](ui32 a, ui32 b) -> bool {
        if (request.GetGroupByDegrade() && items[a].Degrade != items[b].Degrade) {
            return items[a].Degrade > items[b].Degrade;
        }
        if (sortBy == NKikimrCms::DDISK_TABLET_SORT_BY_DISK_USAGE) {
            const auto& left = items[a].DiskUsage;
            const auto& right = items[b].DiskUsage;
            if (left.has_value() != right.has_value()) {
                return left.has_value(); // Unknown usage follows known values in either direction.
            }
            if (left && *left != *right) {
                return sortDescending ? *left > *right : *left < *right;
            }
        }
        return sortDescending ? keys[b] < keys[a] : keys[a] < keys[b];
    });
    const ui32 offset = Min<ui32>(request.GetOffset(), items.size());
    const ui32 limit = request.GetLimit();
    // Compute in ui64 to avoid ui32 overflow when offset + limit would exceed
    // the ui32 range (e.g. both close to Max<ui32>()).
    const ui32 end = limit == 0 ? items.size() : Min<ui64>(static_cast<ui64>(offset) + limit, items.size());
    for (ui32 i = offset; i < end; ++i) {
        auto& item = items[order[i]];
        if (!needsCountsBeforePaging) {
            fillCounts(item);
        }
        auto* tablet = response->Record.AddTablets();
        tablet->SetTabletId(item.TabletId);
        if (ClusterInfo->HasTablet(item.TabletId)) {
            const auto& diskId = ClusterInfo->Tablet(item.TabletId).NbsDiskId;
            if (!diskId.empty()) {
                tablet->SetDiskId(diskId);
            }
        }
        tablet->SetRevision(item.Info->Revision);
        tablet->SetLastChangedAt(item.Info->LastChangedAt.MicroSeconds());
        tablet->SetGroupsCount(item.GroupsCount);
        tablet->SetUnavailableDDiskCount(item.UnavailableDDisk);
        tablet->SetUnavailablePersistentBufferCount(item.UnavailablePersistentBuffer);
        tablet->SetDegrade(item.Degrade);
        if (item.DiskUsage) {
            tablet->SetDiskUsage(*item.DiskUsage);
        }
    }

    ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
}

void TCms::Handle(TEvCms::TEvDDiskDiskListRequest::TPtr& ev, const TActorContext& ctx) {
    // See the comment in the TEvDDiskTabletListRequest handler above: this
    // request is routed through EnqueueRequest so ClusterInfo is freshly
    // collected before we get here.
    if (ClusterInfo->IsOutdated()) {
        return ReplyWithError<TEvCms::TEvDDiskDiskListResponse>(
            ev, TStatus::ERROR_TEMP, "Cannot collect cluster state", ctx);
    }

    const auto& request = ev->Get()->Record;
    const TString diskFilter = request.GetFilterDiskId();
    const TString tabletFilter = request.GetFilterTabletId();
    const auto sortBy = request.GetSortBy();
    const bool sortDescending = request.GetSortDescending();
    const bool onlyProblems = request.GetOnlyProblems();
    const bool inventory = request.GetInventory();
    const bool includeComponentProblems = inventory || request.GetIncludeComponentProblems();
    const bool groupsOnly = request.GetGroupsOnly();
    const bool includeTabletIds = request.GetIncludeTabletIds() && !groupsOnly;
    const bool groupByState = request.GetGroupBy() == NKikimrCms::DDISK_DISK_GROUP_BY_STATE;
    const bool filterByTablet = request.HasTabletId() || !tabletFilter.empty();
    if (inventory && !ClusterInfo->GetHasDDiskPools().has_value()) {
        return ReplyWithError<TEvCms::TEvDDiskDiskListResponse>(
            ev, TStatus::ERROR_TEMP, "Controller did not report DDisk inventory", ctx);
    }

    struct TTabletUsage {
        std::optional<ui64> LastTablet;
        ui32 Count = 0;
        TVector<ui64> TabletIds;

        void AddTablet(ui64 tabletId, bool includeIds) {
            // A tablet is processed at once, even if several of its groups use this slot.
            if (LastTablet != tabletId) {
                LastTablet = tabletId;
                ++Count;
                if (includeIds) {
                    TabletIds.push_back(tabletId);
                }
            }
        }
    };
    struct TDiskUsage {
        NKikimrBlobStorage::NDDisk::TDDiskId DiskId;
        TTabletUsage DDisk;
        TTabletUsage PersistentBuffer;
        ui32 TabletCount = 0;
        bool Available = true;
        TString State;
        const TDDiskSample* Sample = nullptr;
        std::optional<TDDiskComponentStatus> DDiskStatus;
        std::optional<TDDiskComponentStatus> PersistentBufferStatus;
        std::optional<double> DDiskOccupancy;
        std::optional<double> PersistentBufferOccupancy;
    };

    auto matchesLocation = [&](ui32 nodeId, ui32 pdiskId) {
        return (!request.HasNodeId() || request.GetNodeId() == nodeId)
            && (!request.HasPDiskId() || request.GetPDiskId() == pdiskId);
    };
    THashMap<std::tuple<ui32, ui32, ui32>, TDiskUsage> disks;
    if (inventory) {
        for (const auto& slot : ClusterInfo->GetDDiskSlots()) {
            if (!matchesLocation(slot.GetNodeId(), slot.GetPDiskId())) {
                continue;
            }
            auto& id = disks[{slot.GetNodeId(), slot.GetPDiskId(), slot.GetVSlotId()}].DiskId;
            id.SetNodeId(slot.GetNodeId());
            id.SetPDiskId(slot.GetPDiskId());
            id.SetDDiskSlotId(slot.GetVSlotId());
        }
    }
    auto addUsage = [&](const NKikimrBlobStorage::NDDisk::TDDiskId& id, ui64 tabletId, bool isPersistentBuffer) {
        // An empty TDDiskId represents an unallocated slot in a persisted DBG layout.
        if ((!id.GetNodeId() && !id.GetPDiskId()) || !matchesLocation(id.GetNodeId(), id.GetPDiskId())) {
            return;
        }
        const auto key = DDiskKey(id);
        const auto it = inventory ? disks.find(key) : disks.try_emplace(key).first;
        if (it == disks.end()) {
            return;
        }
        auto& usage = it->second;
        usage.DiskId = id;
        if (usage.DDisk.LastTablet != tabletId && usage.PersistentBuffer.LastTablet != tabletId) {
            ++usage.TabletCount;
        }
        auto& target = isPersistentBuffer ? usage.PersistentBuffer : usage.DDisk;
        target.AddTablet(tabletId, includeTabletIds);
    };
    auto collectUsage = [&](ui64 tabletId, const TCmsDDiskInfo& info) {
        if (!tabletFilter.empty() && !ToString(tabletId).Contains(tabletFilter)) {
            return;
        }
        NKikimrBlobStorage::TEvControllerDDiskInfoGetTabletResult state;
        if (!state.ParseFromString(info.State)) {
            return;
        }
        for (const auto& group : state.GetGroups()) {
            for (const auto& id : group.GetDDiskId()) {
                addUsage(id, tabletId, false);
            }
            for (const auto& id : group.GetPersistentBufferDDiskId()) {
                addUsage(id, tabletId, true);
            }
        }
    };
    if (request.HasTabletId()) {
        if (const auto it = State->DDiskInfo.find(request.GetTabletId()); it != State->DDiskInfo.end()) {
            collectUsage(it->first, it->second);
        }
    } else if (!inventory || filterByTablet || !groupsOnly) {
        for (const auto& [tabletId, info] : State->DDiskInfo) {
            collectUsage(tabletId, info);
        }
    }

    TVector<const TDiskUsage*> items;
    if (!groupsOnly) {
        items.reserve(disks.size());
    }
    TMap<TString, ui32> groupCounts;
    ui32 unfilteredCount = 0;
    ui32 foundCount = 0;
    for (auto& entry : disks) {
        auto& usage = entry.second;
        if (filterByTablet && !usage.TabletCount) {
            continue;
        }
        ++unfilteredCount;
        const auto& id = usage.DiskId;
        if (!diskFilter.empty() && !(TStringBuilder() << id.GetNodeId() << ":" << id.GetPDiskId()
                << ":" << id.GetDDiskSlotId()).Contains(diskFilter)) {
            continue;
        }
        const auto pdisk = ResolvePDiskState(*ClusterInfo, id);
        usage.Available = pdisk.IsAvailable();
        usage.Sample = ClusterInfo->FindDDiskState(id.GetNodeId(), id.GetPDiskId(), id.GetDDiskSlotId());
        usage.DDiskStatus = GetComponentStatus(usage.Sample, usage.Available, false);
        usage.PersistentBufferStatus = GetComponentStatus(usage.Sample, usage.Available, true);
        const auto knownUnavailable = [](std::optional<TDDiskComponentStatus> status) {
            return status && status != TDDiskSample::Ready;
        };
        const bool unavailableRole = ((inventory || usage.DDisk.Count) && knownUnavailable(usage.DDiskStatus))
            || ((inventory || usage.PersistentBuffer.Count) && knownUnavailable(usage.PersistentBufferStatus));
        if (onlyProblems && usage.Available && !(includeComponentProblems && unavailableRole)) {
            continue;
        }
        usage.State = pdisk.GetName();
        if (groupByState) {
            ++groupCounts[usage.State];
            if (request.HasFilterGroup() && request.GetFilterGroup() != usage.State) {
                continue;
            }
        }
        ++foundCount;
        if (groupsOnly) {
            continue;
        }
        if (const auto* space = usage.Sample; usage.Available && space) {
            // PDisk quota reductions can make normalized occupancy exceed 100%.
            const double ddiskOccupancy = space->GetDDiskOccupancy();
            if ((inventory || usage.DDisk.Count) && space->HasDDiskOccupancy()
                    && std::isfinite(ddiskOccupancy) && ddiskOccupancy >= 0) {
                usage.DDiskOccupancy = ddiskOccupancy;
            }
            const double bufferOccupancy = space->GetPersistentBufferOccupancy();
            if ((inventory || usage.PersistentBuffer.Count) && space->HasPersistentBufferOccupancy()
                    && std::isfinite(bufferOccupancy) && bufferOccupancy >= 0 && bufferOccupancy <= 1) {
                usage.PersistentBufferOccupancy = bufferOccupancy;
            }
        }
        items.push_back(&usage);
    }

    auto response = MakeHolder<TEvCms::TEvDDiskDiskListResponse>();
    response->Record.MutableStatus()->SetCode(NKikimrCms::TStatus::OK);
    response->Record.SetTotalCount(foundCount);
    response->Record.SetUnfilteredCount(unfilteredCount);
    for (const auto& [name, count] : groupCounts) {
        auto* group = response->Record.AddGroups();
        group->SetName(name);
        group->SetCount(count);
    }
    if (groupsOnly) {
        ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
        return;
    }

    const bool occupancySort = sortBy == NKikimrCms::DDISK_DISK_SORT_BY_DDISK_OCCUPANCY
        || sortBy == NKikimrCms::DDISK_DISK_SORT_BY_PERSISTENT_BUFFER_OCCUPANCY;
    if (!occupancySort) {
        std::sort(items.begin(), items.end(), [&](const TDiskUsage* left, const TDiskUsage* right) {
            if (sortBy == NKikimrCms::DDISK_DISK_SORT_BY_TABLETS_COUNT && left->TabletCount != right->TabletCount) {
                return sortDescending ? left->TabletCount > right->TabletCount : left->TabletCount < right->TabletCount;
            }
            return sortDescending ? DDiskKey(right->DiskId) < DDiskKey(left->DiskId)
                : DDiskKey(left->DiskId) < DDiskKey(right->DiskId);
        });
    }

    TVector<ui32> page;
    if (occupancySort) {
        TVector<TDDiskOccupancySortKey> keys;
        keys.reserve(items.size());
        for (const auto* usage : items) {
            const auto& id = usage->DiskId;
            keys.push_back({id.GetNodeId(), id.GetPDiskId(), id.GetDDiskSlotId(),
                sortBy == NKikimrCms::DDISK_DISK_SORT_BY_DDISK_OCCUPANCY
                    ? usage->DDiskOccupancy : usage->PersistentBufferOccupancy});
        }
        page = SortAndPageDDiskOccupancy(keys, sortDescending, request.GetOffset(), request.GetLimit());
    } else {
        const ui32 offset = Min<ui32>(request.GetOffset(), items.size());
        const ui32 limit = request.GetLimit();
        const ui32 end = limit == 0 ? items.size() : Min<ui64>(ui64(offset) + limit, items.size());
        page.resize(end - offset);
        std::iota(page.begin(), page.end(), offset);
    }
    // Materialize protobuf records and tablet lists only for the selected page.
    for (ui32 i : page) {
        const auto* usage = items[i];
        auto* disk = response->Record.AddDisks();
        disk->MutableDiskId()->CopyFrom(usage->DiskId);
        FillDDiskMetadata(*disk, *ClusterInfo, usage->DiskId);
        disk->SetDDiskTabletCount(usage->DDisk.Count);
        disk->SetPersistentBufferTabletCount(usage->PersistentBuffer.Count);
        if (includeTabletIds) {
            for (auto id : usage->DDisk.TabletIds) {
                disk->AddDDiskTabletIds(id);
            }
            for (auto id : usage->PersistentBuffer.TabletIds) {
                disk->AddPersistentBufferTabletIds(id);
            }
        }
        disk->SetAvailable(usage->Available);
        disk->SetState(usage->State);
        if (usage->DDiskStatus) {
            disk->SetDDiskStatus(*usage->DDiskStatus);
            if (!usage->Available) {
                disk->SetDDiskStatusReason(usage->State);
            } else if (usage->Sample && usage->Sample->HasDDiskStatusReason()) {
                disk->SetDDiskStatusReason(usage->Sample->GetDDiskStatusReason());
            }
        }
        if (usage->PersistentBufferStatus) {
            disk->SetPersistentBufferStatus(*usage->PersistentBufferStatus);
            if (!usage->Available) {
                disk->SetPersistentBufferStatusReason(usage->State);
            } else if (usage->Sample && usage->Sample->HasPersistentBufferStatusReason()) {
                disk->SetPersistentBufferStatusReason(usage->Sample->GetPersistentBufferStatusReason());
            }
        }
        if (const auto* sample = usage->Sample; usage->Available && sample) {
            if (sample->HasAllocatedSize()) {
                disk->SetAllocatedSize(sample->GetAllocatedSize());
            }
            if (sample->HasAvailableSize()) {
                disk->SetAvailableSize(sample->GetAvailableSize());
            }
            if (sample->HasTotalSize()) {
                disk->SetTotalSize(sample->GetTotalSize());
            }
        }
        if (usage->DDiskOccupancy) {
            disk->SetDDiskOccupancy(*usage->DDiskOccupancy);
        }
        if (usage->PersistentBufferOccupancy) {
            disk->SetPersistentBufferOccupancy(*usage->PersistentBufferOccupancy);
        }
    }

    ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
}

void TCms::Handle(TEvBlobStorage::TEvControllerDDiskInfoListTabletsResult::TPtr& ev, const TActorContext& ctx) {
    const auto& record = ev->Get()->Record;
    if (record.GetStatus() != NKikimrProto::OK || !State->BSControllerPipe) {
        return;
    }

    for (const auto& tablet : record.GetTablets()) {
        const auto it = State->DDiskInfo.find(tablet.GetTabletId());
        const bool isNewTablet = it == State->DDiskInfo.end();
        const ui64 knownRevision = isNewTablet ? 0 : it->second.Revision;
        if (isNewTablet || tablet.GetRevision() > knownRevision) {
            QueueDDiskInfoRequest(tablet.GetTabletId(), knownRevision, ctx);
        }
    }
}

void TCms::Handle(TEvBlobStorage::TEvControllerDDiskInfoGetTabletResult::TPtr& ev, const TActorContext& ctx) {
    // NOTE: The response arrives with ev->Sender set to the remote BS Controller
    // tablet actor id (as delivered through the tablet pipe), not to the local
    // pipe client actor id (State->BSControllerPipe). Do not compare against
    // State->BSControllerPipe here, otherwise every response would be dropped.
    if (DDiskInfoRequestsInFlight > 0) {
        --DDiskInfoRequestsInFlight;
    }
    SendQueuedDDiskInfoRequests(ctx);

    if (ev->Get()->Record.GetStatus() == NKikimrProto::OK) {
        auto persist = NActors::MakeEventUnique<TEvPrivate::TEvPersistDDiskInfo>();
        persist->Record.CopyFrom(ev->Get()->Record);
        ctx.Send(SelfId(), persist.release());
    }
}

void TCms::Handle(TEvBlobStorage::TEvControllerDDiskInfoTabletRevisionChanged::TPtr& ev, const TActorContext& ctx) {
    const auto& record = ev->Get()->Record;
    const auto it = State->DDiskInfo.find(record.GetTabletId());
    const ui64 knownRevision = it == State->DDiskInfo.end() ? 0 : it->second.Revision;

    if (!State->BSControllerPipe || record.GetRevision() <= knownRevision) {
        return;
    }

    QueueDDiskInfoRequest(record.GetTabletId(), knownRevision, ctx);
}

void TCms::Handle(TEvCms::TEvGetClusterInfoRequest::TPtr &ev, const TActorContext &ctx) {
    TAutoPtr<TEvCms::TEvGetClusterInfoResponse> resp = NActors::NewEvent<TEvCms::TEvGetClusterInfoResponse>();
    resp->Info = ClusterInfo;

    ctx.Send(ev->Sender, resp.Release());
}

void TCms::Handle(TEvPrivate::TEvClusterInfo::TPtr &ev, const TActorContext &ctx)
{
    TabletCounters->Percentile()[COUNTER_LATENCY_INFO_COLLECTOR].IncrementFor((ctx.Now() - InfoCollectorStartTime).MilliSeconds());

    if (!ev->Get()->Success) {
        YDB_LOG_NOTICE_CTX(ctx, "Couldn't collect cluster state");

        if (!ClusterInfo) {
            State->ClusterInfo = new TClusterInfo;
            ClusterInfo = State->ClusterInfo;
        }

        ClusterInfo->SetOutdated(true);
        ProcessQueue();
        return;
    }

    auto info = ev->Get()->Info;
    info->SetOutdated(false);

    if (ClusterInfo) {
        info->MigrateOldInfo(ClusterInfo);
    } else {
        info->ApplyDowntimes(State->Downtimes);
    }

    // We need to generate NodeCheckers after MigrateOldInfo to get
    // all the information about the tenants on the disconnected nodes
    info->GenerateTenantNodesCheckers();

    if (!AppData(ctx)->DisableCheckingSysNodesCms)
        info->GenerateSysTabletsNodesCheckers();

    info->GenerateClusterNodesCheckers();

    AdjustInfo(info, ctx);

    State->ClusterInfo = info;
    ClusterInfo = info;

    ui32 tenantLimit = State->Config.TenantLimits.GetDisabledNodesLimit();
    ui32 tenantRatioLimit = State->Config.TenantLimits.GetDisabledNodesRatioLimit();
    ui32 clusterLimit = State->Config.ClusterLimits.GetDisabledNodesLimit();
    ui32 clusterRatioLimit = State->Config.ClusterLimits.GetDisabledNodesRatioLimit();
    ClusterInfo->ApplyNodeLimits(clusterLimit, clusterRatioLimit, tenantLimit, tenantRatioLimit);

    ClusterInfo->UpdateDowntimes(State->Downtimes, ctx);
    Execute(CreateTxUpdateDowntimes(), ctx);

    if (State->InitialNodeTenants) {
        ClusterInfo->ApplyInitialNodeTenants(ctx, State->InitialNodeTenants);
        State->InitialNodeTenants.clear();
    }

    if (State->Config.SentinelConfig.Enable && !State->Sentinel)
        State->Sentinel = RegisterWithSameMailbox(CreateSentinel(State));

    info->DebugDump(ctx);

    TabletCounters->Simple()[COUNTER_BOOTSTRAP_DIFFERS].Set(ClusterInfo->IsLocalBootConfDiffersFromConsole);

    ProcessQueue();
}

void TCms::Handle(TEvPrivate::TEvLogAndSend::TPtr &ev, const TActorContext &ctx)
{
    Execute(CreateTxLogAndSend(ev), ctx);
}

void TCms::Handle(TEvPrivate::TEvUpdateClusterInfo::TPtr &/*ev*/, const TActorContext &ctx)
{
    if (State->ClusterInfo->IsOutdated()) {
        ScheduleUpdateClusterInfo(ctx);
    }
}

void TCms::Handle(TEvCms::TEvManageRequestRequest::TPtr &ev, const TActorContext &ctx)
{
    auto &rec = ev->Get()->Record;

    if (!rec.GetUser()) {
        return ReplyWithError<TEvCms::TEvManageRequestResponse>(
            ev, TStatus::WRONG_REQUEST, "Missing user in request", ctx);
    }

    switch (rec.GetCommand()) {
    case TManageRequestRequest::LIST:
        GetRequest(ev, true, ctx);
        return;
    case TManageRequestRequest::GET:
        GetRequest(ev, false, ctx);
        return;
    case TManageRequestRequest::REJECT:
        RemoveRequest(ev, ctx);
        return;
    case TManageRequestRequest::APPROVE: {
        ManuallyApproveRequest(ev, ctx);
        return;
    }
    default:
        return ReplyWithError<TEvCms::TEvManageRequestResponse>(
            ev, TStatus::WRONG_REQUEST, "Unknown command", ctx);
    }
}

void TCms::Handle(TEvCms::TEvManagePermissionRequest::TPtr &ev, const TActorContext &ctx)
{
    auto &rec = ev->Get()->Record;

    if (!rec.GetUser()) {
        return ReplyWithError<TEvCms::TEvManagePermissionResponse>(
            ev, TStatus::WRONG_REQUEST, "Missing user in request", ctx);
    }

    switch (rec.GetCommand()) {
    case TManagePermissionRequest::LIST:
        GetPermission(ev, true, ctx);
        return;
    case TManagePermissionRequest::GET:
        GetPermission(ev, false, ctx);
        return;
    case TManagePermissionRequest::DONE:
        RemovePermission(ev, true, ctx);
        return;
    case TManagePermissionRequest::REJECT:
        RemovePermission(ev, false, ctx);
        return;
    case TManagePermissionRequest::EXTEND:
        return ReplyWithError<TEvCms::TEvManagePermissionResponse>(
            ev, TStatus::ERROR, "Not supported", ctx);
    default:
        return ReplyWithError<TEvCms::TEvManagePermissionResponse>(
            ev, TStatus::WRONG_REQUEST, "Unknown command", ctx);
    }
}

void TCms::Handle(TEvCms::TEvClusterStateRequest::TPtr &ev,
                  const TActorContext &ctx)
{
    if (ClusterInfo->IsOutdated()) {
        return ReplyWithError<TEvCms::TEvClusterStateResponse>(
            ev, TStatus::ERROR_TEMP, "Cannot collect cluster state", ctx);
    }

    TAutoPtr<TEvCms::TEvClusterStateResponse> resp = new TEvCms::TEvClusterStateResponse;

    auto &rec = ev->Get()->Record;
    if (rec.HostsSize() > 0) {
        for (const auto &host : rec.GetHosts()) {
            if (ClusterInfo->NodesCount(host) >= 1) {
                for (const TNodeInfo *node : ClusterInfo->HostNodes(host)) {
                    AddHostState(ClusterInfo, *node, resp->Record, ClusterInfo->GetTimestamp());
                }
            } else {
                return ReplyWithError<TEvCms::TEvClusterStateResponse>(
                    ev, TStatus::NO_SUCH_HOST, "Unknown host " + host, ctx);
            }
        }
    } else {
        for (const auto &entry : ClusterInfo->AllNodes())
            AddHostState(ClusterInfo, *entry.second, resp->Record, ClusterInfo->GetTimestamp());
    }

    resp->Record.MutableStatus()->SetCode(TStatus::OK);
    resp->Record.MutableState()->SetTimestamp(ClusterInfo->GetTimestamp().GetValue());

    Reply(ev, std::move(resp), ctx);
}

void TCms::Handle(TEvCms::TEvPermissionRequest::TPtr &ev,
                  const TActorContext &ctx)
{
    if (ClusterInfo->IsOutdated()) {
        return ReplyWithError<TEvCms::TEvPermissionResponse>(
            ev, TStatus::ERROR_TEMP, "Cannot collect cluster state", ctx);
    }

    TAutoPtr<TEvCms::TEvPermissionResponse> resp = new TEvCms::TEvPermissionResponse;
    TRequestInfo scheduled;
    auto &rec = ev->Get()->Record;

    auto requestStartTime = TInstant::Now();

    auto actions(std::move(*rec.MutableActions()));
    rec.ClearActions();

    THashSet<TString> hostNames;
    for (const auto &action : actions) {
        if (action.HasTenant()) {
            for (const TNodeInfo * node : ClusterInfo->TenantNodes(action.GetTenant())) {
                if (!hostNames.insert(node->Host).second) {
                    continue;
                }

                TAction &hostAction = *rec.MutableActions()->Add();
                hostAction.CopyFrom(action);
                hostAction.ClearTenant();
                hostAction.SetHost(node->Host);
            }
        } else {
            rec.MutableActions()->Add()->CopyFrom(action);
        }
    }

    SortActionsBySysTabletPriority(rec);

    if (rec.GetEvictVDisks()) {
        // Resolve both sides with the same rules, including numeric aliases
        // in markers persisted by earlier CMS versions.
        THashSet<ui32> evictingNodes;
        auto addHost = [&](const TString &host) {
            for (const auto *node : ClusterInfo->HostNodes(host)) {
                evictingNodes.insert(node->NodeId);
            }
        };
        for (const auto &entry : State->HostMarkers) {
            addHost(entry.first);
        }
        for (const auto &host : PendingEvictions) {
            addHost(host);
        }
        for (const auto &action : rec.GetActions()) {
            if (State->HostMarkers.contains(action.GetHost()) || PendingEvictions.contains(action.GetHost())) {
                return ReplyWithError<TEvCms::TEvPermissionResponse>(
                    ev, TStatus::WRONG_REQUEST, TStringBuilder() << "VDisks of host '" << action.GetHost() << "' are being evicted", ctx);
            }
            for (const auto node : ClusterInfo->HostNodes(action.GetHost())) {
                if (evictingNodes.contains(node->NodeId)) {
                    return ReplyWithError<TEvCms::TEvPermissionResponse>(
                        ev, TStatus::WRONG_REQUEST, TStringBuilder() << "VDisks of node '" << node->NodeId << "' are being evicted", ctx);
                }
            }
        }
    }

    ClusterInfo->LogManager.PushRollbackPoint();
    const i32 priority = rec.GetPriority();
    for (const auto &[id, scheduledRequest] : State->ScheduledRequests) {
        if (scheduledRequest.Priority < priority) {
            for (const auto &action : scheduledRequest.Request.GetActions()) {
                ClusterInfo->LogManager.ApplyAction(action, scheduledRequest.Priority, id, ClusterInfo);
            }
        }
    }

    TString user = rec.GetUser();
    auto reqId = user + "-r-" + ToString(State->NextRequestId + 1);

    ClusterInfo->SetPriorityToCheck(priority);
    bool ok = CheckPermissionRequest(rec, resp->Record, scheduled.Request, reqId, ctx);
    ClusterInfo->ResetPriorityToCheck();
    ClusterInfo->LogManager.RollbackOperations();

    // Schedule request if required.
    if (rec.GetDryRun()) {
        Reply(ev, std::move(resp), ctx);
    } else {
        State->NextRequestId++;
        resp->Record.SetRequestId(reqId);

        // Only pending actions or granted permissions need an eviction marker or a maintenance task.
        const bool hasActions = scheduled.Request.ActionsSize() || resp->Record.PermissionsSize();
        if (!hasActions) {
            scheduled.Request.ClearEvictVDisks();
        }

        TAutoPtr<TRequestInfo> copy;
        if (scheduled.Request.ActionsSize() || scheduled.Request.GetEvictVDisks()) {
            scheduled.Owner = user;
            scheduled.Order = State->NextRequestId - 1;
            scheduled.Priority = priority;
            scheduled.RequestId = reqId;
            if (rec.HasMaintenanceTaskId()) {
                scheduled.State = TRequestInfo::EState::Creating;
            }
            ClusterInfo->ScheduleActions(scheduled, &ctx);

            copy = new TRequestInfo(scheduled);
            State->ScheduledRequests.emplace(reqId, std::move(scheduled));
        } else if (user == WALLE_CMS_USER || rec.HasMaintenanceTaskId()) {
            scheduled.Owner = user;
            scheduled.RequestId = reqId;

            copy = new TRequestInfo(scheduled);
        }

        if (ok)
            AcceptPermissions(resp->Record, reqId, user, priority, ctx);

        TMaybe<TString> maintenanceTaskId;
        if (rec.HasMaintenanceTaskId() && hasActions) {
            maintenanceTaskId.ConstructInPlace(rec.GetMaintenanceTaskId());
        }
        if (rec.GetEvictVDisks() && hasActions) {
            // CheckPermissionRequest only accepts single-action evictions.
            PendingEvictions.insert(rec.GetActions(0).GetHost());
        }

        auto handle = new IEventHandle(ev->Sender, SelfId(), resp.Release(), 0, ev->Cookie);
        Execute(CreateTxStorePermissions(std::move(ev->Release()), handle, user, reqId, priority, std::move(copy), maintenanceTaskId), ctx);
    }

    TabletCounters->Percentile()[COUNTER_LATENCY_PERMISSION_REQUEST].IncrementFor((TInstant::Now() - requestStartTime).MilliSeconds());
}

void TCms::Handle(TEvCms::TEvCheckRequest::TPtr &ev, const TActorContext &ctx)
{
    if (ClusterInfo->IsOutdated()) {
        return ReplyWithError<TEvCms::TEvPermissionResponse>(
            ev, TStatus::ERROR_TEMP, "Cannot collect cluster state", ctx);
    }

    auto &rec = ev->Get()->Record;
    auto it = State->ScheduledRequests.find(rec.GetRequestId());

    // Have to check request existence again because it could be
    // deleted after previous event check.
    if (it == State->ScheduledRequests.end() || it->second.State != TRequestInfo::EState::Active) {
        auto reason = Sprintf("Unknown request %s", rec.GetRequestId().data());
        return ReplyWithError<TEvCms::TEvPermissionResponse>(
            ev, TStatus::WRONG_REQUEST, reason, ctx);
    }

    TString user = rec.GetUser();
    auto &request = it->second;
    TAutoPtr<TEvCms::TEvPermissionResponse> resp = new TEvCms::TEvPermissionResponse;
    TRequestInfo scheduled;

    auto requestStartTime = TInstant::Now();

    ClusterInfo->LogManager.PushRollbackPoint();
    for (const auto &scheduled_request : State->ScheduledRequests) {
        if (scheduled_request.second.Priority < request.Priority) {
            for (const auto &action : scheduled_request.second.Request.GetActions())
                ClusterInfo->LogManager.ApplyAction(action, scheduled_request.second.Priority, scheduled_request.first, ClusterInfo);
        }
    }

    ClusterInfo->SetPriorityToCheck(request.Priority);
    request.Request.SetAvailabilityMode(rec.GetAvailabilityMode());

    if (auto mit = State->MaintenanceRequests.find(rec.GetRequestId());
        mit != State->MaintenanceRequests.end())
    {
        const auto &task = State->MaintenanceTasks.at(mit->second);
        if (task.MaxInflightActions > 0) {
            const ui32 aliveCount = task.Permissions.size();
            const ui32 quota = task.MaxInflightActions > aliveCount
                ? task.MaxInflightActions - aliveCount
                : 0;
            request.Request.SetMaxPermissionCount(quota);
        } else {
            request.Request.ClearMaxPermissionCount();
        }
    }

    bool ok = CheckPermissionRequest(request.Request, resp->Record, scheduled.Request, rec.GetRequestId(), ctx);
    ClusterInfo->ResetPriorityToCheck();
    ClusterInfo->LogManager.RollbackOperations();

    // Schedule request if required.
    if (rec.GetDryRun()) {
        Reply(ev, std::move(resp), ctx);
    } else {
        TAutoPtr<TRequestInfo> copy;
        auto order = request.Order;
        auto priority = request.Priority;

        if (!ok && request.Request.GetEvictVDisks() && !scheduled.Request.ActionsSize()) {
            scheduled.Request.MutableActions()->CopyFrom(request.Request.GetActions());
        }

        ClusterInfo->UnscheduleActions(request.RequestId);
        State->ScheduledRequests.erase(it);
        if (scheduled.Request.ActionsSize() || scheduled.Request.GetEvictVDisks()) {
            scheduled.Owner = user;
            scheduled.Order = order;
            scheduled.Priority = priority;
            scheduled.RequestId = rec.GetRequestId();
            resp->Record.SetRequestId(scheduled.RequestId);

            ClusterInfo->ScheduleActions(scheduled, &ctx);

            copy = new TRequestInfo(scheduled);
            State->ScheduledRequests.emplace(rec.GetRequestId(), std::move(scheduled));
        } else {
            scheduled.RequestId = rec.GetRequestId();
            scheduled.Owner = user;
            copy = new TRequestInfo(scheduled);
        }

        if (ok)
            AcceptPermissions(resp->Record, rec.GetRequestId(), user, priority, ctx, true);

        auto handle = new IEventHandle(ev->Sender, SelfId(), resp.Release(), 0, ev->Cookie);
        Execute(CreateTxStorePermissions(std::move(ev->Release()), handle, user, rec.GetRequestId(), priority, std::move(copy)), ctx);
    }

    TabletCounters->Percentile()[COUNTER_LATENCY_CHECK_REQUEST].IncrementFor((TInstant::Now() - requestStartTime).MilliSeconds());
}

bool TCms::CheckNotificationDeadline(const TAction &action, TInstant time,
                                     TErrorInfo &error, const TActorContext &ctx) const
{
    if (time + TDuration::MicroSeconds(action.GetDuration()) < ctx.Now()) {
        error.Code =  TStatus::WRONG_REQUEST;
        error.Reason = "Action already finished";
        return false;
    }

    return true;
}

bool TCms::CheckNotificationRestartServices(const TAction &action, TInstant time,
                                            TErrorInfo &error, const TActorContext &ctx) const
{
    TServices services;
    if (!ParseServices(action, services, error))
        return false;

    if (!services) {
        error.Code =  TStatus::WRONG_REQUEST;
        error.Reason = "Empty services list";
        return false;
    }

    if (!CheckNotificationDeadline(action, time, error, ctx))
        return false;

    return true;
}

bool TCms::CheckNotificationShutdownHost(const TAction &action, TInstant time,
                                         TErrorInfo &error, const TActorContext &ctx) const
{
    if (!CheckNotificationDeadline(action, time, error, ctx))
        return false;

    return true;
}

bool TCms::CheckNotificationReplaceDevices(const TAction &action, TInstant time,
                                           TErrorInfo &error, const TActorContext &ctx) const
{
    for (const auto &device : action.GetDevices()) {
        if (!ClusterInfo->HasPDisk(device)
                && !ClusterInfo->HasPDisk(action.GetHost(), device)
                && !ClusterInfo->HasVDisk(device)) {
            error.Code = TStatus::NO_SUCH_DEVICE;
            error.Reason = Sprintf("Unknown device %s (use cluster state command"
                                   " to get list of known devices)", device.data());
            return false;
        }
    }

    if (!CheckNotificationDeadline(action, time, error, ctx))
        return false;

    return true;
}

bool TCms::IsValidNotificationAction(const TAction &action, TInstant time,
                                     TErrorInfo &error, const TActorContext &ctx) const
{
    if (!IsActionHostValid(action, error))
        return false;

    switch (action.GetType()) {
        case TAction::RESTART_SERVICES:
            return CheckNotificationRestartServices(action, time, error, ctx);
        case TAction::SHUTDOWN_HOST:
        case TAction::REBOOT_HOST:
            return CheckNotificationShutdownHost(action, time, error, ctx);
        case TAction::REPLACE_DEVICES:
            return CheckNotificationReplaceDevices(action, time, error, ctx);
        case TAction::START_SERVICES:
        case TAction::STOP_SERVICES:
        case TAction::ADD_HOST:
        case TAction::DECOMMISSION_HOST:
        case TAction::ADD_DEVICES:
        case TAction::REMOVE_DEVICES:
            error.Code = TStatus::ERROR;
            error.Reason = TStringBuilder() << "Unsupported action: " << action.GetType();
            return false;
        default:
            error.Code = TStatus::WRONG_REQUEST;
            error.Reason = TStringBuilder() << "Unknown action: " << static_cast<int>(action.GetType());
            return false;
    }
}

TString TCms::AcceptNotification(const TNotification &notification,
                                 const TActorContext &ctx)
{
    TString id = notification.GetUser() + "-n-" + ToString(State->NextNotificationId++);
    TNotificationInfo info;

    info.NotificationId = id;
    info.Owner = notification.GetUser();
    info.Notification = notification;

    ClusterInfo->AddExternalLocks(info, &ctx);
    State->Notifications.emplace(id, std::move(info));

    return id;
}

bool TCms::CheckNotification(const TNotification &notification,
                             TNotificationResponse &resp,
                             const TActorContext &ctx) const
{
    TInstant time = TInstant::MicroSeconds(notification.GetTime());

    resp.MutableStatus()->SetCode(TStatus::OK);
    for (const auto &action : notification.GetActions()) {
        TErrorInfo error;

        YDB_LOG_DEBUG_CTX(ctx, "Processing notification for action",
            {"action", action.ShortDebugString()});

        if (!IsValidNotificationAction(action, time, error, ctx)) {
            resp.MutableStatus()->SetCode(error.Code);
            resp.MutableStatus()->SetReason(error.Reason);
            break;
        }
    }

    return resp.GetStatus().GetCode() == TStatus::OK;
}

void TCms::Handle(TEvCms::TEvNotification::TPtr &ev, const TActorContext &ctx)
{
    if (ClusterInfo->IsOutdated()) {
        return ReplyWithError<TEvCms::TEvNotificationResponse>(
            ev, TStatus::ERROR_TEMP, "Cannot collect cluster state", ctx);
    }

    Execute(CreateTxProcessNotification(ev), ctx);
}

void TCms::Handle(TEvCms::TEvManageNotificationRequest::TPtr &ev, const TActorContext &ctx)
{
    auto &rec = ev->Get()->Record;

    YDB_LOG_INFO_CTX(ctx, "Notification management",
        {"request", rec.ShortDebugString()});

    if (!rec.GetUser()) {
        return ReplyWithError<TEvCms::TEvManageNotificationResponse>(
            ev, TStatus::WRONG_REQUEST, "Missing user in request", ctx);
    }

    switch (rec.GetCommand()) {
    case TManageNotificationRequest::LIST:
        GetNotifications(ev, true, ctx);
        return;
    case TManageNotificationRequest::GET:
        GetNotifications(ev, false, ctx);
        return;
    case TManageNotificationRequest::REJECT:
        Execute(CreateTxRejectNotification(ev), ctx);
        return;
    default:
        return ReplyWithError<TEvCms::TEvManageNotificationResponse>(
            ev, TStatus::WRONG_REQUEST, "Unknown command", ctx);
    }
}

void TCms::Handle(TEvCms::TEvWalleCreateTaskRequest::TPtr &ev, const TActorContext &ctx)
{
    auto adapter = CreateWalleAdapter(ev, SelfId());
    ctx.RegisterWithSameMailbox(adapter);
}

void TCms::Handle(TEvCms::TEvWalleListTasksRequest::TPtr &ev, const TActorContext &ctx)
{
    auto adapter = CreateWalleAdapter(ev, State);
    ctx.RegisterWithSameMailbox(adapter);
}

void TCms::Handle(TEvCms::TEvWalleCheckTaskRequest::TPtr &ev, const TActorContext &ctx)
{
    auto adapter = CreateWalleAdapter(ev, State, SelfId());
    ctx.RegisterWithSameMailbox(adapter);
}

void TCms::Handle(TEvCms::TEvWalleRemoveTaskRequest::TPtr &ev, const TActorContext &ctx)
{
    auto adapter = CreateWalleAdapter(ev, State, SelfId());
    ctx.RegisterWithSameMailbox(adapter);
}

void TCms::Handle(TEvCms::TEvStoreWalleTask::TPtr &ev, const TActorContext &ctx)
{
    auto event = ev->Get();

    auto handle = IEventHandle::Create(ev->Sender, SelfId(), NActors::NewEvent<TEvCms::TEvWalleTaskStored>(event->Task.TaskId), 0, ev->Cookie);
    Execute(CreateTxStoreWalleTask(event->Task, std::move(ev->Release()), handle), ctx);
}

void TCms::Handle(TEvCms::TEvRemoveWalleTask::TPtr &ev, const TActorContext &ctx)
{
    TString id = ev->Get()->TaskId;
    TAutoPtr<TEvCms::TEvWalleTaskRemoved> resp = NActors::NewEvent<TEvCms::TEvWalleTaskRemoved>(id);

    if (State->WalleTasks.contains(id)) {
        auto &task = State->WalleTasks.find(id)->second;
        auto handle = IEventHandle::Create(ev->Sender, SelfId(), resp.Release(), 0, ev->Cookie);
        auto request = State->ScheduledRequests.find(task.RequestId);
        if (request != State->ScheduledRequests.end() && request->second.Request.ActionsSize()) {
            Execute(CreateTxRemoveRequest(task.RequestId, std::move(ev->Release()), handle), ctx);
        } else {
            TVector<TString> ids(task.Permissions.begin(), task.Permissions.end());
            Execute(CreateTxRemovePermissions(ids, std::move(ev->Release()), handle), ctx);
        }
    } else {
        Reply(ev, std::move(resp), ctx);
    }
}

void TCms::Handle(TEvCms::TEvGetConfigRequest::TPtr &ev, const TActorContext &ctx)
{
    TAutoPtr<TEvCms::TEvGetConfigResponse> response
        = new TEvCms::TEvGetConfigResponse;
    State->Config.Serialize(*response->Record.MutableConfig());
    response->Record.MutableStatus()->SetCode(TStatus::OK);

    Reply(ev, std::move(response), ctx);
}

void TCms::Handle(TEvCms::TEvSetConfigRequest::TPtr &ev, const TActorContext &ctx)
{
    Execute(CreateTxUpdateConfig(ev), ctx);
}

void TCms::Handle(TEvCms::TEvResetMarkerRequest::TPtr &ev, const TActorContext &ctx)
{
    return ReplyWithError<TEvCms::TEvResetMarkerResponse>(
        ev, TStatus::ERROR, "Unsupported action", ctx);
}

void TCms::Handle(TEvCms::TEvSetMarkerRequest::TPtr &ev, const TActorContext &ctx)
{
    return ReplyWithError<TEvCms::TEvSetMarkerResponse>(
        ev, TStatus::ERROR, "Unsupported action", ctx);
}

void TCms::Handle(TEvCms::TEvGetLogTailRequest::TPtr &ev, const TActorContext &ctx)
{
    Execute(CreateTxGetLogTail(ev), ctx);
}

void TCms::Handle(NStorage::TEvNodeConfigGetSelfHealState::TPtr &ev, const TActorContext &ctx)
{
    if (State->Sentinel) {
        ctx.Send(ev->Forward(State->Sentinel));
    } else if (!State->Config.SentinelConfig.Enable) {
        auto response = std::make_unique<NStorage::TEvNodeConfigInvokeOnRootResult>();
        response->Record.SetStatus(NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::ERROR);
        response->Record.SetErrorReason("Sentinel is disabled");
        ctx.Send(ev->Sender, response.release(), 0, ev->Cookie);
    } else {
        YDB_LOG_DEBUG("Sentinel is not ready for State Storage selfheal state refresh");
    }
}

void TCms::Handle(TEvCms::TEvGetSentinelStateRequest::TPtr &ev, const TActorContext &ctx)
{
    if (State->Sentinel) {
        ctx.Send(ev->Forward(State->Sentinel));
    } else {
        auto Response = MakeHolder<TEvCms::TEvGetSentinelStateResponse>();
        auto &rec = Response->Record;
        rec.MutableStatus()->SetCode(NKikimrCms::TStatus::ERROR);
        ctx.Send(ev->Sender, Response.Release());
    }
}

void TCms::Handle(TEvConsole::TEvConfigNotificationRequest::TPtr &ev,
                  const TActorContext &ctx)
{
    const auto& appConfig = ev->Get()->Record.GetConfig();
    if (appConfig.HasFeatureFlags()) {
        const auto& featureFlags = appConfig.GetFeatureFlags();
        if (featureFlags.HasEnableCMSRequestPriorities()) {
            State->EnableCMSRequestPriorities = featureFlags.GetEnableCMSRequestPriorities();
        }
        if (featureFlags.HasEnableSingleCompositeActionGroup()) {
            State->EnableSingleCompositeActionGroup = featureFlags.GetEnableSingleCompositeActionGroup();
        }
    }

    if (ev->Get()->Record.HasLocal() && ev->Get()->Record.GetLocal()) {
        Execute(CreateTxUpdateConfig(ev), ctx);
    } else {
        // ignore and immediately ack messages from old persistent console subscriptions
        auto response = MakeHolder<TEvConsole::TEvConfigNotificationResponse>();
        response->Record.MutableConfigId()->CopyFrom(ev->Get()->Record.GetConfigId());
        ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
    }
}

void TCms::Handle(TEvConsole::TEvReplaceConfigSubscriptionsResponse::TPtr &ev,
                  const TActorContext &ctx)
{
    auto &rec = ev->Get()->Record;
    if (rec.GetStatus().GetCode() != Ydb::StatusIds::SUCCESS) {
        YDB_LOG_ERROR_CTX(ctx, "Cannot subscribe for config updates",
            {"status", rec.GetStatus().GetCode()},
            {"reason", rec.GetStatus().GetReason()});

        SubscribeForConfig(ctx);
        return;
    }

    ConfigSubscriptionId = rec.GetSubscriptionId();

    YDB_LOG_DEBUG_CTX(ctx, "Got config subscription",
        {"id", ConfigSubscriptionId});
}

void TCms::Handle(TEvTabletPipe::TEvClientDestroyed::TPtr &ev,
                  const TActorContext &ctx)
{
    auto *msg = ev->Get();
    if (msg->ClientId == State->BSControllerPipe)
        OnBSCPipeDestroyed(ctx);
}

void TCms::Handle(TEvTabletPipe::TEvClientConnected::TPtr &ev,
                  const TActorContext &ctx)
{
    TEvTabletPipe::TEvClientConnected *msg = ev->Get();
    if (msg->ClientId != State->BSControllerPipe) {
        return;
    }

    if (msg->Status != NKikimrProto::OK) {
        OnBSCPipeDestroyed(ctx);
    } else {
        // Do not call StartDDiskSync here: the pipe already exists (it was
        // created either on CMS activation or in OnBSCPipeDestroyed) and the
        // ListTablets request was already buffered by the pipe client and
        // will be delivered now that the connection succeeded. Calling
        // StartDDiskSync again would send a second, duplicate ListTablets
        // request for every reconnect.
        SendQueuedDDiskInfoRequests(ctx);
    }
}

void TCms::Handle(::NKikimr::TEvNodeWardenStorageConfig::TPtr &ev, const TActorContext &ctx)
{
    const auto& record = *ev->Get();

    State->BridgeInfo = record.BridgeInfo;

    if (!record.Config || !record.Config->HasClusterState()) {
        return;
    }

    const auto& cs = record.Config->GetClusterState();
    THashSet<TBridgePileId> suspended;
    for (ui32 i = 0; i < cs.PerPileStateSize(); ++i) {
        if (cs.GetPerPileState(i) == NKikimrBridge::TClusterState::SUSPENDED) {
            suspended.insert(TBridgePileId::FromPileIndex(i));
        }
    }
    if (suspended.empty()) {
        return;
    }
    for (const auto& pileId : suspended) {
        auto evInvoke = std::make_unique<NStorage::TEvNodeConfigInvokeOnRoot>();
        auto* req = evInvoke->Record.MutableNotifyBridgeSuspended();
        req->SetGeneration(cs.GetGeneration());
        pileId.CopyToProto(req, &std::decay_t<decltype(*req)>::SetPileId);
        ctx.Send(MakeBlobStorageNodeWardenID(ctx.SelfID.NodeId()), evInvoke.release());
    }
}

IActor *CreateCms(const TActorId &tablet, TTabletStorageInfo *info)
{
    return new TCms(tablet, info);
}

} // namespace NKikimr::NCms
