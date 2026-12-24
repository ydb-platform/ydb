#include "cms_impl.h"

#include <ydb/library/yverify_stream/yverify_stream.h>
#include <ydb/public/api/protos/draft/ydb_maintenance.pb.h>
#include <yql/essentials/public/issue/protos/issue_severity.pb.h>

#include <ydb/core/base/hive.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <google/protobuf/util/time_util.h>

#include <util/string/cast.h>

namespace NKikimr::NCms {

using TimeUtil = ::google::protobuf::util::TimeUtil;

namespace {

    NKikimrCms::EAvailabilityMode ConvertAvailabilityMode(Ydb::Maintenance::AvailabilityMode mode) {
        switch (mode) {
        case Ydb::Maintenance::AVAILABILITY_MODE_STRONG:
            return NKikimrCms::MODE_MAX_AVAILABILITY;
        case Ydb::Maintenance::AVAILABILITY_MODE_WEAK:
            return NKikimrCms::MODE_KEEP_AVAILABLE;
        case Ydb::Maintenance::AVAILABILITY_MODE_FORCE:
            return NKikimrCms::MODE_FORCE_RESTART;
        case Ydb::Maintenance::AVAILABILITY_MODE_SMART:
            return NKikimrCms::MODE_SMART_AVAILABILITY;
        default:
            Y_ABORT("unreachable");
        }
    }

    Ydb::Maintenance::AvailabilityMode ConvertAvailabilityMode(NKikimrCms::EAvailabilityMode mode) {
        switch (mode) {
        case NKikimrCms::MODE_MAX_AVAILABILITY:
            return Ydb::Maintenance::AVAILABILITY_MODE_STRONG;
        case NKikimrCms::MODE_KEEP_AVAILABLE:
            return Ydb::Maintenance::AVAILABILITY_MODE_WEAK;
        case NKikimrCms::MODE_FORCE_RESTART:
            return Ydb::Maintenance::AVAILABILITY_MODE_FORCE;
        case NKikimrCms::MODE_SMART_AVAILABILITY:
            return Ydb::Maintenance::AVAILABILITY_MODE_SMART;
        default:
            Y_ABORT("unreachable");
        }
    }

    static bool ConvertToPDiskId(const TString &name, TPDiskID &id) {
        int size;

        if (sscanf(name.data(), "pdisk-%" SCNu32 "-%" SCNu32 "%n", &id.NodeId, &id.DiskId, &size) != 2) {
            return false;
        }

        if (size != static_cast<int>(name.size())) {
            return false;
        }

        return true;
    }

    template <typename T>
    concept CApiAction = std::same_as<T, Ydb::Maintenance::LockAction>
                      || std::same_as<T, Ydb::Maintenance::DrainAction>
                      || std::same_as<T, Ydb::Maintenance::CordonAction>;

    template <CApiAction TApiAction>
    static void ConvertAction(const NKikimrCms::TAction& cmsAction, TApiAction& action) {
        if constexpr (std::is_same_v<TApiAction, Ydb::Maintenance::LockAction>) {
            *action.mutable_duration() = TimeUtil::MicrosecondsToDuration(cmsAction.GetDuration());
        }

        if (cmsAction.DevicesSize() > 0) {
            Y_ABORT_UNLESS(cmsAction.DevicesSize() == 1);
            auto& device = cmsAction.GetDevices()[0];
            auto* pdisk = action.mutable_scope()->mutable_pdisk();
            TPDiskID id;
            if (ConvertToPDiskId(device, id)) {
                auto* pdiskId = pdisk->mutable_pdisk_id();
                pdiskId->set_node_id(id.NodeId);
                pdiskId->set_pdisk_id(id.DiskId);
            } else {
                auto* pdiskLocation = pdisk->mutable_pdisk_location();
                pdiskLocation->set_host(cmsAction.GetHost());
                pdiskLocation->set_path(device);
            }
        } else {
            ui32 nodeId;
            if (TryFromString(cmsAction.GetHost(), nodeId)) {
                action.mutable_scope()->set_node_id(nodeId);
            } else {
                action.mutable_scope()->set_host(cmsAction.GetHost());
            }
        }
    }

    Ydb::Maintenance::ActionState::ActionReason ConvertReason(NKikimrCms::TAction::TIssue::EType cmsActionIssueType) {
        using EIssueType = NKikimrCms::TAction::TIssue;
        switch (cmsActionIssueType) {
            case EIssueType::UNKNOWN:
                return Ydb::Maintenance::ActionState::ACTION_REASON_UNSPECIFIED;
            case EIssueType::GENERIC:
                return Ydb::Maintenance::ActionState::ACTION_REASON_GENERIC;
            case EIssueType::TOO_MANY_UNAVAILABLE_VDISKS:
                return Ydb::Maintenance::ActionState::ACTION_REASON_TOO_MANY_UNAVAILABLE_VDISKS;
            case EIssueType::TOO_MANY_UNAVAILABLE_STATE_STORAGE_RINGS:
                return Ydb::Maintenance::ActionState::ACTION_REASON_TOO_MANY_UNAVAILABLE_STATE_STORAGE_RINGS;
            case EIssueType::DISABLED_NODES_LIMIT_REACHED:
                return Ydb::Maintenance::ActionState::ACTION_REASON_DISABLED_NODES_LIMIT_REACHED;
            case EIssueType::TENANT_DISABLED_NODES_LIMIT_REACHED:
                return Ydb::Maintenance::ActionState::ACTION_REASON_TENANT_DISABLED_NODES_LIMIT_REACHED;
            case EIssueType::SYS_TABLETS_NODE_LIMIT_REACHED:
                return Ydb::Maintenance::ActionState::ACTION_REASON_SYS_TABLETS_NODE_LIMIT_REACHED;
        }
        return Ydb::Maintenance::ActionState::ACTION_REASON_UNSPECIFIED;
    }

    void ConvertAction(const NKikimrCms::TAction& cmsAction, Ydb::Maintenance::ActionState& actionState) {
        // FIXME: specify action_uid
        actionState.set_status(Ydb::Maintenance::ActionState::ACTION_STATUS_PENDING);
        actionState.set_reason(ConvertReason(cmsAction.GetIssue().GetType()));
        actionState.set_details(cmsAction.GetIssue().GetMessage());

        switch (cmsAction.GetType()) {
        case NKikimrCms::TAction::DRAIN_NODE:
            return ConvertAction(cmsAction, *actionState.mutable_action()->mutable_drain_action());
        case NKikimrCms::TAction::CORDON_NODE:
            return ConvertAction(cmsAction, *actionState.mutable_action()->mutable_cordon_action());
        default:
            return ConvertAction(cmsAction, *actionState.mutable_action()->mutable_lock_action());
        }
    }

    void ConvertActionUid(const TString& taskUid, const TString& permissionId,
            Ydb::Maintenance::ActionUid& actionUid)
    {
        actionUid.set_task_uid(taskUid);
        actionUid.set_action_id(permissionId);
    }

    void ConvertPermission(const TString& taskUid, const NKikimrCms::TPermission& permission,
            Ydb::Maintenance::ActionState& actionState)
    {
        ConvertActionUid(taskUid, permission.GetId(), *actionState.mutable_action_uid());

        actionState.set_status(Ydb::Maintenance::ActionState::ACTION_STATUS_PERFORMED);
        actionState.set_reason(Ydb::Maintenance::ActionState::ACTION_REASON_OK);
        *actionState.mutable_deadline() = TimeUtil::MicrosecondsToTimestamp(permission.GetDeadline());

        switch (permission.GetAction().GetType()) {
        case NKikimrCms::TAction::DRAIN_NODE:
            return ConvertAction(permission.GetAction(), *actionState.mutable_action()->mutable_drain_action());
        case NKikimrCms::TAction::CORDON_NODE:
            return ConvertAction(permission.GetAction(), *actionState.mutable_action()->mutable_cordon_action());
        default:
            return ConvertAction(permission.GetAction(), *actionState.mutable_action()->mutable_lock_action());
        }
    }

    void ConvertPermission(const TString& taskUid, const TPermissionInfo& permission,
            Ydb::Maintenance::ActionState& actionState)
    {
        NKikimrCms::TPermission protoPermission;
        permission.CopyTo(protoPermission);
        ConvertPermission(taskUid, protoPermission, actionState);
    }

    void ConvertInstant(const TInstant& instant, google::protobuf::Timestamp& protoValue) {
        protoValue.set_seconds(instant.Seconds());
        protoValue.set_nanos(instant.NanoSecondsOfSecond());
    }

} // anonymous

template <typename TDerived, typename TEvRequest, typename TEvResponse>
class TAdapterActor: public TActorBootstrapped<TDerived> {
protected:
    using TBase = TAdapterActor<TDerived, TEvRequest, TEvResponse>;

    TCmsStatePtr GetCmsState() const {
        Y_ABORT_UNLESS(CmsState);
        return CmsState;
    }

    void Reply(THolder<TEvResponse>&& ev) {
        this->Send(Request->Sender, std::move(ev));
        this->PassAway();
    }

    void Reply(Ydb::StatusIds::StatusCode code, const TString& error = {}) {
        auto ev = MakeHolder<TEvResponse>();
        ev->Record.SetStatus(code);

        if (error) {
            auto& issue = *ev->Record.AddIssues();
            issue.set_severity(NYql::TSeverityIds::S_ERROR);
            issue.set_message(error);
        }

        Reply(std::move(ev));
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::CMS_API_ADAPTER;
    }

    explicit TAdapterActor(typename TEvRequest::TPtr& ev, const TActorId& cmsActorId, TCmsStatePtr cmsState = nullptr)
        : Request(ev)
        , CmsActorId(cmsActorId)
        , CmsState(cmsState)
    {
    }

protected:
    typename TEvRequest::TPtr Request;
    const TActorId CmsActorId;

private:
    const TCmsStatePtr CmsState;

}; // TAdapterActor

class THiveInteractor {
public:
    explicit THiveInteractor(IActorOps* actorOps)
        : ActorOps(actorOps)
    {
    }

protected:
    TActorId HivePipe(const TActorId& self) {
        if (!HivePipeActor) {
            const auto hiveId = AppData()->DomainsInfo->GetHive();
            NTabletPipe::TClientConfig config;
            config.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
            HivePipeActor = ActorOps->Register(NTabletPipe::CreateClient(self, hiveId, config));
        }
        return HivePipeActor;
    }

    void Close(const TActorId& self) {
        NTabletPipe::CloseAndForgetClient(TActorIdentity(self), HivePipeActor);
    }

    void Shutdown(const TActorContext& ctx) {
        NTabletPipe::ShutdownClient(ctx, HivePipeActor);
    }

    ui64 NewCookie() {
        return ++Cookie;
    }

private:
    IActorOps* const ActorOps;
    TActorId HivePipeActor;
    ui64 Cookie = 0;
};

class TListClusterNodes: public TAdapterActor<
        TListClusterNodes,
        TEvCms::TEvListClusterNodesRequest,
        TEvCms::TEvListClusterNodesResponse>
{
    static Ydb::Maintenance::ItemState ConvertNodeState(NKikimrCms::EState state) {
        switch (state) {
        case NKikimrCms::UNKNOWN:
            return Ydb::Maintenance::ITEM_STATE_UNSPECIFIED;
        case NKikimrCms::UP:
            return Ydb::Maintenance::ITEM_STATE_UP;
        case NKikimrCms::RESTART:
            return Ydb::Maintenance::ITEM_STATE_MAINTENANCE;
        case NKikimrCms::DOWN:
            return Ydb::Maintenance::ITEM_STATE_DOWN;
        default:
            Y_ABORT("unreachable");
        }
    }

    static void ConvertNode(const TNodeInfo& in, const TClusterInfo& clusterInfo, Ydb::Maintenance::Node& out) {
        out.set_node_id(in.NodeId);
        out.set_host(in.Host);
        out.set_port(in.IcPort);
        out.set_state(ConvertNodeState(in.State));
        out.set_version(in.Version);
        *out.mutable_start_time() = TimeUtil::MicrosecondsToTimestamp(in.StartTime.GetValue());

        auto& location = *out.mutable_location();
        location.set_data_center(in.Location.GetDataCenterId());
        location.set_module(in.Location.GetModuleId());
        location.set_rack(in.Location.GetRackId());
        location.set_unit(in.Location.GetUnitId());

        if (const auto bridgePileName = in.Location.GetBridgePileName(); bridgePileName) {
            location.set_bridge_pile_name(*bridgePileName);
        }

        if (in.Services & EService::DynamicNode) {
            out.mutable_dynamic()->set_tenant(in.Tenant);
        } else {
            out.mutable_storage();
        }

        clusterInfo.FillNodeRoles(in, out);
    }

public:
    using TBase::TBase;

    void Bootstrap() {
        Send(CmsActorId, new TEvCms::TEvGetClusterInfoRequest());
        Become(&TThis::StateWork);
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvCms::TEvGetClusterInfoResponse, Handle);
        }
    }

    void Handle(TEvCms::TEvGetClusterInfoResponse::TPtr& ev) {
        auto clusterInfo = ev->Get()->Info;

        if (clusterInfo->IsOutdated()) {
            return Reply(Ydb::StatusIds::UNAVAILABLE, "Cannot collect cluster info");
        }

        auto response = MakeHolder<TEvCms::TEvListClusterNodesResponse>();
        response->Record.SetStatus(Ydb::StatusIds::SUCCESS);

        for (const auto& [_, node] : clusterInfo->AllNodes()) {
            ConvertNode(*node, *clusterInfo, *response->Record.MutableResult()->add_nodes());
        }

        Reply(std::move(response));
    }

}; // TListClusterNodes

class TCompositeActionGroupHandler {
protected:
    using TActionIdx = std::pair<int, int>; // [group idx, action idx]

    template <typename TResult>
    Ydb::Maintenance::ActionGroupStates* GetActionGroupState(TResult& result) const {
        if (HasSingleCompositeActionGroup && !result.action_group_states().empty()) {
            return result.mutable_action_group_states(0);
        }
        return result.add_action_group_states();
    }

    template <typename TResult>
    static TActionIdx GetLastIdx(const TResult& result) {
        Y_ABORT_UNLESS(!result.action_group_states().empty());
        const int groupIdx = result.action_group_states_size() - 1;
        const int actionIdx = result.action_group_states(groupIdx).action_states_size() - 1;
        return {groupIdx, actionIdx};
    }

    template <typename TResult>
    static Ydb::Maintenance::ActionState* GetActionState(TResult& result, TActionIdx idx) {
        return result.mutable_action_group_states(idx.first)->mutable_action_states(idx.second);
    }

protected:
    bool HasSingleCompositeActionGroup = false;
};

template <typename TDerived, typename TEvRequest>
class TPermissionResponseProcessor  
    : public TAdapterActor<TDerived, TEvRequest, TEvCms::TEvMaintenanceTaskResponse>  
    , public TCompositeActionGroupHandler
{
protected:
    using TBase = TPermissionResponseProcessor<TDerived, TEvRequest>;

    // Soft warnings collected during request processing that should be returned
    // to the client alongside the successful response.
    TVector<TString> Warnings;

public:
    using TAdapterActor<TDerived, TEvRequest, TEvCms::TEvMaintenanceTaskResponse>::TAdapterActor;

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvCms::TEvPermissionResponse, Handle);
        }
    }

    void Handle(TEvCms::TEvPermissionResponse::TPtr& ev) {
        const auto& record = ev->Get()->Record;

        switch (record.GetStatus().GetCode()) {
        case NKikimrCms::TStatus::ALLOW:
        case NKikimrCms::TStatus::ALLOW_PARTIAL:
        case NKikimrCms::TStatus::DISALLOW_TEMP:
        case NKikimrCms::TStatus::DISALLOW_TEMP_SYS_TABLET:
            break;
        case NKikimrCms::TStatus::ERROR_TEMP:
            return this->Reply(Ydb::StatusIds::UNAVAILABLE, record.GetStatus().GetReason());
        case NKikimrCms::TStatus::DISALLOW:
        case NKikimrCms::TStatus::WRONG_REQUEST:
        case NKikimrCms::TStatus::ERROR:
        case NKikimrCms::TStatus::NO_SUCH_HOST:
        case NKikimrCms::TStatus::NO_SUCH_DEVICE:
        case NKikimrCms::TStatus::NO_SUCH_SERVICE:
            return this->Reply(Ydb::StatusIds::BAD_REQUEST, record.GetStatus().GetReason());
        case NKikimrCms::TStatus::UNAUTHORIZED:
            return this->Reply(Ydb::StatusIds::UNAUTHORIZED, record.GetStatus().GetReason());
        case NKikimrCms::TStatus::OK:
        case NKikimrCms::TStatus::UNKNOWN:
            return this->Reply(Ydb::StatusIds::INTERNAL_ERROR, record.GetStatus().GetReason());
        }

        const auto& taskUid = static_cast<const TDerived*>(this)->GetTaskUid();

        auto response = MakeHolder<TEvCms::TEvMaintenanceTaskResponse>();
        response->Record.SetStatus(Ydb::StatusIds::SUCCESS);

        auto& result = *response->Record.MutableResult();
        result.set_task_uid(taskUid);

        if (record.GetDeadline()) {
            *result.mutable_retry_after() = TimeUtil::MicrosecondsToTimestamp(record.GetDeadline());
        }

        THashSet<TString> permissionsSeen;
        // performed actions: new permissions
        for (const auto& permission : record.GetPermissions()) {
            permissionsSeen.insert(permission.GetId());
            ConvertPermission(taskUid, permission, *GetActionGroupState(result)->add_action_states());
        }

        auto cmsState = this->GetCmsState();
        auto task = cmsState->MaintenanceTasks.find(taskUid);
        if (record.HasRequestId() && (task == cmsState->MaintenanceTasks.end() || task->second.RequestId != record.GetRequestId())) {
            return this->Reply(Ydb::StatusIds::BAD_REQUEST, "Maintenance task no longer exists");
        }
        // A completed or expired eviction can lose its retained request
        // before the separate transaction that removes the task itself.
        if (record.HasMaintenanceLastRefreshTime() && !cmsState->ScheduledRequests.contains(record.GetRequestId())) {
            return this->Reply(Ydb::StatusIds::BAD_REQUEST, "Task has no active actions");
        }
        if constexpr (std::same_as<TEvRequest, TEvCms::TEvCreateMaintenanceTaskRequest>) {
            if (this->Request->Get()->Record.GetRequest().task_options().dry_run()) {
                task = cmsState->MaintenanceTasks.end();
            }
        }
        if (task != cmsState->MaintenanceTasks.end()) {
            ConvertInstant(task->second.CreateTime, *result.mutable_create_time());
            const auto refreshTime = record.HasMaintenanceLastRefreshTime()
                ? TInstant::MicroSeconds(record.GetMaintenanceLastRefreshTime())
                : task->second.LastRefreshTime;
            ConvertInstant(refreshTime, *result.mutable_last_refresh_time());
        }

        // Eviction has exactly one action. A newer refresh may already have
        // granted it by the time this pending response reaches the adapter.
        if (record.HasPendingEviction()) {
            ConvertAction(record.GetPendingEviction(), *GetActionGroupState(result)->add_action_states());
        } else if (task != cmsState->MaintenanceTasks.end()) {
            for (const auto& id : task->second.Permissions) {
                if (!cmsState->Permissions.contains(id) || permissionsSeen.contains(id)) {
                    continue;
                }

                ConvertPermission(taskUid, cmsState->Permissions.at(id),
                    *GetActionGroupState(result)->add_action_states());
            }
            if (auto it = cmsState->ScheduledRequests.find(record.GetRequestId()); it != cmsState->ScheduledRequests.end()) {
                for (const auto& action : it->second.Request.GetActions()) {
                    ConvertAction(action, *GetActionGroupState(result)->add_action_states());
                }
            }
        }

        for (const auto& warning : Warnings) {
            auto& issue = *response->Record.AddIssues();
            issue.set_severity(NYql::TSeverityIds::S_WARNING);
            issue.set_message(warning);
        }

        this->Reply(std::move(response));
    }

}; // TPermissionResponseProcessor

class TCreateMaintenanceTask
    : public TPermissionResponseProcessor<
        TCreateMaintenanceTask,
        TEvCms::TEvCreateMaintenanceTaskRequest>
    , public THiveInteractor
{
    using EActionCase = Ydb::Maintenance::Action::ActionCase;
    using EScopeCase = Ydb::Maintenance::ActionScope::ScopeCase;

    template <EActionCase>
    static std::vector<EScopeCase> SupportedScopes();

    template <>
    std::vector<EScopeCase> SupportedScopes<EActionCase::kLockAction>() {
        return {
            EScopeCase::kNodeId,
            EScopeCase::kHost,
            EScopeCase::kPdisk,
        };
    }

    template <>
    std::vector<EScopeCase> SupportedScopes<EActionCase::kDrainAction>() {
        return {
            EScopeCase::kNodeId,
        };
    }

    template <>
    std::vector<EScopeCase> SupportedScopes<EActionCase::kCordonAction>() {
        return {
            EScopeCase::kNodeId,
        };
    }

    template <EActionCase Action>
    bool ValidateScope(const Ydb::Maintenance::ActionScope& scope) {
        const auto supportedScopes = SupportedScopes<Action>();
        const auto it = std::find(supportedScopes.begin(), supportedScopes.end(), scope.scope_case());
        if (it == supportedScopes.end()) {
            Reply(Ydb::StatusIds::BAD_REQUEST, "Unsupported scope");
            return false;
        }
        return true;
    }

    bool ValidateAction(const Ydb::Maintenance::Action& action) {
        switch (action.action_case()) {
        case EActionCase::kLockAction:
            return ValidateScope<EActionCase::kLockAction>(action.lock_action().scope());
        case EActionCase::kDrainAction:
            return ValidateScope<EActionCase::kDrainAction>(action.drain_action().scope());
        case EActionCase::kCordonAction:
            return ValidateScope<EActionCase::kCordonAction>(action.cordon_action().scope());
        default:
            Reply(Ydb::StatusIds::BAD_REQUEST, "Unknown action");
            return false;
        }
    }

    bool ValidateRequest(const Ydb::Maintenance::CreateMaintenanceTaskRequest& request) {
        switch (request.task_options().availability_mode()) {
        case Ydb::Maintenance::AVAILABILITY_MODE_STRONG:
        case Ydb::Maintenance::AVAILABILITY_MODE_WEAK:
        case Ydb::Maintenance::AVAILABILITY_MODE_FORCE:
        case Ydb::Maintenance::AVAILABILITY_MODE_SMART:
            break;
        default:
            Reply(Ydb::StatusIds::BAD_REQUEST, "Unknown availability mode");
            return false;
        }

        const ui32 actionGroupCount = request.action_groups().size();
        if (request.task_options().evict_vdisks()) {
            if (actionGroupCount != 1 || request.action_groups(0).actions_size() != 1) {
                Reply(Ydb::StatusIds::BAD_REQUEST, "evict_vdisks requires exactly one action");
                return false;
            }
            const auto& action = request.action_groups(0).actions(0);
            const auto& scope = action.lock_action().scope();
            if (!action.has_lock_action() || (!scope.has_host() && !scope.has_node_id())) {
                Reply(Ydb::StatusIds::BAD_REQUEST, "evict_vdisks requires a lock on a host or node");
                return false;
            }
        }

        for (const auto& group : request.action_groups()) {
            const ui32 actionCount = group.actions().size();
            if (actionCount < 1) {
                Reply(Ydb::StatusIds::BAD_REQUEST, "Empty actions");
                return false;
            }

            if (!GetCmsState()->EnableSingleCompositeActionGroup && actionCount > 1) {
                Reply(Ydb::StatusIds::UNSUPPORTED, "Feature flag EnableSingleCompositeActionGroup is off");
                return false;
            }

            if (actionGroupCount > 1 && actionCount > 1) {
                Reply(Ydb::StatusIds::UNSUPPORTED, TStringBuilder()
                    << "A task can have either a single composite action group or many action groups"
                    << " with only one action");
                return false;
            }

            for (const auto& action : group.actions()) {
                if (!ValidateAction(action)) {
                    return false;
                }
            }
        }

        const ui32 maxInflightActions = request.task_options().max_inflight_actions();
        if (maxInflightActions > 0) {
            const bool hasSingleCompositeActionGroup = actionGroupCount == 1
                && request.action_groups(0).actions().size() > 1;
            if (hasSingleCompositeActionGroup) {
                Warnings.emplace_back(
                    "max_inflight_actions is not applicable to a single composite action group:"
                    " actions within one group are granted atomically");
            }
            if (actionGroupCount < maxInflightActions) {
                Warnings.emplace_back(
                    TStringBuilder()
                    << "max_inflight_actions is greater than the number of action groups: "
                    << maxInflightActions << " > " << actionGroupCount);
            }
        }

        return true;
    }

    static void ConvertPDiskId(const Ydb::Maintenance::ActionScope_PDiskId& pdiskId, TString& out) {
        out = Sprintf("pdisk-%" PRIu32 "-%" PRIu32, pdiskId.node_id(), pdiskId.pdisk_id());
    }

    static void ConvertScope(const Ydb::Maintenance::ActionScope& scope, NKikimrCms::TAction& cmsAction) {
        switch (scope.scope_case()) {
        case Ydb::Maintenance::ActionScope::kNodeId:
            cmsAction.SetHost(ToString(scope.node_id()));
            break;
        case Ydb::Maintenance::ActionScope::kHost:
            cmsAction.SetHost(scope.host());
            break;
        case Ydb::Maintenance::ActionScope::kPdisk: {
            auto& pdisk = scope.pdisk();
            if (pdisk.has_pdisk_id()) {
                ConvertPDiskId(pdisk.pdisk_id(), *cmsAction.add_devices());
            } else if (pdisk.has_pdisk_location()) {
                auto& pdiskLocation = pdisk.pdisk_location();
                cmsAction.SetHost(pdiskLocation.host());
                *cmsAction.add_devices() = pdiskLocation.path();
            }
            break;
        }
        default:
            Y_ABORT("unreachable");
        }
    }

    static void ConvertAction(const Ydb::Maintenance::LockAction& action, NKikimrCms::TAction& cmsAction) {
        switch (action.scope().scope_case()) {
        case Ydb::Maintenance::ActionScope::kPdisk:
            cmsAction.SetType(NKikimrCms::TAction::REPLACE_DEVICES);
            break;
        default:
            cmsAction.SetType(NKikimrCms::TAction::SHUTDOWN_HOST);
        }

        cmsAction.SetDuration(TimeUtil::DurationToMicroseconds(action.duration()));

        ConvertScope(action.scope(), cmsAction);
    }

    static void ConvertAction(const Ydb::Maintenance::DrainAction& action, NKikimrCms::TAction& cmsAction) {
        cmsAction.SetType(NKikimrCms::TAction::DRAIN_NODE);
        cmsAction.SetDuration(TDuration::Max().GetValue());

        ConvertScope(action.scope(), cmsAction);
    }

    static void ConvertAction(const Ydb::Maintenance::CordonAction& action, NKikimrCms::TAction& cmsAction) {
        cmsAction.SetType(NKikimrCms::TAction::CORDON_NODE);
        cmsAction.SetDuration(TDuration::Max().GetValue());

        ConvertScope(action.scope(), cmsAction);
    }

    void ConvertRequest(const TString& user, const Ydb::Maintenance::CreateMaintenanceTaskRequest& request,
            NKikimrCms::TPermissionRequest& cmsRequest)
    {
        const auto& opts = request.task_options();

        cmsRequest.SetMaintenanceTaskId(opts.task_uid());
        cmsRequest.SetUser(user);
        cmsRequest.SetDryRun(opts.dry_run());
        cmsRequest.SetReason(opts.description());
        cmsRequest.SetAvailabilityMode(ConvertAvailabilityMode(opts.availability_mode()));
        cmsRequest.SetEvictVDisks(opts.evict_vdisks());
        cmsRequest.SetSchedule(true);

        i32 priority = opts.priority();
        if (priority != 0) {
            cmsRequest.SetPriority(priority);
        }

        HasSingleCompositeActionGroup = request.action_groups().size() == 1 
                                        && request.action_groups(0).actions().size() > 1;
        cmsRequest.SetPartialPermissionAllowed(!HasSingleCompositeActionGroup);

        if (opts.max_inflight_actions() > 0) {
            cmsRequest.SetMaxPermissionCount(opts.max_inflight_actions());
        }

        for (const auto& group : request.action_groups()) {
            Y_ABORT_UNLESS(HasSingleCompositeActionGroup || group.actions().size() == 1);
            for (const auto& action : group.actions()) {
                const int actionNo = cmsRequest.ActionsSize();
                if (action.has_lock_action()) {
                    ConvertAction(action.lock_action(), *cmsRequest.AddActions());
                } else if (action.has_drain_action()) {
                    ConvertAction(action.drain_action(), *cmsRequest.AddActions());
                    const auto nodeId = action.drain_action().scope().node_id();
                    NTabletPipe::SendData(SelfId(), HivePipe(SelfId()), new TEvHive::TEvDrainNode(nodeId), actionNo);
                    PendingHiveActions.insert(actionNo);
                } else if (action.has_cordon_action()) {
                    ConvertAction(action.cordon_action(), *cmsRequest.AddActions());
                    const auto nodeId = action.cordon_action().scope().node_id();
                    NTabletPipe::SendData(SelfId(), HivePipe(SelfId()), new TEvHive::TEvSetDown(nodeId), actionNo);
                    PendingHiveActions.insert(actionNo);
                } else {
                    Y_ABORT("unreachable");
                }
            }
        }
    }

    void CheckPendingHiveActions() {
        if (PendingHiveActions.empty()) {
            Send(CmsActorId, std::move(CmsRequest));
            Become(&TThis::StateWork);
        }
    }

    void Handle(TEvHive::TEvDrainNodeAck::TPtr& ev) {
        const int actionNo = ev->Cookie;
        if (!PendingHiveActions.erase(actionNo)) {
            return;
        }
        const ui64 drainSeqNo = ev->Get()->Record.GetSeqNo();
        CmsRequest->Record.MutableActions(actionNo)->SetMaintenanceTaskContext(ToString(drainSeqNo));
        CheckPendingHiveActions();
    }

    void Handle(TEvHive::TEvDrainNodeResult::TPtr& ev) {
        const auto status = ev->Get()->Record.GetStatus();
        if (status != NKikimrProto::OK) {
            Reply(Ydb::StatusIds::GENERIC_ERROR, "Drain failed");
        }
    }

    void Handle(TEvHive::TEvSetDownReply::TPtr& ev) {
        const int actionNo = ev->Cookie;
        if (!PendingHiveActions.erase(actionNo)) {
            return;
        }
        const auto status = ev->Get()->Record.GetStatus();
        if (status != NKikimrProto::OK) {
            return Reply(Ydb::StatusIds::GENERIC_ERROR, "Cordon failed");
        }
        CheckPendingHiveActions();
    }

    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr&) {
        THiveInteractor::Close(SelfId());
        Reply(Ydb::StatusIds::UNAVAILABLE, "Hive request failed");
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr &ev) {
        const TEvTabletPipe::TEvClientConnected* msg = ev->Get();
        if (msg->Status != NKikimrProto::OK) {
            THiveInteractor::Close(SelfId());
            Reply(Ydb::StatusIds::UNAVAILABLE, "Hive request failed");
        }
    }

private:
    THolder<TEvCms::TEvPermissionRequest> CmsRequest = MakeHolder<TEvCms::TEvPermissionRequest>();
    std::unordered_set<int> PendingHiveActions;
    bool TaskUidReserved = false;

public:
    TCreateMaintenanceTask(TEvCms::TEvCreateMaintenanceTaskRequest::TPtr& ev, const TActorId& cmsActorId, TCmsStatePtr cmsState = nullptr)
        : TBase(ev, cmsActorId, cmsState)
        , THiveInteractor(this)
    {
    }

    void Bootstrap() {
        const auto& user = Request->Get()->Record.GetUserSID();
        const auto& request = Request->Get()->Record.GetRequest();

        if (!ValidateRequest(request)) {
            return;
        }

        // ConvertRequest may send commands to Hive. Reject a duplicate UID
        // before any side effects, including while another create is queued.
        auto state = GetCmsState();
        if (state->MaintenanceTasks.contains(GetTaskUid()) || !state->PendingMaintenanceTasks.insert(GetTaskUid()).second) {
            return Reply(Ydb::StatusIds::BAD_REQUEST, "Maintenance task already exists");
        }
        TaskUidReserved = true;

        ConvertRequest(user, request, CmsRequest->Record);

        Become(&TThis::StateWaitHive);

        CheckPendingHiveActions();
    }

    const TString& GetTaskUid() const {
        return Request->Get()->Record.GetRequest().task_options().task_uid();
    }

    void PassAway() override {
        if (TaskUidReserved) {
            GetCmsState()->PendingMaintenanceTasks.erase(GetTaskUid());
        }
        THiveInteractor::Shutdown(TActivationContext::AsActorContext());
        TBase::PassAway();
    }

    STFUNC(StateWaitHive) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvHive::TEvDrainNodeAck, Handle);
            hFunc(TEvHive::TEvDrainNodeResult, Handle);
            hFunc(TEvTabletPipe::TEvClientConnected, Handle);
            hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
            hFunc(TEvHive::TEvSetDownReply, Handle);
        }
    }

    // using processor's handler for StateWork

}; // TCreateMaintenanceTask

class TRefreshMaintenanceTask: public TPermissionResponseProcessor<
        TRefreshMaintenanceTask,
        TEvCms::TEvRefreshMaintenanceTaskRequest>
{
public:
    using TBase::TBase;

    void Bootstrap() {
        const auto& taskUid = GetTaskUid();
        auto cmsState = GetCmsState();

        auto tit = cmsState->MaintenanceTasks.find(taskUid);
        if (tit == cmsState->MaintenanceTasks.end()) {
            return Reply(Ydb::StatusIds::BAD_REQUEST, "Task not found");
        }

        const auto& task = tit->second;
        HasSingleCompositeActionGroup = task.HasSingleCompositeActionGroup;

        auto rit = cmsState->ScheduledRequests.find(task.RequestId);
        if (rit == cmsState->ScheduledRequests.end()) {
            auto response = MakeHolder<TEvCms::TEvMaintenanceTaskResponse>();
            response->Record.SetStatus(Ydb::StatusIds::SUCCESS);

            auto& result = *response->Record.MutableResult();
            result.set_task_uid(taskUid);
            ConvertInstant(task.CreateTime, *result.mutable_create_time());
            ConvertInstant(task.LastRefreshTime, *result.mutable_last_refresh_time());

            // performed actions
            for (const auto& id : task.Permissions) {
                if (!cmsState->Permissions.contains(id)) {
                    continue;
                }

                ConvertPermission(taskUid, cmsState->Permissions.at(id),
                    *GetActionGroupState(result)->add_action_states());
            }

            if (result.action_group_states().empty()) {
                return Reply(Ydb::StatusIds::BAD_REQUEST, "Task has no active actions");
            }

            return Reply(std::move(response));
        }

        const auto& request = rit->second;

        auto cmsRequest = MakeHolder<TEvCms::TEvCheckRequest>();
        cmsRequest->Record.SetUser(task.Owner);
        cmsRequest->Record.SetRequestId(task.RequestId);
        cmsRequest->Record.SetAvailabilityMode(request.Request.GetAvailabilityMode());

        Send(CmsActorId, std::move(cmsRequest));
        Become(&TThis::StateWork);
    }

    const TString& GetTaskUid() const {
        return Request->Get()->Record.GetRequest().task_uid();
    }

    // using processor's handler

}; // TRefreshMaintenanceTask

class TGetMaintenanceTask  
    : public TAdapterActor<  
        TGetMaintenanceTask,  
        TEvCms::TEvGetMaintenanceTaskRequest,  
        TEvCms::TEvGetMaintenanceTaskResponse>  
    , public TCompositeActionGroupHandler 
    , public THiveInteractor
{
public:
    TGetMaintenanceTask(TEvCms::TEvGetMaintenanceTaskRequest::TPtr& ev, const TActorId& cmsActorId, TCmsStatePtr cmsState = nullptr)
        : TBase(ev, cmsActorId, cmsState)
        , THiveInteractor(this)
    {
    }

    void Bootstrap() {
        const auto& taskUid = GetTaskUid();
        auto cmsState = GetCmsState();

        auto it = cmsState->MaintenanceTasks.find(taskUid);
        if (it == cmsState->MaintenanceTasks.end()) {
            return Reply(Ydb::StatusIds::BAD_REQUEST, "Task not found");
        }

        const auto& task = it->second;
        HasSingleCompositeActionGroup = task.HasSingleCompositeActionGroup;
        Response->Record.SetStatus(Ydb::StatusIds::SUCCESS);

        auto& result = *Response->Record.MutableResult();
        result.mutable_task_options()->set_task_uid(taskUid);
        ConvertInstant(task.CreateTime, *result.mutable_create_time());
        ConvertInstant(task.LastRefreshTime, *result.mutable_last_refresh_time());
        ConvertPermissions(task, result);

        // Read pending actions and permissions in the same mailbox turn. A
        // concurrent refresh can move the lock from one set to the other.
        if (auto rit = cmsState->ScheduledRequests.find(task.RequestId); rit != cmsState->ScheduledRequests.end()) {
            if (rit->second.Owner != task.Owner) {
                return Reply(Ydb::StatusIds::BAD_REQUEST, "Request does not belong to the task owner");
            }
            const auto& request = rit->second.Request;
            auto& opts = *result.mutable_task_options();
            opts.set_description(request.GetReason());
            opts.set_availability_mode(ConvertAvailabilityMode(request.GetAvailabilityMode()));
            opts.set_priority(rit->second.Priority);
            opts.set_evict_vdisks(request.GetEvictVDisks());

            for (const auto& action : request.GetActions()) {
                ConvertAction(action, *GetActionGroupState(result)->add_action_states());
            }
        }

        if (result.action_group_states().empty()) {
            return Reply(Ydb::StatusIds::BAD_REQUEST, "Task has no active actions");
        }
        Become(&TThis::StateWork);

        MaybeReply();
    }

    void ConvertPermissions(const TTaskInfo& task, Ydb::Maintenance::GetMaintenanceTaskResult& result) {
        auto cmsState = GetCmsState();
        const auto& taskUid = GetTaskUid();
        for (const auto& id : task.Permissions) {
            if (!cmsState->Permissions.contains(id)) {
                continue;
            }

            const auto& permission = cmsState->Permissions.at(id);
            ConvertPermission(taskUid, permission, *GetActionGroupState(result)->add_action_states());
            if (permission.Action.GetType() == NKikimrCms::TAction::DRAIN_NODE) {
                TActionIdx actionIdx = GetLastIdx(result);
                ui64 cookie = NewCookie();
                PendingDrainActions[cookie] = actionIdx;
                ui32 nodeId = FromString(permission.Action.GetHost());

                NTabletPipe::SendData(SelfId(), HivePipe(SelfId()), new TEvHive::TEvRequestDrainInfo(nodeId), cookie);
            }
        }
    }

    const TString& GetTaskUid() const {
        return Request->Get()->Record.GetRequest().task_uid();
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvHive::TEvResponseDrainInfo, Handle);
            hFunc(TEvTabletPipe::TEvClientConnected, Handle);
            hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
        }
    }

    void MaybeReply() {
        if (PendingDrainActions.empty()) {
            Reply(std::move(Response));
        }
    }

    void Handle(TEvHive::TEvResponseDrainInfo::TPtr& ev) {
        const auto cookie = ev->Cookie;
        auto it = PendingDrainActions.find(cookie);
        if (it == PendingDrainActions.end()) {
            return;
        }
        const TActionIdx actionIdx = it->second;
        PendingDrainActions.erase(it);

        auto& result = *Response->Record.MutableResult();
        auto& actionInfo = *GetActionState(result, actionIdx);
        const auto& record = ev->Get()->Record;

        const auto nodeId = record.GetNodeId();
        if (nodeId == 0) {
            actionInfo.set_status(Ydb::Maintenance::ActionState::ACTION_STATUS_UNSPECIFIED);
        }

        auto cmsState = GetCmsState();
        const auto permissionId = actionInfo.action_uid().action_id();
        auto cmsIt = cmsState->Permissions.find(permissionId);
        if (cmsIt == cmsState->Permissions.end()) {
            return MaybeReply();
        }
        const ui64 expectedSeqNo = FromString(cmsIt->second.Action.GetMaintenanceTaskContext());
        const ui64 actualSeqNo = record.GetDrainSeqNo();
        if (actualSeqNo > expectedSeqNo || (actualSeqNo == expectedSeqNo && !record.HasDrainInProgress())) {
            actionInfo.set_status(Ydb::Maintenance::ActionState::ACTION_STATUS_PERFORMED);
        } else if (actualSeqNo == expectedSeqNo && record.HasDrainInProgress()) {
            actionInfo.set_status(Ydb::Maintenance::ActionState::ACTION_STATUS_IN_PROGRESS);
            if (record.GetDrainInProgress().HasProgress()) {
                actionInfo.set_details(Sprintf("Progress: %.2f%%", record.GetDrainInProgress().GetProgress()));
            }
        } else {
            actionInfo.set_status(Ydb::Maintenance::ActionState::ACTION_STATUS_UNSPECIFIED);
        }

        MaybeReply();
    }

    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr&) {
        THiveInteractor::Close(SelfId());
        Reply(Ydb::StatusIds::UNAVAILABLE, "Hive request failed");
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr &ev) {
        TEvTabletPipe::TEvClientConnected* msg = ev->Get();
        if (msg->Status != NKikimrProto::OK) {
            THiveInteractor::Close(SelfId());
            Reply(Ydb::StatusIds::UNAVAILABLE, "Hive request failed");
        }
    }

    void PassAway() override {
        THiveInteractor::Close(SelfId());
        TBase::PassAway();
    }

private:
    THolder<TEvCms::TEvGetMaintenanceTaskResponse> Response = MakeHolder<TEvCms::TEvGetMaintenanceTaskResponse>();
    std::unordered_map<ui64, TActionIdx> PendingDrainActions;

}; // TGetMaintenanceTask

class TListMaintenanceTasks: public TAdapterActor<
        TListMaintenanceTasks,
        TEvCms::TEvListMaintenanceTasksRequest,
        TEvCms::TEvListMaintenanceTasksResponse>
{
public:
    using TBase::TBase;

    void Bootstrap() {
        const auto& user = Request->Get()->Record.GetRequest().user();

        auto response = MakeHolder<TEvCms::TEvListMaintenanceTasksResponse>();
        response->Record.SetStatus(Ydb::StatusIds::SUCCESS);

        auto cmsState = GetCmsState();
        for (const auto& [taskUid, task] : cmsState->MaintenanceTasks) {
            if (!user || user == task.Owner) {
                response->Record.MutableResult()->add_tasks_uids(taskUid);
            }
        }

        Reply(std::move(response));
    }

}; // TListMaintenanceTasks

class TDropMaintenanceTask
    : public TAdapterActor<
        TDropMaintenanceTask,
        TEvCms::TEvDropMaintenanceTaskRequest,
        TEvCms::TEvManageMaintenanceTaskResponse>
    , THiveInteractor
{
    void DropRequest(const TTaskInfo& task) {
        auto cmsRequest = MakeHolder<TEvCms::TEvManageRequestRequest>();
        cmsRequest->Record.SetUser(task.Owner);
        cmsRequest->Record.SetRequestId(task.RequestId);
        cmsRequest->Record.SetCommand(NKikimrCms::TManageRequestRequest::REJECT);

        Send(CmsActorId, std::move(cmsRequest));
        ++Requests;
    }

    void UndoHiveAction(const NKikimrCms::TAction& action) {
        if (action.GetType() == NKikimrCms::TAction::DRAIN_NODE ||
            action.GetType() == NKikimrCms::TAction::CORDON_NODE)
        {
            const ui32 nodeId = FromString(action.GetHost());
            NTabletPipe::SendData(SelfId(), HivePipe(SelfId()), new TEvHive::TEvSetDown(nodeId, false));
            ++Requests;
        }
    }

    bool ShouldDropRequest(const TTaskInfo& task) const {
        const auto& requests = GetCmsState()->ScheduledRequests;
        auto it = requests.find(task.RequestId);
        // A granted eviction lock retains an empty request. Removing the
        // permission clears both that request and the host marker.
        return it != requests.end() && (!it->second.Request.GetEvictVDisks() || it->second.Request.ActionsSize());
    }

    void MaybeContinueDrop() {
        if (Requests > 0) {
            return;
        }

        // A refresh may have granted more permissions while we waited. The
        // original task may also have been replaced with one using the same UID.
        auto cmsState = GetCmsState();
        auto it = cmsState->MaintenanceTasks.find(GetTaskUid());
        if (it == cmsState->MaintenanceTasks.end() || it->second.RequestId != TaskRequestId) {
            return Reply(Ydb::StatusIds::SUCCESS);
        }

        if (DropScheduledRequest) {
            DropScheduledRequest = false;
            if (ShouldDropRequest(it->second)) {
                DropRequest(it->second);
                return;
            }
        }

        if (it->second.Permissions.empty()) {
            return Reply(Ydb::StatusIds::SUCCESS);
        }

        auto cmsRequest = MakeHolder<TEvCms::TEvManagePermissionRequest>();
        cmsRequest->Record.SetUser(it->second.Owner);
        cmsRequest->Record.SetCommand(NKikimrCms::TManagePermissionRequest::REJECT);
        for (const auto& id : it->second.Permissions) {
            cmsRequest->Record.AddPermissions(id);
        }

        Send(CmsActorId, std::move(cmsRequest));
        ++Requests;
    }

public:
    TDropMaintenanceTask(TEvCms::TEvDropMaintenanceTaskRequest::TPtr& ev, const TActorId& cmsActorId, TCmsStatePtr cmsState = nullptr)
        : TBase(ev, cmsActorId, cmsState)
        , THiveInteractor(this)
    {
    }

    void Bootstrap() {
        auto cmsState = GetCmsState();

        auto it = cmsState->MaintenanceTasks.find(GetTaskUid());
        if (it == cmsState->MaintenanceTasks.end()) {
            return Reply(Ydb::StatusIds::BAD_REQUEST, "Task not found");
        }

        const auto& task = it->second;
        TaskRequestId = task.RequestId;
        for (const auto& id : task.Permissions) {
            UndoHiveAction(cmsState->Permissions.at(id).Action);
        }
        // Hive actions are sent for all actions when the task is created, including the ones still pending
        if (auto rit = cmsState->ScheduledRequests.find(task.RequestId); rit != cmsState->ScheduledRequests.end()) {
            for (const auto& action : rit->second.Request.GetActions()) {
                UndoHiveAction(action);
            }
            DropScheduledRequest = true;
        }

        Become(&TThis::StateWork);
        MaybeContinueDrop();
    }

    const TString& GetTaskUid() const {
        return Request->Get()->Record.GetRequest().task_uid();
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvCms::TEvManageRequestResponse, Handle);
            hFunc(TEvCms::TEvManagePermissionResponse, Handle);
            hFunc(TEvTabletPipe::TEvClientConnected, Handle);
            hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
            hFunc(TEvHive::TEvSetDownReply, Handle);
        }
    }

    // Returns false if it replied with an error
    bool CheckCmsStatus(const NKikimrCms::TStatus& status) {
        switch (status.GetCode()) {
        case NKikimrCms::TStatus::OK:
            return true;
        case NKikimrCms::TStatus::WRONG_REQUEST:
            Reply(Ydb::StatusIds::BAD_REQUEST, status.GetReason());
            return false;
        default:
            Reply(Ydb::StatusIds::INTERNAL_ERROR, status.GetReason());
            return false;
        }
    }

    void Handle(TEvCms::TEvManageRequestResponse::TPtr& ev) {
        --Requests;
        const auto& status = ev->Get()->Record.GetStatus();
        if (status.GetCode() == NKikimrCms::TStatus::WRONG_REQUEST) {
            auto cmsState = GetCmsState();
            auto it = cmsState->MaintenanceTasks.find(GetTaskUid());
            if (it == cmsState->MaintenanceTasks.end() || it->second.RequestId != TaskRequestId || !ShouldDropRequest(it->second)) {
                MaybeContinueDrop();
                return;
            }
        }

        if (CheckCmsStatus(status)) {
            MaybeContinueDrop();
        }
    }

    void Handle(TEvCms::TEvManagePermissionResponse::TPtr& ev) {
        if (CheckCmsStatus(ev->Get()->Record.GetStatus())) {
            Reply(Ydb::StatusIds::SUCCESS);
        }
    }

    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr&) {
        THiveInteractor::Close(SelfId());
        Reply(Ydb::StatusIds::UNAVAILABLE, "Hive request failed");
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr &ev) {
        const TEvTabletPipe::TEvClientConnected* msg = ev->Get();
        if (msg->Status != NKikimrProto::OK) {
            THiveInteractor::Close(SelfId());
            Reply(Ydb::StatusIds::UNAVAILABLE, "Hive request failed");
        }
    }

    void Handle(TEvHive::TEvSetDownReply::TPtr &ev) {
        --Requests;
        if (ev->Get()->Record.GetStatus() == NKikimrProto::OK) {
            MaybeContinueDrop();
        } else {
            return Reply(Ydb::StatusIds::GENERIC_ERROR, "Node not found");
        }
    }

    void PassAway() override {
        THiveInteractor::Shutdown(TActivationContext::AsActorContext());
        TBase::PassAway();
    }

private:
    i64 Requests = 0;
    bool DropScheduledRequest = false;
    TString TaskRequestId;

}; // TDropMaintenanceTask

class TCompleteAction: public TAdapterActor<
        TCompleteAction,
        TEvCms::TEvCompleteActionRequest,
        TEvCms::TEvManageActionResponse>
{
public:
    using TBase::TBase;

    void Bootstrap() {
        auto cmsRequest = MakeHolder<TEvCms::TEvManagePermissionRequest>();
        cmsRequest->Record.SetCommand(NKikimrCms::TManagePermissionRequest::DONE);

        auto cmsState = GetCmsState();
        for (const auto& actionUid : Request->Get()->Record.GetRequest().action_uids()) {
            auto it = cmsState->MaintenanceTasks.find(actionUid.task_uid());
            if (it == cmsState->MaintenanceTasks.end()) {
                return Reply(Ydb::StatusIds::BAD_REQUEST, "Task not found");
            }

            const auto& task = it->second;
            if (!task.Permissions.contains(actionUid.action_id())) {
                return Reply(Ydb::StatusIds::BAD_REQUEST, "Action not found");
            }

            if (cmsRequest->Record.HasUser() && cmsRequest->Record.GetUser() != task.Owner) {
                return Reply(Ydb::StatusIds::UNSUPPORTED, "Cannot complete actions of multiple owners at once");
            } else {
                cmsRequest->Record.SetUser(task.Owner);
            }

            cmsRequest->Record.AddPermissions(actionUid.action_id());
        }

        Send(CmsActorId, std::move(cmsRequest));
        Become(&TThis::StateWork);
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvCms::TEvManagePermissionResponse, Handle);
        }
    }

    void Handle(TEvCms::TEvManagePermissionResponse::TPtr& ev) {
        const auto& record = ev->Get()->Record;

        switch (record.GetStatus().GetCode()) {
        case NKikimrCms::TStatus::OK:
            break;
        case NKikimrCms::TStatus::WRONG_REQUEST:
            return Reply(Ydb::StatusIds::BAD_REQUEST, record.GetStatus().GetReason());
        default:
            return Reply(Ydb::StatusIds::INTERNAL_ERROR, record.GetStatus().GetReason());
        }

        auto response = MakeHolder<TEvCms::TEvManageActionResponse>();
        response->Record.SetStatus(Ydb::StatusIds::SUCCESS);

        for (const auto& actionUid : Request->Get()->Record.GetRequest().action_uids()) {
            auto& actionStatus = *response->Record.MutableResult()->add_action_statuses();
            *actionStatus.mutable_action_uid() = actionUid;
            actionStatus.set_status(Ydb::StatusIds::SUCCESS);
        }

        Reply(std::move(response));
    }

}; // TCompleteAction

void TCms::Handle(TEvCms::TEvListClusterNodesRequest::TPtr& ev, const TActorContext& ctx) {
    ctx.RegisterWithSameMailbox(new TListClusterNodes(ev, SelfId()));
}

void TCms::Handle(TEvCms::TEvCreateMaintenanceTaskRequest::TPtr& ev, const TActorContext& ctx) {
    ctx.RegisterWithSameMailbox(new TCreateMaintenanceTask(ev, SelfId(), State));
}

void TCms::Handle(TEvCms::TEvRefreshMaintenanceTaskRequest::TPtr& ev, const TActorContext& ctx) {
    ctx.RegisterWithSameMailbox(new TRefreshMaintenanceTask(ev, SelfId(), State));
}

void TCms::Handle(TEvCms::TEvGetMaintenanceTaskRequest::TPtr& ev, const TActorContext& ctx) {
    ctx.RegisterWithSameMailbox(new TGetMaintenanceTask(ev, SelfId(), State));
}

void TCms::Handle(TEvCms::TEvListMaintenanceTasksRequest::TPtr& ev, const TActorContext& ctx) {
    ctx.RegisterWithSameMailbox(new TListMaintenanceTasks(ev, SelfId(), State));
}

void TCms::Handle(TEvCms::TEvDropMaintenanceTaskRequest::TPtr& ev, const TActorContext& ctx) {
    ctx.RegisterWithSameMailbox(new TDropMaintenanceTask(ev, SelfId(), State));
}

void TCms::Handle(TEvCms::TEvCompleteActionRequest::TPtr& ev, const TActorContext& ctx) {
    ctx.RegisterWithSameMailbox(new TCompleteAction(ev, SelfId(), State));
}

}
