#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_maintenance.h>

#include <ydb/public/api/grpc/draft/ydb_maintenance_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/operation/operation.h>
#include <ydb/public/sdk/cpp/src/client/common_client/impl/client.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/make_request/make.h>

#include <util/string/cast.h>

namespace NYdb::inline Dev::NMaintenance {
namespace {

namespace NProto = Ydb::Maintenance;
using TService = NProto::V1::MaintenanceService;

ENodeRole RoleFromProto(const NProto::NodeRole& role) {
    switch (role.role_case()) {
        case NProto::NodeRole::kStateStorage:
            return ENodeRole::StateStorage;
        case NProto::NodeRole::kStaticGroup:
            return ENodeRole::StaticGroup;
        case NProto::NodeRole::kSystemTablet:
            return ENodeRole::SystemTablet;
        default:
            return ENodeRole::Unknown;
    }
}

TListClusterNodesResult NodesFromProto(TStatus&& status, const NProto::ListClusterNodesResult& result) {
    std::vector<TNode> nodes;
    nodes.reserve(result.nodes_size());
    for (const auto& proto : result.nodes()) {
        auto& node = nodes.emplace_back();
        node.NodeId = proto.node_id();
        node.Host = proto.host();
        node.Port = proto.port();
        if (proto.has_location()) {
            node.Location.emplace(proto.location());
        }
        if (NProto::ItemState_IsValid(proto.state())) {
            node.State = static_cast<EItemState>(proto.state());
        }
        if (proto.has_storage()) {
            node.Type = ENodeType::Storage;
        } else if (proto.has_dynamic()) {
            node.Type = ENodeType::Dynamic;
            node.Tenant = proto.dynamic().tenant();
        }
        if (proto.has_start_time()) {
            node.StartTime = ProtoTimestampToInstant(proto.start_time());
        }
        node.Version = proto.version();
        for (const auto& role : proto.roles()) {
            node.Roles.push_back(RoleFromProto(role));
        }
    }
    return {std::move(status), std::move(nodes)};
}

TListMaintenanceTasksResult TaskListFromProto(TStatus&& status, const NProto::ListMaintenanceTasksResult& result) {
    return {std::move(status), {result.tasks_uids().begin(), result.tasks_uids().end()}};
}

const char* ValidateLockScope(const TActionScope& scope) {
    const auto* host = std::get_if<std::string>(&scope);
    if (const auto* disk = std::get_if<TPDiskLocation>(&scope)) {
        // CMS resolves device names such as pdisk-17-2 by ID before checking the host.
        if (!disk->Path.starts_with('/') || disk->Path.size() > 255) {
            return "Expected an absolute PDisk path of at most 255 bytes; use TPDiskId for a disk ID";
        }
        host = &disk->Host;
    } else if (host && TryFromString<uint32_t>(*host)) {
        // CMS interprets a numeric host scope as a node ID, not a host name.
        return "Use a uint32_t scope for a node ID instead of a numeric host name";
    }
    if (host && (host->empty() || host->size() > 255)) {
        return "Host name must be 1 to 255 bytes long";
    }
    return nullptr;
}

void ScopeToProto(const TActionScope& scope, NProto::ActionScope& proto) {
    if (const auto* nodeId = std::get_if<uint32_t>(&scope)) {
        proto.set_node_id(*nodeId);
    } else if (const auto* host = std::get_if<std::string>(&scope)) {
        proto.set_host(*host);
    } else if (const auto* id = std::get_if<TPDiskId>(&scope)) {
        auto* disk = proto.mutable_pdisk()->mutable_pdisk_id();
        disk->set_node_id(id->NodeId);
        disk->set_pdisk_id(id->PDiskId);
    } else if (const auto* location = std::get_if<TPDiskLocation>(&scope)) {
        auto* disk = proto.mutable_pdisk()->mutable_pdisk_location();
        disk->set_host(location->Host);
        disk->set_path(location->Path);
    }
}

TActionScope ScopeFromProto(const NProto::ActionScope& proto) {
    if (proto.has_node_id()) {
        return proto.node_id();
    }
    if (proto.has_host()) {
        return std::string(proto.host());
    }
    if (proto.pdisk().has_pdisk_id()) {
        const auto& id = proto.pdisk().pdisk_id();
        return TPDiskId{id.node_id(), id.pdisk_id()};
    }
    if (proto.pdisk().has_pdisk_location()) {
        const auto& disk = proto.pdisk().pdisk_location();
        return TPDiskLocation{disk.host(), disk.path()};
    }
    return {};
}

void ActionToProto(const TAction& action, NProto::Action& proto) {
    switch (action.Type) {
        case EActionType::Lock: {
            auto* lock = proto.mutable_lock_action();
            ScopeToProto(action.Scope, *lock->mutable_scope());
            SetDuration(action.Duration, *lock->mutable_duration());
            break;
        }
        case EActionType::Drain:
            ScopeToProto(action.Scope, *proto.mutable_drain_action()->mutable_scope());
            break;
        case EActionType::Cordon:
            ScopeToProto(action.Scope, *proto.mutable_cordon_action()->mutable_scope());
            break;
        case EActionType::Unknown:
            break;
    }
}

TAction ActionFromProto(const NProto::Action& proto) {
    if (proto.has_lock_action()) {
        const auto& lock = proto.lock_action();
        const auto& duration = lock.duration();
        return {EActionType::Lock, ScopeFromProto(lock.scope()),
            TDuration::Seconds(duration.seconds()) + TDuration::MicroSeconds(duration.nanos() / 1000)};
    }
    if (proto.has_drain_action()) {
        return {EActionType::Drain, ScopeFromProto(proto.drain_action().scope())};
    }
    if (proto.has_cordon_action()) {
        return {EActionType::Cordon, ScopeFromProto(proto.cordon_action().scope())};
    }
    return {};
}

TActionUid ActionUidFromProto(const NProto::ActionUid& uid) {
    return {uid.task_uid(), uid.group_id(), uid.action_id()};
}

TCompleteActionResult CompletionsFromProto(TStatus&& status, const NProto::ManageActionResult& result) {
    std::vector<TCompletionStatus> actions;
    actions.reserve(result.action_statuses_size());
    for (const auto& action : result.action_statuses()) {
        actions.push_back({ActionUidFromProto(action.action_uid()), static_cast<EStatus>(action.status())});
    }
    return {std::move(status), std::move(actions)};
}

template <typename TProto>
TMaintenanceTaskResult TaskFromProto(TStatus&& status, const TProto& result, std::string taskUid,
    std::optional<TInstant> retryAfter, std::optional<TMaintenanceTaskInfo> options)
{
    std::vector<TActionGroupStates> groups;
    groups.reserve(result.action_group_states_size());
    for (const auto& group : result.action_group_states()) {
        auto& states = groups.emplace_back();
        states.reserve(group.action_states_size());
        for (const auto& proto : group.action_states()) {
            auto& state = states.emplace_back();
            state.Action = ActionFromProto(proto.action());
            state.ActionUid = ActionUidFromProto(proto.action_uid());
            if (NProto::ActionState::ActionStatus_IsValid(proto.status())) {
                state.Status = static_cast<EActionStatus>(proto.status());
            }
            if (NProto::ActionState::ActionReason_IsValid(proto.reason())) {
                state.Reason = static_cast<EActionReason>(proto.reason());
            }
            state.Details = proto.details();
            if (proto.has_deadline()) {
                state.Deadline = ProtoTimestampToInstant(proto.deadline());
            }
        }
    }
    return {std::move(status), std::move(taskUid), std::move(groups),
        result.has_create_time() ? std::optional(ProtoTimestampToInstant(result.create_time())) : std::nullopt,
        result.has_last_refresh_time() ? std::optional(ProtoTimestampToInstant(result.last_refresh_time())) : std::nullopt,
        retryAfter, std::move(options)};
}

TMaintenanceTaskResult TaskUpdateFromProto(TStatus&& status, const NProto::MaintenanceTaskResult& result) {
    std::optional<TInstant> retryAfter;
    if (result.has_retry_after()) {
        retryAfter = ProtoTimestampToInstant(result.retry_after());
    }
    return TaskFromProto(std::move(status), result, result.task_uid(), retryAfter, std::nullopt);
}

TAsyncMaintenanceTaskResult InvalidTask(const char* message) {
    TPlainStatus error(EStatus::BAD_REQUEST, message);
    return NThreading::MakeFuture(TaskUpdateFromProto(TStatus(std::move(error)), {}));
}

TMaintenanceTaskResult TaskDetailsFromProto(TStatus&& status, const NProto::GetMaintenanceTaskResult& result) {
    std::optional<TMaintenanceTaskInfo> options;
    if (result.has_task_options()) {
        const auto& proto = result.task_options();
        options.emplace();
        options->TaskUid = proto.task_uid();
        if (!proto.description().empty()) {
            options->Description = proto.description();
        }
        if (NProto::AvailabilityMode_IsValid(proto.availability_mode())) {
            options->AvailabilityMode = static_cast<EAvailabilityMode>(proto.availability_mode());
        }
        if (proto.priority() != 0) {
            options->Priority = proto.priority();
        }
        if (proto.max_inflight_actions() != 0) {
            options->MaxInflightActions = proto.max_inflight_actions();
        }
    }
    return TaskFromProto(std::move(status), result, result.task_options().task_uid(), std::nullopt, std::move(options));
}

template <typename TSettings>
TRpcRequestSettings ClusterSettings(const TSettings& settings) {
    return TRpcRequestSettings::Make(settings, {}, TRpcRequestSettings::TEndpointPolicy::UseDiscoveryEndpoint);
}

} // namespace

class TMaintenanceClient::TImpl : public TClientImplCommon<TMaintenanceClient::TImpl> {
public:
    using TClientImplCommon::TClientImplCommon;

    template <typename TResponse, typename TRequest, typename TSettings, typename TResult, typename TProto>
    NThreading::TFuture<TResult> Run(TRequest&& request, TAsyncRequest<TService, TRequest, TResponse> rpc,
        const TSettings& settings, TResult (*convert)(TStatus&&, const TProto&))
    {
        auto promise = NThreading::NewPromise<TResult>();
        auto extract = [promise, convert](google::protobuf::Any* data, TPlainStatus status) mutable {
            TProto proto;
            const auto& payload = data ? *data : google::protobuf::Any::default_instance();
            if (status.Ok() && !payload.UnpackTo(&proto)) {
                status.Status = EStatus::CLIENT_INTERNAL_ERROR;
                status.Issues.AddIssue(NIssue::TIssue("Invalid maintenance service response"));
                proto.Clear();
            }
            promise.SetValue(convert(TStatus(std::move(status)), proto));
        };
        Connections_->RunDeferred<TService, TRequest, TResponse>(
            std::forward<TRequest>(request), std::move(extract), rpc, DbDriverState_,
            INITIAL_DEFERRED_CALL_DELAY, ClusterSettings(settings));
        return promise.GetFuture();
    }

    TAsyncStatus DropMaintenanceTask(const std::string& taskUid, const TDropMaintenanceTaskSettings& settings) {
        auto request = MakeOperationRequest<NProto::DropMaintenanceTaskRequest>(settings);
        request.set_task_uid(taskUid);
        return RunSimple<TService, NProto::DropMaintenanceTaskRequest, NProto::ManageMaintenanceTaskResponse>(
            std::move(request), &TService::Stub::AsyncDropMaintenanceTask, ClusterSettings(settings));
    }
};

TMaintenanceClient::TMaintenanceClient(const TDriver& driver, const TCommonClientSettings& settings)
    : Impl_(std::make_shared<TImpl>(CreateInternalInterface(driver), settings))
{}

TAsyncListClusterNodesResult TMaintenanceClient::ListClusterNodes(const TListClusterNodesSettings& settings) {
    return Impl_->Run<NProto::ListClusterNodesResponse>(MakeOperationRequest<NProto::ListClusterNodesRequest>(settings),
        &TService::Stub::AsyncListClusterNodes, settings, NodesFromProto);
}

TAsyncListMaintenanceTasksResult TMaintenanceClient::ListMaintenanceTasks(const TListMaintenanceTasksSettings& settings) {
    auto request = MakeOperationRequest<NProto::ListMaintenanceTasksRequest>(settings);
    if (settings.User_) {
        // CMS treats an empty SID as no filter.
        if (settings.User_->empty()) {
            TPlainStatus error(EStatus::BAD_REQUEST, "User SID must not be empty");
            return NThreading::MakeFuture(TaskListFromProto(TStatus(std::move(error)), {}));
        }
        request.set_user(*settings.User_);
    }
    return Impl_->Run<NProto::ListMaintenanceTasksResponse>(std::move(request),
        &TService::Stub::AsyncListMaintenanceTasks, settings, TaskListFromProto);
}

TAsyncMaintenanceTaskResult TMaintenanceClient::CreateMaintenanceTask(const TMaintenanceTaskOptions& options,
    const std::vector<TActionGroup>& groups, const TCreateMaintenanceTaskSettings& settings)
{
    auto request = MakeOperationRequest<NProto::CreateMaintenanceTaskRequest>(settings);
    auto* proto = request.mutable_task_options();
    proto->set_task_uid(options.TaskUid);
    proto->set_description(options.Description);
    proto->set_availability_mode(static_cast<NProto::AvailabilityMode>(options.AvailabilityMode));
    proto->set_dry_run(options.DryRun);
    proto->set_priority(options.Priority);
    proto->set_max_inflight_actions(options.MaxInflightActions);
    for (const auto& group : groups) {
        auto* target = request.add_action_groups();
        for (const auto& action : group) {
            if (action.Type == EActionType::Lock) {
                if (action.Duration == TDuration::Zero()) {
                    return InvalidTask("Lock duration must be positive");
                }
                if (const auto* error = ValidateLockScope(action.Scope)) {
                    return InvalidTask(error);
                }
            } else {
                // Drain and cordon reach Hive before CMS checks dry_run and max_inflight_actions.
                if (options.DryRun) {
                    return InvalidTask("DryRun is only supported for lock actions");
                }
                if (options.MaxInflightActions != 0) {
                    return InvalidTask("MaxInflightActions is only supported for lock actions");
                }
            }
            ActionToProto(action, *target->add_actions());
        }
    }
    return Impl_->Run<NProto::MaintenanceTaskResponse>(std::move(request),
        &TService::Stub::AsyncCreateMaintenanceTask, settings, TaskUpdateFromProto);
}

TAsyncMaintenanceTaskResult TMaintenanceClient::GetMaintenanceTask(const std::string& taskUid,
    const TGetMaintenanceTaskSettings& settings)
{
    auto request = MakeOperationRequest<NProto::GetMaintenanceTaskRequest>(settings);
    request.set_task_uid(taskUid);
    return Impl_->Run<NProto::GetMaintenanceTaskResponse>(std::move(request),
        &TService::Stub::AsyncGetMaintenanceTask, settings, TaskDetailsFromProto);
}

TAsyncMaintenanceTaskResult TMaintenanceClient::RefreshMaintenanceTask(const std::string& taskUid,
    const TRefreshMaintenanceTaskSettings& settings)
{
    auto request = MakeOperationRequest<NProto::RefreshMaintenanceTaskRequest>(settings);
    request.set_task_uid(taskUid);
    return Impl_->Run<NProto::MaintenanceTaskResponse>(std::move(request),
        &TService::Stub::AsyncRefreshMaintenanceTask, settings, TaskUpdateFromProto);
}

TAsyncCompleteActionResult TMaintenanceClient::CompleteAction(const std::vector<TActionUid>& actions,
    const TCompleteActionSettings& settings)
{
    auto request = MakeOperationRequest<NProto::CompleteActionRequest>(settings);
    for (const auto& action : actions) {
        auto* uid = request.add_action_uids();
        uid->set_task_uid(action.TaskUid);
        uid->set_group_id(action.GroupId);
        uid->set_action_id(action.ActionId);
    }
    return Impl_->Run<NProto::ManageActionResponse>(std::move(request),
        &TService::Stub::AsyncCompleteAction, settings, CompletionsFromProto);
}

TAsyncStatus TMaintenanceClient::DropMaintenanceTask(const std::string& taskUid,
    const TDropMaintenanceTaskSettings& settings)
{
    return Impl_->DropMaintenanceTask(taskUid, settings);
}

} // namespace NYdb::inline Dev::NMaintenance
