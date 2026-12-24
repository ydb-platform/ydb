#include "helpers/grpc_server.h"

#include <ydb/public/api/grpc/draft/ydb_maintenance_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_maintenance.h>

#include <library/cpp/testing/common/network.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/string/cast.h>

#include <atomic>

using namespace NYdb;
using namespace NYdb::NMaintenance;

namespace {

namespace NProto = Ydb::Maintenance;

enum class EReply { Normal, Denied, Unavailable, Missing, Malformed };

class TMaintenanceService : public NProto::V1::MaintenanceService::Service {
public:
    explicit TMaintenanceService(EReply reply)
        : Mode(reply)
    {}

    grpc::Status ListClusterNodes(grpc::ServerContext*, const NProto::ListClusterNodesRequest*,
        NProto::ListClusterNodesResponse* response) override
    {
        NProto::ListClusterNodesResult result;
        auto* storage = result.add_nodes();
        storage->set_node_id(42);
        storage->set_host("host-01");
        storage->set_port(19001);
        storage->set_state(NProto::ITEM_STATE_UP);
        storage->mutable_storage();
        storage->mutable_location()->set_data_center("dc-1");
        storage->mutable_start_time()->set_seconds(123);
        storage->set_version("ydb-stable");
        storage->add_roles()->mutable_state_storage();
        storage->add_roles()->mutable_static_group();
        storage->add_roles()->mutable_system_tablet();
        storage->add_roles();
        auto* dynamic = result.add_nodes();
        dynamic->mutable_dynamic()->set_tenant("/Root/db");
        dynamic->set_state(NProto::ITEM_STATE_MAINTENANCE);
        result.add_nodes()->set_state(static_cast<NProto::ItemState>(1234));
        return Reply(response, result);
    }

    grpc::Status ListMaintenanceTasks(grpc::ServerContext*, const NProto::ListMaintenanceTasksRequest* request,
        NProto::ListMaintenanceTasksResponse* response) override
    {
        ++ListCalls;
        NProto::ListMaintenanceTasksResult result;
        if (request->user().empty() || request->user() == "ops") {
            result.add_tasks_uids("task-1");
        }
        if (request->user().empty()) {
            result.add_tasks_uids("task-2");
        }
        return Reply(response, result);
    }

    grpc::Status CreateMaintenanceTask(grpc::ServerContext*, const NProto::CreateMaintenanceTaskRequest* request,
        NProto::MaintenanceTaskResponse* response) override
    {
        CreateRequest.SetValue(*request);
        NProto::MaintenanceTaskResult result;
        result.set_task_uid(request->task_options().task_uid());
        if (!request->task_options().dry_run()) {
            result.mutable_create_time()->set_seconds(123);
            result.mutable_create_time()->set_nanos(456000000);
            *result.mutable_last_refresh_time() = result.create_time();
        }
        result.mutable_retry_after()->set_seconds(555);
        for (const auto& group : request->action_groups()) {
            auto* states = result.add_action_group_states();
            for (const auto& action : group.actions()) {
                auto* state = states->add_action_states();
                *state->mutable_action() = action;
                state->set_status(NProto::ActionState::ACTION_STATUS_PENDING);
                state->set_reason(NProto::ActionState::ACTION_REASON_DISABLED_NODES_LIMIT_REACHED);
                state->set_details("node limit");
            }
        }
        return Reply(response, result);
    }

    grpc::Status GetMaintenanceTask(grpc::ServerContext* context, const NProto::GetMaintenanceTaskRequest* request,
        NProto::GetMaintenanceTaskResponse* response) override
    {
        context->AddInitialMetadata("test-header", "test-value");
        const auto& id = request->task_uid();
        NProto::GetMaintenanceTaskResult result;
        auto* options = result.mutable_task_options();
        options->set_task_uid(id);
        if (id == "granted") {
            // Without a pending request, CMS fills in only the task ID in task_options.
            auto* state = result.add_action_group_states()->add_action_states();
            state->mutable_action()->mutable_lock_action()->mutable_scope()->set_node_id(42);
            state->set_status(NProto::ActionState::ACTION_STATUS_PERFORMED);
            state->mutable_deadline()->set_seconds(678);
            return Reply(response, result);
        }
        options->set_description("maintenance");
        options->set_availability_mode(NProto::AVAILABILITY_MODE_SMART);
        options->set_priority(-1);
        if (id == "explicit-limit") {
            options->set_max_inflight_actions(3);
        }
        result.mutable_create_time()->set_seconds(17);
        result.mutable_last_refresh_time()->set_seconds(23);
        auto* state = result.add_action_group_states()->add_action_states();
        state->mutable_action()->mutable_drain_action()->mutable_scope()->set_node_id(42);
        state->set_status(NProto::ActionState::ACTION_STATUS_IN_PROGRESS);
        if (id == "future") {
            options->set_availability_mode(static_cast<NProto::AvailabilityMode>(1234));
            state->set_status(static_cast<NProto::ActionState::ActionStatus>(1234));
            state->set_reason(static_cast<NProto::ActionState::ActionReason>(1234));
        }
        return Reply(response, result);
    }

    grpc::Status RefreshMaintenanceTask(grpc::ServerContext*, const NProto::RefreshMaintenanceTaskRequest* request,
        NProto::MaintenanceTaskResponse* response) override
    {
        NProto::MaintenanceTaskResult result;
        result.set_task_uid(request->task_uid());
        auto* state = result.add_action_group_states()->add_action_states();
        state->mutable_action_uid()->set_task_uid(request->task_uid());
        state->mutable_action_uid()->set_group_id("group");
        state->mutable_action_uid()->set_action_id("permission");
        state->set_status(NProto::ActionState::ACTION_STATUS_PERFORMED);
        state->set_reason(NProto::ActionState::ACTION_REASON_OK);
        state->mutable_deadline()->set_seconds(567);
        if (request->task_uid() == "future") {
            state->set_status(static_cast<NProto::ActionState::ActionStatus>(1234));
            state->set_reason(static_cast<NProto::ActionState::ActionReason>(1234));
        }
        const auto status = Reply(response, result);
        if (request->task_uid() == "truncated") {
            // Correct Any type, but the decoder can read only part of the task.
            response->mutable_operation()->mutable_result()->mutable_value()->pop_back();
        }
        return status;
    }

    grpc::Status CompleteAction(grpc::ServerContext*, const NProto::CompleteActionRequest* request,
        NProto::ManageActionResponse* response) override
    {
        NProto::ManageActionResult result;
        for (const auto& uid : request->action_uids()) {
            auto* completed = result.add_action_statuses();
            *completed->mutable_action_uid() = uid;
            completed->set_status(uid.action_id() == "permission" ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::NOT_FOUND);
        }
        return Reply(response, result);
    }

    grpc::Status DropMaintenanceTask(grpc::ServerContext*, const NProto::DropMaintenanceTaskRequest* request,
        NProto::ManageMaintenanceTaskResponse* response) override
    {
        auto* operation = response->mutable_operation();
        operation->set_ready(true);
        operation->set_status(request->task_uid() == "task" ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::NOT_FOUND);
        return grpc::Status::OK;
    }

    std::atomic<int> ListCalls = 0;
    NThreading::TPromise<NProto::CreateMaintenanceTaskRequest> CreateRequest =
        NThreading::NewPromise<NProto::CreateMaintenanceTaskRequest>();

private:
    template <typename TResponse, typename TResult>
    grpc::Status Reply(TResponse* response, const TResult& result) const {
        if (Mode == EReply::Unavailable) {
            return grpc::Status(grpc::StatusCode::UNAVAILABLE, "CMS unavailable");
        }
        auto* operation = response->mutable_operation();
        operation->set_ready(true);
        operation->set_status(Mode == EReply::Denied ? Ydb::StatusIds::UNAUTHORIZED : Ydb::StatusIds::SUCCESS);
        if (Mode == EReply::Normal) {
            operation->mutable_result()->PackFrom(result);
        } else {
            operation->add_issues()->set_message("server diagnostic");
            if (Mode == EReply::Malformed) {
                operation->mutable_result()->PackFrom(NProto::ActionUid{});
            }
        }
        return grpc::Status::OK;
    }

    const EReply Mode;
};

struct TFixture {
    explicit TFixture(EReply mode = EReply::Normal)
        : Service(mode)
    {}

    NTesting::TPortHolder Port = NTesting::GetFreePort();
    TMaintenanceService Service;
    std::string Address = "localhost:" + std::to_string(static_cast<ui16>(Port));
    std::unique_ptr<grpc::Server> Server = StartGrpcServer(Address, Service);
    TDriver Driver{TDriverConfig().SetEndpoint(Address).SetDiscoveryMode(EDiscoveryMode::Off)};
    TMaintenanceClient Client{Driver};
};

} // namespace

Y_UNIT_TEST_SUITE(MaintenanceClient) {
    Y_UNIT_TEST(ClusterNodesWithoutDatabase) {
        TFixture f;
        const auto result = f.Client.ListClusterNodes().GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto& nodes = result.GetNodes();
        UNIT_ASSERT_VALUES_EQUAL(nodes.size(), 3);
        const auto& storage = nodes.at(0);
        UNIT_ASSERT_VALUES_EQUAL(storage.NodeId, 42);
        UNIT_ASSERT_VALUES_EQUAL(storage.Host, "host-01");
        UNIT_ASSERT_VALUES_EQUAL(storage.Port, 19001);
        UNIT_ASSERT(storage.Type == ENodeType::Storage);
        UNIT_ASSERT_VALUES_EQUAL(ToString(storage.State), "UP");
        UNIT_ASSERT_VALUES_EQUAL(storage.Location.value().DataCenter.value(), "dc-1");
        UNIT_ASSERT_VALUES_EQUAL(storage.StartTime.value().Seconds(), 123);
        UNIT_ASSERT_VALUES_EQUAL(storage.Version, "ydb-stable");
        const std::vector<ENodeRole> roles = {
            ENodeRole::StateStorage, ENodeRole::StaticGroup, ENodeRole::SystemTablet, ENodeRole::Unknown};
        UNIT_ASSERT(storage.Roles == roles);
        UNIT_ASSERT(nodes.at(1).Type == ENodeType::Dynamic);
        UNIT_ASSERT_VALUES_EQUAL(nodes.at(1).Tenant, "/Root/db");
        UNIT_ASSERT(nodes.at(1).State == EItemState::MAINTENANCE);
        UNIT_ASSERT(!nodes.at(1).Location);
        UNIT_ASSERT(!nodes.at(1).StartTime);
        UNIT_ASSERT(nodes.at(2).Type == ENodeType::Unknown);
        UNIT_ASSERT(nodes.at(2).State == EItemState::UNSPECIFIED);
    }

    Y_UNIT_TEST(TaskFilterDistinguishesAbsentAndEmptyUser) {
        TFixture f;
        const auto all = f.Client.ListMaintenanceTasks().GetValueSync();
        UNIT_ASSERT(all.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(all.GetTaskUids().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(all.GetTaskUids().at(1), "task-2");
        const auto ops = f.Client.ListMaintenanceTasks(TListMaintenanceTasksSettings().User("ops")).GetValueSync();
        UNIT_ASSERT(ops.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(ops.GetTaskUids().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ops.GetTaskUids().at(0), "task-1");
        const auto empty = f.Client.ListMaintenanceTasks(TListMaintenanceTasksSettings().User("")).GetValueSync();
        UNIT_ASSERT(empty.GetStatus() == EStatus::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(empty.GetIssues().ToString(), "User SID");
        UNIT_ASSERT(empty.GetTaskUids().empty());
        UNIT_ASSERT_VALUES_EQUAL(f.Service.ListCalls.load(), 2);
    }

    Y_UNIT_TEST(CreateSerializesOptionsGroupsAndLockScopes) {
        TFixture f;
        TMaintenanceTaskOptions options;
        options.TaskUid = "task";
        options.Description = "storage";
        options.DryRun = true;
        options.Priority = -7;
        options.MaxInflightActions = 2;
        const auto duration = TDuration::MilliSeconds(1050);
        const std::vector<TActionGroup> groups = {
            {{EActionType::Lock, std::string("host-01"), duration}},
            {{EActionType::Lock, 42u, duration}},
            {{EActionType::Lock, TPDiskId{17, 2}, duration}},
            {{EActionType::Lock, TPDiskLocation{"host-02", "/dev/disk"}, duration}},
        };
        const auto result = f.Client.CreateMaintenanceTask(options, groups, TCreateMaintenanceTaskSettings()
            .ClientTimeout(TDuration::Seconds(10)).OperationTimeout(TDuration::Seconds(5))
            .CancelAfter(TDuration::Seconds(4)).AddLabel("uid", "123")).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto request = f.Service.CreateRequest.GetFuture().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(request.operation_params().operation_timeout().seconds(), 5);
        UNIT_ASSERT_VALUES_EQUAL(request.operation_params().cancel_after().seconds(), 4);
        UNIT_ASSERT_VALUES_EQUAL(request.operation_params().labels().at("uid"), "123");
        UNIT_ASSERT_VALUES_EQUAL(request.task_options().description(), "storage");
        UNIT_ASSERT(request.task_options().availability_mode() == NProto::AVAILABILITY_MODE_STRONG);
        UNIT_ASSERT(request.task_options().dry_run());
        UNIT_ASSERT_VALUES_EQUAL(request.task_options().priority(), -7);
        UNIT_ASSERT_VALUES_EQUAL(request.task_options().max_inflight_actions(), 2);
        UNIT_ASSERT_VALUES_EQUAL(request.action_groups(0).actions(0).lock_action().duration().nanos(), 50000000);
        UNIT_ASSERT_VALUES_EQUAL(result.GetTaskUid(), "task");
        UNIT_ASSERT_VALUES_EQUAL(result.GetRetryAfter().value().Seconds(), 555);
        UNIT_ASSERT(!result.GetTaskOptions());
        const auto& states = result.GetActionGroupStates();
        UNIT_ASSERT_VALUES_EQUAL(states.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(states.at(0).size(), 1);
        const auto& lock = states.at(0).at(0);
        UNIT_ASSERT(lock.Action.Type == EActionType::Lock);
        UNIT_ASSERT(lock.Action.Duration == duration);
        UNIT_ASSERT_VALUES_EQUAL(std::get<std::string>(lock.Action.Scope), "host-01");
        UNIT_ASSERT_VALUES_EQUAL(ToString(lock.Status), "PENDING");
        UNIT_ASSERT_VALUES_EQUAL(ToString(lock.Reason), "DISABLED_NODES_LIMIT_REACHED");
        UNIT_ASSERT_VALUES_EQUAL(lock.Details, "node limit");
        UNIT_ASSERT(!lock.Deadline);
        UNIT_ASSERT_VALUES_EQUAL(std::get<uint32_t>(states.at(1).at(0).Action.Scope), 42);
        const auto& id = std::get<TPDiskId>(states.at(2).at(0).Action.Scope);
        UNIT_ASSERT_VALUES_EQUAL(id.NodeId, 17);
        UNIT_ASSERT_VALUES_EQUAL(id.PDiskId, 2);
        const auto& disk = std::get<TPDiskLocation>(states.at(3).at(0).Action.Scope);
        UNIT_ASSERT_VALUES_EQUAL(disk.Host, "host-02");
        UNIT_ASSERT_VALUES_EQUAL(disk.Path, "/dev/disk");
    }

    Y_UNIT_TEST(DryRunRejectsHiveActionsBeforeSendingAnyRequest) {
        TFixture f;
        TMaintenanceTaskOptions options;
        options.TaskUid = "dry-run";
        options.DryRun = true;
        for (auto action : {EActionType::Drain, EActionType::Cordon}) {
            const auto result = f.Client.CreateMaintenanceTask(options, {
                {{EActionType::Lock, 17u, TDuration::Minutes(5)}}, {{action, 42u}}}).GetValueSync();
            UNIT_ASSERT(result.GetStatus() == EStatus::BAD_REQUEST);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "DryRun");
            UNIT_ASSERT(!f.Service.CreateRequest.HasValue());
        }
    }

    Y_UNIT_TEST(MaxInflightActionsRejectsHiveActionsBeforeSendingAnyRequest) {
        TFixture f;
        TMaintenanceTaskOptions options;
        options.TaskUid = "limited";
        options.MaxInflightActions = 1;
        for (auto action : {EActionType::Drain, EActionType::Cordon}) {
            const auto result = f.Client.CreateMaintenanceTask(options, {
                {{EActionType::Lock, 17u, TDuration::Minutes(5)}}, {{action, 42u}}}).GetValueSync();
            UNIT_ASSERT(result.GetStatus() == EStatus::BAD_REQUEST);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "MaxInflightActions");
            UNIT_ASSERT(!f.Service.CreateRequest.HasValue());
        }
    }

    Y_UNIT_TEST(RejectsLockWithoutDurationBeforeSendingAnyRequest) {
        TFixture f;
        TMaintenanceTaskOptions options;
        options.TaskUid = "zero-duration";
        const auto result = f.Client.CreateMaintenanceTask(options, {{{EActionType::Lock, 42u}}}).GetValueSync();
        UNIT_ASSERT(result.GetStatus() == EStatus::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "duration");
        UNIT_ASSERT(!f.Service.CreateRequest.HasValue());
    }

    Y_UNIT_TEST(RejectsAmbiguousLockTargetsBeforeSendingAnyRequest) {
        TFixture f;
        TMaintenanceTaskOptions options;
        options.TaskUid = "invalid-target";
        const auto duration = TDuration::Minutes(5);
        auto check = [&](const TActionScope& scope, const char* message) {
            const auto result = f.Client.CreateMaintenanceTask(options, {
                {{EActionType::Lock, 17u, duration}}, {{EActionType::Lock, scope, duration}}}).GetValueSync();
            UNIT_ASSERT(result.GetStatus() == EStatus::BAD_REQUEST);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), message);
            UNIT_ASSERT(!f.Service.CreateRequest.HasValue());
        };
        check(std::string("42"), "node ID");
        check(std::string("0042"), "node ID");
        check(std::string(), "Host name");
        check(std::string(256, 'h'), "Host name");
        check(TPDiskLocation{"", "/dev/disk"}, "Host name");
        check(TPDiskLocation{"host-01", "pdisk-17-2"}, "TPDiskId");
        check(TPDiskLocation{"host-01", "relative/path"}, "absolute");
        check(TPDiskLocation{"host-01", "/" + std::string(255, 'x')}, "255 bytes");
    }

    Y_UNIT_TEST(ActionKindsAndUnsetFields) {
        TFixture f;
        TMaintenanceTaskOptions options;
        options.TaskUid = "node-actions";
        // Exercise the wire mapping independently of server-side restrictions on action combinations.
        const auto result = f.Client.CreateMaintenanceTask(options, {
            {{EActionType::Drain, 42u}}, {{EActionType::Cordon, 17u}},
            {{EActionType::Lock, {}, TDuration::Minutes(5)}}, {TAction{}},
            {{static_cast<EActionType>(1234), 17u}}}).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto& groups = result.GetActionGroupStates();
        UNIT_ASSERT(groups.at(0).at(0).Action.Type == EActionType::Drain);
        UNIT_ASSERT_VALUES_EQUAL(std::get<uint32_t>(groups.at(0).at(0).Action.Scope), 42);
        UNIT_ASSERT(groups.at(1).at(0).Action.Type == EActionType::Cordon);
        UNIT_ASSERT_VALUES_EQUAL(std::get<uint32_t>(groups.at(1).at(0).Action.Scope), 17);
        UNIT_ASSERT(std::holds_alternative<std::monostate>(groups.at(2).at(0).Action.Scope));
        UNIT_ASSERT(groups.at(3).at(0).Action.Type == EActionType::Unknown);
        // An unrecognized action must never turn into a real lock, drain or cordon.
        const auto request = f.Service.CreateRequest.GetFuture().GetValueSync();
        UNIT_ASSERT(request.action_groups(4).actions(0).action_case() == NProto::Action::ACTION_NOT_SET);
        UNIT_ASSERT(groups.at(4).at(0).Action.Type == EActionType::Unknown);
    }

    Y_UNIT_TEST(GetDoesNotAssumeAnUnreportedLimitIsUnlimited) {
        TFixture f;
        TMaintenanceTaskOptions options;
        options.TaskUid = "granted";
        options.MaxInflightActions = 1;
        const auto created = f.Client.CreateMaintenanceTask(options, {
            {{EActionType::Lock, 42u, TDuration::Minutes(5)}}}).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(created.GetCreateTime().value().MilliSeconds(), 123456);
        UNIT_ASSERT_VALUES_EQUAL(created.GetLastRefreshTime().value().MilliSeconds(), 123456);
        const auto request = f.Service.CreateRequest.GetFuture().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(request.task_options().max_inflight_actions(), 1);

        const auto result = f.Client.GetMaintenanceTask(created.GetTaskUid()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetActionGroupStates().at(0).at(0).Deadline.value().Seconds(), 678);
        const auto& reported = result.GetTaskOptions().value();
        UNIT_ASSERT_VALUES_EQUAL(reported.TaskUid, "granted");
        UNIT_ASSERT(!reported.Description);
        UNIT_ASSERT(reported.AvailabilityMode == EAvailabilityMode::UNSPECIFIED);
        UNIT_ASSERT(!reported.Priority);
        UNIT_ASSERT(!reported.MaxInflightActions);

        const auto explicitLimit = f.Client.GetMaintenanceTask("explicit-limit").GetValueSync();
        UNIT_ASSERT_C(explicitLimit.IsSuccess(), explicitLimit.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(explicitLimit.GetTaskOptions().value().MaxInflightActions.value(), 3);
    }

    Y_UNIT_TEST(GetAndRefreshReturnDifferentTaskDetails) {
        TFixture f;
        const auto current = f.Client.GetMaintenanceTask("task").GetValueSync();
        UNIT_ASSERT_C(current.IsSuccess(), current.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(current.GetTaskUid(), "task");
        UNIT_ASSERT_VALUES_EQUAL(current.GetCreateTime().value().Seconds(), 17);
        UNIT_ASSERT_VALUES_EQUAL(current.GetLastRefreshTime().value().Seconds(), 23);
        const auto& options = current.GetTaskOptions().value();
        UNIT_ASSERT_VALUES_EQUAL(options.TaskUid, "task");
        UNIT_ASSERT_VALUES_EQUAL(options.Description.value(), "maintenance");
        UNIT_ASSERT(options.AvailabilityMode == EAvailabilityMode::SMART);
        UNIT_ASSERT_VALUES_EQUAL(options.Priority.value(), -1);
        UNIT_ASSERT(!options.MaxInflightActions);
        UNIT_ASSERT(current.GetActionGroupStates().at(0).at(0).Status == EActionStatus::IN_PROGRESS);
        const auto refreshed = f.Client.RefreshMaintenanceTask("task").GetValueSync();
        UNIT_ASSERT(refreshed.IsSuccess());
        UNIT_ASSERT(!refreshed.GetRetryAfter());
        UNIT_ASSERT(!refreshed.GetCreateTime());
        UNIT_ASSERT(!refreshed.GetLastRefreshTime());
        const auto& state = refreshed.GetActionGroupStates().at(0).at(0);
        UNIT_ASSERT(state.Status == EActionStatus::PERFORMED);
        UNIT_ASSERT(state.Reason == EActionReason::OK);
        UNIT_ASSERT_VALUES_EQUAL(state.Deadline.value().Seconds(), 567);
        const auto result = f.Client.CompleteAction({state.ActionUid, {"task", "group", "expired"}}).GetValueSync();
        UNIT_ASSERT(result.IsSuccess());
        const auto& actions = result.GetActionStatuses();
        UNIT_ASSERT_VALUES_EQUAL(actions.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(actions.at(0).ActionUid.TaskUid, "task");
        UNIT_ASSERT_VALUES_EQUAL(actions.at(0).ActionUid.GroupId, "group");
        UNIT_ASSERT_VALUES_EQUAL(actions.at(0).ActionUid.ActionId, "permission");
        UNIT_ASSERT(actions.at(0).Status == EStatus::SUCCESS);
        UNIT_ASSERT(actions.at(1).Status == EStatus::NOT_FOUND);
        UNIT_ASSERT(f.Client.DropMaintenanceTask("task").GetValueSync().IsSuccess());
        UNIT_ASSERT(f.Client.DropMaintenanceTask("other").GetValueSync().GetStatus() == EStatus::NOT_FOUND);
    }

    Y_UNIT_TEST(UnknownEnumValuesDoNotLookLikeAGrantedPermission) {
        TFixture f;
        const auto current = f.Client.GetMaintenanceTask("future").GetValueSync();
        const auto refreshed = f.Client.RefreshMaintenanceTask("future").GetValueSync();
        for (const auto* result : {&current, &refreshed}) {
            UNIT_ASSERT(result->IsSuccess());
            const auto& state = result->GetActionGroupStates().at(0).at(0);
            UNIT_ASSERT(state.Status == EActionStatus::UNSPECIFIED);
            UNIT_ASSERT(state.Reason == EActionReason::UNSPECIFIED);
        }
        UNIT_ASSERT(current.GetTaskOptions().value().AvailabilityMode == EAvailabilityMode::UNSPECIFIED);
    }

    Y_UNIT_TEST(RejectsInvalidPayloadsAndPreservesServerErrors) {
        for (const auto mode : {EReply::Missing, EReply::Malformed, EReply::Denied, EReply::Unavailable}) {
            TFixture f(mode);
            auto check = [mode](const TStatus& response) {
                if (mode == EReply::Unavailable) {
                    UNIT_ASSERT_C(response.IsTransportError(), response.GetIssues().ToString());
                    UNIT_ASSERT_STRING_CONTAINS(response.GetIssues().ToString(), "CMS unavailable");
                    return;
                }
                UNIT_ASSERT_STRING_CONTAINS(response.GetIssues().ToString(), "server diagnostic");
                if (mode == EReply::Denied) {
                    UNIT_ASSERT(response.GetStatus() == EStatus::UNAUTHORIZED);
                } else {
                    UNIT_ASSERT(response.GetStatus() == EStatus::CLIENT_INTERNAL_ERROR);
                    UNIT_ASSERT_STRING_CONTAINS(response.GetIssues().ToString(), "Invalid maintenance service response");
                }
            };
            const auto nodes = f.Client.ListClusterNodes().GetValueSync();
            check(nodes);
            UNIT_ASSERT(nodes.GetNodes().empty());
            const auto tasks = f.Client.ListMaintenanceTasks().GetValueSync();
            check(tasks);
            UNIT_ASSERT(tasks.GetTaskUids().empty());
            TMaintenanceTaskOptions options;
            options.TaskUid = "task";
            const auto created = f.Client.CreateMaintenanceTask(options, {{{EActionType::Cordon, 42u}}}).GetValueSync();
            check(created);
            UNIT_ASSERT(created.GetTaskUid().empty());
            const auto current = f.Client.GetMaintenanceTask("task").GetValueSync();
            check(current);
            if (mode != EReply::Unavailable) {
                UNIT_ASSERT(current.GetResponseMetadata().contains("test-header"));
            }
            UNIT_ASSERT(!current.GetTaskOptions());
            UNIT_ASSERT(current.GetActionGroupStates().empty());
            const auto refreshed = f.Client.RefreshMaintenanceTask("task").GetValueSync();
            check(refreshed);
            UNIT_ASSERT(refreshed.GetActionGroupStates().empty());
            const auto completed = f.Client.CompleteAction({{"task", "group", "permission"}}).GetValueSync();
            check(completed);
            UNIT_ASSERT(completed.GetActionStatuses().empty());
        }
        TFixture f;
        const auto truncated = f.Client.RefreshMaintenanceTask("truncated").GetValueSync();
        UNIT_ASSERT(truncated.GetStatus() == EStatus::CLIENT_INTERNAL_ERROR);
        UNIT_ASSERT_STRING_CONTAINS(truncated.GetIssues().ToString(), "Invalid maintenance service response");
        UNIT_ASSERT(truncated.GetTaskUid().empty());
        UNIT_ASSERT(truncated.GetActionGroupStates().empty());
    }
}
