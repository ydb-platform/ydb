#include <ydb/public/api/grpc/draft/ydb_maintenance_v1.grpc.pb.h>
#include <ydb/public/lib/ydb_cli/commands/ydb_embedded.h>
#include <ydb/public/lib/ydb_cli/commands/ydb_maintenance.h>

#include <library/cpp/getopt/small/completer.h>
#include <library/cpp/testing/unittest/registar.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include <util/generic/scope.h>
#include <util/stream/file.h>
#include <util/string/builder.h>
#include <util/system/tempfile.h>

#include <atomic>
#include <mutex>

namespace NYdb::NConsoleClient {
namespace {

using namespace Ydb::Maintenance;

template <typename TResult, typename TResponse>
grpc::Status Reply(TResponse* response, const TResult& result) {
    auto* operation = response->mutable_operation();
    operation->set_ready(true);
    operation->set_status(Ydb::StatusIds::SUCCESS);
    operation->mutable_result()->PackFrom(result);
    return grpc::Status::OK;
}

enum class EInvalidResponse {
    None, NoActions, WrongAction, UnknownStatus, UnknownAction, ChangedTarget,
    ChangedDuration, ChangedCreationTime, ChangedId, Expired, UnsupportedDisk
};

class TMaintenanceService : public V1::MaintenanceService::Service {
public:
    std::atomic<int> GetCalls = 0;
    std::atomic<int> RefreshCalls = 0;
    std::atomic<int> CreateCalls = 0;
    bool Pending = false;
    bool MultipleNodes = false;
    bool FailCompletion = false;
    bool EmptyUid = false;
    bool ReverseActions = false;
    TString ExpectedDropId = "work";
    bool InProgress = false;
    EInvalidResponse Invalid = EInvalidResponse::None;
    bool OmitCompletion = false;
    std::atomic<bool> Dropped = false;
    std::atomic<bool> Filtered = false;

    grpc::Status ListMaintenanceTasks(grpc::ServerContext*, const ListMaintenanceTasksRequest* request,
        ListMaintenanceTasksResponse* response) override
    {
        Filtered = request->has_user() && request->user() == "ops";
        ListMaintenanceTasksResult result;
        result.add_tasks_uids("task-a");
        return Reply(response, result);
    }

    grpc::Status DropMaintenanceTask(grpc::ServerContext*, const DropMaintenanceTaskRequest* request,
        ManageMaintenanceTaskResponse* response) override
    {
        Dropped = request->task_uid() == ExpectedDropId;
        auto* operation = response->mutable_operation();
        operation->set_ready(true);
        operation->set_status(Ydb::StatusIds::SUCCESS);
        return grpc::Status::OK;
    }

    CreateMaintenanceTaskRequest CreatedTask() {
        std::lock_guard lock(Mutex);
        return CreatedTaskRequest;
    }

    grpc::Status CreateMaintenanceTask(grpc::ServerContext*, const CreateMaintenanceTaskRequest* request,
        MaintenanceTaskResponse* response) override
    {
        ++CreateCalls;
        std::lock_guard lock(Mutex);
        CreatedTaskRequest = *request;
        auto result = TaskState(Pending);
        if (EmptyUid) {
            result.clear_task_uid();
        }
        return Reply(response, result);
    }

    grpc::Status RefreshMaintenanceTask(grpc::ServerContext*, const RefreshMaintenanceTaskRequest*,
        MaintenanceTaskResponse* response) override
    {
        ++RefreshCalls;
        std::lock_guard lock(Mutex);
        return Reply(response, TaskState(false));
    }

    grpc::Status GetMaintenanceTask(grpc::ServerContext*, const GetMaintenanceTaskRequest*,
        GetMaintenanceTaskResponse* response) override
    {
        ++GetCalls;
        std::lock_guard lock(Mutex);
        GetMaintenanceTaskResult result;
        *result.mutable_task_options() = CreatedTaskRequest.task_options();
        *result.mutable_action_group_states() = TaskState(Pending && !RefreshCalls).action_group_states();
        if (InProgress && GetCalls == 1) {
            result.mutable_action_group_states(0)->mutable_action_states(0)->set_status(ActionState::ACTION_STATUS_IN_PROGRESS);
        }
        return Reply(response, result);
    }

    grpc::Status ListClusterNodes(grpc::ServerContext*, const ListClusterNodesRequest*,
        ListClusterNodesResponse* response) override
    {
        ListClusterNodesResult result;
        auto* node = result.add_nodes();
        node->set_host("test-host");
        node->set_node_id(17);
        if (MultipleNodes) {
            node = result.add_nodes();
            node->set_host("test-host");
            node->set_node_id(42);
        }
        return Reply(response, result);
    }

    grpc::Status CompleteAction(grpc::ServerContext*, const CompleteActionRequest* request,
        ManageActionResponse* response) override
    {
        std::lock_guard lock(Mutex);
        Completed = *request;
        ManageActionResult result;
        if (OmitCompletion) {
            return Reply(response, result);
        }
        for (const auto& uid : request->action_uids()) {
            auto* status = result.add_action_statuses();
            *status->mutable_action_uid() = uid;
            status->set_status(FailCompletion ? Ydb::StatusIds::NOT_FOUND : Ydb::StatusIds::SUCCESS);
        }
        return Reply(response, result);
    }

    CompleteActionRequest CompletedActions() {
        std::lock_guard lock(Mutex);
        return Completed;
    }

private:
    MaintenanceTaskResult TaskState(bool pending) const {
        MaintenanceTaskResult result;
        result.set_task_uid(CreatedTaskRequest.task_options().task_uid());
        result.mutable_create_time()->set_seconds(100);
        if (pending && Invalid == EInvalidResponse::None) {
            result.mutable_retry_after()->set_seconds(1);
        }
        int groupIdx = 0;
        for (const auto& group : CreatedTaskRequest.action_groups()) {
            auto* states = result.add_action_group_states();
            int actionIdx = 0;
            for (const auto& action : group.actions()) {
                auto* state = states->add_action_states();
                *state->mutable_action() = action;
                state->set_status(pending ? ActionState::ACTION_STATUS_PENDING : ActionState::ACTION_STATUS_PERFORMED);
                if (pending) {
                    state->set_reason(ActionState::ACTION_REASON_DISABLED_NODES_LIMIT_REACHED);
                    state->set_details("Too many unavailable nodes");
                } else {
                    auto* uid = state->mutable_action_uid();
                    uid->set_task_uid(result.task_uid());
                    uid->set_group_id(TStringBuilder() << "group-" << groupIdx);
                    uid->set_action_id(TStringBuilder() << "action-" << groupIdx << "-" << actionIdx);
                }
                ++actionIdx;
            }
            if (ReverseActions) {
                states->mutable_action_states()->SwapElements(0, 1);
            }
            ++groupIdx;
        }
        if (Invalid == EInvalidResponse::NoActions) {
            result.clear_action_group_states();
        } else if (Invalid != EInvalidResponse::None && !pending) {
            auto* states = result.mutable_action_group_states(0);
            auto* state = states->mutable_action_states(0);
            if (Invalid == EInvalidResponse::WrongAction) {
                state->mutable_action()->mutable_cordon_action()->mutable_scope()->set_node_id(17);
            } else if (Invalid == EInvalidResponse::UnknownStatus) {
                state->clear_status();
            } else if (Invalid == EInvalidResponse::ChangedTarget) {
                state->mutable_action()->mutable_lock_action()->mutable_scope()->set_node_id(42);
            } else if (Invalid == EInvalidResponse::ChangedDuration) {
                state->mutable_action()->mutable_lock_action()->mutable_duration()->set_seconds(10);
            } else if (Invalid == EInvalidResponse::ChangedCreationTime) {
                result.mutable_create_time()->set_seconds(101);
            } else if (Invalid == EInvalidResponse::ChangedId) {
                result.set_task_uid("other");
            } else if (Invalid == EInvalidResponse::Expired) {
                state->mutable_deadline()->set_seconds(101);
            } else if (Invalid == EInvalidResponse::UnsupportedDisk) {
                state->mutable_action()->mutable_lock_action()->mutable_scope()->mutable_pdisk()->mutable_pdisk_id()->set_pdisk_id(3);
            } else {
                state->clear_action();
                states->mutable_action_states(1)->mutable_action()->mutable_lock_action()
                    ->mutable_scope()->mutable_pdisk()->mutable_pdisk_id()->set_pdisk_id(3);
            }
        }
        return result;
    }

    std::mutex Mutex;
    CreateMaintenanceTaskRequest CreatedTaskRequest;
    CompleteActionRequest Completed;
};

int RunCommand(TVector<TString> args, int port = 0) {
    args.insert(args.begin(), "ydb");
    TVector<char*> argv;
    for (auto& arg : args) {
        argv.push_back(arg.Detach());
    }
    argv.push_back(nullptr);
    TClientCommand::TConfig config(args.size(), argv.data());
    config.Address = TStringBuilder() << "127.0.0.1:" << port;
    config.EnableSsl = false;
    config.SkipDiscovery = true;
    TClientCommandTree root("ydb");
    root.AddCommand(NMaintenance::MakeMaintenanceCommand());
    auto node = std::make_unique<TClientCommandTree>("node");
    NMaintenance::AddNodeCommands(*node);
    root.AddCommand(std::move(node));
    root.Prepare(config);
    return root.ValidateAndRun(config);
}

class TMockServer {
public:
    TMaintenanceService Service;
    int Port = 0;

    void Start() {
        grpc::ServerBuilder builder;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &Port);
        builder.RegisterService(&Service);
        Server = builder.BuildAndStart();
        UNIT_ASSERT(Server);
    }

    ~TMockServer() {
        if (Server) {
            Server->Shutdown();
        }
    }

private:
    std::unique_ptr<grpc::Server> Server;
};

} // anonymous namespace

Y_UNIT_TEST_SUITE(MaintenanceCli) {
    Y_UNIT_TEST(EmbeddedHintKeepsTheConnectionAndQuotesTaskIds) {
        TMockServer server;
        server.Service.Pending = true;
        server.Service.ExpectedDropId = "-team's task";
        server.Start();
        TTempFileHandle profile;
        profile.Write("{}", 2);
        TTempFileHandle tokenFile;
        tokenFile.Write("mock-token", 10);
        const TString endpoint = TStringBuilder() << "grpc://127.0.0.1:" << server.Port;
        TVector<TString> args = {"./custom-server", "client", "-y", "--profile-file", profile.Name(), "-e", endpoint,
            "--token-file", tokenFile.Name(), "--no-discovery", "admin", "cluster", "maintenance", "lock", "node", "42",
            "--duration", "1h", "--wait", "--wait-timeout", "1ms", "--task-id=-team's task"};
        TVector<char*> argv;
        for (auto& arg : args) {
            argv.push_back(arg.Detach());
        }
        argv.push_back(nullptr);
        TClientCommand::TConfig config(args.size(), argv.data());
        TClientCommandTree root("custom-server");
        root.AddCommand(std::make_unique<TEmbeddedYdbClientCommand>());
        auto redirect = [](const TFile& file) {
            TFileHandle handle(file.GetHandle());
            Y_DEFER { handle.Release(); };
            UNIT_ASSERT(handle.Duplicate2Posix(2) != -1);
        };
        Cerr.Flush();
        TFile saved = Duplicate(stderr);
        TTempFileHandle captured;
        Y_DEFER { redirect(saved); };
        redirect(captured);
        const int result = root.Process(config);
        Cerr.Flush();
        const auto hint = TFileInput(captured.Name()).ReadAll();
        UNIT_ASSERT_VALUES_EQUAL_C(result, EXIT_FAILURE, hint);
        UNIT_ASSERT_STRING_CONTAINS(hint, "./custom-server client -e " + endpoint);
        UNIT_ASSERT_STRING_CONTAINS(hint, "--token-file " + TString(tokenFile.Name()));
        UNIT_ASSERT(!hint.Contains("mock-token"));
        UNIT_ASSERT_STRING_CONTAINS(hint, "--no-discovery admin cluster maintenance drop -- ");
#ifndef _win_
        UNIT_ASSERT_STRING_CONTAINS(hint, R"('-team'\''s task')");
#endif
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"maintenance", "drop", "--", "-team's task"}, server.Port), EXIT_SUCCESS);
        UNIT_ASSERT(server.Service.Dropped);
    }

    Y_UNIT_TEST(WaitChecksTheOriginalLockOnRefresh) {
        for (const auto invalid : {EInvalidResponse::ChangedTarget, EInvalidResponse::ChangedDuration,
                 EInvalidResponse::ChangedCreationTime, EInvalidResponse::ChangedId, EInvalidResponse::Expired}) {
            TMockServer server;
            server.Service.Pending = true;
            server.Service.Invalid = invalid;
            server.Start();
            UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand(
                {"maintenance", "lock", "node", "17", "--duration", "1h", "--wait", "--task-id", "work"},
                server.Port), yexception, "task");
            UNIT_ASSERT_VALUES_EQUAL(server.Service.RefreshCalls.load(), 1);
        }
    }

    Y_UNIT_TEST(WaitRejectsDuplicateTargetsDespiteMatchingCount) {
        TMockServer server;
        server.Service.Invalid = EInvalidResponse::ChangedTarget;
        server.Start();
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand(
            {"maintenance", "lock", "node", "17", "42", "--duration", "1h", "--wait"}, server.Port),
            yexception, "Unexpected lock");
    }

    Y_UNIT_TEST(RefreshChecksDrainProgressWithGet) {
        TMockServer server;
        server.Service.InProgress = true;
        server.Start();
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"node", "drain", "42"}, server.Port), EXIT_SUCCESS);
        const TString id(server.Service.CreatedTask().task_options().task_uid());
        UNIT_ASSERT(id.StartsWith("maint-"));
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"maintenance", "refresh", id}, server.Port), EXIT_SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.RefreshCalls.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.GetCalls.load(), 1);
    }

    Y_UNIT_TEST(WaitRejectsInvalidOrReplacedTasks) {
        for (const bool drain : {false, true}) {
            for (const auto invalid : {EInvalidResponse::NoActions, EInvalidResponse::WrongAction, EInvalidResponse::UnknownStatus}) {
                TMockServer server;
                server.Service.Invalid = invalid;
                server.Start();
                if (drain) {
                    UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"node", "drain", "42", "--wait"}, server.Port),
                        yexception, "drain");
                } else {
                    UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand(
                        {"maintenance", "lock", "node", "42", "--duration", "1h", "--wait"}, server.Port), yexception, "task");
                }
                UNIT_ASSERT_VALUES_EQUAL(server.Service.RefreshCalls.load(), 0);
            }
        }
    }

    Y_UNIT_TEST(WaitRejectsUnknownDiskAndExpiredPermission) {
        for (const auto invalid : {EInvalidResponse::UnsupportedDisk, EInvalidResponse::Expired}) {
            TMockServer server;
            server.Service.Invalid = invalid;
            server.Start();
            const TVector<TString> args = {"maintenance", "lock", "pdisk", "--host", "host-01", "--duration", "1h", "/dev/disk/a"};
            UNIT_ASSERT_VALUES_EQUAL(RunCommand(args, server.Port), EXIT_SUCCESS);
            auto waitArgs = args;
            waitArgs.push_back("--wait");
            UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand(waitArgs, server.Port), yexception, "task");
        }
    }

    Y_UNIT_TEST(RenderUnknownActionAndDiskId) {
        TMockServer server;
        server.Service.Invalid = EInvalidResponse::UnknownAction;
        server.Start();
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "lock", "host", "host-01", "host-02", "--duration", "1h"}, server.Port), EXIT_SUCCESS);
    }

    Y_UNIT_TEST(OnlyLockAllowsCustomTaskIds) {
        TString program = "ydb";
        char* argv[] = {program.Detach(), nullptr};
        TClientCommand::TConfig config(1, argv);
        TClientCommandTree node("node");
        NMaintenance::AddNodeCommands(node);
        const TClientCommand& root = node;
        for (const auto* name : {"drain", "cordon"}) {
            auto* command = root.FindNextCommand(name);
            command->PrepareOptions(config, false);
            UNIT_ASSERT(!command->Opts.GetOpts().FindLongOption("task-id"));
        }
    }

    Y_UNIT_TEST(HostCompletionAlsoAppliesToRepeatedArguments) {
        TString program = "ydb";
        char* argv[] = {program.Detach(), nullptr};
        TClientCommand::TConfig config(1, argv);
        auto maintenance = NMaintenance::MakeMaintenanceCommand();
        auto* lock = maintenance->FindNextCommand("lock");
        auto* host = lock->FindNextCommand("host");
        host->PrepareOptions(config, false);
        const auto& opts = host->Opts.GetOpts();
        NLastGetopt::NComp::TCompleterManager manager("ydb");
        const auto checkHostCompletion = [&](const auto& spec) {
            UNIT_ASSERT(spec.Completer_);
            UNIT_ASSERT_VALUES_EQUAL(spec.Completer_->GenerateZshAction(manager), "_hosts");
        };
        checkHostCompletion(opts.GetFreeArgSpecs().at(0));
        checkHostCompletion(opts.GetTrailingArgSpec());

        auto* pdisk = lock->FindNextCommand("pdisk");
        pdisk->PrepareOptions(config, false);
        checkHostCompletion(pdisk->Opts.GetOpts().GetLongOption("host"));
    }

    Y_UNIT_TEST(HostsShareAGroupByDefault) {
        TMockServer server;
        server.Service.ReverseActions = true;
        server.Start();
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "lock", "host", "host-01", "host-02", "--duration", "1h", "--task-id", "work", "--wait"},
            server.Port), EXIT_SUCCESS);
        const auto request = server.Service.CreatedTask();
        UNIT_ASSERT_VALUES_EQUAL(request.task_options().task_uid(), "work");
        UNIT_ASSERT_VALUES_EQUAL(int(request.task_options().availability_mode()), int(AVAILABILITY_MODE_STRONG));
        UNIT_ASSERT_VALUES_EQUAL(request.action_groups_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(request.action_groups(0).actions_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(request.action_groups(0).actions(1).lock_action().scope().host(), "host-02");
        UNIT_ASSERT_VALUES_EQUAL(request.action_groups(0).actions(1).lock_action().duration().seconds(), 3600);
    }

    Y_UNIT_TEST(IndependentDisksGetOneGroupPerPath) {
        TMockServer server;
        server.Start();
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "lock", "pdisk", "--host", "host-01", "--duration", "1h", "--independent", "/dev/disk/a", "/dev/disk/b"},
            server.Port), EXIT_SUCCESS);
        const auto request = server.Service.CreatedTask();
        UNIT_ASSERT(!request.task_options().task_uid().empty());
        UNIT_ASSERT_VALUES_EQUAL(request.action_groups_size(), 2);
        for (const auto& group : request.action_groups()) {
            UNIT_ASSERT_VALUES_EQUAL(group.actions_size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(group.actions(0).lock_action().scope().pdisk().pdisk_location().host(), "host-01");
        }
        UNIT_ASSERT_VALUES_EQUAL(request.action_groups(1).actions(0).lock_action().scope().pdisk().pdisk_location().path(), "/dev/disk/b");
    }

    Y_UNIT_TEST(WaitRetriesPermissionViaRefresh) {
        TMockServer server;
        server.Service.Pending = true;
        server.Start();
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "lock", "node", "17", "--duration", "1h", "--wait", "--wait-timeout", "10s"},
            server.Port), EXIT_SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.RefreshCalls.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.GetCalls.load(), 0);
    }

    Y_UNIT_TEST(DrainByHostChecksActualProgressViaGet) {
        TMockServer server;
        server.Start();
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"node", "drain", "--host", "test-host", "--wait"}, server.Port), EXIT_SUCCESS);
        const auto request = server.Service.CreatedTask();
        UNIT_ASSERT_VALUES_EQUAL(request.action_groups(0).actions(0).drain_action().scope().node_id(), 17);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.GetCalls.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.RefreshCalls.load(), 0);
    }

    Y_UNIT_TEST(AmbiguousHostDoesNotDrainAnyNode) {
        TMockServer server;
        server.Service.MultipleNodes = true;
        server.Start();
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"node", "drain", "--host", "test-host"}, server.Port), TMisuseException, "17, 42");
        UNIT_ASSERT_VALUES_EQUAL(server.Service.CreateCalls.load(), 0);
    }

    Y_UNIT_TEST(CompleteUsesTheFullActionIdFromTheServer) {
        TMockServer server;
        server.Start();
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "lock", "node", "17", "42", "--duration", "1h", "--independent", "--task-id", "work"},
            server.Port), EXIT_SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "complete", "work", "--action-id", "action-1-0"},
            server.Port), EXIT_SUCCESS);
        const auto request = server.Service.CompletedActions();
        UNIT_ASSERT_VALUES_EQUAL(request.action_uids_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(request.action_uids(0).task_uid(), "work");
        UNIT_ASSERT_VALUES_EQUAL(request.action_uids(0).group_id(), "group-1");
        UNIT_ASSERT_VALUES_EQUAL(request.action_uids(0).action_id(), "action-1-0");
    }

    Y_UNIT_TEST(TasksCanBeListedByCreatorAndDropped) {
        TMockServer server;
        server.Start();
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"maintenance", "list", "--user", "ops"}, server.Port), EXIT_SUCCESS);
        UNIT_ASSERT(server.Service.Filtered);
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"maintenance", "list"}, server.Port), EXIT_SUCCESS);
        UNIT_ASSERT(!server.Service.Filtered);
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"maintenance", "drop", "work"}, server.Port), EXIT_SUCCESS);
        UNIT_ASSERT(server.Service.Dropped);
    }

    Y_UNIT_TEST(GetOnlyReadsAndRefreshRetriesPendingActions) {
        TMockServer server;
        server.Service.Pending = true;
        server.Start();
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "lock", "node", "17", "--duration", "1h", "--task-id", "work"}, server.Port), EXIT_SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"maintenance", "get", "work"}, server.Port), EXIT_SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.RefreshCalls.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"maintenance", "refresh", "work"}, server.Port), EXIT_SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.RefreshCalls.load(), 1);
    }

    Y_UNIT_TEST(WaitTimeoutDoesNotDropTask) {
        TMockServer server;
        server.Service.Pending = true;
        server.Start();
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "lock", "host", "host-01", "--duration", "1h", "--wait", "--wait-timeout", "1ms"},
            server.Port), EXIT_FAILURE);
        UNIT_ASSERT(!server.Service.Dropped);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.RefreshCalls.load(), 0);
    }

    Y_UNIT_TEST(RequiresTaskIdInCreationResponse) {
        TMockServer server;
        server.Service.EmptyUid = true;
        server.Start();
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"node", "cordon", "42"}, server.Port), yexception, "no task ID");
    }

    Y_UNIT_TEST(CompleteRejectsUnknownAndFailedActions) {
        for (const bool omit : {true, false}) {
            TMockServer server;
            server.Service.FailCompletion = true;
            server.Service.OmitCompletion = omit;
            server.Start();
            UNIT_ASSERT_VALUES_EQUAL(RunCommand(
                {"maintenance", "lock", "host", "host-01", "--duration", "1h", "--task-id", "work"}, server.Port), EXIT_SUCCESS);
            UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "complete", "work", "--action-id", "missing"},
                server.Port), TMisuseException, "No granted permission");
            UNIT_ASSERT_VALUES_EQUAL(server.Service.CompletedActions().action_uids_size(), 0);
            UNIT_ASSERT_VALUES_EQUAL(RunCommand({"maintenance", "complete", "work", "--action-id", "action-0-0"},
                server.Port), EXIT_FAILURE);
        }
    }

    Y_UNIT_TEST(NodeLookupAndCordon) {
        TMockServer server;
        server.Service.MultipleNodes = true;
        server.Start();
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"node", "list"}, server.Port), EXIT_SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"node", "list", "--host", "other-host"}, server.Port), EXIT_SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"node", "get", "17"}, server.Port), EXIT_SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"node", "get", "2"}, server.Port), EXIT_FAILURE);
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"node", "drain", "--host", "other-host"}, server.Port),
            TMisuseException, "No node found");
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"node", "cordon", "42"}, server.Port), EXIT_SUCCESS);
        const auto request = server.Service.CreatedTask();
        UNIT_ASSERT_VALUES_EQUAL(request.action_groups(0).actions(0).cordon_action().scope().node_id(), 42);
    }

    Y_UNIT_TEST(DrainRetriesOnlyWhenPermissionIsPending) {
        for (const bool pending : {true, false}) {
            TMockServer server;
            server.Service.Pending = pending;
            server.Service.InProgress = !pending;
            server.Start();
            UNIT_ASSERT_VALUES_EQUAL(RunCommand({"node", "drain", "42", "--wait"}, server.Port), EXIT_SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(server.Service.GetCalls.load(), 2);
            UNIT_ASSERT_VALUES_EQUAL(server.Service.RefreshCalls.load(), pending ? 1 : 0);
        }
    }

    Y_UNIT_TEST(RejectInvalidValuesBeforeContactingService) {
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"node", "get", "0"}), TMisuseException, "positive numeric");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"node", "drain"}), TMisuseException, "Specify NODE_ID");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "lock", "node", "1", "--duration", "1h", "--task-id", "bad\nid"}), TMisuseException, "control");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"node", "list", "--host", TString(256, 'x')}), TMisuseException, "255");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "lock", "host", "42", "--duration", "1h"}),
            TMisuseException, "numeric node IDs");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "lock", "node", "42", "042", "--duration", "1h"}),
            TMisuseException, "more than once");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "lock", "host", "host-01", "--duration", "0s"}),
            TMisuseException, "positive duration");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "lock", "pdisk", "disk", "--host", "host-01", "--duration", "1h"}),
            TMisuseException, "absolute physical disk path");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "complete", "work", "--action-id", "a", "--action-id", "a"}),
            TMisuseException, "more than once");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "list", "--user", ""}), TMisuseException, "must not be empty");
    }

    Y_UNIT_TEST(CompleteMustNotLeaveANodeCordoned) {
        TMockServer server;
        server.Start();
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"node", "cordon", "42"}, server.Port), EXIT_SUCCESS);
        const TString id(server.Service.CreatedTask().task_options().task_uid());
        UNIT_ASSERT(id.StartsWith("maint-"));
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"maintenance", "get", id, "--timeout", "5s"}, server.Port), EXIT_SUCCESS);
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "complete", id, "--action-id", "action-0-0"},
            server.Port), TMisuseException, "maintenance drop");
        UNIT_ASSERT_VALUES_EQUAL(server.Service.CompletedActions().action_uids_size(), 0);
    }

    Y_UNIT_TEST(ConflictingTargetsAndWaitModesAreRejectedBeforeTheRpc) {
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            RunCommand({"maintenance", "lock", "node", "17", "42", "--duration", "1h", "--independent", "--wait"}),
            TMisuseException, "cannot be used together");
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            RunCommand({"maintenance", "lock", "node", "17", "--duration", "1h", "--wait-timeout", "5s"}),
            TMisuseException, "requires --wait");
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            RunCommand({"node", "drain", "42", "--host", "test-host"}),
            TMisuseException, "not both");
    }
}

} // namespace NYdb::NConsoleClient
