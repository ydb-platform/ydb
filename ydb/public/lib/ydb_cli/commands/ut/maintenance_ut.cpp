#include <ydb/public/api/grpc/draft/ydb_maintenance_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_discovery_v1.grpc.pb.h>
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
#include <utility>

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

class TDiscoveryService : public Ydb::Discovery::V1::DiscoveryService::Service {
public:
    std::atomic<int> Calls = 0;
    TString User = "me@builtin";
    bool RequireDatabase = false;

    grpc::Status WhoAmI(grpc::ServerContext*, const Ydb::Discovery::WhoAmIRequest*,
        Ydb::Discovery::WhoAmIResponse* response) override
    {
        ++Calls;
        if (RequireDatabase) {
            auto* operation = response->mutable_operation();
            operation->set_ready(true);
            operation->set_status(Ydb::StatusIds::BAD_REQUEST);
            operation->add_issues()->set_message("Requests without specified database are not allowed");
            return grpc::Status::OK;
        }
        Ydb::Discovery::WhoAmIResult result;
        result.set_user(User);
        return Reply(response, result);
    }
};

enum class EInvalidResponse {
    None, NoActions, WrongAction, WrongNode, MissingScope, UnknownStatus, UnknownAction, RepeatedScope, ForeignTask
};

class TMaintenanceService : public V1::MaintenanceService::Service {
public:
    std::atomic<int> GetCalls = 0;
    std::atomic<int> RefreshCalls = 0;
    std::atomic<int> CreateCalls = 0;
    std::atomic<int> ListCalls = 0;
    bool Pending = false;
    bool OmitRetryAfter = false;
    bool FailCreate = false;
    bool SecondPending = false;
    bool OmitFirstDryRunGroup = false;
    bool MultipleNodes = false;
    bool FailCompletion = false;
    bool EmptyUid = false;
    TString ExpectedDropId = "work";
    TString ReturnedTaskId;
    bool InProgress = false;
    EInvalidResponse Invalid = EInvalidResponse::None;
    bool OmitCompletion = false;
    std::atomic<bool> Dropped = false;

    TString ListedUser() {
        std::lock_guard lock(Mutex);
        return User;
    }

    grpc::Status ListMaintenanceTasks(grpc::ServerContext*, const ListMaintenanceTasksRequest* request,
        ListMaintenanceTasksResponse* response) override
    {
        ++ListCalls;
        std::lock_guard lock(Mutex);
        User = request->user();
        ListMaintenanceTasksResult result;
        result.add_tasks_uids("task-a");
        result.add_tasks_uids("task-b");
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
        if (FailCreate) {
            return grpc::Status(grpc::StatusCode::UNAVAILABLE, "CMS unavailable");
        }
        auto result = TaskState(Pending);
        // CMS may return only the permissions it would grant, omitting pending groups.
        if (OmitFirstDryRunGroup && request->task_options().dry_run() && result.action_group_states_size()) {
            result.mutable_action_group_states()->DeleteSubrange(0, 1);
        }
        if (EmptyUid) {
            result.clear_task_uid();
        } else if (ReturnedTaskId) {
            result.set_task_uid(ReturnedTaskId);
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

    grpc::Status GetMaintenanceTask(grpc::ServerContext*, const GetMaintenanceTaskRequest* request,
        GetMaintenanceTaskResponse* response) override
    {
        ++GetCalls;
        std::lock_guard lock(Mutex);
        GetMaintenanceTaskResult result;
        const auto& id = request->task_uid();
        if (id == "task-a" || id == "task-b" || id == "-team") {
            result.mutable_task_options()->set_task_uid(id);
            auto* state = result.add_action_group_states()->add_action_states();
            auto* scope = state->mutable_action()->mutable_lock_action()->mutable_scope();
            if (id != "task-b") {
                scope->set_host("host-01");
                state->set_status(ActionState::ACTION_STATUS_PERFORMED);
                if (id == "-team") {
                    state->mutable_action_uid()->set_task_uid(id);
                    state->mutable_action_uid()->set_group_id("group");
                    state->mutable_action_uid()->set_action_id("permission");
                }
                state->mutable_deadline()->set_seconds(4102444800LL); // 2100-01-01 UTC
            } else {
                scope->set_node_id(42);
                state->set_status(ActionState::ACTION_STATUS_PENDING);
            }
            return Reply(response, result);
        }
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
        node->mutable_storage();
        if (MultipleNodes) {
            node = result.add_nodes();
            node->set_host("test-host");
            node->set_node_id(42);
            node->mutable_dynamic()->set_tenant("/Root/db");
            node = result.add_nodes();
            node->set_host("second-host");
            node->set_node_id(43);
            node->mutable_dynamic()->set_tenant("/Root/other");
            node = result.add_nodes();
            node->set_host("third-host");
            node->set_node_id(44); // Unknown type from an older server.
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
        if (pending && !OmitRetryAfter) {
            result.mutable_retry_after()->set_seconds(1);
        }
        int groupIdx = 0;
        for (const auto& group : CreatedTaskRequest.action_groups()) {
            auto* states = result.add_action_group_states();
            int actionIdx = 0;
            for (const auto& action : group.actions()) {
                auto* state = states->add_action_states();
                *state->mutable_action() = action;
                if (pending || (SecondPending && groupIdx == 1)) {
                    state->set_status(ActionState::ACTION_STATUS_PENDING);
                    state->set_reason(ActionState::ACTION_REASON_DISABLED_NODES_LIMIT_REACHED);
                    state->set_details("Too many unavailable nodes");
                    if (CreatedTaskRequest.task_options().dry_run()) {
                        // Diagnostics may contain only a reason or only a message.
                        if (groupIdx == 0) {
                            state->clear_details();
                        } else {
                            state->clear_reason();
                        }
                    }
                } else {
                    state->set_status(ActionState::ACTION_STATUS_PERFORMED);
                    state->set_reason(ActionState::ACTION_REASON_OK);
                    if (action.has_lock_action()) {
                        state->mutable_deadline()->set_seconds(4102444800LL);
                        state->mutable_deadline()->set_nanos(123000000);
                    } else {
                        // -1 microsecond maps to TInstant::Max(), the no-deadline sentinel.
                        state->mutable_deadline()->set_seconds(-1);
                        state->mutable_deadline()->set_nanos(999999000);
                    }
                    auto* uid = state->mutable_action_uid();
                    uid->set_task_uid(result.task_uid());
                    uid->set_group_id(TStringBuilder() << "group-" << groupIdx);
                    uid->set_action_id(TStringBuilder() << "action-" << groupIdx << "-" << actionIdx);
                }
                ++actionIdx;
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
            } else if (Invalid == EInvalidResponse::WrongNode) {
                state->mutable_action()->mutable_drain_action()->mutable_scope()->set_node_id(17);
            } else if (Invalid == EInvalidResponse::MissingScope) {
                state->mutable_action()->mutable_drain_action()->clear_scope();
            } else if (Invalid == EInvalidResponse::UnknownStatus) {
                state->clear_status();
            } else if (Invalid == EInvalidResponse::RepeatedScope) {
                auto* duplicate = states->add_action_states();
                *duplicate = *state;
                duplicate->mutable_action_uid()->set_action_id("other-action");
            } else if (Invalid == EInvalidResponse::ForeignTask) {
                state->mutable_action_uid()->set_task_uid("other-task");
            } else {
                state->clear_action();
                states->mutable_action_states(1)->mutable_action()->mutable_lock_action()
                    ->mutable_scope()->mutable_pdisk()->mutable_pdisk_id()->set_pdisk_id(3);
            }
        }
        return result;
    }

    std::mutex Mutex;
    TString User;
    CreateMaintenanceTaskRequest CreatedTaskRequest;
    CompleteActionRequest Completed;
};

int RunCommand(TVector<TString> args, int port = 0, bool assumeYes = true, const TString& database = {}) {
    args.insert(args.begin(), "ydb");
    TVector<char*> argv;
    for (auto& arg : args) {
        argv.push_back(arg.Detach());
    }
    argv.push_back(nullptr);
    TClientCommand::TConfig config(args.size(), argv.data());
    config.Address = TStringBuilder() << "127.0.0.1:" << port;
    config.Database = database;
    config.EnableSsl = false;
    config.SkipDiscovery = true;
    config.AssumeYes = assumeYes;
    TClientCommandTree root("ydb");
    auto maintenance = NMaintenance::MakeMaintenanceCommand();
    maintenance->PropagateFlags({.Dangerous = true});
    root.AddCommand(std::move(maintenance));
    auto node = std::make_unique<TClientCommandTree>("node");
    NMaintenance::AddNodeCommands(*node);
    root.AddCommand(std::move(node));
    root.Prepare(config);
    return root.ValidateAndRun(config);
}

struct TCapturedOutput {
    TString Output;
    TString Hints;
};

void Redirect(const TFile& file, int fd) {
    TFileHandle handle(file.GetHandle());
    Y_DEFER { handle.Release(); };
    UNIT_ASSERT(handle.Duplicate2Posix(fd) != -1);
}

template <typename TRun>
TCapturedOutput CaptureCommand(TRun run) {
    Cout.Flush();
    Cerr.Flush();
    TFile savedOut = Duplicate(stdout);
    TFile savedErr = Duplicate(stderr);
    TTempFileHandle out;
    TTempFileHandle err;
    Y_DEFER {
        Cout.Flush();
        Cerr.Flush();
        Redirect(savedOut, 1);
        Redirect(savedErr, 2);
    };
    Redirect(out, 1);
    Redirect(err, 2);
    const int result = run();
    Cout.Flush();
    Cerr.Flush();
    auto hints = TFileInput(err.Name()).ReadAll();
    UNIT_ASSERT_VALUES_EQUAL_C(result, EXIT_SUCCESS, hints);
    return {TFileInput(out.Name()).ReadAll(), std::move(hints)};
}

TCapturedOutput RunAndCapture(TVector<TString> args, int port, bool assumeYes = true) {
    return CaptureCommand([&] { return RunCommand(std::move(args), port, assumeYes); });
}

TString CommandOutput(TVector<TString> args, int port) {
    return RunAndCapture(std::move(args), port).Output;
}

void AssertDryRunRow(TStringBuf output, TStringBuf target, TStringBuf expected) {
    const auto pos = output.find(target);
    UNIT_ASSERT_C(pos != TStringBuf::npos, output);
    UNIT_ASSERT_C(output.SubStr(pos).Before('\n').Contains(expected), output);
}

class TMockServer {
public:
    TMaintenanceService Service;
    TDiscoveryService Discovery;
    int Port = 0;

    void Start() {
        grpc::ServerBuilder builder;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &Port);
        builder.RegisterService(&Service);
        builder.RegisterService(&Discovery);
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
        server.Service.ExpectedDropId = "-team's task";
        server.Service.ReturnedTaskId = server.Service.ExpectedDropId;
        server.Start();
        TTempFileHandle profile;
        const TString yaml = "profiles:\n  team=ops:\n    database: /Root/tenant\n";
        profile.Write(yaml.data(), yaml.size());
        TTempFileHandle tokenFile;
        tokenFile.Write("mock-token", 10);
        const TString endpoint = TStringBuilder() << "grpc://127.0.0.1:" << server.Port;
        // An explicitly empty database overrides the tenant in the profile.
        TVector<TString> args = {"./custom-server", "client", "-y", "--profile-file", profile.Name(),
            "-p", "team=ops", "-d", "", "-e" + endpoint, "--token-file", tokenFile.Name(), "--no-discovery",
            "admin", "node", "cordon", "42"};
        TVector<char*> argv;
        for (auto& arg : args) {
            argv.push_back(arg.Detach());
        }
        argv.push_back(nullptr);
        TClientCommand::TConfig config(args.size(), argv.data());
        TClientCommandTree root("custom-server");
        root.AddCommand(std::make_unique<TEmbeddedYdbClientCommand>());
        const auto hint = CaptureCommand([&] { return root.Process(config); }).Hints;
        UNIT_ASSERT_STRING_CONTAINS(hint, "./custom-server client -p ");
        UNIT_ASSERT_STRING_CONTAINS(hint, " -e " + endpoint);
        UNIT_ASSERT(!hint.Contains("/Root/tenant"));
        UNIT_ASSERT_STRING_CONTAINS(hint, "--token-file " + TString(tokenFile.Name()));
        UNIT_ASSERT(!hint.Contains("mock-token"));
        UNIT_ASSERT_STRING_CONTAINS(hint, "--no-discovery admin cluster maintenance drop -- ");
#ifndef _win_
        UNIT_ASSERT_STRING_CONTAINS(hint, "-p 'team=ops'");
        UNIT_ASSERT_STRING_CONTAINS(hint, "-d ''");
        UNIT_ASSERT_STRING_CONTAINS(hint, R"('-team'\''s task')");
#endif
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"maintenance", "drop", "--", "-team's task"}, server.Port), EXIT_SUCCESS);
        UNIT_ASSERT(server.Service.Dropped);
    }

    Y_UNIT_TEST(NodeActionsHaveNoDeadlineAndOnlyDrainMentionsRestart) {
        TMockServer server;
        server.Start();
        for (const auto* action : {"drain", "cordon"}) {
            const auto result = RunAndCapture({"node", action, "42"}, server.Port);
            const TString id(server.Service.CreatedTask().task_options().task_uid());
            UNIT_ASSERT_STRING_CONTAINS(result.Hints, "maintenance drop " + id);
            UNIT_ASSERT_VALUES_EQUAL(result.Hints.Contains("may resume when node 42 restarts"), TStringBuf(action) == "drain");
            const auto output = CommandOutput({"maintenance", "get", id}, server.Port);
            UNIT_ASSERT_STRING_CONTAINS(output, "PERFORMED");
            UNIT_ASSERT_STRING_CONTAINS(output, " - ");
        }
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

    Y_UNIT_TEST(DrainWaitRejectsInvalidOrReplacedTasks) {
        for (const auto invalid : {EInvalidResponse::NoActions, EInvalidResponse::WrongAction, EInvalidResponse::UnknownStatus,
                 EInvalidResponse::WrongNode, EInvalidResponse::MissingScope, EInvalidResponse::RepeatedScope}) {
            TMockServer server;
            server.Service.Invalid = invalid;
            server.Start();
            UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"node", "drain", "42", "--wait"}, server.Port),
                yexception, "drain");
            UNIT_ASSERT_VALUES_EQUAL(server.Service.RefreshCalls.load(), 0);
        }
    }

    Y_UNIT_TEST(RenderUnknownActionAndDiskId) {
        TMockServer server;
        server.Service.Invalid = EInvalidResponse::UnknownAction;
        server.Start();
        const auto output = CommandOutput(
            {"maintenance", "lock", "host", "host-01", "host-02", "--duration", "1h", "--require-all"}, server.Port);
        UNIT_ASSERT_STRING_CONTAINS(output, "unknown");
        UNIT_ASSERT_STRING_CONTAINS(output, "pdisk-0-3");
    }

    Y_UNIT_TEST(MaintenanceTaskIdsAreGeneratedAndOnlyDrainCanWait) {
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
            UNIT_ASSERT_VALUES_EQUAL(command->Opts.GetOpts().FindLongOption("wait") != nullptr, TStringBuf(name) == "drain");
        }
        auto maintenance = NMaintenance::MakeMaintenanceCommand();
        auto* lock = maintenance->FindNextCommand("lock");
        for (const auto* name : {"host", "node", "pdisk"}) {
            auto* command = lock->FindNextCommand(name);
            command->PrepareOptions(config, false);
            const auto& opts = command->Opts.GetOpts();
            for (const auto* option : {"task-id", "wait", "wait-timeout", "independent"}) {
                UNIT_ASSERT(!opts.FindLongOption(option));
            }
            for (const auto* option : {"duration", "dry-run", "reason", "require-all", "priority", "availability-mode"}) {
                UNIT_ASSERT(opts.FindLongOption(option));
            }
            UNIT_ASSERT_VALUES_EQUAL(opts.FindLongOption("node-type") != nullptr, TStringBuf(name) == "host");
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
        auto* complete = maintenance->FindNextCommand("complete");
        complete->PrepareOptions(config, false);
        checkHostCompletion(complete->Opts.GetOpts().GetLongOption("host"));
        for (const auto* name : {"host", "node", "action-id"}) {
            UNIT_ASSERT(complete->Opts.GetOpts().GetLongOption(name).MultipleCompletionAllowed());
        }
    }

    Y_UNIT_TEST(RequireAllSharesOneGroup) {
        TMockServer server;
        server.Start();
        const auto output = CommandOutput(
            {"maintenance", "lock", "host", "host-01", "host-02", "--duration", "1h", "--require-all"}, server.Port);
        const auto request = server.Service.CreatedTask();
        const TString id(request.task_options().task_uid());
        UNIT_ASSERT(id.StartsWith("maint-"));
        UNIT_ASSERT_STRING_CONTAINS(output, id);
        UNIT_ASSERT(!request.task_options().dry_run());
        UNIT_ASSERT_VALUES_EQUAL(request.task_options().priority(), 0);
        UNIT_ASSERT_VALUES_EQUAL(int(request.task_options().availability_mode()), int(AVAILABILITY_MODE_STRONG));
        UNIT_ASSERT_VALUES_EQUAL(request.action_groups_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(request.action_groups(0).actions_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(request.action_groups(0).actions(1).lock_action().scope().host(), "host-02");
        UNIT_ASSERT_VALUES_EQUAL(request.action_groups(0).actions(1).lock_action().duration().seconds(), 3600);
    }

    Y_UNIT_TEST(DisksGetOneGroupPerPathByDefault) {
        TMockServer server;
        server.Start();
        const auto result = RunAndCapture(
            {"maintenance", "lock", "pdisk", "--host", "host-01", "--duration", "1h", "/dev/disk/a", "/dev/disk/b"},
            server.Port);
        const auto request = server.Service.CreatedTask();
        const TString id(request.task_options().task_uid());
        UNIT_ASSERT_STRING_CONTAINS(result.Hints, "complete " + id + " --action-id action-0-0");
        UNIT_ASSERT(!result.Hints.Contains("--host"));
        UNIT_ASSERT(!request.task_options().task_uid().empty());
        UNIT_ASSERT_VALUES_EQUAL(request.action_groups_size(), 2);
        for (const auto& group : request.action_groups()) {
            UNIT_ASSERT_VALUES_EQUAL(group.actions_size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(group.actions(0).lock_action().scope().pdisk().pdisk_location().host(), "host-01");
        }
        UNIT_ASSERT_VALUES_EQUAL(request.action_groups(1).actions(0).lock_action().scope().pdisk().pdisk_location().path(), "/dev/disk/b");
    }

    Y_UNIT_TEST(LockOptionsArePassedToTheService) {
        TMockServer server;
        server.Start();
        for (const auto& [mode, expected] : {std::pair{"strong", AVAILABILITY_MODE_STRONG},
                 std::pair{"weak", AVAILABILITY_MODE_WEAK}, std::pair{"smart", AVAILABILITY_MODE_SMART},
                 std::pair{"force", AVAILABILITY_MODE_FORCE}}) {
            const int priority = expected == AVAILABILITY_MODE_STRONG ? -100 : 100;
            const TString reason(128, 'x');
            UNIT_ASSERT_VALUES_EQUAL(RunCommand(
                {"maintenance", "lock", "node", "17", "--duration", "1h", "--priority", ToString(priority),
                 "--reason", reason, "--availability-mode", mode}, server.Port), EXIT_SUCCESS);
            const auto options = server.Service.CreatedTask().task_options();
            UNIT_ASSERT_VALUES_EQUAL(int(options.availability_mode()), int(expected));
            UNIT_ASSERT_VALUES_EQUAL(options.priority(), priority);
            UNIT_ASSERT_VALUES_EQUAL(options.description(), reason);
        }
    }

    Y_UNIT_TEST(NegativePriorityBeforeSingleNodeId) {
        TMockServer server;
        server.Start();
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "lock", "node", "--duration", "1h", "--priority", "-10", "42"}, server.Port), EXIT_SUCCESS);
        const auto request = server.Service.CreatedTask();
        UNIT_ASSERT_VALUES_EQUAL(request.task_options().priority(), -10);
        UNIT_ASSERT_VALUES_EQUAL(request.action_groups_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(request.action_groups(0).actions(0).lock_action().scope().node_id(), 42);
    }

    Y_UNIT_TEST(DryRunDoesNotAdvertiseARealPermission) {
        TMockServer server;
        server.Start();
        const auto [output, hints] = RunAndCapture(
            {"maintenance", "lock", "host", "host-01", "--duration", "30m", "--dry-run"}, server.Port, /* assumeYes */ false);
        const auto request = server.Service.CreatedTask();
        UNIT_ASSERT(request.task_options().dry_run());
        UNIT_ASSERT_STRING_CONTAINS(output, "Dry run");
        AssertDryRunRow(output, "host host-01", "WOULD BE GRANTED");
        UNIT_ASSERT(!output.Contains("PERFORMED"));
        UNIT_ASSERT(!output.Contains("ACTION ID"));
        UNIT_ASSERT(!hints.Contains("admin cluster maintenance"));
        UNIT_ASSERT(!output.Contains(request.task_options().task_uid()));
        UNIT_ASSERT(!output.Contains("action-0-0"));
        UNIT_ASSERT_VALUES_EQUAL(server.Service.RefreshCalls.load(), 0);
    }

    Y_UNIT_TEST(DecliningARealLockDoesNotSendTheRequest) {
        TMockServer server;
        server.Start();
        TTempFileHandle answer;
        answer.Write("no\n", 3);
        answer.Seek(0, sSet);
        TFile saved = Duplicate(stdin);
        Y_DEFER { Redirect(saved, 0); };
        Redirect(answer, 0);
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "lock", "node", "17", "--duration", "30m"}, server.Port, /* assumeYes */ false), EXIT_FAILURE);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.CreateCalls.load(), 0);
    }

    Y_UNIT_TEST(DryRunReportsEachDenialWithAvailableDetails) {
        TMockServer server;
        server.Service.Pending = true;
        server.Start();
        const auto [output, hints] = RunAndCapture(
            {"maintenance", "lock", "node", "17", "42", "--duration", "1h", "--dry-run"}, server.Port);
        for (const auto* node : {"node 17", "node 42"}) {
            AssertDryRunRow(output, node, "NOT GRANTED");
        }
        UNIT_ASSERT_VALUES_EQUAL(output.find("Details:"), output.rfind("Details:"));
        UNIT_ASSERT_STRING_CONTAINS(output, "Details:\n  node 17 [DISABLED_NODES_LIMIT_REACHED]\n  node 42: Too many unavailable nodes");
        UNIT_ASSERT(!hints.Contains("admin cluster maintenance"));
    }

    Y_UNIT_TEST(DryRunMatchesPartialResponseByTargetNotPosition) {
        TMockServer server;
        server.Service.OmitFirstDryRunGroup = true;
        server.Service.MultipleNodes = true;
        server.Start();
        const auto output = RunAndCapture({"maintenance", "lock", "host", "test-host", "second-host",
            "--node-type", "dynamic", "--duration", "1h", "--dry-run"}, server.Port, /* assumeYes */ false).Output;
        AssertDryRunRow(output, "node 42", "NOT GRANTED");
        AssertDryRunRow(output, "node 43", "WOULD BE GRANTED");
        UNIT_ASSERT_VALUES_EQUAL(server.Service.CreateCalls.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.GetCalls.load(), 0);
    }

    Y_UNIT_TEST(DryRunDoesNotLoseTargetsWhenNoPermissionIsReturned) {
        TMockServer server;
        server.Service.Invalid = EInvalidResponse::NoActions;
        server.Start();
        const auto [output, hints] = RunAndCapture({"maintenance", "lock", "pdisk", "--host", "host-01",
            "/dev/disk/a", "/dev/disk/b", "--require-all", "--duration", "1h", "--dry-run"}, server.Port, /* assumeYes */ false);
        AssertDryRunRow(output, "host-01:/dev/disk/a", "NOT GRANTED");
        AssertDryRunRow(output, "host-01:/dev/disk/b", "NOT GRANTED");
        UNIT_ASSERT(!hints.Contains("admin cluster maintenance"));
    }

    Y_UNIT_TEST(HostLockResolvesOnlyMatchingNodes) {
        TMockServer server;
        server.Service.MultipleNodes = true;
        server.Start();
        const auto output = CommandOutput(
            {"maintenance", "lock", "host", "test-host", "--node-type", "storage", "--duration", "1h"}, server.Port);
        UNIT_ASSERT_STRING_CONTAINS(output, "node 17");
        const auto storage = server.Service.CreatedTask();
        UNIT_ASSERT_VALUES_EQUAL(storage.action_groups_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(storage.action_groups(0).actions_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(storage.action_groups(0).actions(0).lock_action().scope().node_id(), 17);
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "lock", "host", "test-host", "second-host", "--node-type", "dynamic", "--duration", "1h"},
            server.Port), EXIT_SUCCESS);
        const auto dynamic = server.Service.CreatedTask();
        UNIT_ASSERT_UNEQUAL(storage.task_options().task_uid(), dynamic.task_options().task_uid());
        UNIT_ASSERT_VALUES_EQUAL(dynamic.action_groups_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(dynamic.action_groups(0).actions(0).lock_action().scope().node_id(), 42);
        UNIT_ASSERT_VALUES_EQUAL(dynamic.action_groups(1).actions(0).lock_action().scope().node_id(), 43);
    }

    Y_UNIT_TEST(NoPartialHostLockWhenOneHostHasNoMatchingNode) {
        TMockServer server;
        server.Service.MultipleNodes = true;
        server.Start();
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand(
            {"maintenance", "lock", "host", "test-host", "second-host", "--node-type", "storage", "--duration", "1h"},
            server.Port), TMisuseException, "No storage nodes found on host");
        UNIT_ASSERT_VALUES_EQUAL(server.Service.CreateCalls.load(), 0);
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

    Y_UNIT_TEST(CompleteDiskUsesTheFullActionIdFromTheServer) {
        TMockServer server;
        server.Start();
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "lock", "pdisk", "--host", "host-01", "--duration", "1h", "/dev/disk/a", "/dev/disk/b"},
            server.Port), EXIT_SUCCESS);
        const TString id(server.Service.CreatedTask().task_options().task_uid());
        UNIT_ASSERT_EXCEPTION(RunCommand({"maintenance", "complete", id, "--host", "host-01"}, server.Port),
            TMisuseException);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.CompletedActions().action_uids_size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "complete", id, "--action-id", "action-1-0"},
            server.Port), EXIT_SUCCESS);
        const auto request = server.Service.CompletedActions();
        UNIT_ASSERT_VALUES_EQUAL(request.action_uids_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(request.action_uids(0).task_uid(), id);
        UNIT_ASSERT_VALUES_EQUAL(request.action_uids(0).group_id(), "group-1");
        UNIT_ASSERT_VALUES_EQUAL(request.action_uids(0).action_id(), "action-1-0");
    }

    Y_UNIT_TEST(CompleteRequiresASelectorEvenWithOnePermission) {
        TMockServer server;
        server.Start();
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "lock", "node", "17", "--duration", "30m"}, server.Port), EXIT_SUCCESS);
        const TString id(server.Service.CreatedTask().task_options().task_uid());
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "complete", id}, server.Port),
            TMisuseException, "at least one of --host");
        UNIT_ASSERT_VALUES_EQUAL(server.Service.GetCalls.load(), 0);
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "complete", id, "--node", "17", "--action-id", "action-0-0"},
            server.Port), TMisuseException, "specified more than once");
        UNIT_ASSERT_VALUES_EQUAL(server.Service.CompletedActions().action_uids_size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"maintenance", "complete", id, "--node", "17"}, server.Port), EXIT_SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.CompletedActions().action_uids_size(), 1);
    }

    Y_UNIT_TEST(CompleteHintPlacesTheSelectorBeforeTheOptionTerminator) {
        TMockServer server;
        server.Start();
        const auto task = RunAndCapture({"maintenance", "get", "--", "-team"}, server.Port);
        UNIT_ASSERT_STRING_CONTAINS(task.Hints, "maintenance complete --host host-01 -- -team");
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "complete", "--host", "host-01", "--", "-team"}, server.Port), EXIT_SUCCESS);
        const auto completed = server.Service.CompletedActions();
        UNIT_ASSERT_VALUES_EQUAL(completed.action_uids_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(completed.action_uids(0).task_uid(), "-team");
    }

    Y_UNIT_TEST(DoNotSuggestOrReleaseLocksWithoutAValidPermission) {
        TMockServer server;
        server.Service.Invalid = EInvalidResponse::UnknownStatus;
        server.Start();
        const auto missingId = RunAndCapture({"maintenance", "get", "task-a"}, server.Port);
        UNIT_ASSERT_STRING_CONTAINS(missingId.Output, "PERFORMED");
        UNIT_ASSERT(!missingId.Hints.Contains("maintenance complete"));
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "complete", "task-a", "--host", "host-01"},
            server.Port), TMisuseException, "No granted permission");
        const auto missingStatus = RunAndCapture(
            {"maintenance", "lock", "host", "host-01", "--duration", "1h"}, server.Port);
        UNIT_ASSERT(!missingStatus.Hints.Contains("maintenance complete"));
        UNIT_ASSERT_VALUES_EQUAL(server.Service.CompletedActions().action_uids_size(), 0);
    }

    Y_UNIT_TEST(AmbiguousScopeRequiresAnExplicitActionId) {
        TMockServer server;
        server.Service.Invalid = EInvalidResponse::RepeatedScope;
        server.Start();
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "lock", "host", "host-01", "--duration", "1h"}, server.Port), EXIT_SUCCESS);
        const TString id(server.Service.CreatedTask().task_options().task_uid());
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "complete", id, "--host", "host-01"}, server.Port),
            TMisuseException, "Ambiguous target");
        UNIT_ASSERT_VALUES_EQUAL(server.Service.CompletedActions().action_uids_size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "complete", id, "--action-id", "other-action"}, server.Port), EXIT_SUCCESS);
        const auto request = server.Service.CompletedActions();
        UNIT_ASSERT_VALUES_EQUAL(request.action_uids_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(request.action_uids(0).action_id(), "other-action");
    }

    Y_UNIT_TEST(CompleteNeverReleasesAPermissionFromAnotherTask) {
        TMockServer server;
        server.Service.Invalid = EInvalidResponse::ForeignTask;
        server.Start();
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "lock", "node", "17", "--duration", "30m"}, server.Port), EXIT_SUCCESS);
        const TString id(server.Service.CreatedTask().task_options().task_uid());
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "complete", id, "--node", "17"}, server.Port),
            yexception, "does not belong to task");
        UNIT_ASSERT_VALUES_EQUAL(server.Service.CompletedActions().action_uids_size(), 0);
    }

    Y_UNIT_TEST(CompleteOnlyReleasesSelectedGrantedHosts) {
        TMockServer server;
        server.Service.SecondPending = true;
        server.Start();
        const auto [output, hints] = RunAndCapture(
            {"maintenance", "lock", "host", "host-01", "host-02", "host-03", "--duration", "1h"}, server.Port);
        UNIT_ASSERT_STRING_CONTAINS(output, "PERFORMED");
        UNIT_ASSERT_STRING_CONTAINS(output, "PENDING");
        const auto task = server.Service.CreatedTask();
        const TString id(task.task_options().task_uid());
        UNIT_ASSERT_STRING_CONTAINS(hints, "ydb admin cluster maintenance complete " + id + " --host host-01");
        UNIT_ASSERT_STRING_CONTAINS(hints, "ydb admin cluster maintenance refresh " + id);
        UNIT_ASSERT_STRING_CONTAINS(hints, "ydb admin cluster maintenance drop " + id);
        UNIT_ASSERT(!hints.Contains("--host host-02"));
        UNIT_ASSERT_VALUES_EQUAL(task.action_groups_size(), 3);
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand(
            {"maintenance", "complete", id, "--host", "host-01", "--host", "host-02"}, server.Port),
            TMisuseException, "No granted permission");
        UNIT_ASSERT_VALUES_EQUAL(server.Service.CompletedActions().action_uids_size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "complete", id, "--host", "host-01", "--host", "host-03"}, server.Port), EXIT_SUCCESS);
        const auto request = server.Service.CompletedActions();
        UNIT_ASSERT_VALUES_EQUAL(request.action_uids_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(request.action_uids(0).action_id(), "action-0-0");
        UNIT_ASSERT_VALUES_EQUAL(request.action_uids(1).action_id(), "action-2-0");
        UNIT_ASSERT_VALUES_EQUAL(server.Service.RefreshCalls.load(), 0);
        UNIT_ASSERT(!server.Service.Dropped);
    }

    Y_UNIT_TEST(CompleteDoesNotConfuseNodeLocksWithHostLocks) {
        TMockServer server;
        server.Service.MultipleNodes = true;
        server.Start();
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "lock", "host", "test-host", "second-host", "--node-type", "dynamic", "--duration", "1h"},
            server.Port), EXIT_SUCCESS);
        const TString id(server.Service.CreatedTask().task_options().task_uid());
        UNIT_ASSERT_EXCEPTION(RunCommand({"maintenance", "complete", id, "--host", "test-host"}, server.Port),
            TMisuseException);
        UNIT_ASSERT_EXCEPTION(RunCommand({"maintenance", "complete", id, "--node", "17"}, server.Port),
            TMisuseException);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.CompletedActions().action_uids_size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(RunCommand(
            {"maintenance", "complete", id, "--node", "42", "--node", "43"}, server.Port), EXIT_SUCCESS);
        const auto request = server.Service.CompletedActions();
        UNIT_ASSERT_VALUES_EQUAL(request.action_uids_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(request.action_uids(0).action_id(), "action-0-0");
        UNIT_ASSERT_VALUES_EQUAL(request.action_uids(1).action_id(), "action-1-0");
    }

    Y_UNIT_TEST(ListResolvesCurrentUserAndShowsEachTask) {
        TMockServer server;
        server.Start();
        const auto output = CommandOutput({"maintenance", "list"}, server.Port);
        UNIT_ASSERT_VALUES_EQUAL(server.Discovery.Calls.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.ListedUser(), "me@builtin");
        UNIT_ASSERT_VALUES_EQUAL(server.Service.GetCalls.load(), 2);
        for (const auto* value : {"task-a", "host host-01", "PERFORMED", "2100-01-01 00:00:00", "task-b", "node 42", "PENDING"}) {
            UNIT_ASSERT_STRING_CONTAINS(output, value);
        }
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"maintenance", "list", "--user", "ops"}, server.Port), EXIT_SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(server.Discovery.Calls.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.ListedUser(), "ops");
        UNIT_ASSERT_VALUES_EQUAL(server.Service.GetCalls.load(), 4);
    }

    Y_UNIT_TEST(EmptyCurrentUserMustNotListEveryonesTasks) {
        TMockServer server;
        server.Discovery.User.clear();
        server.Start();
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "list"}, server.Port), yexception, "--user SID");
        UNIT_ASSERT_VALUES_EQUAL(server.Service.ListCalls.load(), 0);
    }

    Y_UNIT_TEST(EmptyCurrentUserMustNotChangeTabletPlacement) {
        TMockServer server;
        server.Discovery.User.clear();
        server.Start();
        for (const auto* action : {"drain", "cordon"}) {
            UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"node", action, "42"}, server.Port), yexception, "current user SID");
        }
        UNIT_ASSERT_VALUES_EQUAL(server.Discovery.Calls.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.CreateCalls.load(), 0);
    }

    Y_UNIT_TEST(WhoAmIErrorKeepsServerMessageAndSuggestsRootDomain) {
        TMockServer server;
        server.Discovery.RequireDatabase = true;
        server.Start();
        const auto hints = [&](TVector<TString> args, const TString& database = {}) {
            return CaptureCommand([&] {
                UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand(std::move(args), server.Port, true, database), yexception,
                    "Requests without specified database are not allowed");
                return EXIT_SUCCESS;
            }).Hints;
        };
        const auto list = hints({"maintenance", "list"});
        UNIT_ASSERT_STRING_CONTAINS(list, "-d <root-domain>");
        UNIT_ASSERT_STRING_CONTAINS(list, "list --user SID");
        const auto drain = hints({"node", "drain", "42"});
        UNIT_ASSERT_STRING_CONTAINS(drain, "-d <root-domain>");
        UNIT_ASSERT(!drain.Contains("--user"));
        UNIT_ASSERT(!hints({"maintenance", "list"}, "/Root").Contains("-d <root-domain>"));
        UNIT_ASSERT_VALUES_EQUAL(server.Service.ListCalls.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.CreateCalls.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"maintenance", "list", "--user", "ops"}, server.Port), EXIT_SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(server.Discovery.Calls.load(), 3);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.ListedUser(), "ops");
    }

    Y_UNIT_TEST(GetOnlyReadsAndRefreshRetriesPendingActions) {
        TMockServer server;
        server.Service.Pending = true;
        server.Start();
        const auto output = CommandOutput({"maintenance", "lock", "node", "17", "--duration", "1h"}, server.Port);
        UNIT_ASSERT_STRING_CONTAINS(output, "PENDING");
        const TString id(server.Service.CreatedTask().task_options().task_uid());
        UNIT_ASSERT_VALUES_EQUAL(server.Service.GetCalls.load(), 0);
        const auto details = RunAndCapture({"maintenance", "get", id}, server.Port);
        UNIT_ASSERT_STRING_CONTAINS(details.Output, "PENDING");
        UNIT_ASSERT_STRING_CONTAINS(details.Output, "Details:");
        UNIT_ASSERT_STRING_CONTAINS(details.Output, "node 17 [DISABLED_NODES_LIMIT_REACHED]: Too many unavailable nodes");
        UNIT_ASSERT_STRING_CONTAINS(details.Hints, "maintenance refresh " + id);
        UNIT_ASSERT_STRING_CONTAINS(details.Hints, "maintenance drop " + id);
        UNIT_ASSERT(!details.Hints.Contains("maintenance complete"));
        UNIT_ASSERT_VALUES_EQUAL(server.Service.RefreshCalls.load(), 0);
        const auto refreshed = RunAndCapture({"maintenance", "refresh", id}, server.Port);
        UNIT_ASSERT_STRING_CONTAINS(refreshed.Output, "PERFORMED");
        UNIT_ASSERT_STRING_CONTAINS(refreshed.Output, "DEADLINE (UTC)");
        UNIT_ASSERT_STRING_CONTAINS(refreshed.Output, "2100-01-01 00:00:00");
        UNIT_ASSERT(!refreshed.Output.Contains(".123"));
        UNIT_ASSERT_STRING_CONTAINS(refreshed.Hints, "maintenance complete " + id + " --node 17");
        UNIT_ASSERT_STRING_CONTAINS(refreshed.Hints, "maintenance drop " + id);
        UNIT_ASSERT(!refreshed.Hints.Contains("maintenance refresh"));
        UNIT_ASSERT_VALUES_EQUAL(server.Service.RefreshCalls.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.GetCalls.load(), 1);
    }

    Y_UNIT_TEST(DropNeedsNoResourceSelector) {
        TMockServer server;
        server.Start();
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"maintenance", "drop", "work"}, server.Port), EXIT_SUCCESS);
        UNIT_ASSERT(server.Service.Dropped);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.GetCalls.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.CompletedActions().action_uids_size(), 0);
    }

    Y_UNIT_TEST(RequiresTaskIdInCreationResponse) {
        TMockServer server;
        server.Service.EmptyUid = true;
        server.Start();
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"node", "cordon", "42"}, server.Port), yexception, "no task ID");
    }

    Y_UNIT_TEST(UnconfirmedCreateSuggestsCheckingTheGeneratedId) {
        TMockServer server;
        server.Service.FailCreate = true;
        server.Start();
        const auto hints = CaptureCommand([&] {
            UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand(
                {"maintenance", "lock", "node", "17", "--duration", "1h"}, server.Port), yexception, "CMS unavailable");
            return EXIT_SUCCESS;
        }).Hints;
        const TString id(server.Service.CreatedTask().task_options().task_uid());
        UNIT_ASSERT(id.StartsWith("maint-"));
        UNIT_ASSERT_STRING_CONTAINS(hints, "maintenance get " + id);
        UNIT_ASSERT(!hints.Contains("maintenance complete"));
    }

    Y_UNIT_TEST(CompleteRejectsUnknownAndFailedActions) {
        for (const bool omit : {true, false}) {
            TMockServer server;
            server.Service.FailCompletion = true;
            server.Service.OmitCompletion = omit;
            server.Start();
            UNIT_ASSERT_VALUES_EQUAL(RunCommand(
                {"maintenance", "lock", "host", "host-01", "--duration", "1h"}, server.Port), EXIT_SUCCESS);
            const TString id(server.Service.CreatedTask().task_options().task_uid());
            UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "complete", id, "--action-id", "missing"},
                server.Port), TMisuseException, "No granted permission");
            UNIT_ASSERT_VALUES_EQUAL(server.Service.CompletedActions().action_uids_size(), 0);
            UNIT_ASSERT_VALUES_EQUAL(RunCommand({"maintenance", "complete", id, "--action-id", "action-0-0"},
                server.Port), EXIT_FAILURE);
        }
    }

    Y_UNIT_TEST(NodeListCombinesHostAndTypeFilters) {
        TMockServer server;
        server.Service.MultipleNodes = true;
        server.Start();
        const auto storage = CommandOutput({"node", "list", "--type", "storage"}, server.Port);
        UNIT_ASSERT_STRING_CONTAINS(storage, "17");
        UNIT_ASSERT(!storage.Contains("42"));
        UNIT_ASSERT(!storage.Contains("43"));
        UNIT_ASSERT(!storage.Contains("third-host"));
        const auto dynamic = CommandOutput({"node", "list", "--host", "test-host", "--type", "dynamic"}, server.Port);
        UNIT_ASSERT_STRING_CONTAINS(dynamic, "42");
        UNIT_ASSERT(!dynamic.Contains("17"));
        UNIT_ASSERT(!dynamic.Contains("second-host"));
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
        for (const auto& [pending, omitRetryAfter] : {std::pair{true, false}, std::pair{true, true}, std::pair{false, false}}) {
            TMockServer server;
            server.Service.Pending = pending;
            server.Service.OmitRetryAfter = omitRetryAfter;
            server.Service.InProgress = !pending;
            server.Start();
            UNIT_ASSERT_VALUES_EQUAL(RunCommand({"node", "drain", "42", "--wait"}, server.Port), EXIT_SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(server.Service.GetCalls.load(), 2);
            UNIT_ASSERT_VALUES_EQUAL(server.Service.RefreshCalls.load(), pending ? 1 : 0);
        }
    }

    Y_UNIT_TEST(RejectInvalidValuesBeforeContactingService) {
        for (const auto* id : {"", "0", "17x", "4294967296"}) {
            UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"node", "get", id}), TMisuseException, "positive numeric");
        }
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"node", "drain"}), TMisuseException, "Specify NODE_ID");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "get", "bad\nid"}), TMisuseException, "control");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "get", "bad\x7fid"}), TMisuseException, "control");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "get", ""}), TMisuseException, "1 to 128");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "get", TString(129, 'x')}), TMisuseException, "1 to 128");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"node", "list", "--host", TString(256, 'x')}), TMisuseException, "255");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "lock", "host", "42", "--duration", "1h"}),
            TMisuseException, "numeric node IDs");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "lock", "node", "42", "042", "--duration", "1h"}),
            TMisuseException, "more than once");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "lock", "host", "host-01", "--duration", "0s"}),
            TMisuseException, "positive duration");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"maintenance", "lock", "host", "host-01", "--duration", "315576000001s"}),
            TMisuseException, "representable");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand(
            {"maintenance", "lock", "pdisk", "/" + TString(255, 'x'), "--host", "host-01", "--duration", "1h"}),
            TMisuseException, "255 bytes");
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

    Y_UNIT_TEST(InvalidOptionsAreRejectedBeforeTheRpc) {
        for (const auto* priority : {"-101", "101"}) {
            UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand(
                {"maintenance", "lock", "host", "host-01", "--duration", "1h", "--priority", priority}),
                TMisuseException, "--priority");
        }
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand(
            {"maintenance", "lock", "node", "17", "--duration", "1h", "--reason", TString(129, 'x')}),
            TMisuseException, "--reason");
        UNIT_ASSERT_EXCEPTION(RunCommand(
            {"maintenance", "lock", "node", "17", "--duration", "1h", "--availability-mode", "unknown"}), yexception);
        UNIT_ASSERT_EXCEPTION(RunCommand(
            {"maintenance", "lock", "host", "host-01", "--duration", "1h", "--node-type", "unknown"}), yexception);
        UNIT_ASSERT_EXCEPTION(RunCommand({"node", "list", "--type", "unknown"}), yexception);
        UNIT_ASSERT_EXCEPTION(RunCommand({"maintenance", "complete", "work", "--host", ""}), TMisuseException);
        UNIT_ASSERT_EXCEPTION(RunCommand({"maintenance", "complete", "work", "--node", "0"}), TMisuseException);
        UNIT_ASSERT_EXCEPTION(RunCommand(
            {"maintenance", "complete", "work", "--node", "42", "--node", "042"}), TMisuseException);
        UNIT_ASSERT_EXCEPTION(RunCommand(
            {"maintenance", "complete", "work", "--host", "one", "--host", "one"}), TMisuseException);
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            RunCommand({"node", "drain", "42", "--host", "test-host"}),
            TMisuseException, "not both");
    }
}

} // namespace NYdb::NConsoleClient
