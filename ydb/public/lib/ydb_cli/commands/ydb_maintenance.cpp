#include "ydb_maintenance.h"
#include "ydb_cluster.h"

#include <ydb/public/lib/ydb_cli/common/duration.h>
#include <ydb/public/lib/ydb_cli/common/pretty_table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_maintenance.h>

#include <library/cpp/getopt/small/completer.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/guid.h>
#include <util/string/ascii.h>
#include <util/string/cast.h>
#include <util/string/join.h>

#include <util/system/shellcommand.h>

#include <algorithm>
#include <set>
#include <string_view>

namespace NYdb::NConsoleClient::NMaintenance {
namespace {

using namespace NYdb::NMaintenance;

constexpr TDuration DefaultRequestTimeout = TDuration::Seconds(30);
constexpr TDuration PollInterval = TDuration::Seconds(1);

ui32 ParseNodeId(TStringBuf value) {
    ui32 id = 0;
    if (value.empty() || !std::all_of(value.begin(), value.end(), [](char ch) { return IsAsciiDigit(ch); })
        || !TryFromString(value, id) || !id) {
        throw TMisuseException() << "Expected a positive numeric node ID, got " << TString(value).Quote() << ".";
    }
    return id;
}

void ValidateId(TStringBuf id, TStringBuf description) {
    if (id.empty() || id.size() > 128 || std::any_of(id.begin(), id.end(), [](unsigned char ch) {
        return ch < 0x20 || ch == 0x7f;
    })) {
        throw TMisuseException() << description << " must be 1 to 128 bytes and contain no control characters.";
    }
}

void ValidateHost(TStringBuf host) {
    if (host.empty() || host.size() > 255) {
        throw TMisuseException() << "A host name must be 1 to 255 bytes long.";
    }
}

TDuration ParsePositiveDuration(TStringBuf value, TStringBuf option) {
    const auto duration = ParseDuration(value);
    if (!duration || duration.Seconds() > 315576000000ULL) {
        throw TMisuseException() << option << " requires a positive duration representable by the service.";
    }
    return duration;
}

template <typename TResult>
TResult Check(NThreading::TFuture<TResult> future) {
    auto result = future.ExtractValueSync();
    NStatusHelpers::ThrowOnErrorOrPrintIssues(result);
    return result;
}

TString ShellQuoteCommandArgument(TStringBuf argument) {
    constexpr TStringBuf safe = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-._/:";
    if (!argument.empty() && argument.find_first_not_of(safe) == TStringBuf::npos) {
        return TString(argument);
    }
#ifdef _win_
    TString quoted;
    ShellQuoteArg(quoted, argument);
    return quoted;
#else
    TStringBuilder quoted;
    quoted << "'";
    for (char c : argument) {
        if (c == '\'') {
            quoted << "'\\''";
        } else {
            quoted << c;
        }
    }
    quoted << "'";
    return quoted;
#endif
}

TString TaskCommand(const TClientCommand::TConfig& config, TStringBuf command, TStringBuf taskId) {
    TStringBuilder hint;
    hint << ShellQuoteCommandArgument(config.InitialArgV[0]);
    if (config.IsEmbeddedClient) {
        hint << " client";
    }
    for (const auto& arg : *config.ConnectionHintArgs) {
        hint << ' ' << ShellQuoteCommandArgument(arg);
    }
    hint << " admin cluster maintenance " << command;
    if (taskId.StartsWith('-')) {
        hint << " --";
    }
    hint << ' ' << ShellQuoteCommandArgument(taskId);
    return hint;
}

TMaintenanceTaskResult CreateTask(TMaintenanceClient& client, const TString& taskId,
    const std::vector<TActionGroup>& groups, TDuration timeout, const TClientCommand::TConfig& config)
{
    TMaintenanceTaskOptions options;
    options.TaskUid = taskId;
    auto result = client.CreateMaintenanceTask(options, groups,
        TCreateMaintenanceTaskSettings().ClientTimeout(timeout)).ExtractValueSync();
    if (!result.IsSuccess() || result.GetTaskUid().empty()) {
        Cerr << "Task creation was not confirmed. To inspect the task ID, run: "
             << TaskCommand(config, "get", taskId) << Endl;
    }
    NStatusHelpers::ThrowOnErrorOrPrintIssues(result);
    if (result.GetTaskUid().empty()) {
        throw yexception() << "Maintenance service returned no task ID.";
    }
    return result;
}

TMaintenanceTaskResult GetTask(TMaintenanceClient& client, const TString& taskId, TDuration timeout) {
    return Check(client.GetMaintenanceTask(taskId, TGetMaintenanceTaskSettings().ClientTimeout(timeout)));
}

TMaintenanceTaskResult RefreshTask(TMaintenanceClient& client, const TString& taskId, TDuration timeout) {
    return Check(client.RefreshMaintenanceTask(taskId, TRefreshMaintenanceTaskSettings().ClientTimeout(timeout)));
}

using TGroups = std::vector<TActionGroupStates>;

TString ScopeLabel(const TActionScope& scope) {
    if (const auto* node = std::get_if<ui32>(&scope)) {
        return TStringBuilder() << "node " << *node;
    }
    if (const auto* host = std::get_if<std::string>(&scope)) {
        return TStringBuilder() << "host " << *host;
    }
    if (const auto* location = std::get_if<TPDiskLocation>(&scope)) {
        return TStringBuilder() << location->Host << ":" << location->Path;
    }
    if (const auto* id = std::get_if<TPDiskId>(&scope)) {
        return TStringBuilder() << "pdisk-" << id->NodeId << "-" << id->PDiskId;
    }
    return "-";
}

TStringBuf ActionName(EActionType type) {
    switch (type) {
        case EActionType::Lock: return "lock";
        case EActionType::Drain: return "drain";
        case EActionType::Cordon: return "cordon";
        case EActionType::Unknown: return "unknown";
    }
    Y_UNREACHABLE();
}

void PrintTask(TStringBuf taskId, const TGroups& groups) {
    TPrettyTable table({"ACTION ID", "ACTION", "TARGET", "STATE", "DEADLINE", "REASON", "DETAILS"},
        TPrettyTableConfig().WithoutRowDelimiters());
    for (const auto& group : groups) {
        for (const auto& state : group) {
            auto& row = table.AddRow();
            row.Column(0, state.ActionUid.ActionId.empty() ? "-" : state.ActionUid.ActionId);
            row.Column(1, ActionName(state.Action.Type)).Column(2, ScopeLabel(state.Action.Scope));
            row.Column(3, ToString(state.Status));
            if (state.Deadline) {
                row.Column(4, ToString(*state.Deadline));
            }
            if (state.Reason != EActionReason::UNSPECIFIED && state.Reason != EActionReason::OK) {
                row.Column(5, ToString(state.Reason));
            }
            row.Column(6, state.Details);
        }
    }
    Cout << "Task: " << taskId << Endl << table;
}

using TLockTarget = std::variant<ui32, std::string_view, std::pair<std::string_view, std::string_view>>;

TLockTarget LockTarget(const TActionScope& scope) {
    if (const auto* node = std::get_if<ui32>(&scope)) {
        return *node;
    }
    if (const auto* host = std::get_if<std::string>(&scope)) {
        return std::string_view(*host);
    }
    if (const auto* disk = std::get_if<TPDiskLocation>(&scope)) {
        return std::pair<std::string_view, std::string_view>{disk->Host, disk->Path};
    }
    throw yexception() << "Unexpected lock target in maintenance task.";
}

bool LocksGranted(const TMaintenanceTaskResult& task, TStringBuf taskId, std::optional<TInstant> created,
    const TVector<TActionScope>& targets, TDuration duration)
{
    if (TStringBuf(task.GetTaskUid()) != taskId || (created && task.GetCreateTime() != created)) {
        throw yexception() << "Maintenance task " << taskId << " has been replaced.";
    }
    // CMS can return pending and granted actions in a different order.
    std::set<TLockTarget> missing;
    for (const auto& target : targets) {
        missing.insert(LockTarget(target));
    }
    bool pending = false;
    for (const auto& group : task.GetActionGroupStates()) {
        for (const auto& state : group) {
            if (state.Action.Type != EActionType::Lock || state.Action.Duration != duration ||
                !missing.erase(LockTarget(state.Action.Scope))) {
                throw yexception() << "Unexpected lock action in task " << taskId;
            }
            if (state.Status == EActionStatus::PENDING) {
                pending = true;
            } else if (state.Status != EActionStatus::PERFORMED || state.ActionUid.ActionId.empty()) {
                throw yexception() << "Could not determine permission status for task " << taskId;
            } else if (state.Deadline && *state.Deadline <= TInstant::Now()) {
                throw yexception() << "Permission " << state.ActionUid.ActionId << " in task " << taskId << " has expired.";
            }
        }
    }
    if (!missing.empty()) {
        throw yexception() << "Missing requested lock actions in task " << taskId;
    }
    return !pending;
}

TDuration RetryDelay(const TMaintenanceTaskResult& result) {
    if (auto retryAfter = result.GetRetryAfter()) {
        return Max(PollInterval, *retryAfter - TInstant::Now());
    }
    return PollInterval;
}

class TMaintenanceCommand : public TYdbSimpleCommand {
public:
    TMaintenanceCommand(const TString& name, const TString& description, bool readOnly = false)
        : TYdbSimpleCommand(name, {}, description)
        , ReadOnly(readOnly)
    {}

    void Config(TConfig& config) override {
        TYdbSimpleCommand::Config(config);
        config.AllowEmptyDatabase = true;
    }

    void Validate(TConfig& config) override {
        TYdbSimpleCommand::Validate(config);
        NCluster::ValidateClusterDatabase(config);
    }

    bool Prompt(TConfig& config) override {
        return ReadOnly || TYdbSimpleCommand::Prompt(config);
    }

protected:
    TDuration RequestTimeout() const {
        return ClientTimeout ? ParseDurationMilliseconds(ClientTimeout) : DefaultRequestTimeout;
    }

private:
    const bool ReadOnly;
};

TString NewTaskId() {
    return TStringBuilder() << "maint-" << CreateGuidAsString();
}

enum class ELockScope { Host, Node, PDisk };

class TLockCommand : public TMaintenanceCommand {
public:
    TLockCommand(const TString& name, const TString& description, ELockScope scope)
        : TMaintenanceCommand(name, description)
        , Scope(scope)
    {}

    void Config(TConfig& config) override {
        TMaintenanceCommand::Config(config);
        config.ConnectionHintArgs.emplace();
        config.Opts->AddLongOption("task-id", "Unique maintenance task ID. Generated by default.")
            .RequiredArgument("ID").StoreResult(&TaskId);
        config.SetFreeArgsMin(1);
        switch (Scope) {
            case ELockScope::Host:
                SetFreeArgTitle(0, "HOST...", "One or more host names");
                config.Opts->GetOpts().GetFreeArgSpec(0).Completer(NLastGetopt::NComp::Host());
                config.Opts->GetOpts().GetTrailingArgSpec()
                    .CompletionArgHelp("Host name").Completer(NLastGetopt::NComp::Host());
                break;
            case ELockScope::Node:
                SetFreeArgTitle(0, "NODE_ID...", "One or more numeric node IDs");
                config.Opts->GetOpts().GetTrailingArgSpec().CompletionArgHelp("Numeric node ID");
                break;
            case ELockScope::PDisk:
                SetFreeArgTitle(0, "PATH...", "One or more absolute disk paths on the host");
                config.Opts->GetOpts().GetTrailingArgSpec().CompletionArgHelp("Absolute disk path on the host");
                config.Opts->AddLongOption("host", "Host where the physical disks are located")
                    .Required().RequiredArgument("HOST").StoreResult(&Host)
                    .CompletionArgHelp("Host name").Completer(NLastGetopt::NComp::Host());
                break;
        }
        config.Opts->AddLongOption("duration", "How long maintenance work will take, for example 30m or 1h")
            .Required().RequiredArgument("TIME").StoreResult(&DurationText)
            .CompletionArgHelp("Duration (e.g. 30m or 1h)");
        config.Opts->AddLongOption("independent", "Allow separate grants within one task. "
            "By default all targets must be granted together (requires composite action support for multiple targets).")
            .StoreTrue(&Independent);
        config.Opts->AddLongOption("wait", "Retry until the maintenance permissions are granted")
            .StoreTrue(&Wait);
        config.Opts->AddLongOption("wait-timeout", "Maximum time to wait for permission with --wait, for example 10m")
            .RequiredArgument("TIME").StoreResult(&WaitTimeoutText)
            .CompletionArgHelp("Maximum wait time (e.g. 10m)");
    }

    void Parse(TConfig& config) override {
        if (config.ParseResult->Has("task-id")) {
            ValidateId(TaskId, "Task ID");
        } else {
            TaskId = NewTaskId();
        }
        Duration = ParsePositiveDuration(DurationText, "--duration");
        const auto args = config.ParseResult->GetFreeArgs();
        if (config.ParseResult->Has("wait-timeout")) {
            if (!Wait) {
                throw TMisuseException() << "--wait-timeout requires --wait.";
            }
            WaitTimeout = ParsePositiveDuration(WaitTimeoutText, "--wait-timeout");
        }
        if (Wait && Independent && args.size() > 1) {
            throw TMisuseException() << "--wait and --independent cannot be used together for multiple targets.";
        }
        if (Scope == ELockScope::PDisk) {
            ValidateHost(Host);
        }

        THashSet<TString> seen;
        for (const auto& arg : args) {
            TActionScope target;
            TString key = arg;
            switch (Scope) {
                case ELockScope::Host: {
                    ValidateHost(arg);
                    ui32 nodeId = 0;
                    if (TryFromString(arg, nodeId)) {
                        throw TMisuseException() << "Use 'maintenance lock node' for numeric node IDs.";
                    }
                    target = std::string(arg);
                    break;
                }
                case ELockScope::Node:
                    target = ParseNodeId(arg);
                    key = ToString(std::get<ui32>(target));
                    break;
                case ELockScope::PDisk: {
                    // CMS also understands pdisk IDs in its legacy name syntax. This CLI
                    // accepts paths only, so the server always resolves them on --host.
                    if (!arg.StartsWith('/') || arg.size() > 255) {
                        throw TMisuseException() << "Expected an absolute physical disk path of at most 255 bytes.";
                    }
                    target = TPDiskLocation{std::string(Host), std::string(arg)};
                    break;
                }
            }
            if (!seen.insert(key).second) {
                throw TMisuseException() << "Target " << arg.Quote() << " was specified more than once.";
            }
            Targets.push_back(std::move(target));
        }
    }

    int Run(TConfig& config) override {
        const TDuration timeout = RequestTimeout();
        auto driver = CreateDriver(config);
        TMaintenanceClient client(driver);
        std::vector<TActionGroup> groups(Independent ? Targets.size() : 1);
        for (size_t i = 0; i < Targets.size(); ++i) {
            groups[Independent ? i : 0].push_back({EActionType::Lock, Targets[i], Duration});
        }
        auto result = CreateTask(client, TaskId, groups, timeout, config);
        const TString actualTaskId(result.GetTaskUid());
        const auto created = result.GetCreateTime();
        if (Wait && !LocksGranted(result, TaskId, created, Targets, Duration)) {
            Cerr << "Waiting for permission from task " << actualTaskId.Quote() << ". To cancel the task, run: "
                 << TaskCommand(config, "drop", actualTaskId) << Endl;
            const auto deadline = WaitTimeout ? TInstant::Now() + WaitTimeout : TInstant::Max();
            do {
                Sleep(Min(RetryDelay(result), deadline - TInstant::Now()));
                const auto remaining = deadline - TInstant::Now();
                if (!remaining) {
                    PrintTask(actualTaskId, result.GetActionGroupStates());
                    Cerr << "Timed out waiting for permission. The maintenance task was not removed." << Endl;
                    return EXIT_FAILURE;
                }
                result = RefreshTask(client, actualTaskId, Min(timeout, remaining));
            } while (!LocksGranted(result, TaskId, created, Targets, Duration));
        }
        PrintTask(actualTaskId, result.GetActionGroupStates());
        return EXIT_SUCCESS;
    }

private:
    const ELockScope Scope;
    TString TaskId;
    TString Host;
    TString DurationText;
    TString WaitTimeoutText;
    TDuration Duration;
    TDuration WaitTimeout;
    bool Independent = false;
    bool Wait = false;
    TVector<TActionScope> Targets;
};

class TLockTree : public TClientCommandTree {
public:
    TLockTree()
        : TClientCommandTree("lock", {}, "Request permission to perform maintenance")
    {
        AddCommand(std::make_unique<TLockCommand>("host", "Request permission to maintain hosts", ELockScope::Host));
        AddCommand(std::make_unique<TLockCommand>("node", "Request permission to maintain nodes", ELockScope::Node));
        AddCommand(std::make_unique<TLockCommand>("pdisk", "Request permission to maintain physical disks", ELockScope::PDisk));
    }
};

class TListTasksCommand : public TMaintenanceCommand {
public:
    TListTasksCommand()
        : TMaintenanceCommand("list", "List maintenance task IDs", true)
    {}

    void Config(TConfig& config) override {
        TMaintenanceCommand::Config(config);
        config.SetFreeArgsNum(0);
        config.Opts->AddLongOption("user", "Show only tasks created by this user")
            .RequiredArgument("SID").StoreResult(&User)
            .CompletionArgHelp("YDB user SID")
            // A SID is free-form, but completing local files would be misleading.
            .Completer(NLastGetopt::NComp::Choice({}));
    }

    void Parse(TConfig& config) override {
        if (config.ParseResult->Has("user") && User.empty()) {
            throw TMisuseException() << "--user must not be empty.";
        }
    }

    int Run(TConfig& config) override {
        TListMaintenanceTasksSettings settings;
        settings.ClientTimeout(RequestTimeout());
        if (!User.empty()) {
            settings.User(std::string(User));
        }
        auto driver = CreateDriver(config);
        TMaintenanceClient client(driver);
        const auto tasks = Check(client.ListMaintenanceTasks(settings));
        for (const auto& id : tasks.GetTaskUids()) {
            Cout << id << Endl;
        }
        return EXIT_SUCCESS;
    }

private:
    TString User;
};

enum class ETaskCommand { Get, Refresh, Complete, Drop };

class TTaskCommand : public TMaintenanceCommand {
public:
    TTaskCommand(const TString& name, const TString& description, ETaskCommand command)
        : TMaintenanceCommand(name, description, command == ETaskCommand::Get)
        , Command(command)
    {}

    void Config(TConfig& config) override {
        TMaintenanceCommand::Config(config);
        config.SetFreeArgsNum(1);
        SetFreeArgTitle(0, "TASK", "Maintenance task ID");
        if (Command == ETaskCommand::Complete) {
            config.Opts->AddLongOption("action-id", "ID of a granted permission from 'get' or 'refresh'. Can be repeated.")
                .Required().RequiredArgument("ID").AppendTo(&ActionIds);
        }
    }

    void Parse(TConfig& config) override {
        TaskId = config.ParseResult->GetFreeArgs().at(0);
        ValidateId(TaskId, "Task ID");
        THashSet<TString> seen;
        for (const auto& id : ActionIds) {
            ValidateId(id, "Action ID");
            if (!seen.insert(id).second) {
                throw TMisuseException() << "Action ID " << id.Quote() << " was specified more than once.";
            }
        }
    }

    int Run(TConfig& config) override {
        const auto timeout = RequestTimeout();
        auto driver = CreateDriver(config);
        TMaintenanceClient client(driver);
        switch (Command) {
            case ETaskCommand::Get:
                PrintTask(TaskId, GetTask(client, TaskId, timeout).GetActionGroupStates());
                return EXIT_SUCCESS;
            case ETaskCommand::Refresh: {
                auto result = RefreshTask(client, TaskId, timeout);
                // Only Get reports actual Hive drain progress, not the CMS permission.
                if (std::ranges::any_of(result.GetActionGroupStates(), [](const auto& group) {
                        return std::ranges::any_of(group, [](const auto& state) {
                            return state.Action.Type == EActionType::Drain;
                        });
                    })) {
                    result = GetTask(client, TaskId, timeout);
                }
                PrintTask(TaskId, result.GetActionGroupStates());
                return EXIT_SUCCESS;
            }
            case ETaskCommand::Complete:
                return Complete(client, timeout);
            case ETaskCommand::Drop:
                Check(client.DropMaintenanceTask(TaskId, TDropMaintenanceTaskSettings().ClientTimeout(timeout)));
                return EXIT_SUCCESS;
        }
        return EXIT_FAILURE;
    }

private:
    int Complete(TMaintenanceClient& client, TDuration timeout) const {
        const auto current = GetTask(client, TaskId, timeout);
        THashMap<TString, const TActionState*> granted;
        for (const auto& group : current.GetActionGroupStates()) {
            for (const auto& state : group) {
                const auto& uid = state.ActionUid;
                if (state.Status == EActionStatus::PERFORMED && !uid.ActionId.empty()) {
                    granted.emplace(TString(uid.ActionId), &state);
                }
            }
        }
        std::vector<TActionUid> actions;
        for (const auto& actionId : ActionIds) {
            const auto it = granted.find(actionId);
            if (it == granted.end()) {
                throw TMisuseException() << "No granted permission " << actionId.Quote() << " in task " << TaskId.Quote() << ".";
            }
            if (it->second->Action.Type != EActionType::Lock) {
                throw TMisuseException() << "Only lock actions can be completed. To undo drain or cordon, "
                                         << "use 'admin cluster maintenance drop' for the task.";
            }
            actions.push_back(it->second->ActionUid);
        }
        const auto result = Check(client.CompleteAction(actions, TCompleteActionSettings().ClientTimeout(timeout)));
        bool success = result.GetActionStatuses().size() == ActionIds.size();
        if (!success) {
            Cerr << "The server did not report a status for every requested action." << Endl;
        }
        for (const auto& status : result.GetActionStatuses()) {
            if (status.Status != EStatus::SUCCESS) {
                Cerr << "Action " << status.ActionUid.ActionId << ": "
                     << status.Status << Endl;
                success = false;
            }
        }
        return success ? EXIT_SUCCESS : EXIT_FAILURE;
    }

    const ETaskCommand Command;
    TString TaskId;
    TVector<TString> ActionIds;
};

class TMaintenanceTree : public TClientCommandTree {
public:
    TMaintenanceTree()
        : TClientCommandTree("maintenance", {}, "Request and manage cluster maintenance permissions")
    {
        AddCommand(std::make_unique<TLockTree>());
        AddCommand(std::make_unique<TListTasksCommand>());
        AddCommand(std::make_unique<TTaskCommand>("get", "Show the current state of a maintenance task", ETaskCommand::Get));
        AddCommand(std::make_unique<TTaskCommand>("refresh", "Retry pending actions and show the result", ETaskCommand::Refresh));
        AddCommand(std::make_unique<TTaskCommand>("complete", "Release one or more granted locks", ETaskCommand::Complete));
        AddCommand(std::make_unique<TTaskCommand>("drop", "Cancel a maintenance task and release its permissions", ETaskCommand::Drop));
    }
};

class TListNodesCommand : public TMaintenanceCommand {
public:
    explicit TListNodesCommand(bool oneNode)
        : TMaintenanceCommand(oneNode ? "get" : "list",
            oneNode ? "Show a node by ID" : "List cluster nodes known to CMS", true)
        , OneNode(oneNode)
    {}

    void Config(TConfig& config) override {
        TMaintenanceCommand::Config(config);
        if (OneNode) {
            config.SetFreeArgsNum(1);
            SetFreeArgTitle(0, "NODE_ID", "Numeric node ID");
        } else {
            config.SetFreeArgsNum(0);
            config.Opts->AddLongOption("host", "Show only the nodes on this host")
                .RequiredArgument("HOST").StoreResult(&Host)
                .CompletionArgHelp("Host name").Completer(NLastGetopt::NComp::Host());
        }
    }

    void Parse(TConfig& config) override {
        if (OneNode) {
            NodeId = ParseNodeId(config.ParseResult->GetFreeArgs().at(0));
        } else if (config.ParseResult->Has("host")) {
            ValidateHost(Host);
        }
    }

    int Run(TConfig& config) override {
        auto driver = CreateDriver(config);
        TMaintenanceClient client(driver);
        const auto result = Check(client.ListClusterNodes(TListClusterNodesSettings().ClientTimeout(RequestTimeout())));
        TVector<const TNode*> nodes;
        for (const auto& node : result.GetNodes()) {
            if ((!NodeId || NodeId == node.NodeId) && (!Host || Host == node.Host)) {
                nodes.push_back(&node);
            }
        }
        if (OneNode && nodes.empty()) {
            Cerr << "Node " << NodeId << " was not found." << Endl;
            return EXIT_FAILURE;
        }
        std::sort(nodes.begin(), nodes.end(), [](const TNode* lhs, const TNode* rhs) {
            return lhs->NodeId < rhs->NodeId;
        });
        TPrettyTable table({"NODE ID", "HOST", "PORT", "STATE"}, TPrettyTableConfig().WithoutRowDelimiters());
        for (const auto* node : nodes) {
            table.AddRow().Column(0, node->NodeId).Column(1, node->Host).Column(2, node->Port)
                .Column(3, ToString(node->State));
        }
        Cout << table;
        return EXIT_SUCCESS;
    }

private:
    const bool OneNode;
    ui32 NodeId = 0;
    TString Host;
};

class TNodeActionCommand : public TMaintenanceCommand {
public:
    explicit TNodeActionCommand(bool drain)
        : TMaintenanceCommand(drain ? "drain" : "cordon",
            drain ? "Move tablets off a node and prevent new tablet placement" : "Prevent new tablet placement on a node")
        , Drain(drain)
    {}

    void Config(TConfig& config) override {
        TMaintenanceCommand::Config(config);
        config.ConnectionHintArgs.emplace();
        config.SetFreeArgsNum(Drain ? 0 : 1, 1);
        SetFreeArgTitle(0, "NODE_ID", "Numeric node ID");
        if (Drain) {
            config.Opts->AddLongOption("host", "Drain the only node on this host, instead of specifying its ID")
                .RequiredArgument("HOST").StoreResult(&Host)
                .CompletionArgHelp("Host name").Completer(NLastGetopt::NComp::Host());
            config.Opts->AddLongOption("wait", "Wait for the drain attempt to finish. Some tablets may remain on the node.")
                .StoreTrue(&Wait);
        }
    }

    void Parse(TConfig& config) override {
        const auto args = config.ParseResult->GetFreeArgs();
        if (Drain && config.ParseResult->Has("host")) {
            if (!args.empty()) {
                throw TMisuseException() << "Specify NODE_ID or --host, not both.";
            }
            ValidateHost(Host);
        } else {
            if (args.empty()) {
                throw TMisuseException() << "Specify NODE_ID or --host.";
            }
            NodeId = ParseNodeId(args.front());
        }
    }

    int Run(TConfig& config) override {
        const auto timeout = RequestTimeout();
        auto driver = CreateDriver(config);
        TMaintenanceClient client(driver);
        const ui32 nodeId = Host ? ResolveHost(client, timeout) : NodeId;
        const TAction action{Drain ? EActionType::Drain : EActionType::Cordon, nodeId};
        auto result = CreateTask(client, NewTaskId(), {{action}}, timeout, config);
        const TString actualTaskId(result.GetTaskUid());
        Cout << actualTaskId << Endl;
        const auto& states = result.GetActionGroupStates();
        if (states.size() == 1 && states.front().size() == 1 && states.front().front().Status == EActionStatus::PERFORMED) {
            Cerr << "To allow tablet placement on node " << nodeId << " again, run: ";
        } else {
            Cerr << "To cancel the maintenance task, run: ";
        }
        Cerr << TaskCommand(config, "drop", actualTaskId) << Endl;
        if (!Wait) {
            return EXIT_SUCCESS;
        }

        // Create/Refresh report CMS permissions. Only Get reports actual Hive drain progress.
        // If CMS has not granted the initial permission yet, renew the attempt separately.
        while (true) {
            const auto current = GetTask(client, actualTaskId, timeout);
            const auto& groups = current.GetActionGroupStates();
            if (groups.size() != 1 || groups.front().size() != 1) {
                throw yexception() << "The task no longer contains the drain action.";
            }
            const auto& state = groups.front().front();
            const auto* target = std::get_if<ui32>(&state.Action.Scope);
            if (state.Action.Type != EActionType::Drain || !target || *target != nodeId) {
                throw yexception() << "The task no longer contains the requested drain action.";
            }
            switch (state.Status) {
                case EActionStatus::PERFORMED:
                    Cerr << "Warning: The drain attempt finished. Some tablets may still be running on node "
                         << nodeId << "." << Endl;
                    return EXIT_SUCCESS;
                case EActionStatus::PENDING:
                    Sleep(RetryDelay(result));
                    result = RefreshTask(client, actualTaskId, timeout);
                    break;
                case EActionStatus::IN_PROGRESS:
                    Sleep(PollInterval);
                    break;
                default:
                    throw yexception() << "The maintenance service could not determine the drain status.";
            }
        }
    }

private:
    ui32 ResolveHost(TMaintenanceClient& client, TDuration timeout) const {
        const auto result = Check(client.ListClusterNodes(TListClusterNodesSettings().ClientTimeout(timeout)));
        TVector<ui32> ids;
        for (const auto& node : result.GetNodes()) {
            if (node.Host == Host) {
                ids.push_back(node.NodeId);
            }
        }
        if (ids.empty()) {
            throw TMisuseException() << "No node found on host " << Host.Quote() << ".";
        }
        if (ids.size() != 1) {
            std::sort(ids.begin(), ids.end());
            throw TMisuseException() << "Multiple nodes found on host " << Host.Quote() << ": "
                                     << JoinSeq(", ", ids) << ". Specify a node ID instead.";
        }
        return ids.front();
    }

    const bool Drain;
    ui32 NodeId = 0;
    TString Host;
    bool Wait = false;
};

} // anonymous namespace

std::unique_ptr<TClientCommand> MakeMaintenanceCommand() {
    return std::make_unique<TMaintenanceTree>();
}

void AddNodeCommands(TClientCommandTree& node) {
    node.AddCommand(std::make_unique<TListNodesCommand>(false));
    node.AddCommand(std::make_unique<TListNodesCommand>(true));
    node.AddCommand(std::make_unique<TNodeActionCommand>(true));
    node.AddCommand(std::make_unique<TNodeActionCommand>(false));
}

} // namespace NYdb::NConsoleClient::NMaintenance
