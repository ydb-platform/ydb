#include "ydb_maintenance.h"
#include "ydb_cluster.h"

#include <ydb/public/lib/ydb_cli/common/duration.h>
#include <ydb/public/lib/ydb_cli/common/pretty_table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/discovery/discovery.h>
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

TString RequireUserSid(const TDriver& driver, const TClientCommand::TConfig& config, TDuration timeout, bool forList) {
    NDiscovery::TDiscoveryClient discovery(driver);
    auto result = discovery.WhoAmI(NDiscovery::TWhoAmISettings().ClientTimeout(timeout)).ExtractValueSync();
    if (result.GetStatus() == EStatus::BAD_REQUEST && config.Database.empty()) {
        // Unlike Maintenance, WhoAmI may require a database on this cluster.
        Cerr << "If WhoAmI requires a database, specify -d <root-domain>"
             << (forList ? " or use 'maintenance list --user SID' to skip WhoAmI." : ".") << Endl;
    }
    NStatusHelpers::ThrowOnErrorOrPrintIssues(result);
    if (result.GetUserName().empty()) {
        throw yexception() << "Could not determine the current user SID. "
                           << (forList ? "Specify --user SID." : "Authenticate before changing tablet placement.");
    }
    return TString(result.GetUserName());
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

TString TaskCommand(const TClientCommand::TConfig& config, TStringBuf command, TStringBuf taskId, TStringBuf selector = {}) {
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
        // After "--" even the selector would be parsed as a positional argument.
        if (selector) {
            hint << ' ' << selector;
        }
        hint << " -- " << ShellQuoteCommandArgument(taskId);
    } else {
        hint << ' ' << ShellQuoteCommandArgument(taskId);
        if (selector) {
            hint << ' ' << selector;
        }
    }
    return hint;
}

TMaintenanceTaskResult CreateTask(TMaintenanceClient& client, TMaintenanceTaskOptions options,
    const std::vector<TActionGroup>& groups, TDuration timeout, const TClientCommand::TConfig& config)
{
    const TString taskId = TStringBuilder() << "maint-" << CreateGuidAsString();
    options.TaskUid = taskId;
    auto result = client.CreateMaintenanceTask(options, groups,
        TCreateMaintenanceTaskSettings().ClientTimeout(timeout)).ExtractValueSync();
    if (!options.DryRun && (!result.IsSuccess() || result.GetTaskUid().empty())) {
        Cerr << "Task creation was not confirmed. To inspect the task ID, run: "
             << TaskCommand(config, "get", taskId) << Endl;
    }
    NStatusHelpers::ThrowOnErrorOrPrintIssues(result);
    if (!options.DryRun && result.GetTaskUid().empty()) {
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

TString DeadlineUtc(const TActionState& state) {
    if (!state.Deadline || *state.Deadline == TInstant::Max()) {
        return "-";
    }
    return state.Deadline->FormatGmTime("%Y-%m-%d %H:%M:%S");
}

void PrintDetails(const TGroups& groups) {
    bool first = true;
    for (const auto& group : groups) {
        for (const auto& state : group) {
            const bool hasReason = state.Reason != EActionReason::UNSPECIFIED && state.Reason != EActionReason::OK;
            if (!hasReason && state.Details.empty()) {
                continue;
            }
            if (first) {
                Cout << Endl << "Details:" << Endl;
                first = false;
            }
            Cout << "  " << ScopeLabel(state.Action.Scope);
            if (hasReason) {
                Cout << " [" << ToString(state.Reason) << "]";
            }
            if (!state.Details.empty()) {
                Cout << ": " << state.Details;
            }
            Cout << Endl;
        }
    }
}

void PrintDryRun(const TVector<TActionScope>& targets, const TGroups& groups) {
    // CMS can reorder actions and omit denied ones in a dry run. Keep the
    // requested order and only report grants explicitly returned by CMS.
    THashSet<TString> granted;
    for (const auto& group : groups) {
        for (const auto& state : group) {
            if (state.Status == EActionStatus::PERFORMED) {
                granted.insert(ScopeLabel(state.Action.Scope));
            }
        }
    }
    TPrettyTable table({"TARGET", "RESULT"}, TPrettyTableConfig().WithoutRowDelimiters());
    for (const auto& target : targets) {
        const auto label = ScopeLabel(target);
        table.AddRow().Column(0, label).Column(1, granted.contains(label) ? "WOULD BE GRANTED" : "NOT GRANTED");
    }
    Cout << "Dry run: no task was created and no permissions were granted." << Endl << table;
    PrintDetails(groups);
}

TString CompleteSelector(const TActionState& state, bool ambiguous) {
    if (!ambiguous) {
        if (const auto* node = std::get_if<ui32>(&state.Action.Scope)) {
            return TStringBuilder() << "--node " << *node;
        }
        if (const auto* host = std::get_if<std::string>(&state.Action.Scope)) {
            return TStringBuilder() << "--host " << ShellQuoteCommandArgument(*host);
        }
    }
    return TStringBuilder() << "--action-id " << ShellQuoteCommandArgument(state.ActionUid.ActionId);
}

void PrintTask(const TClientCommand::TConfig& config, TStringBuf taskId, const TGroups& groups) {
    TPrettyTable table({"ACTION ID", "ACTION", "TARGET", "STATE", "DEADLINE (UTC)"},
        TPrettyTableConfig().WithoutRowDelimiters());
    const TActionState* example = nullptr;
    size_t granted = 0;
    bool ambiguous = false;
    bool pending = false;
    for (const auto& group : groups) {
        for (const auto& state : group) {
            const auto& uid = state.ActionUid;
            const auto label = ScopeLabel(state.Action.Scope);
            table.AddRow().Column(0, uid.ActionId.empty() ? "-" : uid.ActionId)
                .Column(1, ActionName(state.Action.Type)).Column(2, label)
                .Column(3, ToString(state.Status)).Column(4, DeadlineUtc(state));
            if (state.Action.Type != EActionType::Lock) {
                continue;
            }
            if (state.Status == EActionStatus::PENDING) {
                pending = true;
            } else if (state.Status == EActionStatus::PERFORMED && !uid.ActionId.empty() && taskId == uid.TaskUid) {
                ++granted;
                if (!example) {
                    example = &state;
                } else if (ScopeLabel(example->Action.Scope) == label) {
                    ambiguous = true;
                }
            }
        }
    }
    Cout << "Task: " << taskId << Endl << table;
    PrintDetails(groups);
    Cout.Flush();

    if (pending) {
        Cerr << "To retry pending requests, run:" << Endl
             << "  " << TaskCommand(config, "refresh", taskId) << Endl;
    }
    if (example) {
        if (granted == 1) {
            Cerr << "To release the granted permission, run:" << Endl;
        } else {
            Cerr << "To release one permission, for example for " << ScopeLabel(example->Action.Scope) << ", run:" << Endl;
        }
        Cerr << "  " << TaskCommand(config, "complete", taskId, CompleteSelector(*example, ambiguous)) << Endl;
    }
    if (pending || granted) {
        Cerr << "To close the entire task";
        if (granted) {
            Cerr << (pending ? ", release all permissions" : " and release all permissions");
        }
        if (pending) {
            Cerr << (granted ? " and cancel pending requests" : " and cancel all pending requests");
        }
        Cerr << ", run:" << Endl << "  " << TaskCommand(config, "drop", taskId) << Endl;
    }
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

TStringBuf NodeTypeName(ENodeType type) {
    switch (type) {
        case ENodeType::Storage: return "storage";
        case ENodeType::Dynamic: return "dynamic";
        case ENodeType::Unknown: return "unknown";
    }
    Y_UNREACHABLE();
}

void AddNodeTypeOption(TClientCommand::TConfig& config, const char* name, TString& value) {
    config.Opts->AddLongOption(name, "Select only nodes of this type: storage or dynamic")
        .RequiredArgument("TYPE").StoreResult(&value)
        .ChoicesWithCompletion({{"storage", "Static storage nodes"}, {"dynamic", "Dynamic compute nodes"}});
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
        config.SetFreeArgsMin(1);
        switch (Scope) {
            case ELockScope::Host:
                AddNodeTypeOption(config, "node-type", NodeType);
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
        config.Opts->AddLongOption("require-all", "Request all permissions together or none. "
            "By default each target can be granted independently within the same task.")
            .StoreTrue(&RequireAll);
        config.Opts->AddLongOption("dry-run", "Check whether permissions could be granted without creating a task")
            .StoreTrue(&Options.DryRun);
        config.Opts->AddLongOption("priority", "Task priority from -100 to 100. Lower numbers have higher priority.")
            .RequiredArgument("N").DefaultValue("0").StoreResult(&Options.Priority)
            .CompletionArgHelp("Priority (-100 to 100)");
        config.Opts->AddLongOption("availability-mode", "Availability checks: strong, weak, smart or force. "
            "Force skips storage checks and can make data unavailable.")
            .RequiredArgument("MODE").DefaultValue("strong").StoreResult(&AvailabilityMode)
            .ChoicesWithCompletion({{"strong", "Strict checks"}, {"weak", "Relaxed checks"},
                {"smart", "Try strong, then weak"}, {"force", "Skip storage and state storage checks"}});
        config.Opts->AddLongOption("reason", "Reason for maintenance (up to 128 bytes)")
            .RequiredArgument("TEXT").StoreResult(&Options.Description)
            .CompletionArgHelp("Reason for maintenance");
    }

    void Parse(TConfig& config) override {
        Duration = ParsePositiveDuration(DurationText, "--duration");
        const auto args = config.ParseResult->GetFreeArgs();
        if (Options.Priority < -100 || Options.Priority > 100) {
            throw TMisuseException() << "--priority must be between -100 and 100.";
        }
        if (Options.Description.size() > 128) {
            throw TMisuseException() << "--reason must not exceed 128 bytes.";
        }
        if (AvailabilityMode == "weak") {
            Options.AvailabilityMode = EAvailabilityMode::WEAK;
        } else if (AvailabilityMode == "smart") {
            Options.AvailabilityMode = EAvailabilityMode::SMART;
        } else if (AvailabilityMode == "force") {
            Options.AvailabilityMode = EAvailabilityMode::FORCE;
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

    bool Prompt(TConfig& config) override {
        return Options.DryRun || TMaintenanceCommand::Prompt(config);
    }

    int Run(TConfig& config) override {
        const TDuration timeout = RequestTimeout();
        auto driver = CreateDriver(config);
        TMaintenanceClient client(driver);
        if (NodeType) {
            ResolveNodes(client, timeout);
        }
        std::vector<TActionGroup> groups(RequireAll ? 1 : Targets.size());
        for (size_t i = 0; i < Targets.size(); ++i) {
            groups[RequireAll ? 0 : i].push_back({EActionType::Lock, Targets[i], Duration});
        }
        const auto result = CreateTask(client, Options, groups, timeout, config);
        if (Options.DryRun) {
            PrintDryRun(Targets, result.GetActionGroupStates());
        } else {
            PrintTask(config, result.GetTaskUid(), result.GetActionGroupStates());
        }
        return EXIT_SUCCESS;
    }

private:
    void ResolveNodes(TMaintenanceClient& client, TDuration timeout) {
        const auto result = Check(client.ListClusterNodes(TListClusterNodesSettings().ClientTimeout(timeout)));
        THashMap<TString, TVector<ui32>> byHost;
        for (const auto& node : result.GetNodes()) {
            if (NodeTypeName(node.Type) == NodeType) {
                byHost[TString(node.Host)].push_back(node.NodeId);
            }
        }
        TVector<TActionScope> nodes;
        for (const auto& target : Targets) {
            const TString host(std::get<std::string>(target));
            auto it = byHost.find(host);
            if (it == byHost.end()) {
                throw TMisuseException() << "No " << NodeType << " nodes found on host " << host.Quote() << ".";
            }
            std::sort(it->second.begin(), it->second.end());
            for (ui32 id : it->second) {
                nodes.push_back(id);
            }
        }
        Targets = std::move(nodes);
    }

    const ELockScope Scope;
    TMaintenanceTaskOptions Options;
    TString Host;
    TString NodeType;
    TString DurationText;
    TString AvailabilityMode;
    TDuration Duration;
    bool RequireAll = false;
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
        : TMaintenanceCommand("list", "List your maintenance tasks, targets, states and deadlines", true)
    {}

    void Config(TConfig& config) override {
        TMaintenanceCommand::Config(config);
        config.SetFreeArgsNum(0);
        config.Opts->AddLongOption("user", "List tasks created by this user instead of your own")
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
        const auto timeout = RequestTimeout();
        auto driver = CreateDriver(config);
        if (User.empty()) {
            // An empty filter would return tasks belonging to all users.
            User = RequireUserSid(driver, config, timeout, /* forList */ true);
        }
        TMaintenanceClient client(driver);
        const auto tasks = Check(client.ListMaintenanceTasks(
            TListMaintenanceTasksSettings().User(std::string(User)).ClientTimeout(timeout)));
        TPrettyTable table({"TASK ID", "TARGET", "STATE", "DEADLINE (UTC)"}, TPrettyTableConfig().WithoutRowDelimiters());
        for (const auto& id : tasks.GetTaskUids()) {
            const auto task = GetTask(client, TString(id), timeout);
            for (const auto& group : task.GetActionGroupStates()) {
                for (const auto& state : group) {
                    table.AddRow().Column(0, id).Column(1, ScopeLabel(state.Action.Scope))
                        .Column(2, ToString(state.Status)).Column(3, DeadlineUtc(state));
                }
            }
        }
        Cout << table;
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
        if (Command == ETaskCommand::Get || Command == ETaskCommand::Refresh) {
            config.ConnectionHintArgs.emplace();
        }
        config.SetFreeArgsNum(1);
        SetFreeArgTitle(0, "TASK", "Maintenance task ID");
        if (Command == ETaskCommand::Complete) {
            config.Opts->AddLongOption("host", "Release a whole-host lock, not locks on individual nodes. Repeatable.")
                .RequiredArgument("HOST").AppendTo(&Hosts).GetOpt().AllowMultipleCompletion()
                .CompletionArgHelp("Host name").Completer(NLastGetopt::NComp::Host());
            config.Opts->AddLongOption("node", "Release a lock on this node. Repeatable.")
                .RequiredArgument("NODE_ID").AppendTo(&Nodes).GetOpt().AllowMultipleCompletion()
                .CompletionArgHelp("Numeric node ID");
            config.Opts->AddLongOption("action-id", "Release a lock by action ID from 'get' or 'refresh'. Use for disks. Repeatable.")
                .RequiredArgument("ID").AppendTo(&ActionIds).GetOpt().AllowMultipleCompletion()
                .CompletionArgHelp("Action ID");
        }
    }

    void Parse(TConfig& config) override {
        TaskId = config.ParseResult->GetFreeArgs().at(0);
        ValidateId(TaskId, "Task ID");
        if (Command != ETaskCommand::Complete) {
            return;
        }
        if (Hosts.empty() && Nodes.empty() && ActionIds.empty()) {
            throw TMisuseException() << "Specify at least one of --host, --node or --action-id. "
                << "Use 'admin cluster maintenance drop' to close the whole task.";
        }
        for (const auto& host : Hosts) {
            ValidateHost(host);
        }
        for (auto& node : Nodes) {
            node = ToString(ParseNodeId(node));
        }
        for (const auto& id : ActionIds) {
            ValidateId(id, "Action ID");
        }
        for (const auto* values : {&Hosts, &Nodes, &ActionIds}) {
            THashSet<TString> seen;
            for (const auto& value : *values) {
                if (!seen.insert(value).second) {
                    throw TMisuseException() << "Target " << value.Quote() << " was specified more than once.";
                }
            }
        }
    }

    int Run(TConfig& config) override {
        const auto timeout = RequestTimeout();
        auto driver = CreateDriver(config);
        TMaintenanceClient client(driver);
        switch (Command) {
            case ETaskCommand::Get:
                PrintTask(config, TaskId, GetTask(client, TaskId, timeout).GetActionGroupStates());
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
                PrintTask(config, TaskId, result.GetActionGroupStates());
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
        // Match only the exact scope. A host selector must never release node or
        // disk permissions just because those resources are on the same machine.
        using TIndex = THashMap<TString, const TActionState*>;
        TIndex byHost, byNode, byId;
        auto index = [](TIndex& map, const TString& key, const TActionState& state) {
            auto [it, inserted] = map.emplace(key, &state);
            if (!inserted) {
                it->second = nullptr; // Ambiguous scope: require an explicit action ID.
            }
        };
        for (const auto& group : current.GetActionGroupStates()) {
            for (const auto& state : group) {
                const auto& uid = state.ActionUid;
                if (state.Status != EActionStatus::PERFORMED || uid.ActionId.empty()) {
                    continue;
                }
                index(byId, TString(uid.ActionId), state);
                if (const auto* host = std::get_if<std::string>(&state.Action.Scope)) {
                    index(byHost, TString(*host), state);
                } else if (const auto* node = std::get_if<ui32>(&state.Action.Scope)) {
                    index(byNode, ToString(*node), state);
                }
            }
        }
        // Validate the entire selection before releasing any permission.
        std::vector<TActionUid> actions;
        THashSet<TString> selected;
        auto select = [&](const TIndex& map, const TVector<TString>& targets) {
            for (const auto& target : targets) {
                const auto it = map.find(target);
                if (it == map.end()) {
                    throw TMisuseException() << "No granted permission " << target.Quote() << " in task " << TaskId.Quote() << ".";
                }
                if (!it->second) {
                    throw TMisuseException() << "Ambiguous target " << target.Quote() << ". Specify --action-id.";
                }
                const auto& state = *it->second;
                if (state.Action.Type != EActionType::Lock) {
                    throw TMisuseException() << "Only lock actions can be completed. To undo drain or cordon, "
                                             << "use 'admin cluster maintenance drop' for the task.";
                }
                const auto& uid = state.ActionUid;
                if (TaskId != uid.TaskUid) {
                    throw yexception() << "Permission " << uid.ActionId << " does not belong to task " << TaskId.Quote() << ".";
                }
                if (!selected.emplace(uid.ActionId).second) {
                    throw TMisuseException() << "Permission " << uid.ActionId << " was specified more than once.";
                }
                actions.push_back(uid);
            }
        };
        select(byHost, Hosts);
        select(byNode, Nodes);
        select(byId, ActionIds);
        const auto result = Check(client.CompleteAction(actions, TCompleteActionSettings().ClientTimeout(timeout)));
        bool success = result.GetActionStatuses().size() == actions.size();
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
    TVector<TString> Hosts;
    TVector<TString> Nodes;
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
        AddCommand(std::make_unique<TTaskCommand>("complete", "Release selected locks. Specify --host, --node or --action-id.", ETaskCommand::Complete));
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
            AddNodeTypeOption(config, "type", NodeType);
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
            if ((!NodeId || NodeId == node.NodeId) && (!Host || Host == node.Host)
                && (!NodeType || NodeTypeName(node.Type) == NodeType)) {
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
        TPrettyTable table({"NODE ID", "HOST", "PORT", "STATE", "TYPE"}, TPrettyTableConfig().WithoutRowDelimiters());
        for (const auto* node : nodes) {
            table.AddRow().Column(0, node->NodeId).Column(1, node->Host).Column(2, node->Port)
                .Column(3, ToString(node->State)).Column(4, NodeTypeName(node->Type));
        }
        Cout << table;
        return EXIT_SUCCESS;
    }

private:
    const bool OneNode;
    ui32 NodeId = 0;
    TString Host;
    TString NodeType;
};

class TNodeActionCommand : public TMaintenanceCommand {
public:
    explicit TNodeActionCommand(bool drain)
        : TMaintenanceCommand(drain ? "drain" : "cordon",
            drain ? "Move tablets off a node. Tablet placement may resume after the node restarts."
                  : "Prevent new tablet placement on a node")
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
        // Older servers can change tablet placement before rejecting a task with an empty user SID.
        RequireUserSid(driver, config, timeout, /* forList */ false);
        const TAction action{Drain ? EActionType::Drain : EActionType::Cordon, nodeId};
        auto result = CreateTask(client, {}, {{action}}, timeout, config);
        const TString actualTaskId(result.GetTaskUid());
        Cout << actualTaskId << Endl;
        const auto& states = result.GetActionGroupStates();
        if (Drain) {
            Cerr << "Tablet placement may resume when node " << nodeId << " restarts." << Endl;
        }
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
