#include "cli.h"
#include "cli_cmds.h"
#include "cli_cmds_standalone.h"
#include <ydb/public/lib/ydb_cli/commands/ydb_embedded.h>
#include <ydb/public/lib/ydb_cli/commands/ydb_service_discovery.h> // for NConsoleClient::TCommandWhoAmI
#include <ydb/core/driver_lib/run/factories.h>
#include <ydb/core/driver_lib/version/version.h>
#include <ydb/core/ydb_convert/ydb_convert.h>
#include <library/cpp/malloc/api/malloc.h>
#include <util/folder/path.h>
#include <util/folder/dirut.h>
#include <util/generic/algorithm.h>
#include <util/string/cast.h>
#include <util/string/join.h>
#include <util/string/strip.h>
#include <util/system/env.h>

#include <filesystem>

namespace {

void PrintAllocatorInfoAndExit() {
    Cout << "linked with malloc: " << NMalloc::MallocInfo().Name << Endl;
    exit(0);
}

void PrintCompatibilityInfoAndExit() {
    TString compatibilityInfo(NKikimr::CompatibilityInfo.PrintHumanReadable());
    Cout << compatibilityInfo;
    if (!compatibilityInfo.EndsWith("\n")) {
        Cout << Endl;
    }
    exit(0);
}

} // anonymous namespace

namespace NKikimr {
namespace NDriverClient {

using namespace NYdb::NConsoleClient;

extern void AddClientCommandServer(TClientCommandTree& parent, std::shared_ptr<TModuleFactories> factories);

namespace {

struct TLegacyReplacement {
    TString Path;
    TString Scope;
};

bool CanUseNamedPermission(const TString& access, bool revoke) {
    NACLibProto::TACE ace;
    try {
        NACLib::TACL::FromString(ace, access);
    } catch (const yexception&) {
        // Leave malformed ACL diagnostics to the legacy command.
        return false;
    }
    if (ace.GetAccessType() != static_cast<ui32>(NACLib::EAccessType::Allow)) {
        return false;
    }

    // Revocation matches one exact ACE. Splitting the mask or losing unknown bits
    // during conversion would silently leave the original grant in place.
    const auto names = ConvertACLMaskToYdbPermissionNames(ace.GetAccessRight());
    if (names.size() != 1) {
        return false;
    }
    const auto attrs = ConvertYdbPermissionNameToACLAttrs(names.front());
    if (attrs.AccessMask != ace.GetAccessRight() || attrs.InheritanceType != ace.GetInheritanceType()) {
        return false;
    }
    // RevokeYdbPermission also removes legacy CONNECT grants without inheritance.
    return !revoke || attrs.AccessMask != NACLib::EAccessRights::ConnectDatabase;
}

TLegacyReplacement FindLegacyReplacement(const TString& path, const TClientCommand::TConfig& config) {
    const auto& options = *config.ParseResult;
    static const THashMap<TStringBuf, TStringBuf> replacements{
        {"run", "server"},
        {"config validate", "tools config validate"},
        {"whoami", "client discovery whoami"},
        {"discovery list", "client discovery list"},
        {"db schema ls", "client scheme ls"},
        {"db schema mkdir", "client scheme mkdir"},
        {"db schema chown", "client scheme permissions chown"},
        {"db schema access add", "client scheme permissions grant"},
        {"db schema access remove", "client scheme permissions revoke"},
        {"db schema access set-inheritance", "client scheme permissions set-inheritance"},
        {"db schema access clear-inheritance", "client scheme permissions clear-inheritance"},
        {"db schema execute", "tools scheme execute"},
        {"admin database list", "client admin database list"},
        {"admin database options", "client admin database options"},
        {"admin database * status", "client admin database status"},
        {"admin database * remove", "client admin database remove"},
        {"admin database * pools add", "client admin database storage-units add"},
        {"admin database * quotas change", "client admin database quotas set"},
        {"admin tablet # execute", "client admin tablet execute"},
        {"admin tablet # kill", "client admin tablet restart"},
        {"admin tablet drain", "client admin node drain --wait"},
    };

    if (path == "db schema access add" || path == "db schema access remove") {
        const auto args = options.GetFreeArgs();
        if (args.size() != 2 || !CanUseNamedPermission(args[1], path == "db schema access remove")) {
            return {};
        }
    }
    if (path == "db schema describe") {
        const auto args = options.GetFreeArgs();
        if (args.empty() || !args.front().StartsWith('/') || options.Has("tree") || options.Has("protobuf") ||
            options.Has("backup") || options.Has("stats") || options.Has("boundaries"))
        {
            return {};
        }
        return {"client scheme describe", " for the public description by path"};
    }
    if (path == "db schema drop") {
        return {"client scheme rm", " for supported object types"};
    }
    if (path == "db schema table copy") {
        if (const auto* sources = options.FindResult("source"); sources && sources->Count() > 1) {
            return {"client tools copy", " to copy a set of tables atomically"};
        }
        return {"client scheme cp", " to copy one table"};
    }
    if (path == "admin database * create") {
        if (options.Has("serverless")) {
            return {"client admin database create serverless", {}};
        }
        if (options.Has("shared")) {
            return {"client admin database create shared", {}};
        }
        return {"client admin database create dedicated", {}};
    }
    if (path == "admin node *" || path == "admin node * drain") {
        const TString& target = config.Tokens.at(2);
        if (target == ".") {
            return {};
        }
        // If node resolution failed, the old parser has not selected the drain subcommand yet.
        if (path.EndsWith(" drain") || (options.GetFreeArgCount() == 1 && options.GetFreeArgs().front() == "drain")) {
            return {"client admin node drain --wait", {}};
        }
        if (options.GetFreeArgCount() != 0) {
            return {};
        }
        return {IsNumber(target) ? "client admin node get" : "client admin node list", {}};
    }
    constexpr TStringBuf bsPrefix = "admin blobstorage ";
    if (path.StartsWith(bsPrefix)) {
        const TStringBuf suffix = TStringBuf(path).substr(bsPrefix.size());
        if (suffix == "disk info" || suffix == "disk format" || suffix == "disk obliterate") {
            return {TStringBuilder() << "tools " << suffix, {}};
        }
        if (suffix == "config init" || suffix == "config invoke" || suffix == "genconfig static") {
            return {TStringBuilder() << "tools admin bs " << suffix, {}};
        }
    }
    if (path.StartsWith("admin console ")) {
        return {TStringBuilder() << "tools " << path, {}};
    }
    // Old CMS request and permission identifiers are not MaintenanceService identifiers.
    if (path == "cms request restart host" || path == "cms request restart service" || path == "cms request replace device") {
        if (options.Has("evict-vdisks") || (options.Has("tenant-policy") && options.Get("tenant-policy") == "none")) {
            return {};
        }
        const auto targets = options.GetFreeArgs();
        if (path == "cms request restart service") {
            // One legacy service action covers all matching nodes on the host together.
            if (targets.size() == 1 && targets.front() == "storage" && !TryFromString<ui32>(options.Get("host"))) {
                return {"client admin cluster maintenance lock host --node-type storage --require-all", {}};
            }
            return {};
        }
        const bool requireAll = targets.size() > 1 && !options.Has("allow-partial");
        const auto lock = [requireAll](TString kind, TString scope) -> TLegacyReplacement {
            return {TStringBuilder() << "client admin cluster maintenance lock " << kind
                                     << (requireAll ? " --require-all" : ""), std::move(scope)};
        };
        if (path == "cms request restart host") {
            const auto numeric = CountIf(targets, [](const TString& value) { return TryFromString<ui32>(value).Defined(); });
            if (numeric == 0) {
                return lock("host", " for new host maintenance tasks");
            }
            if (static_cast<size_t>(numeric) == targets.size()) {
                return lock("node", " for new node maintenance tasks");
            }
        } else if (AllOf(targets, [](const TString& value) { return value.StartsWith('/') && value.size() <= 255; })) {
            return lock("pdisk", " for new physical disk maintenance tasks");
        }
    }
    if (path == "cms request list" || path == "cms permission list") {
        return {"client admin cluster maintenance list", " for new maintenance tasks"};
    }
    if (path == "cms state") {
        return {"client admin node list", " to list nodes"};
    }

    if (const auto it = replacements.find(path); it != replacements.end()) {
        return {TString(it->second), {}};
    }
    return {};
}

} // namespace

class TClientCommandRoot : public TClientCommandRootKikimrBase {
    class TToolsCommand final : public TClientCommandTree {
    public:
        explicit TToolsCommand(TClientCommandRoot& root)
            : TClientCommandTree("tools", {}, "Tools for local resources and internal server APIs")
            , Root(root)
        {
            AddCommand(CreateClientCommandDisk());
            AddCommand(std::make_unique<TClientCommandConfig>());

            auto scheme = std::make_unique<TClientCommandTree>(
                "scheme", std::initializer_list<TString>{}, "Internal scheme operations");
            scheme->AddCommand(CreateToolsSchemeExecute(Root));
            AddCommand(std::move(scheme));

            auto admin = std::make_unique<TClientCommandTree>("admin", std::initializer_list<TString>{}, "Legacy server administration");
            auto bs = std::make_unique<TClientCommandTree>("bs", std::initializer_list<TString>{"blobstorage"}, "Blob Storage management");
            bs->AddCommand(CreateClientCommandBsConfig(false));
            bs->AddCommand(CreateClientCommandGenConfig());
            admin->AddCommand(std::move(bs));
            admin->AddCommand(std::make_unique<TClientCommandConsole>());
            AddCommand(std::move(admin));
        }

        void Parse(TConfig& config) override {
            TClientCommandTree::Parse(config);
            // Only temporary admin tools use the legacy global connection options.
            if (SelectedCommand && SelectedCommand->Name == "admin") {
                Root.ParseConnection(config);
                return;
            }
            if (Root.ParseResult->GetFreeArgsPos() != 1) {
                if (SelectedCommand && SelectedCommand->Name == "scheme") {
                    throw TMisuseException() << "Specify connection options after 'tools scheme execute'.";
                }
                throw TMisuseException() << "Local tools do not accept global connection options.";
            }
            // The root has already registered its options for descendant help.
            config.ParentCommands.back().Options = nullptr;
        }

    private:
        TClientCommandRoot& Root;
    };

    // Dummy storage for hidden global opts consumed by "run" command.
    // The actual values are re-parsed from InitialArgV inside TCommandRun::Run().
    TString DummyClusterName;
    ui32 DummyLogLevel = 0;
    ui32 DummyLogSamplingLevel = 0;
    ui32 DummyLogSamplingRate = 0;
    TString DummyLogFormat;
    TVector<TString> DummyUDFsPaths;
    TString DummyUDFsDir;

public:
    TClientCommandRoot(const TString& name, std::shared_ptr<TModuleFactories> factories)
        : TClientCommandRootKikimrBase(name)
    {
        // Visible commands
        AddClientCommandServer(*this, factories);
        AddCommand(std::make_unique<TEmbeddedYdbClientCommand>());
        AddCommand(std::make_unique<TToolsCommand>(*this));

        // Keep existing scripts working during the transition.
        AddHiddenCommand(std::make_unique<TClientCommandAdmin>());
        AddHiddenCommand(std::make_unique<TClientCommandDb>());
        AddHiddenCommand(std::make_unique<TClientCommandCms>());
        AddHiddenCommand(std::make_unique<TCommandWhoAmI>());
        AddHiddenCommand(std::make_unique<TClientCommandDiscovery>());
        AddHiddenCommand(std::make_unique<TClientCommandConfig>());

        // Hidden commands
        AddHiddenCommand(NewCommandRun(std::move(factories)));
        AddHiddenCommand(NewCommandFormatInfo());
        AddHiddenCommand(NewCommandFormatUtil());
        AddHiddenCommand(NewCommandNodeByHost());
        AddHiddenCommand(NewCommandSchemeInitRoot());
        AddHiddenCommand(NewCommandPersQueueRequest());
        AddHiddenCommand(NewCommandPersQueueStress());
        AddHiddenCommand(NewCommandPersQueueDiscoverClusters());
        AddHiddenCommand(NewCommandActorsysPerfTest());
    }

    void SetServerAddress(const TString& address) {
        Address = address.empty() ? GetEnv("YDB_SERVER") : address;
        if (Address.empty()) {
            Address = GetEnv("KIKIMR_SERVER");
        }
        // The leaf parser loads TLS files from the environment before ParseAddress runs.
        EnableSsl = Address.StartsWith("grpcs://");
    }

    void AddConnectionOptions(TConfig& config) override {
        SetServerAddress({});
        TClientCommandOptions& opts = *config.Opts;
        opts.AddLongOption('k', "token", "Security token").RequiredArgument("TOKEN").StoreResult(&Token);
        opts.AddLongOption('s', "server", "Server address to connect")
            .RequiredArgument("HOST[:PORT]").Handler([this](const TString& value) { SetServerAddress(value); });
        TClientCommandRootKikimrBase::AddConnectionOptions(config);
    }

    void Config(TConfig& config) override {
        NLastGetopt::TOpts& nOpts = config.Opts->GetOpts();
        HideOptions(nOpts);
        if (auto* helpOpt = nOpts.FindLongOption("help")) {
            helpOpt->Hidden_ = false;
        }
        nOpts.AddLongOption(0, "allocator-info", "Print the name of allocator linked to the binary and exit")
            .NoArgument().Handler(&PrintAllocatorInfoAndExit);
        nOpts.AddLongOption(0, "compatibility-info", "Print compatibility info of this binary and exit")
            .NoArgument().Handler(&PrintCompatibilityInfoAndExit);
        config.ExecutableOptions.insert("-V");
        config.ExecutableOptions.insert("--svnrevision");
        config.ExecutableOptions.insert("--allocator-info");
        config.ExecutableOptions.insert("--compatibility-info");

        // Hidden global opts for legacy "run" command.
        // These must be accepted at root level for backward compatibility:
        // "ydbd --cluster-name test run --node 1"
        // The actual values are re-parsed from InitialArgV inside TCommandRun::Run().
        nOpts.AddLongOption("cluster-name", "which cluster this node belongs to")
            .DefaultValue("unknown").OptionalArgument("STR").StoreResult(&DummyClusterName).Hidden();
        nOpts.AddLongOption("log-level", "default logging level")
            .DefaultValue("5").OptionalArgument("1-7").StoreResult(&DummyLogLevel).Hidden();
        nOpts.AddLongOption("log-sampling-level", "sample logs equal to or above this level")
            .DefaultValue("7").OptionalArgument("1-7").StoreResult(&DummyLogSamplingLevel).Hidden();
        nOpts.AddLongOption("log-sampling-rate", "log only each Nth message with priority matching sampling level; 0 turns log sampling off")
            .DefaultValue("0").OptionalArgument("NUM").StoreResult(&DummyLogSamplingRate).Hidden();
        nOpts.AddLongOption("log-format", "log format to use; short skips the priority and timestamp")
            .DefaultValue("full").OptionalArgument("full|short|json").StoreResult(&DummyLogFormat).Hidden();
        nOpts.AddLongOption("syslog", "send to syslog instead of stderr")
            .NoArgument().Hidden();
        nOpts.AddLongOption("tcp", "start tcp interconnect")
            .NoArgument().Hidden();
        nOpts.AddLongOption("udf", "Load shared library with UDF by given path")
            .RequiredArgument("PATH").AppendTo(&DummyUDFsPaths).Hidden();
        nOpts.AddLongOption("udfs-dir", "Load all shared libraries with UDFs found in given directory")
            .RequiredArgument("PATH").StoreResult(&DummyUDFsDir).Hidden();

        TClientCommandRootKikimrBase::Config(config);

        if (config.HelpCommandVerbosityLevel <= 1) {
            for (const auto& name : {"allocator-info", "compatibility-info", "time", "progress",
                     "token", "server", "ca-file", "client-cert-file", "client-cert-key-file",
                     "client-cert-key-password-file", "token-file", "profile", "user", "password-file", "no-password"}) {
                if (auto* opt = nOpts.FindLongOption(name)) {
                    opt->Hidden_ = true;
                }
            }
        }

        const TString programName(config.ArgC > 0 ? config.ArgV[0] : "ydbd");
        NColorizer::TColors colors = NColorizer::AutoColors(Cout);
        TStringStream stream;
        stream << Endl << Endl
            << colors.BoldColor() << "Quick start" << colors.OldColor() << ":" << Endl
            << "  Start server:  " << programName << " server [server options...]" << Endl
            << "  Manage YDB:    " << programName << " client [options...] <subcommand>" << Endl
            << "  Server tools:  " << programName << " tools <subcommand>" << Endl
            << Endl
            << colors.BoldColor() << "Subcommands" << colors.OldColor() << ":" << Endl;
        RenderCommandDescription(stream, config.HelpCommandVerbosityLevel > 1, colors, BEGIN, "", true);
        stream << Endl << Endl
            << colors.BoldColor() << "Detailed help" << colors.OldColor() << ":" << Endl
            << "  " << colors.Green() << "-hh" << colors.OldColor()
            << ": Print detailed help with all options and subcommands" << Endl
            << "  " << programName << " server -h: Show server startup options" << Endl;
        nOpts.SetCmdLineDescr(stream.Str());
        nOpts.SetCustomUsage(programName + " [options] <subcommand> [subcommand options...]");
    }

    void RenderCommandDescription(
        TStringStream& stream,
        bool renderTree,
        const NColorizer::TColors& colors,
        RenderEntryType type,
        TString prefix,
        bool shortForm
    ) override {
        TClientCommand::RenderCommandDescription(stream, false, colors, type, prefix, shortForm);
        if (type == BEGIN || renderTree) {
            if (type == MIDDLE) {
                prefix += "│  ";
            }
            if (type == END) {
                prefix += "   ";
            }
            TVector<TClientCommand*> visibleSubCommands;
            auto serverIt = SubCommands.find("server");
            if (serverIt != SubCommands.end() && serverIt->second->Visible) {
                visibleSubCommands.push_back(serverIt->second.get());
            }
            for (auto& [name, command] : SubCommands) {
                if (name != "server" && command->Visible) {
                    visibleSubCommands.push_back(command.get());
                }
            }
            for (auto it = visibleSubCommands.begin(); it != visibleSubCommands.end(); ++it) {
                bool lastCommand = (std::next(it) == visibleSubCommands.end());
                (*it)->RenderCommandDescription(stream, renderTree, colors, lastCommand ? END : MIDDLE, prefix, shortForm);
            }
        }
    }

    void Parse(TConfig& config) override {
        const auto& args = config.ParseResult->GetFreeArgs();
        if (!args.empty() && args.front() == "client") {
            // Let the embedded CLI resolve its own profiles, credentials and endpoint.
            if (config.ParseResult->GetFreeArgsPos() != 1) {
                throw TMisuseException() << "Specify YDB CLI options after 'client'.";
            }
            TClientCommandRootBase::Parse(config);
            return;
        }
        if (!args.empty() && args.front() == "tools") {
            TClientCommandRootBase::Parse(config);
            return;
        }
        TClientCommandRootKikimrBase::Parse(config);
    }

    void Prepare(TConfig& config) override {
        TClientCommandRootKikimrBase::Prepare(config);
        // The leaf's parsed options are available here, before ValidateAndRun restores the root's.
        if (SelectedCommand && SelectedCommand->Hidden &&
            (SelectedCommand->Name == "admin" || SelectedCommand->Name == "db" ||
             SelectedCommand->Name == "cms" || SelectedCommand->Name == "discovery" ||
             SelectedCommand->Name == "whoami" || SelectedCommand->Name == "config" || SelectedCommand->Name == "run"))
        {
            // Canonical names fold aliases and replace IDs and paths with placeholders.
            TVector<TString> path;
            const TClientCommand* command = this;
            for (const auto& token : config.Tokens) {
                command = command->FindNextCommand(token);
                path.push_back(command->Name);
            }
            const auto legacyPath = JoinSeq(" ", path);
            // These internal diagnostics are intentionally hidden, not deprecated.
            if (legacyPath.StartsWith("admin blobstorage disk metadata ")) {
                return;
            }

            const auto replacement = FindLegacyReplacement(legacyPath, config);
            Cerr << "Warning: Deprecated; will be removed.";
            if (replacement.Path) {
                const auto* invocation = config.InitialArgV[0];
                Cerr << " Use " << invocation << " " << replacement.Path
                     << " instead" << replacement.Scope << ".";
                if (replacement.Path.StartsWith("client ")) {
                    Cerr << " Connection options: " << invocation << " client --help";
                }
            } else if (!legacyPath.StartsWith("admin debug interconnect ")) {
                Cerr << " If you still need this command, contact YDB support.";
            }
            Cerr << Endl;
        }
    }

    void ParseAddress(TConfig& config) override {
        config.Address = Address;

        TCommandConfig::TServerEndpoint endpoint = TCommandConfig::ParseServerAddress(Address);
        if (endpoint.EnableSsl.Defined()) {
            config.EnableSsl = endpoint.EnableSsl.GetRef();
        }
        ParseCaCerts(config);
        ParseClientCert(config);

        CommandConfig.ClientConfig = NYdbGrpc::TGRpcClientConfig(endpoint.Address);
        if (config.EnableSsl) {
            CommandConfig.ClientConfig.EnableSsl = config.EnableSsl;
            CommandConfig.ClientConfig.SslCredentials.pem_root_certs = config.CaCerts;
            if (config.ClientCert) {
                CommandConfig.ClientConfig.SslCredentials.pem_cert_chain = config.ClientCert;
                CommandConfig.ClientConfig.SslCredentials.pem_private_key = config.ClientCertPrivateKey;
            }
        }
    }
};

int NewClient(int argc, char** argv, std::shared_ptr<TModuleFactories> factories) {
    auto commandsRoot = MakeHolder<TClientCommandRoot>(std::filesystem::path(argv[0]).stem().string(), std::move(factories));
    commandsRoot->Opts.SetTitle("YDB client/server binary");
    TClientCommand::TConfig config(argc, argv);
    // TODO: process flags from environment KIKIMR_FLAGS before command line processing
    return commandsRoot->Process(config);
}

}
}
