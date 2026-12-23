#include "command.h"
#include "build_info.h"
#include "command_utils.h"
#include "normalize_path.h"
#include "oidc.h"

#include <ydb/public/lib/ydb_cli/common/interactive.h>
#include <ydb/public/lib/ydb_cli/common/colors.h>

#if defined(_linux_)
#include <sched.h>
#endif

namespace NLastGetoptPrivate {
    TString& VersionString();
}

namespace {

// copypaste from TPC-C: because of complicated dependencies, it
// seems to be better to copypaste this
#if defined(_linux_)
size_t NumberOfMyCpus() {
    cpu_set_t set;
    CPU_ZERO(&set);
    if (sched_getaffinity(0, sizeof(set), &set) == -1) {
        return NSystemInfo::CachedNumberOfCpus();
    }

    int count = 0;
    for (int i = 0; i < CPU_SETSIZE; i++) {
        if (CPU_ISSET(i, &set))
            count++;
    }

    return count;
}

#else // not Linux

size_t NumberOfMyCpus() {
    return NSystemInfo::CachedNumberOfCpus();
}

#endif // _linux_

} // anonymous

namespace NYdb::NConsoleClient {

bool TClientCommand::TIME_REQUESTS = false; // measure time of requests
bool TClientCommand::PROGRESS_REQUESTS = false; // display progress of long requests

using namespace NUtils;

namespace {
    void PrintUsageAndThrowHelpPrinted(const NLastGetopt::TOptsParser* parser) {
        parser->PrintUsage();
        throw TNeedToExitWithCode(EXIT_SUCCESS);
    }

    void PrintSvnVersionAndThrowHelpPrinted(const NLastGetopt::TOptsParser*) {
        const auto& version = ::NLastGetoptPrivate::VersionString();
        Cout << (version ? version : "program version: not linked with library/cpp/getopt") << Endl;
        throw TNeedToExitWithCode(version.empty() ? EXIT_FAILURE : EXIT_SUCCESS);
    }
}

TClientCommand::TClientCommand(
    const TString& name,
    const std::initializer_list<TString>& aliases,
    const TString& description,
    bool visible)
        : Name(name)
        , Aliases(aliases)
        , Description(description)
        , Visible(visible)
        , Parent(nullptr)
{
    Opts.GetOpts().Opts_.clear();
    Opts.AddLongOption('V', "svnrevision", "print svn version")
        .HasArg(NLastGetopt::EHasArg::NO_ARGUMENT)
        .IfPresentDisableCompletion()
        .Handler(&PrintSvnVersionAndThrowHelpPrinted)
        .Hidden();
    NColorizer::TColors colors = NConsoleClient::AutoColors(Cout);
    Opts.AddLongOption('h', "help", TStringBuilder() << "Print usage, " << colors.Green() << "-hh" << colors.OldColor() << " for detailed help")
        .HasArg(NLastGetopt::EHasArg::NO_ARGUMENT)
        .IfPresentDisableCompletion()
        .Handler(&PrintUsageAndThrowHelpPrinted);
    auto terminalWidth = GetTerminalWidth();
    size_t lineLength = terminalWidth ? *terminalWidth : Max<size_t>();
    Opts.GetOpts().SetWrap(Max(Opts.GetOpts().Wrap_, static_cast<ui32>(lineLength)));
}


TClientCommand::TConfig::TConfig(int argc, char** argv)
    : ArgC(argc)
    , ArgV(argv)
    , InitialArgC(argc)
    , InitialArgV(argv)
    , Opts(nullptr)
    , ParseResult(nullptr)
    , HelpCommandVerbosityLevel(ParseHelpCommandVerbosity(argc, argv))
    , TabletId(0)
{
    CredentialsGetter = [](const TClientCommand::TConfig& config) {
        if (config.SecurityToken) {
            return CreateOAuthCredentialsProviderFactory(config.SecurityToken);
        }
        if (config.UseOauth2TokenExchange) {
            if (config.Oauth2KeyFile) {
                return CreateOauth2TokenExchangeFileCredentialsProviderFactory(config.Oauth2KeyFile, config.IamEndpoint);
            }
        }
        if (config.Oidc.IsConfigured()) {
            return CreateCliOidcCredentialsProviderFactory(config.Oidc);
        }
        return CreateInsecureCredentialsProviderFactory();
    };
}

size_t TClientCommand::TConfig::ParseHelpCommandVerbosity(int argc, char** argv) {
    size_t cnt = 0;
    for (int i = 0; i < argc; ++i) {
        TStringBuf arg = argv[i];
        if (arg == "--help") {
            ++cnt;
            continue;
        }
        if (arg.StartsWith("--")) { // other option
            continue;
        }
        if (arg.StartsWith("-")) { // char options
            for (size_t i = 1; i < arg.size(); ++i) {
                if (arg[i] == 'h') {
                    ++cnt;
                }
            }
        }
    }

    if (!cnt) {
        cnt = 1;
    }
    return cnt;
}

namespace {
    class TSingleProviderFactory : public ICredentialsProviderFactory {
    public:
        TSingleProviderFactory(std::shared_ptr<ICredentialsProviderFactory> originalFactory)
        : OriginalFactory(originalFactory)
        {}
    virtual std::shared_ptr<ICredentialsProvider> CreateProvider() const override {
        if (!provider) {
            provider = OriginalFactory->CreateProvider();
        }
        return provider;
    }
    virtual std::shared_ptr<ICredentialsProvider> CreateProvider(std::weak_ptr<ICoreFacility> facility) const override {
        if (!provider) {
            provider = OriginalFactory->CreateProvider(facility);
        }
        return provider;
    }

    private:
        std::shared_ptr<ICredentialsProviderFactory> OriginalFactory;
        mutable TCredentialsProviderPtr provider = nullptr;
    };
}

std::shared_ptr<ICredentialsProviderFactory> TClientCommand::TConfig::GetSingletonCredentialsProviderFactory() {
    if (!SingletonCredentialsProviderFactory) {
        auto credentialsGetterResult = CredentialsGetter(*this);
        if (credentialsGetterResult) {
            SingletonCredentialsProviderFactory = std::make_shared<TSingleProviderFactory>(credentialsGetterResult);
        }
    }
    return SingletonCredentialsProviderFactory;
}

TDriverConfig TClientCommand::TConfig::CreateDriverConfig() {
    auto driverConfig = TDriverConfig()
        .SetEndpoint(Address)
        .SetDatabase(Database)
        .SetCredentialsProviderFactory(GetSingletonCredentialsProviderFactory())
        .SetUsePerChannelTcpConnection(UsePerChannelTcpConnection);

    if (UseAllNodes) {
        driverConfig.SetBalancingPolicy(TBalancingPolicy::UseAllNodes());
    }

    if (EnableSsl) {
        driverConfig.UseSecureConnection(CaCerts);
    }

    if (IsNetworkIntensive) {
        size_t networkThreadNum = GetNetworkThreadNum();
        driverConfig.SetNetworkThreadsNum(networkThreadNum);
    }

    if (SkipDiscovery) {
        driverConfig.SetDiscoveryMode(EDiscoveryMode::Off);
    } else if (Oidc.IsDeviceFlow()) {
        driverConfig.SetDiscoveryMode(EDiscoveryMode::Async);
    }

    driverConfig.UseClientCertificate(ClientCert, ClientCertPrivateKey);

    return driverConfig;
}

TDriverConfig TClientCommand::TConfig::CreateDriverConfigWithBuildInfo(const TString& buildInfoCommandTag) {
    auto driverConfig = CreateDriverConfig();
    TString tag = buildInfoCommandTag.empty() ? GetBuildInfoCommandTag() : buildInfoCommandTag;
    AppendYdbCliBuildInfo(driverConfig, GetBuildInfo(), tag);
    return driverConfig;
}

const TYdbCliBuildInfo& TClientCommand::TConfig::GetBuildInfo() {
    static const TYdbCliBuildInfo empty;
    if (!CachedBuildInfo_ && BuildInfoProvider) {
        CachedBuildInfo_ = BuildInfoProvider();
    }
    return CachedBuildInfo_ ? *CachedBuildInfo_ : empty;
}

TString TClientCommand::TConfig::GetBuildInfoCommandTag() const {
    if (BuildInfoCommandTag) {
        return BuildInfoCommandTag;
    }
    if (ActiveLeafCommand) {
        TStringBuilder tag;
        bool first = true;
        for (const auto& parent : ParentCommands) {
            if (first) {
                first = false;
                continue;
            }
            if (tag) {
                tag << "-";
            }
            tag << parent.Name;
        }
        if (tag) {
            tag << "-";
        }
        tag << ActiveLeafCommand->Name;
        return tag;
    }
    return {};
}

size_t TClientCommand::TConfig::GetNetworkThreadNum() const {
    if (IsNetworkIntensive) {
        size_t cpuCount = NumberOfMyCpus();
        if (cpuCount >= 64) {
            // doubtfully there is a reason to have more. Even this is too much.
            return 32;
        } else if (cpuCount >= 32 && cpuCount < 64) {
            // leave the half of CPUs to the client's logic
            return cpuCount / 2;
        } else if (cpuCount > 16 && cpuCount < 32) {
            // Originally here we had a constant value 16.
            // To not break things this heuristic tries to use this constant as well.
            return 16;
        } else if (cpuCount == 16) {
            // Again originally here we had a constant value 16.
            // But it seems a bad idea to create 16 network threads if we have just 16 cores.
            // To not break things here we return slightly more than 16 / 2, but not 16.
            return 12;
        } else if (cpuCount >= 4 && cpuCount < 16) {
            return cpuCount / 2;
        }
    }
    return 1; // TODO: check default
}

std::pair<int, const char**> TClientCommand::TOptsParseOneLevelResult::GetArgv(TConfig& config) {
    int _argc = 1;
    int levels = 1;

    while (levels > 0 && _argc < config.ArgC) {
        if (config.ArgV[_argc][0] == '-') {
            const NLastGetopt::TOpt* opt = nullptr;
            TStringBuf optName(config.ArgV[_argc]);
            auto eqPos = optName.find('=');
            optName = optName.substr(0, eqPos);
            if (optName.StartsWith("--")) {
                opt = config.Opts->GetOpts().FindLongOption(optName.substr(2));
                if (opt != nullptr && opt->GetHasArg() != NLastGetopt::NO_ARGUMENT && eqPos == TStringBuf::npos) {
                    ++_argc;
                }
            } else {
                if (optName.length() > 2) {
                    // Char option list
                    if (eqPos != TStringBuf::npos) {
                        throw yexception() << "Char option list " << optName << " can not be followed by \"=\" sign";
                    }
                } else if (optName.length() == 2) {
                    // Single char option
                    opt = config.Opts->GetOpts().FindCharOption(optName[1]);
                    if (opt != nullptr && opt->GetHasArg() != NLastGetopt::NO_ARGUMENT && eqPos == TStringBuf::npos) {
                        ++_argc;
                    }
                } else {
                    throw yexception() << "Wrong CLI argument \"" << optName << "\"";
                }
            }
        } else {
            --levels;
        }
        ++_argc;
    }
    if (_argc > config.ArgC) {
        // This is possible if the last option should have an argument, but it is not provided
        _argc = config.ArgC;
    }
    return std::pair(_argc, const_cast<const char**>(config.ArgV));
}

TClientCommand::TOptsParseOneLevelResult::TOptsParseOneLevelResult(TConfig& config, std::pair<int, const char**> argv)
    : TOptionsParseResult(config.Opts, argv.first, argv.second)
{
}

TClientCommand::TOptsParseOneLevelResult::TOptsParseOneLevelResult(TConfig& config)
    : TOptsParseOneLevelResult(config, GetArgv(config))
{
}

void TClientCommand::CheckForExecutableOptions(TConfig& config) {
    int argc = 1;

    while (argc < config.ArgC && config.ArgV[argc][0] == '-') {
        const NLastGetopt::TOpt* opt = nullptr;
        TStringBuf optName(config.ArgV[argc]);
        if (optName == "--") {
            break;
        }
        auto eqPos = optName.find('=');
        optName = optName.substr(0, eqPos);
        if (optName.StartsWith("--")) {
            opt = config.Opts->GetOpts().FindLongOption(optName.substr(2));
        } else {
            if (optName.length() > 2) {
                // Char option list
                if (eqPos != TStringBuf::npos) {
                    throw yexception() << "Char option list " << optName << " can not be followed by \"=\" sign";
                }
            } else if (optName.length() == 2) {
                // Single char option
                opt = config.Opts->GetOpts().FindCharOption(optName[1]);
            } else {
                throw yexception() << "Wrong CLI argument \"" << optName << "\"";
            }
        }
        if (config.ExecutableOptions.find(optName) != config.ExecutableOptions.end()) {
            config.HasExecutableOptions = true;
        }
        if (opt != nullptr && opt->GetHasArg() != NLastGetopt::NO_ARGUMENT) {
            if (eqPos == TStringBuf::npos) {
                ++argc;
            }
        }
        ++argc;
    }
}

void TClientCommand::PrintHelpDescription(TStringStream& stream, const NColorizer::TColors& colors, bool isTree) const {
    stream << Endl << Endl
        << colors.BoldColor() << "Description" << colors.OldColor() << ": " << Description << Endl;
    if (IsExperimental()) {
        stream << colors.BoldColor() << "Experimental:" << colors.OldColor()
               << (isTree ? " These commands use" : " This command uses")
               << " a draft YDB API and may change or be removed in future releases." << Endl;
    } else if (ExperimentalNote) {
        stream << colors.BoldColor() << "Experimental:" << colors.OldColor() << " " << ExperimentalNote << Endl;
    }
    stream << Endl;
}

void TClientCommand::Config(TConfig& config) {
    config.Opts = &Opts;
    config.OnlyExplicitProfile = OnlyExplicitProfile;
    TStringStream stream;
    NColorizer::TColors colors = NConsoleClient::AutoColors(Cout);
    PrintHelpDescription(stream, colors, false);
    PrintParentOptions(stream, config, colors);
    config.Opts->SetCmdLineDescr(stream.Str());
}

void TClientCommand::Parse(TConfig& config) {
    Y_UNUSED(config);
}

void TClientCommand::Validate(TConfig& config) {
    Y_UNUSED(config);
}

int TClientCommand::Run(TConfig& config) {
    Y_UNUSED(config);
    // TODO: invalid usage ? error? help?
    return EXIT_FAILURE;
}

int TClientCommand::Process(TConfig& config) {
    try {
        Prepare(config);
        return ValidateAndRun(config);
    } catch (const TInitializationException& e) {
        Cerr << "Error";
        if (e.HasErrorCode()) {
            Cerr << " [" << *e.GetErrorCode() << "]";
        }
        Cerr << ": " << e.what() << Endl;
        return e.GetCode();
    } catch (const TNeedToExitWithCode& e) {
        return e.GetCode();
    } catch (const NYdb::NConsoleClient::TMisuseException& e) {
        Cerr << e.what() << Endl;
        Cerr << "Try \"--help\" option for more info." << Endl;
        return EXIT_FAILURE;
    }
}

void TClientCommand::SaveParseResult(TConfig& config) {
    ParseResult = std::make_shared<TOptionsParseResult>(config.Opts, config.ArgC, (const char**)config.ArgV);

    // Parse options from env and apply default parameters.
    // Parsing from profiles is only supported at high level commands and occure in ExtractParams() stage.
    std::vector<TString> errors = ParseResult->ParseFromProfilesAndEnv(nullptr, nullptr);
    if (!errors.empty()) {
        TStringBuilder msg;
        for (auto it = errors.begin(); it != errors.end(); ++it) {
            if (it != errors.begin()) {
                msg << Endl;
            }
            msg << *it;
        }
        throw TMisuseException() << msg;
    }
}

void TClientCommand::PrepareOptions(TConfig& config, bool validate) {
    config.ArgsSettings = TConfig::TArgSettings();
    Opts.SetHelpCommandVerbosityLevel(config.HelpCommandVerbosityLevel);
    config.Opts = &Opts;
    Config(config);

    if (validate) {
        CheckForExecutableOptions(config);
        config.CheckParamsCount();
    }

    SetCustomUsage(config);
}

void TClientCommand::Prepare(TConfig& config) {
    PrepareOptions(config);
    SaveParseResult(config);
    config.ParseResult = ParseResult.get();
    Parse(config);
}

void TClientCommand::ExtractParams(TConfig& config) {
    Y_UNUSED(config);
}

bool TClientCommand::Prompt(TConfig& config) {
    Y_UNUSED(config);
    return true;
}

int TClientCommand::ValidateAndRun(TConfig& config) {
    config.ActiveLeafCommand = this;
    Opts.SetHelpCommandVerbosityLevel(config.HelpCommandVerbosityLevel);
    config.Opts = &Opts;
    config.ParseResult = ParseResult.get();
    ExtractParams(config);
    Validate(config);
    if (Prompt(config)) {
        return Run(config);
    } else {
        return EXIT_FAILURE;
    }
}

TClientCommand* TClientCommand::FindNextCommand(TString cmd) const {
    throw yexception() << "Invalid command '" << cmd << "'";
}

void TClientCommand::SetCustomUsage(TConfig& config) {
    // command1 [global options...] command2 ... lastCommand [options...]
    TStringBuilder fullName;
    bool foundRootParent = false;
    for (const auto& parent : config.ParentCommands) {
        fullName << parent.Name;
        if (parent.Options) {
            if (!foundRootParent) {
                foundRootParent = true;
                fullName << " [global options...]";
            } else {
                fullName << " [" << parent.Name << " options...]";
            }
        }
        fullName << " ";
    }
    fullName << config.ArgV[0] << " [options...]";
    for (auto& arg : Args) {
        fullName << ' ' << arg.second;
    }
    config.Opts->SetCustomUsage(fullName);
}

void TClientCommand::HideOption(const TString& name) {
    NLastGetopt::TOpt* opt = Opts.GetOpts().FindLongOption(name);
    if (opt) {
        opt->Hidden_ = true;
    }
}

void TClientCommand::ChangeOptionDescription(const TString& name, const TString& description) {
    NLastGetopt::TOpt* opt = Opts.GetOpts().FindLongOption(name);
    if (opt) {
        opt->Help_ = description;
    }
}

void TClientCommand::SetFreeArgTitle(size_t pos, const TString& title, const TString& help) {
    Args[pos] = title;
    Opts.GetOpts().SetFreeArgTitle(pos, title, help);
}

void TClientCommand::RenderCommandDescription(
    TStringStream& stream,
    bool renderTree,
    const NColorizer::TColors& colors,
    RenderEntryType type,
    TString prefix,
    bool shortForm
) {
    Y_UNUSED(renderTree);
    if (Hidden && type != BEGIN) {
        return;
    }
    if (type == MIDDLE) {
        prefix += "├─ ";
    }
    if (type == END) {
        prefix += "└─ ";
    }

    TString line = prefix + Name;
    stream << prefix << (Dangerous ? colors.Red() : "") << colors.BoldColor() << Name << colors.OldColor();
    if (!Description.empty()) {
        int namePartLength = GetNumberOfUTF8Chars(line);
        if (namePartLength < DESCRIPTION_ALIGNMENT)
            stream << TString(DESCRIPTION_ALIGNMENT - namePartLength, ' ');
        else
            stream << ' ';
        // The current command has its own help notice. Label only the top of each draft subtree.
        if (type != BEGIN && IsExperimental() && (!Parent || !Parent->IsExperimental())) {
            stream << "[Experimental] ";
        }
        if (shortForm) {
            TStringBuf descr(Description), line;
            while (descr.ReadLine(line) && line.empty()) {
            }
            stream << line;
        } else {
            stream << Description;
        }
        if (!Aliases.empty()) {
            stream << " (aliases: ";
            for (auto it = Aliases.begin(); it != Aliases.end(); ++it) {
                if (it != Aliases.begin())
                    stream << ", ";
                stream << colors.BoldColor() << *it << colors.OldColor();
            }
            stream << ')';
        }
    }
    stream << '\n';
}

void TClientCommand::Hide() {
    Hidden = true;
    Visible = false;
}

void TClientCommand::MarkDangerous() {
    Dangerous = true;
}

void TClientCommand::UseOnlyExplicitProfile() {
    OnlyExplicitProfile = true;
}

TClientCommandTree::TClientCommandTree(const TString& name, const std::initializer_list<TString>& aliases, const TString& description)
    : TClientCommand(name, aliases, description)
    , SelectedCommand(nullptr)
{
    Args[0] = "<subcommand>";
}

void TClientCommandTree::AddCommand(std::unique_ptr<TClientCommand> command) {
    for (const TString& alias : command->Aliases) {
        Aliases[alias] = command->Name;
    }
    command->Parent = this;
    SubCommands[command->Name] = std::move(command);
}

void TClientCommandTree::AddHiddenCommand(std::unique_ptr<TClientCommand> command) {
    command->Hide();
    AddCommand(std::move(command));
}

void TClientCommandTree::AddDangerousCommand(std::unique_ptr<TClientCommand> command) {
    command->MarkDangerous();
    command->UseOnlyExplicitProfile();
    AddCommand(std::move(command));
}

void TClientCommandTree::Config(TConfig& config) {
    TClientCommand::Config(config);
    SetFreeArgs(config);
    TString commands;
    SetFreeArgTitle(0, "<subcommand>", commands);
    TStringStream stream;
    NColorizer::TColors colors = NConsoleClient::AutoColors(Cout);
    PrintHelpDescription(stream, colors, true);
    stream << colors.BoldColor() << "Subcommands" << colors.OldColor() << ":" << Endl;
    RenderCommandDescription(stream, config.HelpCommandVerbosityLevel > 1, colors, BEGIN, "", true);
    stream << Endl;
    PrintParentOptions(stream, config, colors);
    config.Opts->SetCmdLineDescr(stream.Str());
}

void TClientCommandTree::SaveParseResult(TConfig& config) {
    ParseResult = std::make_shared<TOptsParseOneLevelResult>(config);
}

void TClientCommandTree::Parse(TConfig& config) {
    TClientCommand::Parse(config);

    if (config.ParseResult->GetFreeArgs().empty()) {
        return;
    }

    TString cmd = config.ParseResult->GetFreeArgs().at(0);
    config.Tokens.push_back(cmd);
    size_t count = config.ParseResult->GetFreeArgsPos();
    config.ArgC -= count;
    config.ArgV += count;
    {
        auto it = Aliases.find(cmd);
        if (it != Aliases.end())
            cmd = it->second;
    }
    SelectedCommand = FindNextCommand(cmd);
}

TClientCommand* TClientCommandTree::FindNextCommand(TString cmd) const {
    if (const auto it = Aliases.find(cmd); it != Aliases.end()) {
        cmd = it->second;
    }

    auto it = SubCommands.find(cmd);
    if (it == SubCommands.end()) {
        if (IsNumber(cmd)) {
            it = SubCommands.find("#");
        }
        if (it == SubCommands.end()) {
            it = SubCommands.find("*");
        }
    }

    if (it != SubCommands.end()) {
        return it->second.get();
    }

    throw yexception() << "Invalid command '" << cmd << "'";
}

int TClientCommandTree::Run(TConfig& config) {
    if (SelectedCommand) {
        return SelectedCommand->ValidateAndRun(config);
    }
    throw yexception() << "No child command to run";
}

void TClientCommandTree::Prepare(TConfig& config) {
    TClientCommand::Prepare(config);
    config.ParentCommands.push_back({ Name, HasOptionsToShow() ? &Opts.GetOpts() : nullptr });

    if (SelectedCommand) {
        SelectedCommand->Prepare(config);
    }
}

void TClientCommandTree::SetFreeArgs(TConfig& config) {
    config.SetFreeArgsMin(1);
}

bool TClientCommandTree::HasOptionsToShow() {
    for (auto opt : Opts.GetOpts().Opts_) {
        if (!NeedToHideOption(opt.Get())) {
            return true;
        }
    }
    return false;
}

bool TClientCommandTree::IsExperimental() const {
    bool hasVisibleCommands = false;
    for (const auto& [_, command] : SubCommands) {
        if (command->Visible) {
            if (!command->IsExperimental()) {
                return false;
            }
            hasVisibleCommands = true;
        }
    }
    return hasVisibleCommands;
}

void TClientCommandTree::RenderCommandDescription(
    TStringStream& stream,
    bool renderTree,
    const NColorizer::TColors& colors,
    RenderEntryType type,
    TString prefix,
    bool shortForm
) {
    TClientCommand::RenderCommandDescription(stream, false, colors, type, prefix, shortForm);
    if (type == BEGIN || renderTree) {
        if (type == MIDDLE) {
            prefix += "│  ";
        }
        if (type == END) {
            prefix += "   ";
        }
        TVector<TClientCommand*> visibleSubCommands;
        for (auto& [_, command] : SubCommands) {
            if (command->Visible) {
                visibleSubCommands.push_back(command.get());
            }
        }

        for (auto it = visibleSubCommands.begin(); it != visibleSubCommands.end(); ++it) {
            bool lastCommand = (std::next(it) == visibleSubCommands.end());
            (*it)->RenderCommandDescription(stream, renderTree, colors, lastCommand ? END : MIDDLE, prefix, shortForm);
        }
    }
}

void TCommandWithPath::ParsePath(const TClientCommand::TConfig& config, const size_t argPos, bool isPathOptional) {
    if (config.ParseResult->GetFreeArgCount() <= argPos) {
        if (isPathOptional) {
            Path = ".";
        }
    } else {
        Path = config.ParseResult->GetFreeArgs().at(argPos);
    }

    AdjustPath(config);
}

void TCommandWithPath::AdjustPath(const TClientCommand::TConfig& config) {
    if (!Path) {
        throw TMisuseException() << "Missing required argument <path>";
    }
    if (config.IsVerbose()) {
        Cerr << "Path before adjusting: \"" << Path << '"' << Endl;
    }
    NConsoleClient::AdjustPath(Path, config);
    if (config.IsVerbose()) {
        Cerr << "Path after adjusting: \"" << Path << '"' << Endl;
    }
}

void TCommandWithTopicName::ParseTopicName(const TClientCommand::TConfig &config, const size_t argPos) {
    TopicName = config.ParseResult->GetFreeArgs()[argPos];
}

} // namespace NYdb::NConsoleClient
