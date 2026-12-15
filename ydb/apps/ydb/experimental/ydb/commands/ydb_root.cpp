#include "ydb_root.h"
#include "ydb_service_experimental.h"

#include <filesystem>

namespace NYdb {
namespace NConsoleClient {

TClientCommandInternalRoot::TClientCommandInternalRoot(const TString& name, const TClientSettings& settings)
    : TClientCommandRootCommon(name, settings)
{
    AddCommand(std::make_unique<TCommandExperimental>());
}

void TClientCommandInternalRoot::Config(TConfig& config) {
    TClientCommandRootCommon::Config(config);
    config.Opts->AddLongOption("y-scope", "Scope in which the commands will be executed")
        .RequiredArgument("SCOPE")
        .StoreResult(&config.YScope);
}

int NewInternalClient(int argc, char** argv) {
    auto settings = MakeYdbClientSettings();

    settings.BuildInfoProvider = []() -> NYdb::NConsoleClient::TYdbCliBuildInfo {
        return {"ydb-experimental", "0.0.0"};
    };

    settings.EnableAiInteractive = true;
    settings.EnableInteractiveTransactions = true;

    auto commandsRoot = MakeHolder<TClientCommandInternalRoot>(std::filesystem::path(argv[0]).stem().string(), settings);
    commandsRoot->Opts.SetTitle("YDB client with experimental features support");
    TClientCommand::TConfig config(argc, argv);
    return commandsRoot->Process(config);
}

}
}
