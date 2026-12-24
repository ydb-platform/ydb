#include "ydb_root.h"
#include "scheme_workload/scheme_workload.h"
#include "ydb_service_experimental.h"

#include <filesystem>

namespace NYdb {
namespace NConsoleClient {

TClientCommandInternalRoot::TClientCommandInternalRoot(const TString& name, const TClientSettings& settings)
    : TClientCommandRootCommon(name, settings)
{
    AddCommand(std::make_unique<TCommandExperimental>());

    auto* workload = dynamic_cast<TClientCommandTree*>(FindNextCommand("workload"));
    Y_ENSURE(workload, "Expected a workload command tree");
    workload->AddCommand(std::make_unique<TCommandWorkloadScheme>());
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
