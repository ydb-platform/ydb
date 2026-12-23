#include "ydb_embedded.h"

namespace NYdb::NConsoleClient {

TEmbeddedYdbClientCommand::TEmbeddedYdbClientCommand()
    : TClientCommand("client", {}, "Run the YDB CLI")
    , Settings(MakeYdbClientSettings())
{
    Settings.EnableShellCompletion = false;
}

TClientCommand::TConfig TEmbeddedYdbClientCommand::MakeConfig(const TConfig& parent, char** clientArgv) {
    TConfig config(parent.ArgC, clientArgv);
    // Interactive sessions replay the original argv, not the combined name used for help.
    config.InitialArgC = parent.InitialArgC;
    config.InitialArgV = parent.InitialArgV;
    config.IsEmbeddedClient = true;
    return config;
}

int TEmbeddedYdbClientCommand::Run(TConfig& config) {
    std::string invocation = std::string(config.InitialArgV[0]) + " client";
    TVector<char*> argv(config.ArgV, config.ArgV + config.ArgC);
    argv.front() = invocation.data();
    argv.push_back(nullptr);

    TClientCommandRootCommon root(TString(invocation), Settings);
    root.Opts.SetTitle("YDB client");
    auto clientConfig = MakeConfig(config, argv.data());
    try {
        return root.Process(clientConfig);
    } catch (const NStatusHelpers::TYdbErrorException& e) {
        Cerr << e;
        return EXIT_FAILURE;
    } catch (const std::exception& e) {
        Cerr << e.what() << Endl;
        return EXIT_FAILURE;
    }
}

void TEmbeddedYdbClientCommand::RenderCommandDescription(TStringStream& stream, bool renderTree, const NColorizer::TColors& colors,
    RenderEntryType type, TString prefix, bool shortForm)
{
    if (renderTree) {
        TClientCommandRootCommon root(Name, Settings);
        root.Description = Description;
        root.RenderCommandDescription(stream, renderTree, colors, type, std::move(prefix), shortForm);
    } else {
        TClientCommand::RenderCommandDescription(stream, false, colors, type, std::move(prefix), shortForm);
    }
}

} // namespace NYdb::NConsoleClient
