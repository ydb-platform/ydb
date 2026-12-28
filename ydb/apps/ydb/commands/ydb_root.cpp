#include "ydb_root.h"
#include "ydb_update.h"
#include "ydb_version.h"

#include <ydb/public/lib/ydb_cli/commands/ydb_root_common.h>
#include <ydb/public/lib/ydb_cli/common/scheme_path_completer.h>
#include <ydb/public/lib/ydb_cli/common/ydb_updater.h>

#include <library/cpp/getopt/small/completer.h>
#include <library/cpp/resource/resource.h>
#include <util/string/strip.h>

#include <filesystem>

namespace NYdb::NConsoleClient {

namespace {

class TYdbClientCommandRoot final : public TClientCommandRootCommon {
public:
    TYdbClientCommandRoot(const TString& name, const TClientSettings& settings)
        : TClientCommandRootCommon(name, settings)
    {
        if (settings.StorageUrl.has_value()) {
            AddCommand(std::make_unique<TCommandUpdate>());
        }
        AddCommand(std::make_unique<TCommandVersion>());
    }

    int Run(TConfig& config) override {
        if (config.StorageUrl.has_value() && config.NeedToCheckForUpdate) {
            TYdbUpdater updater(config.StorageUrl.value());
            updater.PrintUpdateMessageIfNeeded(config.ForceVersionCheck);
        }

        return TClientCommandRootCommon::Run(config);
    }
};

} // anonymous namespace

int NewYdbClient(int argc, char** argv) {
    auto schemeCtx = DetectSchemeCompletion(argc, const_cast<const char**>(argv));

    if (!schemeCtx) {
        NLastGetopt::NComp::TCustomCompleter::FireCustomCompleter(
            argc, const_cast<const char**>(argv));
    }

    auto settings = MakeYdbClientSettings();
    settings.StorageUrl = "https://storage.yandexcloud.net/yandexcloud-ydb/release";

    settings.BuildInfoProvider = []() -> NYdb::NConsoleClient::TYdbCliBuildInfo {
        TString version;
        try {
            version = StripString(NResource::Find("version.txt"));
        } catch (...) {
        }
        if (version.empty()) {
            version = "0.0.0";
        }
        return {"ydb-cli", version};
    };

    auto commandsRoot = MakeHolder<TYdbClientCommandRoot>(std::filesystem::path(argv[0]).stem().string(), settings);
    commandsRoot->Opts.SetTitle("YDB client");
    if (schemeCtx) {
        commandsRoot->SetSchemeCompletionContext(std::move(*schemeCtx));
    }
    TClientCommand::TConfig config(argc, argv);
    return commandsRoot->Process(config);
}

} // namespace NYdb::NConsoleClient
